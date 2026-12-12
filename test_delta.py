"""Contract and cross-process crash tests for Arena block-delta delivery."""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from arena import (
    BLOCK_SIZE,
    Arena,
    DeltaBaseMismatch,
    FileMedia,
    NoSpace,
    _read_exact,
)

SCRIPT = str(Path(__file__).resolve())
CHILD_TIMEOUT = 30
LIMIT = 528 * 1024
BUDGET = 1152 * 1024


def block(tag: str, index: int) -> bytes:
    head = f"{tag}|{index}|".encode("ascii")
    return head + bytes(
        (index * 131 + k * 17 + len(tag)) & 0xFF
        for k in range(BLOCK_SIZE - len(head))
    )


class CountingMedia(FileMedia):
    def __init__(self, path: str | os.PathLike[str], blocks: int | None = None):
        super().__init__(path, blocks)
        self.write_calls = 0

    def write_at(self, offset: int, data: bytes) -> int:
        self.write_calls += 1
        return super().write_at(offset, data)


class PartialKillMedia(FileMedia):
    """Write only a prefix of the first block write, then die."""

    def write_at(self, offset: int, data: bytes) -> int:
        chunk = bytes(data)[:4096]
        written = os.pwrite(self.fd, chunk, offset)
        os._exit(77)  # noqa: PLR0137 - deliberate crash acceptance


class IndexedKillMedia(FileMedia):
    """Die partway through the ``kill_after``-th receiver block write."""

    def __init__(self, path: str | os.PathLike[str], kill_after: int):
        super().__init__(path)
        self.kill_after = kill_after
        self.write_calls = 0

    def write_at(self, offset: int, data: bytes) -> int:
        self.write_calls += 1
        if self.write_calls == self.kill_after:
            os.pwrite(self.fd, bytes(data)[:4096], offset)
            os._exit(77)  # noqa: PLR0137
        return super().write_at(offset, data)


def make_scenario(work: Path) -> dict[str, object]:
    sender_dir = work / "sender"
    receiver_dir = work / "receiver"
    sender_dir.mkdir(parents=True, exist_ok=True)
    receiver_dir.mkdir(parents=True, exist_ok=True)

    sender_media_path = sender_dir / "medium.bin"
    receiver_media_path = receiver_dir / "medium.bin"
    package_path = receiver_dir / "delta.pkg"
    wrong_package_path = receiver_dir / "delta-wrong-base.pkg"

    sender_media = FileMedia(sender_media_path, 16)
    sender = Arena(sender_dir / "arena.sqlite", 16, media=sender_media)
    with sender.batch() as tx:
        sender_a = tx.reserve("sender-a", 5)
        sender_b = tx.reserve("sender-b", 5)

    receiver_media = FileMedia(receiver_media_path, 16)
    receiver = Arena(receiver_dir / "arena.sqlite", 16, media=receiver_media)
    with receiver.batch() as tx:
        receiver_a = tx.reserve("receiver-a", 5)
        receiver_b = tx.reserve("receiver-b", 5)
        receiver_c = tx.reserve("receiver-c", 6)

    # Ten selected receiver blocks.  Blocks 8 and 9 share one content kind
    # so the deliberately dense reuse/rearrangement stays within the two
    # vanished-content budget.
    base = [block("BASE", i) for i in range(10)]
    base[9] = base[8]
    for index, data in enumerate(base):
        receiver_media.write_at(index * BLOCK_SIZE, data)
    for index in range(6):
        receiver_media.write_at(
            (10 + index) * BLOCK_SIZE, block("UNSELECTED", index)
        )
    receiver_media.sync()

    new_one = block("NEW", 1)
    new_two = block("NEW", 2)
    # Cross-extent rotation of seven slots, B0 reused at logical slots 3
    # and 8, and two new contents at slots 4 and 9.
    mapping = [5, 6, 7, 0, -1, 1, 2, 3, 0, -2]
    targets = [
        new_one if ref == -1 else new_two if ref == -2 else base[ref]
        for ref in mapping
    ]
    for index, data in enumerate(targets):
        sender_media.write_at(index * BLOCK_SIZE, data)
    sender_media.sync()

    base_inventory = receiver.inventory([receiver_a.token, receiver_b.token])
    sender.pack_delta(
        [sender_a.token, sender_b.token], base_inventory, package_path
    )

    # A different valid baseline (here the target digest sequence itself)
    # can encode the same target.  Applying it to the original receiver
    # must fail the base check before any write.
    other_base = tuple(
        tuple(hashlib.sha256(data).hexdigest() for data in targets[group * 5:(group + 1) * 5])
        for group in range(2)
    )
    sender.pack_delta(
        [sender_a.token, sender_b.token], other_base, wrong_package_path
    )

    return {
        "work": work,
        "sender": sender,
        "sender_media": sender_media,
        "receiver": receiver,
        "receiver_media": receiver_media,
        "sender_tokens": [sender_a.token, sender_b.token],
        "receiver_tokens": [receiver_a.token, receiver_b.token],
        "package": package_path,
        "wrong_package": wrong_package_path,
        "base": base,
        "targets": targets,
        "receiver_dir": receiver_dir,
        "receiver_media_path": receiver_media_path,
        "db_path": receiver_dir / "arena.sqlite",
    }


class DeltaContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.scenario = make_scenario(Path(self.temp.name))
        self.addCleanup(self.scenario["sender_media"].close)  # type: ignore[arg-type]
        self.addCleanup(self.scenario["receiver_media"].close)  # type: ignore[arg-type]

    def test_package_size_and_happy_path_preserves_tokens_and_unselected(self) -> None:
        package: Path = self.scenario["package"]  # type: ignore[assignment]
        targets: list[bytes] = self.scenario["targets"]  # type: ignore[assignment]
        receiver: Arena = self.scenario["receiver"]  # type: ignore[assignment]
        tokens: list[int] = self.scenario["receiver_tokens"]  # type: ignore[assignment]
        media: FileMedia = self.scenario["receiver_media"]  # type: ignore[assignment]

        self.assertLessEqual(package.stat().st_size, LIMIT)
        self.assertEqual(receiver.apply_delta(tokens, package), None)

        for index, wanted in enumerate(targets):
            actual = _read_exact(media, index * BLOCK_SIZE, BLOCK_SIZE)
            self.assertEqual(actual, wanted, f"selected block {index}")
        for index in range(6):
            self.assertEqual(
                _read_exact(media, (10 + index) * BLOCK_SIZE, BLOCK_SIZE),
                block("UNSELECTED", index),
            )

        with receiver.borrow(tokens[0]) as extent:
            self.assertEqual((extent.token, extent.owner, extent.start, extent.count),
                             (tokens[0], "receiver-a", 0, 5))
            for local in range(5):
                self.assertEqual(
                    _read_exact(media, (extent.start + local) * BLOCK_SIZE, BLOCK_SIZE),
                    targets[local],
                )
        with receiver.borrow(tokens[1]) as extent:
            self.assertEqual((extent.token, extent.owner, extent.start, extent.count),
                             (tokens[1], "receiver-b", 5, 5))
            for local in range(5):
                self.assertEqual(
                    _read_exact(media, (extent.start + local) * BLOCK_SIZE, BLOCK_SIZE),
                    targets[5 + local],
                )

        counting = CountingMedia(self.scenario["receiver_media_path"], 16)
        self.addCleanup(counting.close)
        counting_arena = Arena(self.scenario["db_path"], 16, media=counting)
        self.assertEqual(counting_arena.apply_delta(tokens, package), None)
        self.assertEqual(counting.write_calls, 0)

    def test_wrong_base_raises_mismatch_without_media_writes(self) -> None:
        receiver_dir: Path = self.scenario["receiver_dir"]  # type: ignore[assignment]
        tokens: list[int] = self.scenario["receiver_tokens"]  # type: ignore[assignment]
        wrong: Path = self.scenario["wrong_package"]  # type: ignore[assignment]
        media_path: Path = self.scenario["receiver_media_path"]  # type: ignore[assignment]

        counting = CountingMedia(media_path, 16)
        self.addCleanup(counting.close)
        arena = Arena(self.scenario["db_path"], 16, media=counting)
        with self.assertRaises(DeltaBaseMismatch):
            arena.apply_delta(tokens, wrong)
        self.assertEqual(counting.write_calls, 0)

        # The original baseline is still completely intact.
        base: list[bytes] = self.scenario["base"]  # type: ignore[assignment]
        for index, wanted in enumerate(base):
            self.assertEqual(
                _read_exact(counting, index * BLOCK_SIZE, BLOCK_SIZE), wanted
            )

    def test_validation_and_file_exists(self) -> None:
        receiver: Arena = self.scenario["receiver"]  # type: ignore[assignment]
        sender: Arena = self.scenario["sender"]  # type: ignore[assignment]
        tokens: list[int] = self.scenario["receiver_tokens"]  # type: ignore[assignment]
        package: Path = self.scenario["package"]  # type: ignore[assignment]
        inventory = receiver.inventory(tokens)

        with self.assertRaises(KeyError):
            receiver.inventory([999_999])
        with self.assertRaises(ValueError):
            receiver.inventory(tokens + [tokens[0]])
        with self.assertRaises(ValueError):
            receiver.inventory([])
        with self.assertRaises(ValueError):
            receiver.inventory([1.5])
        with self.assertRaises(ValueError):
            sender.pack_delta(tokens, inventory[:1], Path(self.temp.name) / "x.pkg")
        with self.assertRaises(FileExistsError):
            sender.pack_delta(
                self.scenario["sender_tokens"], inventory, package
            )

        meta_path = Path(self.temp.name) / "meta.sqlite"
        meta = Arena(meta_path, 16)
        with self.assertRaises(ValueError):
            meta.inventory([1])

    def test_too_many_new_contents_raises_nospace(self) -> None:
        work = Path(self.temp.name) / "budget"
        sender_dir = work / "sender"
        receiver_dir = work / "receiver"
        sender_dir.mkdir(parents=True)
        receiver_dir.mkdir(parents=True)
        sender_media = FileMedia(sender_dir / "m.bin", 4)
        receiver_media = FileMedia(receiver_dir / "m.bin", 4)
        self.addCleanup(sender_media.close)
        self.addCleanup(receiver_media.close)
        sender = Arena(sender_dir / "a.sqlite", 4, media=sender_media)
        receiver = Arena(receiver_dir / "a.sqlite", 4, media=receiver_media)
        with sender.batch() as tx:
            st = tx.reserve("s", 3)
        with receiver.batch() as tx:
            rt = tx.reserve("r", 3)
        # Empty receiver base; three target slots contain three unique contents.
        inv = receiver.inventory([rt.token])
        for index in range(3):
            sender_media.write_at(index * BLOCK_SIZE, block("NEW", index))
        with self.assertRaises(NoSpace):
            sender.pack_delta([st.token], inv, work / "too-many.pkg")
        self.assertFalse((work / "too-many.pkg").exists())


class DeltaCrashAcceptance(unittest.TestCase):
    def test_kill_during_partial_write_recovers_or_retries(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        scenario = make_scenario(Path(temp.name))
        self.addCleanup(scenario["sender_media"].close)  # type: ignore[arg-type]
        self.addCleanup(scenario["receiver_media"].close)  # type: ignore[arg-type]
        receiver_dir: Path = scenario["receiver_dir"]  # type: ignore[assignment]
        db_path: Path = scenario["db_path"]  # type: ignore[assignment]
        media_path: Path = scenario["receiver_media_path"]  # type: ignore[assignment]
        package: Path = scenario["package"]  # type: ignore[assignment]
        tokens: list[int] = scenario["receiver_tokens"]  # type: ignore[assignment]
        targets: list[bytes] = scenario["targets"]  # type: ignore[assignment]

        excluded = {"medium.bin", package.name}
        before_sizes = {
            path.name: path.stat().st_size
            for path in receiver_dir.iterdir() if path.is_file()
        }

        child = subprocess.Popen(
            [
                sys.executable, "-B", SCRIPT, "crash-apply",
                str(db_path), str(media_path), str(package),
                str(tokens[0]), str(tokens[1]),
            ],
            cwd=str(receiver_dir),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            _stdout, stderr = child.communicate(timeout=CHILD_TIMEOUT)
        except subprocess.TimeoutExpired:
            child.kill()
            _stdout, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 77, stderr.decode(errors="replace"))

        after_death = {
            path.name: path.stat().st_size
            for path in receiver_dir.iterdir() if path.is_file()
        }
        extra = 0
        for name, size in after_death.items():
            if name in excluded:
                continue
            extra += max(0, size - before_sizes.get(name, 0)) if name in before_sizes else size
        self.assertLessEqual(extra, BUDGET, f"delta state growth {extra}")
        self.assertTrue((receiver_dir / "arena.sqlite.delta.stage").exists())

        # A normal reopen runs recovery before the Arena is returned.
        recovery_media = FileMedia(media_path, 16)
        self.addCleanup(recovery_media.close)
        reopened = Arena(db_path, 16, media=recovery_media)
        for index, wanted in enumerate(targets):
            actual = _read_exact(recovery_media, index * BLOCK_SIZE, BLOCK_SIZE)
            self.assertEqual(actual, wanted, f"recovered block {index}")
        for index in range(6):
            self.assertEqual(
                _read_exact(recovery_media, (10 + index) * BLOCK_SIZE, BLOCK_SIZE),
                block("UNSELECTED", index),
            )
        self.assertFalse((receiver_dir / "arena.sqlite.delta.stage").exists())

        with reopened.borrow(tokens[0]) as extent:
            self.assertEqual((extent.token, extent.start, extent.count),
                             (tokens[0], 0, 5))
        with reopened.borrow(tokens[1]) as extent:
            self.assertEqual((extent.token, extent.start, extent.count),
                             (tokens[1], 5, 5))

        counting = CountingMedia(media_path, 16)
        self.addCleanup(counting.close)
        retry_arena = Arena(db_path, 16, media=counting)
        self.assertIsNone(retry_arena.apply_delta(tokens, package))
        self.assertEqual(counting.write_calls, 0)


def child_crash_apply(db_path: str, media_path: str, package_path: str,
                      token_a: str, token_b: str,
                      kill_after: str | None = None) -> None:
    if kill_after is None:
        media = PartialKillMedia(media_path)
    else:
        media = IndexedKillMedia(media_path, int(kill_after))
    arena = Arena(Path(db_path), 16, media=media)
    arena.apply_delta([int(token_a), int(token_b)], Path(package_path))
    raise SystemExit("crash child unexpectedly completed")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] in {"crash-apply", "crash-apply-at"}:
        child_crash_apply(*sys.argv[2:])
    else:
        unittest.main(verbosity=2)
