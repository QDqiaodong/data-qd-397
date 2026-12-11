"""Tests for checksum-guarded fixed-capacity media (``GuardedMedia``).

The cross-process acceptance follows the maintenance story end to end: eight
distinct blocks, a silently corrupted block 0 whose reads stay correct while
the primary stays damaged, a repair parked inside its write while another
process updates the healthy block of the same stripe, a second corruption of
block 0 after the repair, and write processes killed mid media-write on both
the primary and the redundancy devices.  A freshly attached process then
verifies whole blocks, retries the writes and repairs, and finally confirms
that a doubly corrupt stripe refuses every operation while other stripes
keep serving reads and writes.
"""

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from arena import (
    BLOCK_SIZE,
    Arena,
    CorruptStripe,
    FileMedia,
    GuardedMedia,
    _read_exact,
    _write_exact,
)

PRIMARY_BLOCKS = 8
REDUNDANCY_BLOCKS = PRIMARY_BLOCKS // 2 + 2


def pattern(index: int, tag: bytes = b"GM") -> bytes:
    head = tag + f"|{index}|".encode() + b"|"
    return head + bytes(
        ((index * 37 + k * 11 + len(tag)) & 0xFF)
        for k in range(BLOCK_SIZE - len(head))
    )


def corrupt_byte(path: Path, offset: int, value: int = 0xFF) -> None:
    with open(path, "r+b") as handle:
        handle.seek(offset)
        handle.write(bytes([value]))
        handle.flush()
        os.fsync(handle.fileno())


class ShortReadMedia(FileMedia):
    """Device that returns at most a small chunk per read."""

    def read_at(self, offset, size):
        return os.pread(self.fd, min(int(size), 41), offset)


class ShortWriteMedia(FileMedia):
    """Device that accepts only a small prefix per write call."""

    def write_at(self, offset, data):
        chunk = bytes(data)[: min(len(data), 67)]
        return os.pwrite(self.fd, chunk, offset)


def spawn_child(work: Path, *args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-B", __file__, *args],
        cwd=str(work),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def run_child(work: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-B", __file__, *args],
        cwd=str(work),
        capture_output=True,
        timeout=30,
    )


def seed_primary(path: Path) -> list[bytes]:
    media = FileMedia(path, PRIMARY_BLOCKS)
    originals = [pattern(i) for i in range(PRIMARY_BLOCKS)]
    for i, data in enumerate(originals):
        _write_exact(media, i * BLOCK_SIZE, data)
    media.sync()
    media.close()
    return originals


class GuardedContractTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.primary_path = self.work / "primary.bin"
        self.redund_path = self.work / "redundancy.bin"
        self.state_path = self.work / "guarded.state"
        self.originals = seed_primary(self.primary_path)
        self.primary = FileMedia(self.primary_path)
        self.redund = FileMedia(self.redund_path, REDUNDANCY_BLOCKS)
        self.addCleanup(self.primary.close)
        self.addCleanup(self.redund.close)
        self.gm = GuardedMedia(self.state_path, self.primary, self.redund)

    def _state_bytes(self) -> int:
        return sum(
            p.stat().st_size
            for p in self.work.iterdir()
            if p.name == self.state_path.name
            or p.name.startswith(self.state_path.name + ".")
        )

    def test_constructor_validation(self):
        self.assertEqual(self.gm.size(), PRIMARY_BLOCKS * BLOCK_SIZE)
        # Odd block counts are rejected.
        odd = self.work / "odd.bin"
        FileMedia(odd, 5).close()
        with self.assertRaises(ValueError):
            GuardedMedia(
                self.work / "odd.state",
                FileMedia(odd),
                FileMedia(self.work / "odd-r.bin", 4),
            )
        # Counts outside 4..64 blocks.
        small = self.work / "small.bin"
        FileMedia(small, 2).close()
        with self.assertRaises(ValueError):
            GuardedMedia(
                self.work / "small.state",
                FileMedia(small),
                FileMedia(self.work / "small-r.bin", 3),
            )
        big = self.work / "big.bin"
        fd = os.open(big, os.O_RDWR | os.O_CREAT, 0o600)
        os.ftruncate(fd, 66 * BLOCK_SIZE)
        os.close(fd)
        with self.assertRaises(ValueError):
            GuardedMedia(
                self.work / "big.state",
                FileMedia(big),
                FileMedia(self.work / "big-r.bin", 35),
            )
        # Redundancy must hold groups + two spare blocks.
        with self.assertRaises(ValueError):
            GuardedMedia(
                self.work / "space.state",
                FileMedia(self.primary_path),
                FileMedia(self.work / "short-r.bin", 5),
            )
        # Reopen with mismatched block count.
        with self.assertRaises(ValueError):
            GuardedMedia(
                self.state_path,
                FileMedia(self.primary_path),
                FileMedia(self.work / "other-r.bin", REDUNDANCY_BLOCKS + 1),
            )

    def test_range_validation(self):
        with self.assertRaises(ValueError):
            self.gm.read_at(0, BLOCK_SIZE + 1)
        with self.assertRaises(ValueError):
            self.gm.read_at(BLOCK_SIZE - 1, 10)
        with self.assertRaises(ValueError):
            self.gm.read_at(-1, 10)
        with self.assertRaises(ValueError):
            self.gm.read_at(PRIMARY_BLOCKS * BLOCK_SIZE, 1)
        with self.assertRaises(ValueError):
            self.gm.write_at(BLOCK_SIZE - 3, b"abcd")
        with self.assertRaises(ValueError):
            self.gm.write_at(7 * BLOCK_SIZE + 10, b"x" * BLOCK_SIZE)
        with self.assertRaises(ValueError):
            self.gm.resize(7 * BLOCK_SIZE)
        with self.assertRaises(ValueError):
            self.gm.scrub(PRIMARY_BLOCKS)
        with self.assertRaises(ValueError):
            self.gm.scrub(-1)
        # Intervals ending exactly on a block boundary are legal.
        self.assertEqual(self.gm.write_at(BLOCK_SIZE - 4, b"abcd"), 4)
        self.originals[1] = (
            self.originals[1][: BLOCK_SIZE - 4]
            + b"abcd"
            + self.originals[1][BLOCK_SIZE:]
        )
        self.gm.resize(PRIMARY_BLOCKS * BLOCK_SIZE)
        self.assertEqual(self.gm.size(), PRIMARY_BLOCKS * BLOCK_SIZE)
        self.assertEqual(self.gm.read_at(100, 4096),
                         self.originals[0][100:100 + 4096])
        self.assertEqual(self.gm.read_at(0, 0), b"")
        self.assertEqual(self.gm.write_at(100, b""), 0)

    def test_parity_is_whole_block_xor(self):
        parity = _read_exact(self.redund, 0, BLOCK_SIZE)
        self.assertEqual(
            parity,
            bytes(a ^ b for a, b in zip(self.originals[0],
                                        self.originals[1])),
        )
        payload = b"P" * 257
        self.assertEqual(
            self.gm.write_at(3 * BLOCK_SIZE + 512, payload), len(payload)
        )
        self.originals[3] = (
            self.originals[3][:512]
            + payload
            + self.originals[3][512 + len(payload):]
        )
        parity = _read_exact(self.redund, BLOCK_SIZE, BLOCK_SIZE)
        self.assertEqual(
            parity,
            bytes(a ^ b for a, b in zip(self.originals[2],
                                        self.originals[3])),
        )

    def test_short_device_transfers_are_completed(self):
        sp = ShortReadMedia(self.work / "slow-p.bin", PRIMARY_BLOCKS)
        sr = ShortWriteMedia(self.work / "slow-r.bin", REDUNDANCY_BLOCKS)
        self.addCleanup(sp.close)
        self.addCleanup(sr.close)
        seed_primary(self.work / "slow-p.bin")
        gm = GuardedMedia(self.work / "slow.state", sp, sr)
        self.assertEqual(
            gm.read_at(3 * BLOCK_SIZE + 7, 5000),
            self.originals[3][7:5007],
        )
        payload = pattern(2, b"SHORTW")
        self.assertEqual(gm.write_at(2 * BLOCK_SIZE, payload), BLOCK_SIZE)
        reopened = GuardedMedia(
            self.work / "slow.state",
            ShortReadMedia(self.work / "slow-p.bin"),
            ShortWriteMedia(self.work / "slow-r.bin"),
        )
        self.addCleanup(reopened.close)
        self.assertEqual(
            reopened.read_at(2 * BLOCK_SIZE, BLOCK_SIZE), payload
        )

    def test_silent_corruption_read_and_scrub(self):
        # Damage block 0 without touching the redundancy device.
        corrupt_byte(self.primary_path, 1234)
        raw = _read_exact(self.primary, 0, BLOCK_SIZE)
        self.assertNotEqual(raw, self.originals[0])
        # Reads still return committed bytes, including sub-block ranges.
        self.assertEqual(self.gm.read_at(0, BLOCK_SIZE),
                         self.originals[0])
        self.assertEqual(self.gm.read_at(1200, 100),
                         self.originals[0][1200:1300])
        # A read never rewrites the primary medium.
        self.assertEqual(
            _read_exact(self.primary, 0, BLOCK_SIZE), raw
        )
        # Healthy block reports no repair; damaged block is repaired once.
        self.assertFalse(self.gm.scrub(1))
        self.assertTrue(self.gm.scrub(0))
        self.assertEqual(
            _read_exact(self.primary, 0, BLOCK_SIZE), self.originals[0]
        )
        self.assertFalse(self.gm.scrub(0))
        self.assertLessEqual(self._state_bytes(), 128 * 1024)

    def test_write_to_corrupt_block_self_heals(self):
        corrupt_byte(self.primary_path, 99)
        payload = b"healed" * 32
        self.assertEqual(self.gm.write_at(40, payload), len(payload))
        expected = (
            self.originals[0][:40]
            + payload
            + self.originals[0][40 + len(payload):]
        )
        self.assertEqual(self.gm.read_at(0, BLOCK_SIZE), expected)
        reopened = GuardedMedia(
            self.state_path,
            FileMedia(self.primary_path),
            FileMedia(self.redund_path),
        )
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.read_at(0, BLOCK_SIZE), expected)

    def test_double_corruption_refuses_all_operations(self):
        corrupt_byte(self.primary_path, 10)
        corrupt_byte(self.primary_path, BLOCK_SIZE + 20)
        with self.assertRaises(CorruptStripe):
            self.gm.read_at(0, 16)
        with self.assertRaises(CorruptStripe):
            self.gm.read_at(BLOCK_SIZE, 16)
        with self.assertRaises(CorruptStripe):
            self.gm.write_at(0, b"abc")
        with self.assertRaises(CorruptStripe):
            self.gm.write_at(BLOCK_SIZE, b"abc")
        with self.assertRaises(CorruptStripe):
            self.gm.scrub(0)
        with self.assertRaises(CorruptStripe):
            self.gm.scrub(1)
        # Other stripes keep working normally.
        self.assertEqual(self.gm.read_at(2 * BLOCK_SIZE, BLOCK_SIZE),
                         self.originals[2])
        marker = b"alive" * 20
        self.assertEqual(
            self.gm.write_at(3 * BLOCK_SIZE + 7, marker), len(marker)
        )
        self.assertEqual(self.gm.read_at(3 * BLOCK_SIZE + 7, len(marker)),
                         marker)
        self.assertFalse(self.gm.scrub(4))
        self.assertFalse(self.gm.scrub(7))

    def test_double_corruption_does_not_touch_devices(self):
        snapshot_primary = _read_exact(self.primary, 0, 2 * BLOCK_SIZE)
        snapshot_redund = _read_exact(self.redund, 0, BLOCK_SIZE)
        corrupt_byte(self.primary_path, 10)
        corrupt_byte(self.primary_path, BLOCK_SIZE + 20)
        for operation in ("read", "write", "scrub"):
            with self.assertRaises(CorruptStripe):
                if operation == "read":
                    self.gm.read_at(0, 8)
                elif operation == "write":
                    self.gm.write_at(BLOCK_SIZE, b"zz")
                else:
                    self.gm.scrub(0)
        # Only the two injected bytes differ from the pre-corruption image;
        # the refused operations wrote nothing to either device.
        current = bytearray(_read_exact(self.primary, 0, 2 * BLOCK_SIZE))
        expected = bytearray(snapshot_primary)
        expected[10] = 0xFF
        expected[BLOCK_SIZE + 20] = 0xFF
        self.assertEqual(bytes(current), bytes(expected))
        self.assertEqual(
            _read_exact(self.redund, 0, BLOCK_SIZE), snapshot_redund
        )

    def test_reopen_serves_committed_state(self):
        interval = b"durable-interval-" * 64
        self.assertEqual(
            self.gm.write_at(2 * BLOCK_SIZE + 4096, interval), len(interval)
        )
        self.gm.sync()
        reopened = GuardedMedia(
            self.state_path,
            FileMedia(self.primary_path),
            FileMedia(self.redund_path),
        )
        self.addCleanup(reopened.close)
        self.assertEqual(
            reopened.read_at(2 * BLOCK_SIZE + 4096, len(interval)), interval
        )
        for i in range(PRIMARY_BLOCKS):
            reopened.scrub(i)

    def test_journal_recovery_at_each_phase(self):
        for phase in ("staging", "staged"):
            work = Path(tempfile.mkdtemp())
            self.addCleanup(
                lambda w=work: __import__("shutil").rmtree(w, True)
            )
            p_path = work / "p.bin"
            r_path = work / "r.bin"
            originals = seed_primary(p_path)
            gm = GuardedMedia(
                work / "g.state",
                FileMedia(p_path),
                FileMedia(r_path, REDUNDANCY_BLOCKS),
            )
            gm.close()
            redund = FileMedia(r_path, REDUNDANCY_BLOCKS)
            primary = FileMedia(p_path)
            with open(work / "g.state", "rb") as handle:
                state = json.loads(handle.read())
            if phase == "staged":
                parity_old = bytes(
                    a ^ b for a, b in zip(originals[0], originals[1])
                )
                # Spare slots live after the per-stripe parity blocks.
                spare_block = REDUNDANCY_BLOCKS - 2
                _write_exact(
                    redund, spare_block * BLOCK_SIZE, originals[1]
                )
                _write_exact(
                    redund,
                    (spare_block + 1) * BLOCK_SIZE,
                    parity_old,
                )
                # Torn parity at stripe 0's parity slot and a half-written
                # primary block 1 simulate a process killed mid write.
                torn = bytearray(parity_old)
                torn[0] ^= 0x7F
                _write_exact(redund, 0, bytes(torn))
                half = bytearray(originals[1])
                half[:999] = b"Q" * 999
                _write_exact(primary, BLOCK_SIZE, bytes(half))
                redund.sync()
                primary.sync()
            state["journal"] = {
                "block": 1, "group": 0, "slot_block": 0,
                "slot_parity": 1, "phase": phase,
                "pid": 999999, "start": 0,
            }
            tmp = work / "g.state.tmp"
            tmp.write_text(json.dumps(state))
            os.replace(tmp, work / "g.state")
            primary.close()
            redund.close()

            reopened = GuardedMedia(
                work / "g.state",
                FileMedia(p_path),
                FileMedia(r_path, REDUNDANCY_BLOCKS),
            )
            for i, data in enumerate(originals):
                self.assertEqual(
                    reopened.read_at(i * BLOCK_SIZE, BLOCK_SIZE),
                    data, f"{phase} phase recovery lost block {i}",
                )
            self.assertIsNone(
                json.loads((work / "g.state").read_text())["journal"]
            )
            reopened.close()

    def test_state_files_stay_inside_budget(self):
        for i in range(PRIMARY_BLOCKS):
            self.gm.write_at(i * BLOCK_SIZE + 17, b"budget" * 8)
        self.gm.scrub(0)
        self.assertLessEqual(self._state_bytes(), 128 * 1024)

    def test_sixty_four_block_layout(self):
        work = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(work, True))
        primary = FileMedia(work / "p64.bin", 64)
        redund = FileMedia(work / "r64.bin", 34)
        self.addCleanup(primary.close)
        self.addCleanup(redund.close)
        for i in range(64):
            _write_exact(primary, i * BLOCK_SIZE, bytes([i & 0xFF]) * BLOCK_SIZE)
        primary.sync()
        gm = GuardedMedia(work / "state64", primary, redund)
        for i in range(64):
            self.assertEqual(
                gm.read_at(i * BLOCK_SIZE, BLOCK_SIZE),
                bytes([i & 0xFF]) * BLOCK_SIZE,
            )
        total = sum(
            p.stat().st_size
            for p in work.iterdir()
            if p.name == "state64" or p.name.startswith("state64.")
        )
        self.assertLessEqual(total, 128 * 1024, total)

    def test_paused_repair_allows_partner_write(self):
        gate = threading.Event()
        entered = threading.Event()

        class ParkPrimary(FileMedia):
            def __init__(self, path, blocks):
                super().__init__(path, blocks)
                self.armed = False

            def write_at(self, offset, data):
                if self.armed and offset == 0:
                    entered.set()
                    gate.wait(15)
                return super().write_at(offset, data)

        parked = ParkPrimary(self.work / "park-p.bin", 4)
        self.addCleanup(parked.close)
        redundancy = FileMedia(self.work / "park-r.bin", 4)
        self.addCleanup(redundancy.close)
        originals = [bytes([i + 1]) * BLOCK_SIZE for i in range(4)]
        for i, data in enumerate(originals):
            _write_exact(parked, i * BLOCK_SIZE, data)
        parked.sync()
        gm = GuardedMedia(self.work / "park.state", parked, redundancy)
        corrupt_byte(self.work / "park-p.bin", 500)
        parked.armed = True

        repair = threading.Thread(target=gm.scrub, args=(0,))
        repair.start()
        self.assertTrue(entered.wait(5))
        try:
            started = time.monotonic()
            payload = b"N" * 300
            self.assertEqual(
                gm.write_at(BLOCK_SIZE + 100, payload), len(payload)
            )
            self.assertEqual(
                gm.read_at(BLOCK_SIZE + 100, len(payload)), payload
            )
            self.assertLess(time.monotonic() - started, 4)

            done = threading.Event()

            def same_block_read():
                gm.read_at(0, 16)
                done.set()

            waiter = threading.Thread(target=same_block_read)
            waiter.start()
            time.sleep(0.7)
            self.assertFalse(done.is_set())
        finally:
            gate.set()
            repair.join(10)
            waiter.join(10)
        self.assertFalse(repair.is_alive())
        self.assertTrue(done.wait(5))
        self.assertEqual(gm.read_at(0, BLOCK_SIZE), originals[0])
        expected_1 = (
            originals[1][:100] + payload + originals[1][400:]
        )
        self.assertEqual(gm.read_at(BLOCK_SIZE, BLOCK_SIZE), expected_1)

    def test_arena_fixed_extents_on_guarded_media(self):
        arena_path = self.work / "arena.sqlite"
        arena = Arena(arena_path, PRIMARY_BLOCKS, media=self.gm)
        with arena.batch() as tx:
            first = tx.reserve("fixed-a", 2)
            second = tx.reserve("fixed-b", 1)
        marker_a = pattern(0, b"ARENA-A")
        marker_b = pattern(2, b"ARENA-B")
        with arena.borrow(first.token) as extent:
            self.assertEqual(extent.start, 0)
            self.assertEqual(
                self.gm.write_at(extent.start * BLOCK_SIZE, marker_a),
                BLOCK_SIZE,
            )
        with arena.borrow(second.token) as extent:
            self.assertEqual(extent.start, 2)
            self.assertEqual(
                self.gm.write_at(extent.start * BLOCK_SIZE, marker_b),
                BLOCK_SIZE,
            )
        arena_new = Arena(
            arena_path,
            PRIMARY_BLOCKS,
            media=GuardedMedia(
                self.state_path,
                FileMedia(self.primary_path),
                FileMedia(self.redund_path),
            ),
        )
        owners = {ext.owner: ext for ext in arena_new.layout()}
        with arena_new.borrow(owners["fixed-a"].token) as extent:
            self.assertEqual(
                arena_new.media.read_at(
                    extent.start * BLOCK_SIZE, BLOCK_SIZE
                ),
                marker_a,
            )
        with arena_new.borrow(owners["fixed-b"].token) as extent:
            self.assertEqual(
                arena_new.media.read_at(
                    extent.start * BLOCK_SIZE, BLOCK_SIZE
                ),
                marker_b,
            )

    def test_concurrent_writers_remain_consistent(self):
        errors = []

        def writer(block_index):
            try:
                for round_index in range(20):
                    payload = (
                        f"b{block_index}-r{round_index}".encode() * 8
                    )
                    self.gm.write_at(
                        block_index * BLOCK_SIZE + 31, payload
                    )
                    got = self.gm.read_at(
                        block_index * BLOCK_SIZE + 31, len(payload)
                    )
                    assert got == payload
            except BaseException as exc:  # pragma: no cover - diagnostics
                errors.append(exc)

        threads = [
            threading.Thread(target=writer, args=(i,))
            for i in range(PRIMARY_BLOCKS)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        # Reopen and verify every stripe's parity matches its blocks.
        redundancy = FileMedia(self.redund_path)
        reopened = GuardedMedia(
            self.state_path,
            FileMedia(self.primary_path),
            redundancy,
        )
        for group in range(PRIMARY_BLOCKS // 2):
            first = reopened.read_at(group * 2 * BLOCK_SIZE, BLOCK_SIZE)
            second = reopened.read_at(
                (group * 2 + 1) * BLOCK_SIZE, BLOCK_SIZE
            )
            parity = _read_exact(redundancy, group * BLOCK_SIZE, BLOCK_SIZE)
            self.assertEqual(
                parity, bytes(a ^ b for a, b in zip(first, second))
            )
        redundancy.close()
        reopened.close()


class GuardedAcceptanceProcessTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.primary_path = self.work / "primary.bin"
        self.redund_path = self.work / "redundancy.bin"
        self.state_path = self.work / "guarded.state"
        self.originals = seed_primary(self.primary_path)

    def test_full_cross_process_acceptance(self):
        work = self.work
        # First attach on a stopped, complete medium.
        attach = run_child(work, "attach",
                           str(self.state_path),
                           str(self.primary_path),
                           str(self.redund_path))
        self.assertEqual(attach.returncode, 0, attach.stderr.decode())

        # Damage block 0; reads stay correct and the primary stays damaged.
        corrupt_byte(self.primary_path, 4096)
        verify = run_child(work, "verify-read",
                           str(self.state_path),
                           str(self.primary_path),
                           str(self.redund_path))
        self.assertEqual(verify.returncode, 0, verify.stderr.decode())
        self.assertEqual(verify.stdout.decode().strip(), "ok")
        self.assertEqual(
            _read_exact(FileMedia(self.primary_path), 4096, 1),
            bytes([0xFF]),
        )

        # Park the block-0 repair inside its primary write; meanwhile another
        # process updates block 1 (same stripe) and reads it back within 4s.
        marker = work / "repair-parked.marker"
        repair = spawn_child(work, "park-repair",
                             str(self.state_path),
                             str(self.primary_path),
                             str(self.redund_path),
                             str(marker))
        try:
            deadline = time.time() + 15
            while time.time() < deadline and not marker.exists():
                if repair.poll() is not None:
                    self.fail("repair child exited before parking")
                time.sleep(0.02)
            self.assertTrue(marker.exists())

            started = time.monotonic()
            modifier = run_child(work, "update-block1",
                                 str(self.state_path),
                                 str(self.primary_path),
                                 str(self.redund_path))
            elapsed = time.monotonic() - started
            self.assertEqual(
                modifier.returncode, 0, modifier.stderr.decode()
            )
            self.assertEqual(modifier.stdout.decode().strip(), "ok")
            self.assertLessEqual(elapsed, 4.0)
        finally:
            if repair.poll() is None:
                repair.kill()
                repair.wait(timeout=10)

        # The repair finished (or was killed at the commit point); block 0 is
        # healthy again and block 1 carries the new interval.
        checker = run_child(work, "check-after-repair",
                            str(self.state_path),
                            str(self.primary_path),
                            str(self.redund_path))
        self.assertEqual(checker.returncode, 0, checker.stderr.decode())
        self.assertEqual(checker.stdout.decode().strip(), "ok")

        # Damage block 0 a second time: original block-0 content and the new
        # block-1 content must both still read correctly.
        corrupt_byte(self.primary_path, 8192)
        recheck = run_child(work, "recheck-corrupt",
                            str(self.state_path),
                            str(self.primary_path),
                            str(self.redund_path))
        self.assertEqual(recheck.returncode, 0, recheck.stderr.decode())
        self.assertEqual(recheck.stdout.decode().strip(), "ok")

        # Keep block 0 corrupt; kill the next block-1 writer inside the media
        # write, covering the primary device and the redundancy device.
        for target in ("primary", "redundancy"):
            killer = spawn_child(work, f"kill-write-{target}",
                                 str(self.state_path),
                                 str(self.primary_path),
                                 str(self.redund_path))
            rc = killer.wait(timeout=20)
            self.assertEqual(rc, -9, f"{target} writer was not killed")

            # A freshly attached process verifies whole blocks, retries the
            # write and finishes the block-0 repair.
            fresh = run_child(work, "fresh-verify",
                              str(self.state_path),
                              str(self.primary_path),
                              str(self.redund_path))
            self.assertEqual(fresh.returncode, 0, fresh.stderr.decode())
            self.assertEqual(fresh.stdout.decode().strip(), "ok")

        # Finally corrupt both blocks of stripe 0: every operation is refused
        # while the other stripes keep serving reads and writes.
        corrupt_byte(self.primary_path, 32)
        corrupt_byte(self.primary_path, BLOCK_SIZE + 64)
        refusal = run_child(work, "double-corrupt",
                            str(self.state_path),
                            str(self.primary_path),
                            str(self.redund_path))
        self.assertEqual(refusal.returncode, 0, refusal.stderr.decode())
        self.assertEqual(refusal.stdout.decode().strip(), "ok")

        total = sum(
            p.stat().st_size
            for p in work.iterdir()
            if p.name == self.state_path.name
            or p.name.startswith(self.state_path.name + ".")
        )
        self.assertLessEqual(total, 128 * 1024, total)


# ---------------------------------------------------------------------------
# Child entry points.
# ---------------------------------------------------------------------------

def child_attach(state_path, primary_path, redund_path):
    primary = FileMedia(primary_path)
    redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    GuardedMedia(state_path, primary, redundancy).close()
    primary.close()
    redundancy.close()
    print("ok")


def child_verify_read(state_path, primary_path, redund_path):
    primary = FileMedia(primary_path)
    redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    gm = GuardedMedia(state_path, primary, redundancy)
    assert gm.read_at(4000, 200) == pattern(0)[4000:4200]
    assert gm.read_at(0, BLOCK_SIZE) == pattern(0)
    # Reads reconstruct silently corrupted bytes but never rewrite the
    # primary medium: the injected damage is still present on the device.
    assert _read_exact(primary, 4096, 1) == bytes([0xFF])
    primary.close()
    redundancy.close()
    print("ok")


class ParkingPrimary(FileMedia):
    """Primary device that parks inside the block-0 repair write."""

    def __init__(self, path, blocks, marker_path):
        super().__init__(path, blocks)
        self.marker_path = Path(marker_path)
        self.armed = False

    def write_at(self, offset, data):
        if self.armed and offset == 0 and len(data) == BLOCK_SIZE:
            self.marker_path.write_text(str(os.getpid()))
            time.sleep(120)
        return super().write_at(offset, data)


def child_park_repair(state_path, primary_path, redund_path, marker_path):
    primary = ParkingPrimary(primary_path, PRIMARY_BLOCKS, marker_path)
    redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    gm = GuardedMedia(state_path, primary, redundancy)
    primary.armed = True
    assert gm.scrub(0) is True


def child_update_block1(state_path, primary_path, redund_path):
    primary = FileMedia(primary_path)
    redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    gm = GuardedMedia(state_path, primary, redundancy)
    payload = b"block1-new-" * 32
    assert gm.write_at(BLOCK_SIZE + 256, payload) == len(payload)
    assert gm.read_at(BLOCK_SIZE + 256, len(payload)) == payload
    primary.close()
    redundancy.close()
    print("ok")


def _expected_block1_after_update():
    data = bytearray(pattern(1))
    payload = b"block1-new-" * 32
    data[256:256 + len(payload)] = payload
    return bytes(data)


def child_check_after_repair(state_path, primary_path, redund_path):
    primary = FileMedia(primary_path)
    redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    gm = GuardedMedia(state_path, primary, redundancy)
    # The parked repair may have completed or been killed mid write; either
    # way reads reconstruct the committed block-0 bytes transparently.
    assert gm.read_at(0, BLOCK_SIZE) == pattern(0)
    assert gm.read_at(BLOCK_SIZE, BLOCK_SIZE) == _expected_block1_after_update()
    # Finish the durable repair if the parked process was killed first.
    gm.scrub(0)
    assert gm.read_at(0, BLOCK_SIZE) == pattern(0)
    assert gm.scrub(0) is False
    assert gm.scrub(1) is False
    primary.close()
    redundancy.close()
    print("ok")


def child_recheck_corrupt(state_path, primary_path, redund_path):
    primary = FileMedia(primary_path)
    redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    gm = GuardedMedia(state_path, primary, redundancy)
    assert gm.read_at(0, BLOCK_SIZE) == pattern(0)
    assert gm.read_at(BLOCK_SIZE, BLOCK_SIZE) == _expected_block1_after_update()
    primary.close()
    redundancy.close()
    print("ok")


class KillPrimary(FileMedia):
    """Kill the process inside the block-1 primary write."""

    def write_at(self, offset, data):
        if offset == BLOCK_SIZE and len(data) == BLOCK_SIZE:
            written = os.pwrite(
                self.fd, bytes(data)[:4096], offset
            )
            assert written == 4096
            os.kill(os.getpid(), 9)
        return super().write_at(offset, data)


class KillRedundancy(FileMedia):
    """Kill the process inside the block-1 parity write."""

    def write_at(self, offset, data):
        if offset == 0 and len(data) == BLOCK_SIZE:
            written = os.pwrite(
                self.fd, bytes(data)[:4096], offset
            )
            assert written == 4096
            os.kill(os.getpid(), 9)
        return super().write_at(offset, data)


def child_kill_write(target, state_path, primary_path, redund_path):
    if target == "primary":
        primary = KillPrimary(primary_path)
    else:
        primary = FileMedia(primary_path)
    if target == "redundancy":
        redundancy = KillRedundancy(redund_path, REDUNDANCY_BLOCKS)
    else:
        redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    gm = GuardedMedia(state_path, primary, redundancy)
    payload = b"killed-" * 64
    gm.write_at(BLOCK_SIZE + 512, payload)


def child_fresh_verify(state_path, primary_path, redund_path):
    primary = FileMedia(primary_path)
    redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    gm = GuardedMedia(state_path, primary, redundancy)
    # Every whole block matches one of the two committed block-1 states: the
    # pre-kill content (rolled back) or the retry content (committed now).
    block1_candidates = (
        _expected_block1_after_update(),
        _expected_block1_after_retry(),
    )
    assert gm.read_at(BLOCK_SIZE, BLOCK_SIZE) in block1_candidates
    for i in (0, 2, 3, 4, 5, 6, 7):
        assert gm.read_at(i * BLOCK_SIZE, BLOCK_SIZE) == pattern(i)
    # The block-0 damage is still pending: repair it (or confirm a previous
    # maintenance process already persisted the repair).
    gm.scrub(0)
    assert gm.read_at(0, BLOCK_SIZE) == pattern(0)
    assert gm.scrub(0) is False
    # Retry the interrupted block-1 update and confirm it commits.
    payload = b"retry-" * 64
    assert gm.write_at(BLOCK_SIZE + 512, payload) == len(payload)
    assert gm.read_at(BLOCK_SIZE + 512, len(payload)) == payload
    assert gm.read_at(BLOCK_SIZE, BLOCK_SIZE) == _expected_block1_after_retry()
    # Parity of stripe 0 is internally consistent.
    block0 = gm.read_at(0, BLOCK_SIZE)
    block1 = gm.read_at(BLOCK_SIZE, BLOCK_SIZE)
    parity = _read_exact(redundancy, 0, BLOCK_SIZE)
    assert parity == bytes(a ^ b for a, b in zip(block0, block1))
    primary.close()
    redundancy.close()
    print("ok")


def _expected_block1_after_retry():
    data = bytearray(_expected_block1_after_update())
    payload = b"retry-" * 64
    data[512:512 + len(payload)] = payload
    return bytes(data)


def child_double_corrupt(state_path, primary_path, redund_path):
    primary = FileMedia(primary_path)
    redundancy = FileMedia(redund_path, REDUNDANCY_BLOCKS)
    gm = GuardedMedia(state_path, primary, redundancy)
    for operation in ("read", "write", "scrub"):
        try:
            if operation == "read":
                gm.read_at(0, 16)
            elif operation == "write":
                gm.write_at(BLOCK_SIZE, b"zz")
            else:
                gm.scrub(0)
        except CorruptStripe:
            pass
        else:
            raise AssertionError(f"{operation} was not refused")
    # The other stripes keep working and their content is intact.
    for i in range(2, PRIMARY_BLOCKS):
        assert gm.read_at(i * BLOCK_SIZE, BLOCK_SIZE) == pattern(i)
    marker = b"other-stripe" * 8
    assert gm.write_at(2 * BLOCK_SIZE + 128, marker) == len(marker)
    assert gm.read_at(2 * BLOCK_SIZE + 128, len(marker)) == marker
    assert gm.scrub(3) is False
    primary.close()
    redundancy.close()
    print("ok")


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "attach":
        child_attach(*sys.argv[2:])
    elif mode == "verify-read":
        child_verify_read(*sys.argv[2:])
    elif mode == "park-repair":
        child_park_repair(*sys.argv[2:])
    elif mode == "update-block1":
        child_update_block1(*sys.argv[2:])
    elif mode == "check-after-repair":
        child_check_after_repair(*sys.argv[2:])
    elif mode == "recheck-corrupt":
        child_recheck_corrupt(*sys.argv[2:])
    elif mode == "kill-write-primary":
        child_kill_write("primary", *sys.argv[2:])
    elif mode == "kill-write-redundancy":
        child_kill_write("redundancy", *sys.argv[2:])
    elif mode == "fresh-verify":
        child_fresh_verify(*sys.argv[2:])
    elif mode == "double-corrupt":
        child_double_corrupt(*sys.argv[2:])
