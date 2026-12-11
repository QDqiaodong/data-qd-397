"""Tests for online same-capacity media rebuild (``RebuildMedia``).

The cross-process acceptance mirrors the operational story: eight blocks of
distinct content, one block copied first, another copy parked after a real
short write, a second process mutating the already-copied block, a rejected
promote, a killed copier, recovery + promotion in a fresh process, old-device
disconnect, and reopen with the replacement only.
"""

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
    FileMedia,
    RebuildIncomplete,
    RebuildMedia,
    _read_exact,
    _write_exact,
)


def pattern(index: int, tag: bytes = b"RB") -> bytes:
    head = tag + f"|{index}|".encode() + b"|"
    return head + bytes(
        ((index * 31 + k * 7 + len(tag)) & 0xFF)
        for k in range(BLOCK_SIZE - len(head))
    )


class ShortReadMedia(FileMedia):
    """Device that returns at most a small chunk per read."""

    def read_at(self, offset, size):
        return os.pread(self.fd, min(int(size), 37), offset)


class ShortWriteMedia(FileMedia):
    """Device that accepts only a small prefix per write call."""

    def write_at(self, offset, data):
        chunk = bytes(data)[: min(len(data), 53)]
        return os.pwrite(self.fd, chunk, offset)


class ParkReplica(FileMedia):
    """Replacement that parks inside the block-1 write until released."""

    def __init__(self, path, blocks, gate):
        super().__init__(path, blocks)
        self.gate = gate
        self.entered = threading.Event()

    def write_at(self, offset, data):
        if offset == BLOCK_SIZE:
            self.entered.set()
            self.gate.wait(10)
        return super().write_at(offset, data)


class ShortWriteReplacement(FileMedia):
    """Genuine partial write into block 1, then park until killed."""

    def __init__(self, path, blocks, marker_path):
        super().__init__(path, blocks)
        self.marker_path = Path(marker_path)
        self.faulted = False

    def write_at(self, offset, data):
        if not self.faulted and offset == BLOCK_SIZE:
            self.faulted = True
            chunk = bytes(data)[:12345]
            written = os.pwrite(self.fd, chunk, offset)
            assert written == len(chunk)
            self.marker_path.write_text(str(os.getpid()))
            time.sleep(120)
        return super().write_at(offset, data)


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


class RebuildContractTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.src_path = self.work / "source.bin"
        self.repl_path = self.work / "replacement.bin"
        self.state_path = self.work / "rebuild.state"
        self.src = FileMedia(self.src_path, 8)
        self.repl = FileMedia(self.repl_path, 8)
        self.addCleanup(self.src.close)
        self.addCleanup(self.repl.close)
        self.originals = [pattern(i) for i in range(8)]
        for i, data in enumerate(self.originals):
            _write_exact(self.src, i * BLOCK_SIZE, data)
        self.src.sync()
        self.rb = RebuildMedia(self.state_path, self.src, self.repl)

    def _state_bytes(self) -> int:
        return sum(
            p.stat().st_size
            for p in self.work.iterdir()
            if p.name == self.state_path.name
            or p.name.startswith(self.state_path.name + ".")
        )

    def test_size_and_constructor_validation(self):
        self.assertEqual(self.rb.size(), 8 * BLOCK_SIZE)
        with self.assertRaises(ValueError):
            RebuildMedia(self.work / "mismatch.state",
                         FileMedia(self.work / "a.bin", 4),
                         FileMedia(self.work / "b.bin", 5))
        small = self.work / "small.bin"
        FileMedia(small, 3).close()
        with self.assertRaises(ValueError):
            RebuildMedia(self.work / "small.state",
                         FileMedia(small), FileMedia(small))
        big = self.work / "big.bin"
        fd = os.open(big, os.O_RDWR | os.O_CREAT, 0o600)
        os.ftruncate(fd, 65 * BLOCK_SIZE)
        os.close(fd)
        with self.assertRaises(ValueError):
            RebuildMedia(self.work / "big.state",
                         FileMedia(big), FileMedia(big))
        unaligned = self.work / "unaligned.bin"
        fd = os.open(unaligned, os.O_RDWR | os.O_CREAT, 0o600)
        os.ftruncate(fd, 8 * BLOCK_SIZE + 17)
        os.close(fd)
        with self.assertRaises(ValueError):
            RebuildMedia(self.work / "unaligned.state",
                         FileMedia(unaligned), FileMedia(unaligned))
        # source=None is rejected before promotion.
        with self.assertRaises(RebuildIncomplete):
            RebuildMedia(self.work / "fresh.state", None,
                         FileMedia(self.repl_path))

    def test_range_validation(self):
        with self.assertRaises(ValueError):
            self.rb.read_at(0, BLOCK_SIZE + 1)
        with self.assertRaises(ValueError):
            self.rb.read_at(BLOCK_SIZE - 1, 10)
        with self.assertRaises(ValueError):
            self.rb.read_at(-1, 10)
        with self.assertRaises(ValueError):
            self.rb.read_at(8 * BLOCK_SIZE, 1)
        with self.assertRaises(ValueError):
            self.rb.write_at(BLOCK_SIZE - 3, b"abcd")
        # An interval ending exactly at a block boundary is legal.
        self.assertEqual(
            self.rb.write_at(BLOCK_SIZE - 4, b"abcd"), 4
        )
        with self.assertRaises(ValueError):
            self.rb.write_at(7 * BLOCK_SIZE + 10, b"x" * BLOCK_SIZE)
        with self.assertRaises(ValueError):
            self.rb.resize(7 * BLOCK_SIZE)
        # Equal resize is accepted and leaves capacity unchanged.
        self.rb.resize(8 * BLOCK_SIZE)
        self.assertEqual(self.rb.size(), 8 * BLOCK_SIZE)
        # Intra-block intervals are accepted.
        self.assertEqual(
            self.rb.read_at(100, 4096),
            _read_exact(self.src, 100, 4096),
        )
        self.assertEqual(
            self.rb.write_at(BLOCK_SIZE + 200, b"z" * 128), 128
        )

    def test_short_device_transfers_are_completed(self):
        slow_src = ShortReadMedia(self.work / "slow-src.bin", 8)
        slow_repl = ShortWriteMedia(self.work / "slow-repl.bin", 8)
        self.addCleanup(slow_src.close)
        self.addCleanup(slow_repl.close)
        for i, data in enumerate(self.originals):
            _write_exact(slow_src, i * BLOCK_SIZE, data)
        slow_src.sync()
        rb = RebuildMedia(self.work / "slow.state", slow_src, slow_repl)
        # Reads through a short-read device still return the full interval.
        self.assertEqual(
            rb.read_at(3 * BLOCK_SIZE + 7, 5000),
            _read_exact(self.src, 3 * BLOCK_SIZE + 7, 5000),
        )
        # Writes through a short-write device return the full count and land.
        payload = pattern(2, b"SHORTW")
        self.assertEqual(rb.write_at(2 * BLOCK_SIZE, payload), BLOCK_SIZE)
        self.assertEqual(
            _read_exact(slow_src, 2 * BLOCK_SIZE, BLOCK_SIZE)[: len(payload)],
            payload,
        )

    def test_write_is_durable_after_reopen(self):
        marker = pattern(5, b"DURABLE")
        self.assertEqual(
            self.rb.write_at(5 * BLOCK_SIZE, marker), BLOCK_SIZE
        )
        self.rb.sync()
        reopened_src = FileMedia(self.src_path)
        self.addCleanup(reopened_src.close)
        rb2 = RebuildMedia(self.state_path, reopened_src, self.repl)
        self.assertEqual(rb2.read_at(5 * BLOCK_SIZE, BLOCK_SIZE), marker)
        # A sub-block write also survives.
        interval = b"durable-interval-" * 64
        self.assertEqual(
            self.rb.write_at(2 * BLOCK_SIZE + 4096, interval), len(interval)
        )
        rb3 = RebuildMedia(
            self.state_path, FileMedia(self.src_path), self.repl
        )
        self.addCleanup(rb3._source.close)
        self.assertEqual(
            rb3.read_at(2 * BLOCK_SIZE + 4096, len(interval)), interval
        )

    def test_full_lifecycle_and_replacement_only_reopen(self):
        with self.assertRaises(RebuildIncomplete):
            self.rb.promote()
        self.assertTrue(self.rb.copy_next())  # block 0
        # Promotion still impossible with seven blocks outstanding.
        with self.assertRaises(RebuildIncomplete):
            self.rb.promote()
        completed = 1
        while self.rb.copy_next():
            completed += 1
        self.assertEqual(completed, 8)
        self.assertFalse(self.rb.copy_next())
        self.assertTrue(self.rb.promote())
        self.assertTrue(self.rb.promote())  # idempotent
        self.assertLessEqual(self._state_bytes(), 128 * 1024)

        only_repl = FileMedia(self.repl_path)
        self.addCleanup(only_repl.close)
        new_rb = RebuildMedia(self.state_path, None, only_repl)
        for i, data in enumerate(self.originals):
            self.assertEqual(new_rb.read_at(i * BLOCK_SIZE, BLOCK_SIZE), data)
        # The pre-promotion object now serves from the replacement too.
        extra = pattern(3, b"OLD-OBJ")
        self.assertEqual(self.rb.write_at(3 * BLOCK_SIZE, extra), BLOCK_SIZE)
        self.assertEqual(new_rb.read_at(3 * BLOCK_SIZE, BLOCK_SIZE), extra)
        self.assertEqual(self.rb.read_at(3 * BLOCK_SIZE, BLOCK_SIZE), extra)

    def test_written_copied_block_is_recopied_before_promote(self):
        self.assertEqual(self.rb.copy_next(), True)  # block 0 original
        new0 = pattern(0, b"NEW0")
        self.assertEqual(self.rb.write_at(0, new0), BLOCK_SIZE)
        self.assertEqual(self.rb.read_at(0, BLOCK_SIZE), new0)
        with self.assertRaises(RebuildIncomplete):
            self.rb.promote()
        # Smallest not-ready block is 0 again; the stale copy is rebuilt.
        self.assertEqual(self.rb.copy_next(), True)
        for _ in range(7):
            self.assertEqual(self.rb.copy_next(), True)
        self.assertFalse(self.rb.copy_next())
        self.rb.promote()
        only_repl = FileMedia(self.repl_path)
        self.addCleanup(only_repl.close)
        new_rb = RebuildMedia(self.state_path, None, only_repl)
        expected = list(self.originals)
        expected[0] = new0
        for i, data in enumerate(expected):
            self.assertEqual(new_rb.read_at(i * BLOCK_SIZE, BLOCK_SIZE), data)

    def test_killed_copy_after_short_write_is_repaired(self):
        self.assertEqual(self.rb.copy_next(), True)  # block 0
        # Simulate a copier killed while writing block 1 after a genuine short
        # transfer: state still claims block 1 and replacement has a prefix.
        import json

        state = json.loads(self.state_path.read_text())
        state["blocks_state"][1] = [1, 0, None]
        tmp = self.state_path.with_name(self.state_path.name + ".tmp")
        tmp.write_text(json.dumps(state))
        os.replace(tmp, self.state_path)
        with open(self.repl_path, "r+b") as handle:
            handle.seek(BLOCK_SIZE)
            handle.write(self.originals[1][:12345])
            handle.flush()
            os.fsync(handle.fileno())

        # A fresh object (new process) resumes the same state.
        fresh_src = FileMedia(self.src_path)
        self.addCleanup(fresh_src.close)
        fresh = RebuildMedia(self.state_path, fresh_src, self.repl)
        count = 0
        while fresh.copy_next():
            count += 1
        self.assertEqual(count, 7)  # blocks 1..7
        fresh.promote()
        only_repl = FileMedia(self.repl_path)
        self.addCleanup(only_repl.close)
        reopened = RebuildMedia(self.state_path, None, only_repl)
        for i, data in enumerate(self.originals):
            self.assertEqual(reopened.read_at(i * BLOCK_SIZE, BLOCK_SIZE),
                             data, f"block {i}")

    def test_paused_copy_allows_disjoint_block_io(self):
        gate = threading.Event()
        parked_repl = ParkReplica(self.work / "park-repl.bin", 4, gate)
        parked_src = FileMedia(self.work / "park-src.bin", 4)
        self.addCleanup(parked_repl.close)
        self.addCleanup(parked_src.close)
        for i in range(4):
            _write_exact(parked_src, i * BLOCK_SIZE, bytes([i]) * BLOCK_SIZE)
        parked_src.sync()
        rb = RebuildMedia(self.work / "park.state", parked_src, parked_repl)
        self.assertTrue(rb.copy_next())  # block 0

        worker = threading.Thread(target=rb.copy_next)  # block 1 parks
        worker.start()
        self.assertTrue(parked_repl.entered.wait(5))
        try:
            new0 = bytes([0xAB]) * BLOCK_SIZE
            started = time.monotonic()
            self.assertEqual(rb.write_at(0, new0), BLOCK_SIZE)
            self.assertEqual(rb.read_at(0, BLOCK_SIZE), new0)
            self.assertLess(time.monotonic() - started, 5)
            with self.assertRaises(RebuildIncomplete):
                rb.promote()
        finally:
            gate.set()
            worker.join(10)
        self.assertFalse(worker.is_alive())
        while rb.copy_next():
            pass
        rb.promote()
        only_repl = FileMedia(self.work / "park-repl.bin")
        self.addCleanup(only_repl.close)
        reopened = RebuildMedia(self.work / "park.state", None, only_repl)
        self.assertEqual(reopened.read_at(0, BLOCK_SIZE), new0)
        for i in (1, 2, 3):
            self.assertEqual(
                reopened.read_at(i * BLOCK_SIZE, BLOCK_SIZE),
                bytes([i]) * BLOCK_SIZE,
            )

    def test_arena_fixed_extents_use_rebuild_media(self):
        arena_path = self.work / "arena.sqlite"
        arena = Arena(arena_path, 8, media=self.rb)
        with arena.batch() as tx:
            first = tx.reserve("fixed-a", 1)
            second = tx.reserve("fixed-b", 1)
        marker_a = pattern(0, b"ARENA-A")
        marker_b = pattern(1, b"ARENA-B")
        with arena.borrow(first.token) as extent:
            self.assertEqual(extent.start, 0)
            self.assertEqual(
                self.rb.write_at(extent.start * BLOCK_SIZE, marker_a),
                BLOCK_SIZE,
            )
        with arena.borrow(second.token) as extent:
            self.assertEqual(extent.start, 1)
            self.assertEqual(
                self.rb.write_at(extent.start * BLOCK_SIZE, marker_b),
                BLOCK_SIZE,
            )
        while self.rb.copy_next():
            pass
        self.rb.promote()

        only_repl = FileMedia(self.repl_path)
        self.addCleanup(only_repl.close)
        rb_new = RebuildMedia(self.state_path, None, only_repl)
        arena_new = Arena(arena_path, 8, media=rb_new)
        owners = {ext.owner: ext for ext in arena_new.layout()}
        with arena_new.borrow(owners["fixed-a"].token) as extent:
            self.assertEqual(
                rb_new.read_at(extent.start * BLOCK_SIZE, BLOCK_SIZE), marker_a
            )
        with arena_new.borrow(owners["fixed-b"].token) as extent:
            self.assertEqual(
                rb_new.read_at(extent.start * BLOCK_SIZE, BLOCK_SIZE), marker_b
            )
        # The pre-takeover Arena/media object can still write through the
        # switched medium, and the new object reads it back.
        marker_c = pattern(2, b"ARENA-C")
        with arena.borrow(first.token) as extent:
            self.rb.write_at(extent.start * BLOCK_SIZE + 0, marker_c)
        self.assertEqual(
            rb_new.read_at(0 * BLOCK_SIZE, BLOCK_SIZE), marker_c
        )

    def test_sixty_four_block_state_budget(self):
        work = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(work, True))
        src = FileMedia(work / "src64.bin", 64)
        repl = FileMedia(work / "repl64.bin", 64)
        self.addCleanup(src.close)
        self.addCleanup(repl.close)
        for i in range(64):
            _write_exact(src, i * BLOCK_SIZE, bytes([i & 0xFF]) * BLOCK_SIZE)
        src.sync()
        rb = RebuildMedia(work / "state64", src, repl)
        count = 0
        while rb.copy_next():
            count += 1
        self.assertEqual(count, 64)
        rb.promote()
        total = sum(
            p.stat().st_size
            for p in work.iterdir()
            if p.name == "state64" or p.name.startswith("state64.")
        )
        self.assertLessEqual(total, 128 * 1024, total)
        reopened = RebuildMedia(work / "state64", None,
                                FileMedia(work / "repl64.bin"))
        self.addCleanup(reopened._replacement.close)
        self.assertEqual(
            reopened.read_at(63 * BLOCK_SIZE, BLOCK_SIZE),
            bytes([63]) * BLOCK_SIZE,
        )


class RebuildAcceptanceProcessTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)

    def test_full_cross_process_acceptance(self):
        work = self.work
        src_path = work / "source.bin"
        repl_path = work / "replacement.bin"
        state_path = work / "rebuild.state"

        src = FileMedia(src_path, 8)
        repl = FileMedia(repl_path, 8)
        self.addCleanup(src.close)
        self.addCleanup(repl.close)
        originals = [pattern(i) for i in range(8)]
        for i, data in enumerate(originals):
            _write_exact(src, i * BLOCK_SIZE, data)
        src.sync()

        # The job-side object stays open across the whole rebuild and is the
        # "object opened before takeover" used for the final write.
        job = RebuildMedia(state_path, src, repl)
        self.assertEqual(job.copy_next(), True)  # block 0 fully copied

        marker = work / "paused.marker"
        paused = spawn_child(
            work, "pause-copy",
            str(state_path), str(src_path), str(repl_path), str(marker),
        )
        try:
            deadline = time.time() + 15
            while time.time() < deadline and not marker.exists():
                if paused.poll() is not None:
                    self.fail("pause-copy child exited before parking")
                time.sleep(0.02)
            self.assertTrue(marker.exists(), "copier never parked after short write")

            # Another process modifies the already-copied block 0 and reads
            # back the actual new bytes.
            modifier = run_child(
                work, "modify-block0",
                str(state_path), str(src_path), str(repl_path),
            )
            self.assertEqual(modifier.returncode, 0, modifier.stderr.decode())
            self.assertEqual(modifier.stdout.decode().strip(), "ok")

            new0 = pattern(0, b"NEW0")
            with self.assertRaises(RebuildIncomplete):
                job.promote()
            self.assertEqual(job.read_at(0, BLOCK_SIZE), new0)
            self.assertEqual(job.read_at(BLOCK_SIZE, BLOCK_SIZE), originals[1])
        finally:
            if paused.poll() is None:
                paused.kill()
                paused.wait(timeout=10)

        # A fresh maintenance process resumes, finishes every block and
        # promotes.  Block 0 is recopied with the new bytes; block 1's
        # half-written replacement is repaired.
        finisher = run_child(
            work, "finish",
            str(state_path), str(src_path), str(repl_path),
        )
        self.assertEqual(finisher.returncode, 0, finisher.stderr.decode())
        self.assertEqual(int(finisher.stdout.decode().strip()), 8)

        # Immediately disconnect the old device.
        src.close()
        os.unlink(src_path)

        only_repl = FileMedia(repl_path)
        self.addCleanup(only_repl.close)
        reopened = RebuildMedia(state_path, None, only_repl)
        self.addCleanup(reopened.close)

        expected = list(originals)
        expected[0] = pattern(0, b"NEW0")
        for i, data in enumerate(expected):
            self.assertEqual(
                reopened.read_at(i * BLOCK_SIZE, BLOCK_SIZE), data,
                f"block {i} mismatch after replacement-only reopen",
            )

        # The pre-takeover object continues to write; the new object reads.
        after7 = pattern(7, b"AFTER")
        self.assertEqual(job.write_at(7 * BLOCK_SIZE, after7), BLOCK_SIZE)
        job.sync()
        self.assertEqual(reopened.read_at(7 * BLOCK_SIZE, BLOCK_SIZE), after7)
        self.assertEqual(job.read_at(7 * BLOCK_SIZE, BLOCK_SIZE), after7)
        self.assertFalse(job.copy_next())
        self.assertTrue(job.promote())

        total = sum(
            p.stat().st_size
            for p in work.iterdir()
            if p.name == state_path.name
            or p.name.startswith(state_path.name + ".")
        )
        self.assertLessEqual(total, 128 * 1024, total)


# ---------------------------------------------------------------------------
# Child entry points (mirror test_managed_process.py conventions).
# ---------------------------------------------------------------------------

def child_pause_copy(state_path, src_path, repl_path, marker_path):
    source = FileMedia(src_path, 8)
    replacement = ShortWriteReplacement(repl_path, 8, marker_path)
    rebuild = RebuildMedia(state_path, source, replacement)
    rebuild.copy_next()  # smallest outstanding block is block 1; parks here


def child_modify_block0(state_path, src_path, repl_path):
    source = FileMedia(src_path)
    replacement = FileMedia(repl_path)
    rebuild = RebuildMedia(state_path, source, replacement)
    new0 = pattern(0, b"NEW0")
    assert rebuild.write_at(0, new0) == BLOCK_SIZE
    assert rebuild.read_at(0, BLOCK_SIZE) == new0
    source.close()
    replacement.close()
    print("ok")


def child_finish(state_path, src_path, repl_path):
    source = FileMedia(src_path, 8)
    replacement = FileMedia(repl_path, 8)
    rebuild = RebuildMedia(state_path, source, replacement)
    copied = 0
    while rebuild.copy_next():
        copied += 1
    rebuild.promote()
    source.close()
    replacement.close()
    print(copied)


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "pause-copy":
        child_pause_copy(*sys.argv[2:])
    elif mode == "modify-block0":
        child_modify_block0(*sys.argv[2:])
    elif mode == "finish":
        child_finish(*sys.argv[2:])
