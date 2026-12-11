"""Tests and end-to-end acceptance for exclusive borrow delivery.

The delivery lets a scheduler hand one ordinary fixed media claim to a job
over a dedicated, caller-connected Unix stream socket:

* ``Arena.offer_borrow(token, channel)`` persists a pending exclusive borrow
  in the shared catalog and sends the current ``Extent`` plus the catalog
  library identity; it returns ``None``.
* ``Arena.take_borrow(channel)`` is a context manager that yields that
  ``Extent`` to the receiving job.

The cross-process acceptance below follows the task's acceptance script:
a two-block delivery succeeds, the sender is killed while the receiver has
not read, the claim refuses ordinary borrow/release/re-offer while another
job allocates and verifies a fresh block inside four seconds, the receiver
then takes and writes/reads at the original address, release stays refused
while its context is open, and killing the receiver without reaping it lets
an already-open Arena release and re-allocate the same address with a new
token.  A separate scenario closes the receiver end before taking and checks
immediate release.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import zlib
from contextlib import closing
from pathlib import Path

from arena import (
    BLOCK_SIZE,
    Arena,
    Borrowed,
    FileMedia,
    _process_stat,
    _read_exact,
    _write_exact,
)

SCRIPT = str(Path(__file__).resolve())
CHILD_TIMEOUT = 30


def pattern_for(token: int, tag: bytes = b"OFFER") -> bytes:
    head = tag + f"|{token}|".encode() + b"|"
    return head + bytes(
        (token * 31 + k * 11 + len(tag)) & 0xFF
        for k in range(BLOCK_SIZE - len(head))
    )


def wait_marker(path: str | Path, timeout: float = 20.0) -> bool:
    marker = Path(path)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if marker.exists():
            return True
        time.sleep(0.02)
    return marker.exists()


def safe_close(sock: socket.socket | None) -> None:
    if sock is not None:
        try:
            sock.close()
        except OSError:
            pass


def spawn_child(work: Path, mode: str, *args: object,
                pass_fds: tuple[int, ...] = (),
                stderr: object = subprocess.DEVNULL) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-B", SCRIPT, mode, *[str(arg) for arg in args]],
        cwd=str(work),
        stdout=subprocess.DEVNULL,
        stderr=stderr,
        pass_fds=list(pass_fds),
    )


def run_child(work: Path, mode: str, *args: object,
              pass_fds: tuple[int, ...] = ()) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-B", SCRIPT, mode, *[str(arg) for arg in args]],
        cwd=str(work),
        capture_output=True,
        timeout=CHILD_TIMEOUT,
        pass_fds=list(pass_fds),
    )


class OfferContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.db_path = self.work / "arena.sqlite"
        self.media_path = self.work / "medium.bin"
        self.media = FileMedia(self.media_path, 8)
        self.addCleanup(self.media.close)
        self.arena = Arena(self.db_path, 8, media=self.media)
        with self.arena.batch() as tx:
            self.two = tx.reserve("dispatch", 2)
            self.one = tx.reserve("other", 1)
        self.ext_two = next(
            e for e in self.arena.layout() if e.token == self.two.token
        )

    def _pair(self) -> tuple[socket.socket, socket.socket]:
        return socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)

    def test_offer_returns_none_and_take_yields_current_extent(self) -> None:
        sender, receiver = self._pair()
        self.addCleanup(safe_close, sender)
        self.addCleanup(safe_close, receiver)
        self.assertIsNone(self.arena.offer_borrow(self.two.token, sender))
        with self.arena.take_borrow(receiver) as extent:
            self.assertEqual(extent.token, self.two.token)
            self.assertEqual((extent.start, extent.count), (0, 2))
            self.assertFalse(extent.movable)
            self.assertFalse(extent.managed)
            payload = pattern_for(extent.token, b"CONTRACT")
            _write_exact(
                self.media, extent.start * BLOCK_SIZE, payload
            )
            self.media.sync()
            self.assertEqual(
                _read_exact(
                    self.media, extent.start * BLOCK_SIZE, BLOCK_SIZE
                ),
                payload,
            )
        # Context exit released the delivery; the claim can be released.
        with self.arena.batch() as tx:
            tx.release(self.ext_two)
        self.assertEqual(
            [e.token for e in self.arena.layout()],
            [self.one.token],
        )

    def test_pending_offer_blocks_borrow_reoffer_and_release(self) -> None:
        sender, receiver = self._pair()
        self.addCleanup(safe_close, sender)
        self.addCleanup(safe_close, receiver)
        self.arena.offer_borrow(self.two.token, sender)

        with self.assertRaises(Borrowed):
            with self.arena.borrow(self.two.token):
                pass
        with self.assertRaises(Borrowed):
            with self.arena.batch() as tx:
                tx.release(self.ext_two)
        extra_a, extra_b = self._pair()
        self.addCleanup(safe_close, extra_a)
        self.addCleanup(safe_close, extra_b)
        with self.assertRaises(Borrowed):
            self.arena.offer_borrow(self.two.token, extra_a)

        # layout() keeps listing the original claim unchanged.
        layout = self.arena.layout()
        self.assertIn(self.ext_two, layout)
        self.assertEqual(
            next(e for e in layout if e.token == self.two.token).start, 0
        )

        # Other claims keep serving normally.
        with self.arena.borrow(self.one.token) as extent:
            payload = pattern_for(self.one.token, b"OTHER")
            _write_exact(self.media, extent.start * BLOCK_SIZE, payload)
            self.assertEqual(
                _read_exact(
                    self.media, extent.start * BLOCK_SIZE, BLOCK_SIZE
                ),
                payload,
            )
        with self.arena.batch() as tx:
            tx.release(self.one)

        # The pending delivery is still unclaimed on the receiver channel.
        # Closing that end without taking lets the next release succeed.
        receiver.close()
        with self.arena.batch() as tx:
            tx.release(self.ext_two)

    def test_take_context_exception_releases(self) -> None:
        sender, receiver = self._pair()
        self.addCleanup(safe_close, sender)
        self.addCleanup(safe_close, receiver)
        self.arena.offer_borrow(self.two.token, sender)

        class JobBoom(RuntimeError):
            pass

        with self.assertRaises(JobBoom):
            with self.arena.take_borrow(receiver) as extent:
                self.assertEqual(extent.start, 0)
                raise JobBoom("job failed inside the borrow context")

        with self.arena.batch() as tx:
            tx.release(self.ext_two)

    def test_unknown_token_is_keyerror(self) -> None:
        sender, receiver = self._pair()
        self.addCleanup(safe_close, sender)
        self.addCleanup(safe_close, receiver)
        with self.assertRaises(KeyError):
            self.arena.offer_borrow(999_999, sender)
        # No delivery row was created for the unknown token.
        with closing(self.arena.connect()) as db:
            count = db.execute("SELECT COUNT(*) FROM offer_borrows").fetchone()[0]
        self.assertEqual(count, 0)

    def test_metadata_only_arena_rejects_offer(self) -> None:
        meta_path = self.work / "meta.sqlite"
        meta_arena = Arena(meta_path, 16)
        sender, receiver = self._pair()
        self.addCleanup(safe_close, sender)
        self.addCleanup(safe_close, receiver)
        with self.assertRaises(ValueError):
            meta_arena.offer_borrow(1, sender)
        with self.assertRaises(ValueError):
            with meta_arena.take_borrow(receiver):
                pass

    def test_movable_and_managed_claims_rejected(self) -> None:
        with self.arena.batch() as tx:
            movable = tx.reserve("movable", 1, movable=True)
        sender, receiver = self._pair()
        self.addCleanup(safe_close, sender)
        self.addCleanup(safe_close, receiver)
        with self.assertRaises(ValueError):
            self.arena.offer_borrow(movable.token, sender)

        history_path = self.work / "history.bin"
        history = FileMedia(history_path, 5)
        self.addCleanup(history.close)
        guarded_arena = Arena(
            self.work / "managed.sqlite", 8, media=self.media, history=history
        )
        with guarded_arena.batch() as tx:
            managed = tx.reserve("managed-job", 1, managed=True)
        ms, mr = self._pair()
        self.addCleanup(safe_close, ms)
        self.addCleanup(safe_close, mr)
        with self.assertRaises(ValueError):
            guarded_arena.offer_borrow(managed.token, ms)

    def test_empty_channel_after_peer_end_raises_eoferror(self) -> None:
        sender, receiver = self._pair()
        sender.close()
        self.addCleanup(safe_close, receiver)
        with self.assertRaises(EOFError):
            with self.arena.take_borrow(receiver):
                pass

    def test_cross_library_delivery_rejected_even_with_same_token(self) -> None:
        lib_a = self.work / "lib-a"
        lib_b = self.work / "lib-b"
        lib_a.mkdir()
        lib_b.mkdir()
        media_a = FileMedia(lib_a / "medium.bin", 4)
        media_b = FileMedia(lib_b / "medium.bin", 4)
        self.addCleanup(media_a.close)
        self.addCleanup(media_b.close)
        arena_a = Arena(lib_a / "arena.sqlite", 4, media=media_a)
        arena_b = Arena(lib_b / "arena.sqlite", 4, media=media_b)
        with arena_a.batch() as tx:
            claim_a = tx.reserve("same-numbered", 1)
        with arena_b.batch() as tx:
            claim_b = tx.reserve("same-numbered", 1)
        self.assertEqual(claim_a.token, claim_b.token, 1)
        self.assertNotEqual(arena_a._lib_id, arena_b._lib_id)

        sender, receiver = self._pair()
        self.addCleanup(safe_close, sender)
        self.addCleanup(safe_close, receiver)
        arena_a.offer_borrow(claim_a.token, sender)
        with self.assertRaises(ValueError):
            with arena_b.take_borrow(receiver):
                pass
        # The foreign library consumed nothing in arena_a's catalog: the
        # delivery is still pending there.
        with closing(arena_a.connect()) as db:
            phase = db.execute(
                "SELECT phase FROM offer_borrows WHERE token=?",
                (claim_a.token,),
            ).fetchone()[0]
        self.assertEqual(phase, "pending")

    def test_send_to_closed_receiver_raises_oserror_without_occupancy(self) -> None:
        sender, receiver = self._pair()
        receiver.close()
        with self.assertRaises(OSError):
            self.arena.offer_borrow(self.two.token, sender)
        safe_close(sender)
        # The failed send left no offer row or lease behind.
        with self.arena.borrow(self.two.token) as extent:
            self.assertEqual((extent.start, extent.count), (0, 2))
        with self.arena.batch() as tx:
            tx.release(self.ext_two)

    def test_block_count_bounds_1_and_64(self) -> None:
        for blocks, count in ((1, 1), (64, 64)):
            work = Path(tempfile.mkdtemp())
            self.addCleanup(lambda w=work: __import__("shutil").rmtree(w, True))
            media = FileMedia(work / "medium.bin", blocks)
            self.addCleanup(media.close)
            arena = Arena(work / "arena.sqlite", blocks, media=media)
            with arena.batch() as tx:
                claim = tx.reserve("full", count)
            sender, receiver = socket.socketpair()
            self.addCleanup(safe_close, sender)
            self.addCleanup(safe_close, receiver)
            arena.offer_borrow(claim.token, sender)
            with arena.take_borrow(receiver) as extent:
                self.assertEqual(extent.count, count)
                offset = (extent.start + extent.count - 1) * BLOCK_SIZE
                payload = pattern_for(claim.token, b"BOUNDS")
                _write_exact(media, offset, payload[:BLOCK_SIZE])
                self.assertEqual(
                    _read_exact(media, offset, BLOCK_SIZE)[: len(payload)],
                    payload,
                )


class OfferCrossProcessAcceptance(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.db_path = self.work / "arena.sqlite"
        self.media_path = self.work / "medium.bin"
        seed_media = FileMedia(self.media_path, 8)
        seed = Arena(self.db_path, 8, media=seed_media)
        with seed.batch() as tx:
            self.claim = tx.reserve("dispatch-claim", 2)
        self.token = self.claim.token
        seed_media.close()
        self.coord_media = FileMedia(self.media_path)
        self.addCleanup(self.coord_media.close)
        self.arena = Arena(self.db_path, 8, media=self.coord_media)
        self.extent = next(
            e for e in self.arena.layout() if e.token == self.token
        )
        self.children: list[subprocess.Popen] = []

    def tearDown(self) -> None:
        for child in self.children:
            if child.poll() is None:
                child.kill()
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    pass

    def _spawn(self, mode: str, *args: object,
               pass_fds: tuple[int, ...] = ()) -> subprocess.Popen:
        log = self.work / f"{mode}.stderr.log"
        log_handle = open(log, "wb")
        self.addCleanup(log_handle.close)
        child = spawn_child(
            self.work, mode, *args, pass_fds=pass_fds, stderr=log_handle
        )
        self.children.append(child)
        return child

    def test_full_acceptance_sender_kill_take_zombie_release_reuse(self) -> None:
        work = self.work
        offered = work / "offered.ready"
        receiver_ready = work / "receiver.ready"
        go_take = work / "go.take"
        taken = work / "taken.ready"
        sender_quit = work / "sender-quit"

        sender_end, receiver_end = socket.socketpair(
            socket.AF_UNIX, socket.SOCK_STREAM
        )
        self.addCleanup(safe_close, sender_end)
        self.addCleanup(safe_close, receiver_end)

        sender = self._spawn(
            "offer-sender",
            self.db_path, self.media_path, self.token,
            sender_end.fileno(), offered, sender_quit,
            pass_fds=(sender_end.fileno(),),
        )
        try:
            self.assertTrue(
                wait_marker(offered, 15),
                f"sender never offered: {(work / 'offer-sender.stderr.log').read_text() if (work / 'offer-sender.stderr.log').exists() else ''}",
            )

            receiver = self._spawn(
                "receive-job",
                self.db_path, self.media_path, receiver_end.fileno(),
                receiver_ready, go_take, taken,
                pass_fds=(receiver_end.fileno(),),
            )
            self.assertTrue(wait_marker(receiver_ready, 15))

            # The test process drops its copies; the children own the ends.
            sender_end.close()
            receiver_end.close()

            # Stop the sender process abruptly after a successful delivery;
            # the receiver has not read the frame yet.
            sender.kill()
            sender.wait(timeout=10)
            self.assertEqual(sender.returncode, -9)

            # The pending delivery still owns the claim from every Arena.
            with self.assertRaises(Borrowed):
                with self.arena.borrow(self.token):
                    pass
            with self.assertRaises(Borrowed):
                with self.arena.batch() as tx:
                    tx.release(self.extent)
            reoffer_a, reoffer_b = socket.socketpair()
            try:
                with self.assertRaises(Borrowed):
                    self.arena.offer_borrow(self.token, reoffer_a)
            finally:
                safe_close(reoffer_a)
                safe_close(reoffer_b)
            self.assertIn(
                self.extent,
                tuple(e for e in self.arena.layout() if e.token == self.token),
            )
            self.assertFalse(taken.exists())

            # Another job allocates one block and verifies ordinary borrow
            # I/O at its new address within four seconds.
            started = time.monotonic()
            alloc = run_child(
                work, "alloc-check", self.db_path, self.media_path
            )
            elapsed = time.monotonic() - started
            self.assertEqual(
                alloc.returncode, 0,
                f"alloc child failed: {alloc.stderr.decode()}",
            )
            self.assertEqual(alloc.stdout.decode().strip().split()[0], "ok")
            self.assertLessEqual(
                elapsed, 4.0, f"other job allocation+IO took {elapsed:.2f}s"
            )
            self.assertFalse(taken.exists())

            # The receiver now claims the delivery at the original address.
            go_take.write_text("go")
            self.assertTrue(
                wait_marker(taken, 20),
                f"receiver never took: "
                f"{(work / 'receive-job.stderr.log').read_text() if (work / 'receive-job.stderr.log').exists() else ''}",
            )
            fields = taken.read_text().strip().split()
            self.assertEqual(fields[0], "ok")
            _tok, start_s, count_s, crc_s = fields[1:5]
            self.assertEqual(int(_tok), self.token)
            self.assertEqual((int(start_s), int(count_s)), (0, 2))
            payload = pattern_for(self.token, b"OFFER-JOB")
            self.assertEqual(int(crc_s), zlib.crc32(payload) & 0xFFFFFFFF)
            self.assertEqual(
                _read_exact(self.coord_media, 0, BLOCK_SIZE), payload
            )

            # While the receiver's take context is open, release stays refused.
            with self.assertRaises(Borrowed):
                with self.arena.borrow(self.token):
                    pass
            with self.assertRaises(Borrowed):
                with self.arena.batch() as tx:
                    tx.release(self.extent)

            # Kill the receiver but do not reap it (no wait/poll).  A zombie
            # still answers kill(pid,0), but its /proc state is Z.
            receiver.kill()
            time.sleep(0.5)
            state, _start = _process_stat(receiver.pid)
            self.assertEqual(state, "Z", f"receiver state was {state!r}")

            # The already-open coordinator Arena releases immediately and
            # re-allocates the same address with a fresh token.
            started = time.monotonic()
            with self.arena.batch() as tx:
                tx.release(self.extent)
            self.assertLess(time.monotonic() - started, 2.0)

            with self.arena.batch() as tx:
                replacement = tx.reserve("replacement-job", 2)
            self.assertEqual(replacement.start, 0)
            self.assertEqual(replacement.count, 2)
            self.assertNotEqual(replacement.token, self.token)

            with self.arena.borrow(replacement.token) as extent:
                new_payload = pattern_for(replacement.token, b"REUSE")
                _write_exact(
                    self.coord_media, extent.start * BLOCK_SIZE, new_payload
                )
                self.assertEqual(
                    _read_exact(
                        self.coord_media, extent.start * BLOCK_SIZE, BLOCK_SIZE
                    ),
                    new_payload,
                )

            # Now reap the zombie as the harness cleanup would.
            receiver.wait(timeout=10)
        finally:
            for child in (receiver, sender):
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=10)

    def test_receiver_closes_without_take_second_library_release(self) -> None:
        work = self.work
        offered = work / "offered.ready"
        sender_quit = work / "sender-quit"
        sender_end, receiver_end = socket.socketpair(
            socket.AF_UNIX, socket.SOCK_STREAM
        )
        self.addCleanup(safe_close, sender_end)
        self.addCleanup(safe_close, receiver_end)

        # The sender runs in its own process and keeps its watcher alive.
        sender = self._spawn(
            "offer-sender",
            self.db_path, self.media_path, self.token,
            sender_end.fileno(), offered, sender_quit,
            pass_fds=(sender_end.fileno(),),
        )
        self.assertTrue(wait_marker(offered, 15))

        # A third process owns the receiver end, closes it without taking.
        closer = run_child(
            work, "close-end", str(receiver_end.fileno()),
            pass_fds=(receiver_end.fileno(),),
        )
        self.assertEqual(closer.returncode, 0, closer.stderr.decode())
        # The test process's own copies are dropped last so the kernel sees
        # the receiver endpoint fully close.
        receiver_end.close()
        sender_end.close()

        # The coordinator Arena (which never touched the channel) reaps the
        # delivery through the sender's durable watcher and releases.
        deadline = time.monotonic() + 8.0
        while True:
            try:
                with self.arena.batch() as tx:
                    tx.release(self.extent)
                break
            except Borrowed:
                if time.monotonic() >= deadline:
                    self.fail("claim stayed borrowed after receiver closed")
                time.sleep(0.05)

        with self.arena.batch() as tx:
            replacement = tx.reserve("closed-then-reuse", 2)
        self.assertEqual(replacement.start, 0)
        self.assertNotEqual(replacement.token, self.token)

        sender_quit.write_text("quit")
        sender.wait(timeout=10)
        self.assertEqual(sender.returncode, 0)


# ---------------------------------------------------------------------------
# Child entry points (the same convention as test_guarded/test_managed).
# ---------------------------------------------------------------------------

def child_offer_sender(db_path: str, media_path: str, token: str,
                       fd: str, marker: str, quit_marker: str) -> None:
    channel = socket.socket(fileno=int(fd))
    media = FileMedia(media_path)
    arena = Arena(db_path, 8, media=media)
    arena.offer_borrow(int(token), channel)
    Path(marker).write_text(str(os.getpid()))
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        if Path(quit_marker).exists():
            break
        time.sleep(0.05)


def child_receive_job(db_path: str, media_path: str, fd: str,
                      ready_marker: str, go_marker: str,
                      taken_marker: str) -> None:
    channel = socket.socket(fileno=int(fd))
    media = FileMedia(media_path)
    arena = Arena(db_path, 8, media=media)
    Path(ready_marker).write_text(str(os.getpid()))
    if not wait_marker(go_marker, 25):
        raise RuntimeError("timed out waiting for go marker")
    with arena.take_borrow(channel) as extent:
        payload = pattern_for(extent.token, b"OFFER-JOB")
        _write_exact(media, extent.start * BLOCK_SIZE, payload)
        media.sync()
        actual = _read_exact(media, extent.start * BLOCK_SIZE, BLOCK_SIZE)
        assert actual == payload, "receiver write/read mismatch"
        crc = zlib.crc32(payload) & 0xFFFFFFFF
        Path(taken_marker).write_text(
            f"ok {extent.token} {extent.start} {extent.count} {crc}"
        )
        while True:
            time.sleep(0.1)


def child_alloc_check(db_path: str, media_path: str) -> None:
    media = FileMedia(media_path)
    arena = Arena(db_path, 8, media=media)
    with arena.batch() as tx:
        claim = tx.reserve("other-job", 1)
    with arena.borrow(claim.token) as extent:
        payload = pattern_for(claim.token, b"OTHER-JOB")
        _write_exact(media, extent.start * BLOCK_SIZE, payload)
        media.sync()
        actual = _read_exact(media, extent.start * BLOCK_SIZE, BLOCK_SIZE)
        assert actual == payload
    print(f"ok {claim.token} {extent.start}")


def child_close_end(fd: str) -> None:
    channel = socket.socket(fileno=int(fd))
    channel.close()
    print("closed")


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "offer-sender":
        child_offer_sender(*sys.argv[2:])
    elif mode == "receive-job":
        child_receive_job(*sys.argv[2:])
    elif mode == "alloc-check":
        child_alloc_check(*sys.argv[2:])
    elif mode == "close-end":
        child_close_end(*sys.argv[2:])
    else:
        raise SystemExit(f"unknown child mode {mode}")
