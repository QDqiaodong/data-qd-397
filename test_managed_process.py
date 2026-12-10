import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from arena import Arena, FileMedia, NoSpace

from test_managed import block


def spawn(work: Path, *args, env=None):
    return subprocess.Popen(
        [sys.executable, "-B", __file__, *args], cwd=str(work),
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


class PausingHistory(FileMedia):
    """History medium that pauses after its first staging write synced."""

    def __init__(self, path, blocks=None, marker_path=None):
        super().__init__(path, blocks)
        self.marker_path = marker_path
        self.syncs = 0

    def sync(self):
        super().sync()
        self.syncs += 1
        if self.marker_path and self.syncs >= 2:
            Path(self.marker_path).write_text(str(os.getpid()))
            time.sleep(60)


class CrossProcessAcceptance(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)

    def _seed(self, work):
        media = FileMedia(work / "medium.bin", 8)
        history = FileMedia(work / "history.bin", 5)
        arena = Arena(work / "arena.sqlite", 8, media=media, history=history)
        with arena.batch() as tx:
            a = tx.reserve("a", 1, managed=True)
            b = tx.reserve("b", 1, managed=True)
        media.close()
        history.close()
        return a.token, b.token

    def test_full_acceptance(self):
        a_token, b_token = self._seed(self.work)
        media = FileMedia(self.work / "medium.bin", 8)
        history = FileMedia(self.work / "history.bin", 5)
        self.addCleanup(media.close)
        self.addCleanup(history.close)
        arena = Arena(self.work / "arena.sqlite", 8, media=media,
                      history=history)

        arena.publish([(a_token, 0, block(b"A0")),
                       (b_token, 0, block(b"B0"))])
        v_old = arena.snapshot([a_token, b_token])
        arena.publish([(a_token, 0, block(b"A1")),
                       (b_token, 0, block(b"B1"))])
        v_new = arena.snapshot([a_token, b_token])
        arena.publish([(a_token, 0, block(b"A2"))])
        # The whole A3/B2 batch must be refused while both views pin B1.
        with self.assertRaises(NoSpace):
            arena.publish([(a_token, 0, block(b"A3")),
                           (b_token, 0, block(b"B2"))])
        self.assertEqual(arena.read_block(a_token, 0), block(b"A2"))
        self.assertEqual(arena.read_block(b_token, 0), block(b"B1"))

        arena.drop_snapshot(v_old)
        # Same batch now fits; run it in a child that pauses inside a history
        # write, with a second child reading the newer view meanwhile.
        marker = self.work / "paused.txt"
        media.close()
        history.close()
        env = dict(os.environ)
        paused = spawn(self.work, "paused-publish", str(self.work / "arena.sqlite"),
                       str(self.work / "medium.bin"), str(self.work / "history.bin"),
                       str(a_token), str(b_token), str(v_new), str(marker),
                       env=env)
        try:
            deadline = time.time() + 8
            while time.time() < deadline and not marker.exists():
                time.sleep(0.02)
            self.assertTrue(marker.exists(), "child never paused in I/O")
            reader = subprocess.run(
                [sys.executable, "-B", __file__, "read-view",
                 str(Path(self.work / "arena.sqlite")),
                 str(Path(self.work / "medium.bin")),
                 str(Path(self.work / "history.bin")),
                 str(a_token), str(b_token), str(v_new)],
                cwd=str(self.work), capture_output=True, timeout=20,
            )
            self.assertEqual(reader.returncode, 0, reader.stderr.decode())
            self.assertEqual(reader.stdout.decode().strip(), "ok")
            paused.kill()
            paused.wait(timeout=10)
        finally:
            if paused.poll() is None:
                paused.kill()
                paused.wait(timeout=10)
        media = FileMedia(self.work / "medium.bin", 8)
        history = FileMedia(self.work / "history.bin", 5)
        self.addCleanup(media.close)
        self.addCleanup(history.close)
        reopened = Arena(self.work / "arena.sqlite", 8, media=media,
                         history=history)
        self.assertEqual(reopened.read_block(a_token, 0), block(b"A2"))
        self.assertEqual(reopened.read_block(b_token, 0), block(b"B1"))
        self.assertEqual(reopened.read_block(a_token, 0, view=v_new),
                         block(b"A1"))
        self.assertEqual(reopened.read_block(b_token, 0, view=v_new),
                         block(b"B1"))
        # The failed batch was never visible; the same batch can now commit.
        reopened.publish([(a_token, 0, block(b"A3")),
                          (b_token, 0, block(b"B2"))])
        self.assertEqual(reopened.read_block(a_token, 0), block(b"A3"))
        self.assertEqual(reopened.read_block(b_token, 0), block(b"B2"))
        reopened.drop_snapshot(v_new)
        reopened.publish([(a_token, 0, block(b"A4")),
                          (b_token, 0, block(b"B3"))])
        self.assertEqual(reopened.read_block(a_token, 0), block(b"A4"))
        with self.assertRaises(KeyError):
            reopened.read_block(a_token, 0, view=v_new)


def child_paused_publish(db_path, media_path, history_path, a_token, b_token,
                         view, marker):
    media = FileMedia(media_path, 8)
    history = PausingHistory(history_path, 5, marker_path=marker)
    arena = Arena(db_path, 8, media=media, history=history)
    arena.publish([(int(a_token), 0, block(b"A3")),
                   (int(b_token), 0, block(b"B2"))])


def child_read_view(db_path, media_path, history_path, a_token, b_token,
                    view):
    media = FileMedia(media_path)
    history = FileMedia(history_path)
    arena = Arena(db_path, 8, media=media, history=history)
    assert arena.read_block(int(a_token), 0, view=view) == block(b"A1")
    assert arena.read_block(int(b_token), 0, view=view) == block(b"B1")
    media.close()
    history.close()
    print("ok")


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "paused-publish":
        child_paused_publish(*sys.argv[2:])
    elif mode == "read-view":
        child_read_view(*sys.argv[2:])
