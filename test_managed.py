import os
import tempfile
import time
import unittest
from pathlib import Path

from arena import (BLOCK_SIZE, Arena, Borrowed, FileMedia, ManagedExtent,
                   NoSpace)


def block(tag: bytes, extra: bytes = b"") -> bytes:
    head = tag + b"|" + extra + b"|"
    return head + bytes(((len(tag) * 7 + k + len(extra)) & 0xFF)
                        for k in range(BLOCK_SIZE - len(head)))


class SlowMedia(FileMedia):
    """Real-file medium that can pause inside write_at."""

    def __init__(self, path, blocks=None, pause_at_write=None,
                 marker_path=None):
        super().__init__(path, blocks)
        self.pause_at_write = pause_at_write
        self.marker_path = marker_path
        self.writes = 0

    def write_at(self, offset, data):
        result = super().write_at(offset, data)
        self.writes += 1
        if self.pause_at_write is not None and self.writes == self.pause_at_write:
            if self.marker_path:
                Path(self.marker_path).write_text(str(os.getpid()))
            time.sleep(60)
        return result


def open_pair(work, blocks=8, media_cls=FileMedia, media_kw=None):
    media = media_cls(work / "medium.bin", blocks, **(media_kw or {}))
    history = FileMedia(work / "history.bin", 5)
    return media, history, Arena(work / "arena.sqlite", blocks,
                                 media=media, history=history)


class ManagedTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)
        self.media, self.history, self.arena = open_pair(self.work)
        self.addCleanup(self.media.close)
        self.addCleanup(self.history.close)
        with self.arena.batch() as tx:
            self.a = tx.reserve("a", 1, managed=True)
            self.b = tx.reserve("b", 1, managed=True)

    def publish(self, *items):
        self.arena.publish(list(items))

    def reopen(self, blocks=8, media_cls=FileMedia, media_kw=None):
        media = media_cls(self.work / "medium.bin", blocks, **(media_kw or {}))
        history = FileMedia(self.work / "history.bin", 5)
        self.addCleanup(media.close)
        self.addCleanup(history.close)
        return Arena(self.work / "arena.sqlite", blocks, media=media,
                     history=history)

    def test_reserve_contract(self):
        extents = [e for e in self.arena.layout() if e.managed]
        self.assertEqual([e.token for e in extents],
                         [self.a.token, self.b.token])
        self.assertEqual(self.arena.read_block(self.a.token, 0),
                         b"\x00" * BLOCK_SIZE)
        with self.assertRaises(ManagedExtent):
            with self.arena.borrow(self.a.token):
                pass
        with self.assertRaises(ValueError):
            with self.arena.batch() as tx:
                tx.reserve("bad", 1, managed=True, movable=True)

    def test_more_than_six_managed(self):
        with self.arena.batch() as tx:
            for index in range(4):
                tx.reserve(f"m{index}", 1, managed=True)
        with self.assertRaises(NoSpace), self.arena.batch() as tx:
            tx.reserve("seventh", 1, managed=True)

    def test_publish_validation(self):
        with self.assertRaises(KeyError):
            self.publish((9999, 0, block(b"x")))
        with self.assertRaises(ValueError):
            self.publish((self.a.token, 1, block(b"x")))
        with self.assertRaises(ValueError):
            self.publish((self.a.token, 0, b"short"))
        with self.assertRaises(ValueError):
            self.publish((self.a.token, 0, block(b"x")),
                         (self.a.token, 0, block(b"y")))
        with self.assertRaises(ValueError):
            self.arena.publish([])
        self.assertEqual(self.arena.read_block(self.a.token, 0),
                         b"\x00" * BLOCK_SIZE)

    def test_two_writes_durable(self):
        self.publish((self.a.token, 0, block(b"A0")),
                     (self.b.token, 0, block(b"B0")))
        self.assertEqual(self.arena.read_block(self.a.token, 0),
                         block(b"A0"))
        self.assertEqual(self.arena.read_block(self.b.token, 0),
                         block(b"B0"))
        reopened = self.reopen()
        self.assertEqual(reopened.read_block(self.a.token, 0),
                         block(b"A0"))
        self.assertEqual(reopened.read_block(self.b.token, 0),
                         block(b"B0"))

    def test_views_freeze(self):
        self.publish((self.a.token, 0, block(b"A0")),
                     (self.b.token, 0, block(b"B0")))
        v1 = self.arena.snapshot([self.a.token])
        self.publish((self.a.token, 0, block(b"A1")),
                     (self.b.token, 0, block(b"B1")))
        v2 = self.arena.snapshot([self.a.token])
        self.assertEqual(self.arena.read_block(self.a.token, 0, view=v1),
                         block(b"A0"))
        self.assertEqual(self.arena.read_block(self.a.token, 0, view=v2),
                         block(b"A1"))
        self.publish((self.a.token, 0, block(b"A2")))
        self.assertEqual(self.arena.read_block(self.a.token, 0, view=v1),
                         block(b"A0"))
        self.assertEqual(self.arena.read_block(self.a.token, 0),
                         block(b"A2"))

    def test_drop_releases_budget(self):
        self.publish((self.a.token, 0, block(b"A0")),
                     (self.b.token, 0, block(b"B0")))
        v1 = self.arena.snapshot([self.a.token, self.b.token])
        self.publish((self.a.token, 0, block(b"A1")),
                     (self.b.token, 0, block(b"B1")))
        v2 = self.arena.snapshot([self.a.token, self.b.token])
        self.publish((self.a.token, 0, block(b"A2")))
        self.arena.drop_snapshot(v1)
        self.assertEqual(self.arena.read_block(self.a.token, 0, view=v2),
                         block(b"A1"))
        self.assertEqual(self.arena.read_block(self.b.token, 0, view=v2),
                         block(b"B1"))
        with self.assertRaises(KeyError):
            self.arena.read_block(self.a.token, 0, view=v1)
        with self.assertRaises(KeyError):
            self.arena.drop_snapshot(v1)
        self.publish((self.a.token, 0, block(b"A3")),
                     (self.b.token, 0, block(b"B2")))
        self.assertEqual(self.arena.read_block(self.b.token, 0),
                         block(b"B2"))
        self.assertEqual(self.arena.read_block(self.a.token, 0),
                         block(b"A3"))

    def test_release_and_shrink_rules(self):
        self.publish((self.a.token, 0, block(b"A0")))
        v = self.arena.snapshot([self.a.token])
        with self.assertRaises(Borrowed):
            with self.arena.batch() as tx:
                tx.release(self.a)
        self.arena.drop_snapshot(v)
        with self.arena.batch() as tx:
            tx.release(self.a)
        with self.assertRaises(Borrowed):
            self.arena.shrink(4)

    def test_old_block_budget(self):
        self.publish((self.a.token, 0, block(b"A0")),
                     (self.b.token, 0, block(b"B0")))
        va = self.arena.snapshot([self.a.token, self.b.token])
        self.publish((self.a.token, 0, block(b"A1")),
                     (self.b.token, 0, block(b"B1")))
        vb = self.arena.snapshot([self.a.token, self.b.token])
        self.publish((self.a.token, 0, block(b"A2")))
        # Three old blocks are now retained: A0, B0 (by va) and A1 (by vb).
        # The next batch would pin B1 too, wanting a fourth old block.
        self.assertEqual(self.arena.read_block(self.a.token, 0, view=va),
                         block(b"A0"))
        with self.assertRaises(NoSpace):
            self.publish((self.a.token, 0, block(b"A3")),
                         (self.b.token, 0, block(b"B2")))
        self.assertEqual(self.arena.read_block(self.a.token, 0),
                         block(b"A2"))
        self.assertEqual(self.arena.read_block(self.b.token, 0),
                         block(b"B1"))
        self.arena.drop_snapshot(va)
        self.publish((self.a.token, 0, block(b"A3")),
                     (self.b.token, 0, block(b"B2")))
        self.assertEqual(self.arena.read_block(self.a.token, 0),
                         block(b"A3"))
        self.assertEqual(self.arena.read_block(self.b.token, 0),
                         block(b"B2"))
        self.assertEqual(self.arena.read_block(self.a.token, 0, view=vb),
                         block(b"A1"))
        self.assertEqual(self.arena.read_block(self.b.token, 0, view=vb),
                         block(b"B1"))

    def test_read_validation(self):
        v = self.arena.snapshot([self.a.token])
        with self.assertRaises(KeyError):
            self.arena.read_block(9999, 0)
        with self.assertRaises(KeyError):
            self.arena.read_block(self.b.token, 0, view=v)
        with self.assertRaises(KeyError):
            self.arena.read_block(self.a.token, 0, view="nope")
        with self.assertRaises(ValueError):
            self.arena.read_block(self.a.token, -1, view=v)
        with self.assertRaises(ValueError):
            self.arena.read_block(self.a.token, 1)

    def test_view_limit(self):
        v1 = self.arena.snapshot([self.a.token])
        v2 = self.arena.snapshot([self.a.token])
        with self.assertRaises(NoSpace):
            self.arena.snapshot([self.a.token])
        self.arena.drop_snapshot(v2)
        self.assertIsInstance(self.arena.snapshot([self.a.token]), str)


if __name__ == "__main__":
    unittest.main()
