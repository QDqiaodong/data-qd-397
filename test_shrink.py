import hashlib
import tempfile
import unittest
from pathlib import Path

from arena import BLOCK_SIZE, Arena, Borrowed, Extent, FileMedia, NoSpace
from arena import _read_exact, _write_exact


def pattern(token: int, index: int, tag: bytes = b"test") -> bytes:
    header = tag + f"|{token}|{index}|".encode()
    tail = bytes(((token * 31 + index * 17 + k) & 0xFF)
                 for k in range(BLOCK_SIZE - len(header)))
    return header + tail


class ShrinkAcceptanceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.db_path = self.work / "arena.sqlite"
        self.media_path = self.work / "medium.bin"
        self.media = FileMedia(self.media_path, 18)
        self.addCleanup(self.media.close)
        self.arena = Arena(self.db_path, 18, media=self.media)
        self.tokens = self._seed_prescribed_layout()
        self.by_owner = {e.owner: e for e in self.arena.layout()}
        self._write_all_patterns()

    def _seed_prescribed_layout(self) -> dict[str, int]:
        with self.arena.batch() as tx:
            fixed = tx.reserve("fixed", 2)
            gap1 = tx.reserve("gap-1", 2)
            a = tx.reserve("movable-a", 2, alignment=2, movable=True)
            gap2 = tx.reserve("gap-2", 2)
            b = tx.reserve("movable-b", 1, alignment=1, movable=True)
            gap3 = tx.reserve("gap-3", 3)
            c = tx.reserve("movable-c", 4, alignment=4, movable=True)
            d = tx.reserve("movable-d", 2, alignment=2, movable=True)

        with self.arena.batch() as tx:
            tx.release(gap1)
            tx.release(gap2)
            tx.release(gap3)

        layout = {e.owner: e for e in self.arena.layout()}
        expected = {
            "fixed": (0, 2, 1, False),
            "movable-a": (4, 2, 2, True),
            "movable-b": (8, 1, 1, True),
            "movable-c": (12, 4, 4, True),
            "movable-d": (16, 2, 2, True),
        }
        for owner, values in expected.items():
            self.assertEqual(
                (layout[owner].start, layout[owner].count,
                 layout[owner].alignment, layout[owner].movable),
                values,
            )
        return {owner: layout[owner].token for owner in expected}

    def _write_all_patterns(self) -> None:
        for extent in self.arena.layout():
            for index in range(extent.count):
                _write_exact(
                    self.media,
                    (extent.start + index) * BLOCK_SIZE,
                    pattern(extent.token, index),
                )
        self.media.sync()

    def _assert_data(self, b_expected: bytes | None = None) -> None:
        by_token = {e.token: e for e in self.arena.layout()}
        for owner in ("fixed", "movable-a", "movable-c", "movable-d"):
            extent = by_token[self.tokens[owner]]
            for index in range(extent.count):
                got = _read_exact(
                    self.media, (extent.start + index) * BLOCK_SIZE, BLOCK_SIZE
                )
                self.assertEqual(got, pattern(extent.token, index), owner)
        b_extent = by_token[self.tokens["movable-b"]]
        got_b = _read_exact(
            self.media, b_extent.start * BLOCK_SIZE, BLOCK_SIZE
        )
        self.assertEqual(got_b, b_expected or pattern(self.tokens["movable-b"], 0))

    def test_reject_then_relocate_while_retaining_borrow(self) -> None:
        a = self.by_owner["movable-a"]
        b = self.by_owner["movable-b"]
        before = hashlib.sha256(
            _read_exact(self.media, 0, 18 * BLOCK_SIZE)
        ).digest()

        borrow_a = self.arena.borrow(a.token)
        ext_a = borrow_a.__enter__()
        borrow_b = self.arena.borrow(b.token)
        ext_b = borrow_b.__enter__()
        self.addCleanup(borrow_b.__exit__, None, None, None)
        self.addCleanup(borrow_a.__exit__, None, None, None)

        self.assertEqual((ext_a.start, ext_b.start), (4, 8))
        with self.assertRaises(NoSpace):
            self.arena.shrink(12)

        after = hashlib.sha256(
            _read_exact(self.media, 0, 18 * BLOCK_SIZE)
        ).digest()
        self.assertEqual(before, after)
        self.assertEqual(
            {e.owner: e.start for e in self.arena.layout()},
            {
                "fixed": 0,
                "movable-a": 4,
                "movable-b": 8,
                "movable-c": 12,
                "movable-d": 16,
            },
        )

        with self.arena.batch() as tx:
            with self.assertRaises(Borrowed):
                tx.release(ext_b)

        # Return only A's borrow; B remains open and pinned at block 8.
        borrow_a.__exit__(None, None, None)

        layout = self.arena.shrink(12)
        starts = {e.owner: e.start for e in layout}
        self.assertEqual(starts, {
            "fixed": 0,
            "movable-a": 2,
            "movable-b": 8,
            "movable-c": 4,
            "movable-d": 10,
        })
        c = next(e for e in layout if e.owner == "movable-c")
        self.assertEqual((c.start, c.count, c.alignment), (4, 4, 4))
        self.assertEqual(self.arena.blocks, 12)
        self.assertEqual(self.media.size(), 12 * BLOCK_SIZE)

        marker = pattern(self.tokens["movable-b"], 0, b"live-borrow-write")
        _write_exact(self.media, 8 * BLOCK_SIZE, marker)
        self.media.sync()
        self.assertEqual(
            _read_exact(self.media, 8 * BLOCK_SIZE, BLOCK_SIZE), marker
        )

        # The old Extent for A still names block 4 and must not delete the
        # current claim now at block 2.
        stale_a = Extent(a.token, a.owner, a.start, a.count,
                         a.alignment, a.movable)
        with self.arena.batch() as tx:
            with self.assertRaises(KeyError):
                tx.release(stale_a)

        self._assert_data(marker)
        self.assertEqual(self.arena.shrink(12), layout)

        reopened_media = FileMedia(self.media_path)
        self.addCleanup(reopened_media.close)
        reopened = Arena(self.db_path, 12, media=reopened_media)
        self.assertEqual(reopened.blocks, 12)
        self.assertEqual(reopened_media.size(), 12 * BLOCK_SIZE)
        self.assertEqual(
            {e.owner: e.start for e in reopened.layout()}, starts
        )
        by_token = {e.token: e for e in reopened.layout()}
        for owner in ("fixed", "movable-a", "movable-c", "movable-d"):
            extent = by_token[self.tokens[owner]]
            for index in range(extent.count):
                self.assertEqual(
                    _read_exact(
                        reopened_media,
                        (extent.start + index) * BLOCK_SIZE,
                        BLOCK_SIZE,
                    ),
                    pattern(extent.token, index),
                )

    def test_six_movable_limit(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            arena = Arena(Path(temp) / "limits.sqlite", 64)
            with arena.batch() as tx:
                for index in range(6):
                    tx.reserve(f"movable-{index}", 1, movable=True)
            self.assertEqual(
                sum(extent.movable for extent in arena.layout()), 6
            )
            with self.assertRaises(NoSpace), arena.batch() as tx:
                tx.reserve("too-many", 1, movable=True)

    def test_shrink_input_validation(self) -> None:
        with self.assertRaises(ValueError):
            self.arena.shrink(19)
        with self.assertRaises(ValueError):
            self.arena.shrink(0)
        with self.assertRaises(ValueError):
            self.arena.shrink(-1)


if __name__ == "__main__":
    unittest.main()
