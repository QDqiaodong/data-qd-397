import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from arena import Arena, NoSpace
from demo import interrupted, main


class ArenaTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'arena.sqlite'
        self.arena = Arena(self.path, 32)

    def test_concurrent_aligned_claims(self):
        def reserve(index):
            with self.arena.batch() as tx:
                return tx.reserve(str(index), 2, alignment=4)
        with ThreadPoolExecutor(max_workers=4) as pool:
            claims = list(pool.map(reserve, range(8)))
        self.assertEqual(sorted(item.start for item in claims), list(range(0, 32, 4)))
        with self.assertRaises(NoSpace), self.arena.batch() as tx:
            tx.reserve('extra', 2, alignment=4)

    def test_demo_exercises_fragmentation_and_exit(self):
        main()

    def test_reused_address_rejects_stale_release(self):
        with self.arena.batch() as tx:
            old = tx.reserve('same', 2)
        with self.arena.batch() as tx:
            tx.release(old)
            new = tx.reserve('same', 2)
        self.assertNotEqual(old.token, new.token)
        self.assertEqual(old.start, new.start)
        with self.assertRaises(KeyError), self.arena.batch() as tx:
            tx.release(old)
        interrupted(self.path)
        self.assertEqual(Arena(self.path).layout(), (new,))
