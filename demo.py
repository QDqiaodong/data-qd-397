import os
import subprocess
import sys
import tempfile
from pathlib import Path

from arena import Arena, NoSpace


def interrupted(path):
    child = subprocess.run([sys.executable, '-B', __file__, 'child', str(path)], timeout=6)
    assert child.returncode == 72


def main():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / 'scratch.sqlite'
        arena = Arena(path, 16)
        with arena.batch() as tx:
            first = tx.reserve('ingest', 3)
            second = tx.reserve('analysis', 4, alignment=8)
        assert (first.start, second.start) == (0, 8)
        try:
            with arena.batch() as tx:
                tx.reserve('large', 6)
        except NoSpace:
            print('Nine blocks free, but six contiguous blocks cannot be reserved')
        else:
            raise AssertionError('fragmented request accepted')
        interrupted(path)
        arena = Arena(path)
        assert arena.layout() == (first, second)
        with arena.batch() as tx:
            tx.release(second)
            replacement = tx.reserve('large', 6, alignment=4)
        assert replacement.start == 4
        print('Exit 72 rolled back release and allocation; committed replacement starts at aligned block 4')


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == 'child':
        arena = Arena(sys.argv[2])
        old = arena.layout()[-1]
        with arena.batch() as change:
            change.release(old)
            change.reserve('interrupted', 5)
            os._exit(72)
    else:
        main()
