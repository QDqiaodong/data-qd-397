"""Crash-safe aligned extent ownership for shared scratch storage."""

import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


class NoSpace(ValueError):
    pass


@dataclass(frozen=True)
class Extent:
    token: int
    owner: str
    start: int
    count: int


class Arena:
    def __init__(self, path, blocks=None):
        self.path = path
        with closing(self.connect()) as db, db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('arena requires WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS arena(
                    id INTEGER PRIMARY KEY CHECK (id=1), blocks INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS claims(
                    token INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT NOT NULL,
                    start INTEGER NOT NULL UNIQUE, count INTEGER NOT NULL
                );
            ''')
            if blocks is not None:
                if type(blocks) is not int or not 1 <= blocks <= 1000000:
                    raise ValueError('invalid arena size')
                db.execute('INSERT OR IGNORE INTO arena VALUES (1, ?)', (blocks,))
            size = db.execute('SELECT blocks FROM arena').fetchone()
            if size is None or (blocks is not None and size[0] != blocks):
                raise ValueError('missing arena or immutable size mismatch')
            self.blocks = size[0]

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA synchronous=FULL')
        return db

    @contextmanager
    def batch(self):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield Mutation(db, self.blocks)

    def layout(self):
        with closing(self.connect()) as db:
            return tuple(Extent(*row) for row in db.execute('SELECT token, owner, start, count FROM claims ORDER BY start'))


class Mutation:
    def __init__(self, db, blocks):
        self.db = db
        self.blocks = blocks

    def reserve(self, owner, count, alignment=1):
        if not isinstance(owner, str) or not 1 <= len(owner) <= 64:
            raise ValueError('invalid owner')
        if type(count) is not int or not 1 <= count <= self.blocks:
            raise ValueError('invalid extent size')
        if type(alignment) is not int or not 1 <= alignment <= (1 << 20) or alignment & (alignment - 1):
            raise ValueError('alignment must be a supported power of two')
        candidate = 0
        for start, used in self.db.execute('SELECT start, count FROM claims ORDER BY start'):
            if candidate + count <= start:
                break
            candidate = (start + used + alignment - 1) & -alignment
        if candidate + count > self.blocks:
            raise NoSpace('no aligned contiguous extent available')
        cursor = self.db.execute('INSERT INTO claims(owner,start,count) VALUES (?,?,?)', (owner, candidate, count))
        return Extent(cursor.lastrowid, owner, candidate, count)

    def release(self, extent):
        cursor = self.db.execute('DELETE FROM claims WHERE token=? AND owner=? AND start=? AND count=?',
                                 (extent.token, extent.owner, extent.start, extent.count))
        if cursor.rowcount != 1:
            raise KeyError('extent is no longer owned by this claim')
