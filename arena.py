"""Crash-safe aligned extent ownership and online media shrink.

The catalog is SQLite.  Media bytes are owned by the caller and addressed in
fixed 256 KiB blocks.  Shrink uses only free slots already present in the
medium plus a small durable operation journal in the catalog, so it does not
require a full-copy staging file.
"""

from __future__ import annotations

import heapq
import json
import os
import sqlite3
import threading
import time
import uuid
import zlib
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

BLOCK_SIZE = 256 * 1024
MAX_MEDIA_BLOCKS = 64
MAX_MOVABLE_EXTENTS = 6
HISTORY_BLOCKS = 5
MAX_MANAGED_EXTENTS = 6
MAX_SNAPSHOTS = 2
MAX_OLD_BLOCKS = 3
_JOB_ID = 1


class NoSpace(ValueError):
    """No valid placement exists for the requested reservation/shrink."""


class Borrowed(RuntimeError):
    """A claim is currently open through ``Arena.borrow``."""


class ManagedExtent(RuntimeError):
    """Managed extent bytes are only reachable through managed APIs."""


@dataclass(frozen=True)
class Extent:
    token: int
    owner: str
    start: int
    count: int
    alignment: int = 1
    movable: bool = False
    managed: bool = False


@dataclass(frozen=True)
class _Edit:
    token: int
    block_index: int
    data: bytes
    old_revision: int
    new_revision: int
    target: int
    stage_slot: int
    retained_slot: int


@dataclass(frozen=True)
class _Edge:
    eid: int
    token: int
    block_index: int
    src: int
    dst: int
    crc: int


@dataclass(frozen=True)
class _Op:
    seq: int
    token: int
    block_index: int
    src: int
    dst: int
    crc: int
    kind: str
    new_start: int


class FileMedia:
    """Small real-file implementation of the media protocol."""

    def __init__(self, path: str | os.PathLike[str], blocks: int | None = None):
        self.path = os.fspath(path)
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        if blocks is not None:
            wanted = int(blocks) * BLOCK_SIZE
            if os.fstat(self.fd).st_size < wanted:
                os.ftruncate(self.fd, wanted)

    def size(self) -> int:
        return os.fstat(self.fd).st_size

    def read_at(self, offset: int, size: int) -> bytes:
        return os.pread(self.fd, size, offset)

    def write_at(self, offset: int, data: bytes) -> int:
        return os.pwrite(self.fd, bytes(data), offset)

    def sync(self) -> None:
        os.fsync(self.fd)

    def resize(self, size: int) -> None:
        os.ftruncate(self.fd, size)

    def close(self) -> None:
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None

    def __enter__(self) -> "FileMedia":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


# Convenience alias for callers that want the built-in real-file medium.
Media = FileMedia


def _read_exact(media: Any, offset: int, length: int) -> bytes:
    parts: list[bytes] = []
    pos = offset
    remaining = length
    while remaining > 0:
        chunk = bytes(media.read_at(pos, remaining))
        if not chunk:
            raise OSError("short media read")
        if len(chunk) > remaining:
            chunk = chunk[:remaining]
        parts.append(chunk)
        done = len(chunk)
        pos += done
        remaining -= done
    return b"".join(parts)


def _write_exact(media: Any, offset: int, data: bytes) -> None:
    data = bytes(data)
    pos = 0
    while pos < len(data):
        written = int(media.write_at(offset + pos, data[pos:]))
        if written <= 0:
            raise OSError("short media write")
        pos += min(written, len(data) - pos)


def _block_mask(start: int, count: int) -> int:
    return ((1 << count) - 1) << start


class Mutation:
    def __init__(self, db: sqlite3.Connection, blocks: int, *,
                 history: Any = None) -> None:
        self.db = db
        self.blocks = blocks
        self.history = history

    @staticmethod
    def lease_is_alive(pid: int, thread_id: int, starttime: int) -> bool:
        if pid == os.getpid():
            return True
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        if starttime:
            try:
                stat = Path(f"/proc/{pid}/stat").read_text()
                after_comm = stat[stat.rindex(")") + 2:].split()
                current_starttime = int(after_comm[19])
                if current_starttime != starttime:
                    return False
            except (OSError, IndexError, ValueError):
                pass
        return True

    def active_borrow_tokens(self) -> set[int]:
        rows = self.db.execute(
            "SELECT lease_id, token, pid, thread_id, starttime "
            "FROM borrow_leases"
        ).fetchall()
        active: set[int] = set()
        stale_lease_ids: list[str] = []
        for lease_id, token, pid, thread_id, starttime in rows:
            if self.lease_is_alive(int(pid), int(thread_id), int(starttime or 0)):
                active.add(int(token))
            else:
                stale_lease_ids.append(lease_id)
        if stale_lease_ids:
            # This runs inside the batch's immediate transaction.
            self.db.executemany(
                "DELETE FROM borrow_leases WHERE lease_id=?",
                [(lease_id,) for lease_id in stale_lease_ids],
            )
        return active

    def reserve(self, owner: str, count: int, alignment: int = 1,
                movable: bool = False, managed: bool = False) -> Extent:
        if not isinstance(owner, str) or not 1 <= len(owner) <= 64:
            raise ValueError("invalid owner")
        if type(count) is not int or not 1 <= count <= self.blocks:
            raise ValueError("invalid extent size")
        if type(alignment) is not int or not 1 <= alignment <= (1 << 20):
            raise ValueError("alignment must be a supported power of two")
        if alignment & (alignment - 1):
            raise ValueError("alignment must be a power of two")
        movable = bool(movable)
        managed = bool(managed)

        if movable and managed:
            raise ValueError("a managed extent cannot be movable")

        if managed:
            if self.history is None:
                raise ValueError(
                    "managed extents require a history medium"
                )
            managed_count = self.db.execute(
                "SELECT COUNT(*) FROM claims WHERE managed=1"
            ).fetchone()[0]
            if managed_count >= MAX_MANAGED_EXTENTS:
                raise NoSpace("at most six managed extents may be registered")

        if movable:
            movable_count = self.db.execute(
                "SELECT COUNT(*) FROM claims WHERE movable=1"
            ).fetchone()[0]
            if movable_count >= MAX_MOVABLE_EXTENTS:
                raise NoSpace("at most six movable extents may be registered")

        candidate = 0
        for start, used in self.db.execute(
            "SELECT start, count FROM claims ORDER BY start"
        ):
            if candidate + count <= start:
                break
            candidate = (start + used + alignment - 1) & -alignment
        if candidate + count > self.blocks:
            raise NoSpace("no aligned contiguous extent available")

        cursor = self.db.execute(
            "INSERT INTO claims(owner, start, count, alignment, movable, managed) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (owner, candidate, count, alignment, 1 if movable else 0,
             1 if managed else 0),
        )
        return Extent(cursor.lastrowid, owner, candidate, count,
                      alignment, movable, managed)

    def release(self, extent: Extent) -> None:
        # Match the complete claimed identity first.  A moved Extent keeps the
        # same token but its old start therefore cannot delete the current row.
        current = self.db.execute(
            "SELECT token FROM claims WHERE token=? AND owner=? "
            "AND start=? AND count=?",
            (extent.token, extent.owner, extent.start, extent.count),
        ).fetchone()
        if current is None:
            raise KeyError("extent is no longer owned by this claim")

        if extent.token in self.active_borrow_tokens():
            raise Borrowed(f"extent token {extent.token} is borrowed")

        if self.db.execute(
            "SELECT 1 FROM snap_claims WHERE token=? LIMIT 1",
            (extent.token,),
        ).fetchone() is not None:
            raise Borrowed(
                f"extent token {extent.token} is claimed by a snapshot"
            )

        cursor = self.db.execute(
            "DELETE FROM claims WHERE token=? AND owner=? AND start=? AND count=?",
            (extent.token, extent.owner, extent.start, extent.count),
        )
        if cursor.rowcount != 1:
            raise KeyError("extent is no longer owned by this claim")
        # Managed bytes and their revision bookkeeping are library-owned; a
        # released managed extent must not leave retained history slots or
        # heads behind.  Views covering this token already blocked release.
        self.db.execute("DELETE FROM managed_heads WHERE token=?",
                        (extent.token,))
        self.db.execute("DELETE FROM managed_versions WHERE token=?",
                        (extent.token,))
        self.db.execute("DELETE FROM managed_journal WHERE token=?",
                        (extent.token,))


class Arena:
    def __init__(self, path: str | os.PathLike[str], blocks: int | None = None,
                 *, media: Any = None, history: Any = None) -> None:
        self.path = Path(path)
        if isinstance(media, (str, os.PathLike)):
            media = FileMedia(media)
        if isinstance(history, (str, os.PathLike)):
            history = FileMedia(history)
        self.media = media
        self.history = history
        if history is not None and media is None:
            raise ValueError("a history medium requires a primary medium")
        if history is not None:
            history_size = int(history.size())
            if history_size % BLOCK_SIZE:
                raise ValueError("history media size is not block aligned")
            if history_size // BLOCK_SIZE != HISTORY_BLOCKS:
                raise ValueError(
                    f"history media must hold exactly {HISTORY_BLOCKS} blocks"
                )
        self.blocks = 0
        self._recovered_old_blocks: int | None = None

        with closing(self.connect()) as db:
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise RuntimeError("arena requires WAL")
            self._migrate_managed(db)
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS arena(
                    id INTEGER PRIMARY KEY CHECK (id=1),
                    blocks INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS claims(
                    token INTEGER PRIMARY KEY AUTOINCREMENT,
                    owner TEXT NOT NULL,
                    start INTEGER NOT NULL UNIQUE,
                    count INTEGER NOT NULL,
                    alignment INTEGER NOT NULL DEFAULT 1,
                    movable INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS shrink_jobs(
                    id INTEGER PRIMARY KEY CHECK (id=1),
                    target_blocks INTEGER NOT NULL,
                    old_blocks INTEGER NOT NULL,
                    phase TEXT NOT NULL,
                    plan_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shrink_ops(
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    token INTEGER NOT NULL,
                    block_index INTEGER NOT NULL,
                    src_slot INTEGER NOT NULL,
                    dst_slot INTEGER NOT NULL,
                    new_start INTEGER NOT NULL,
                    crc INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    status INTEGER NOT NULL DEFAULT 0,
                    UNIQUE(job_id, seq)
                );
                CREATE TABLE IF NOT EXISTS borrow_leases(
                    lease_id TEXT PRIMARY KEY,
                    token INTEGER NOT NULL,
                    pid INTEGER NOT NULL,
                    thread_id INTEGER NOT NULL,
                    starttime INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_borrow_leases_token
                    ON borrow_leases(token);
                CREATE TABLE IF NOT EXISTS managed_heads(
                    token INTEGER NOT NULL,
                    block_index INTEGER NOT NULL,
                    revision INTEGER NOT NULL,
                    loc_slot INTEGER NOT NULL DEFAULT -1,
                    PRIMARY KEY(token, block_index)
                );
                CREATE TABLE IF NOT EXISTS managed_versions(
                    token INTEGER NOT NULL,
                    block_index INTEGER NOT NULL,
                    revision INTEGER NOT NULL,
                    slot INTEGER NOT NULL,
                    refs INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(token, block_index, revision)
                );
                CREATE TABLE IF NOT EXISTS managed_journal(
                    token INTEGER NOT NULL,
                    block_index INTEGER NOT NULL,
                    batch_id TEXT NOT NULL,
                    old_revision INTEGER NOT NULL,
                    new_revision INTEGER NOT NULL,
                    target INTEGER NOT NULL,
                    stage_slot INTEGER NOT NULL,
                    retention_slot INTEGER NOT NULL,
                    crc INTEGER NOT NULL,
                    size INTEGER NOT NULL,
                    PRIMARY KEY(token, block_index)
                );
                CREATE TABLE IF NOT EXISTS snapshots(
                    view_id TEXT PRIMARY KEY,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS snap_claims(
                    view_id TEXT NOT NULL,
                    token INTEGER NOT NULL,
                    block_index INTEGER NOT NULL,
                    revision INTEGER NOT NULL,
                    PRIMARY KEY(view_id, token, block_index)
                );
                """
            )
            self._migrate_claims(db)

            requested = blocks
            if self.media is not None and requested is None:
                media_size = int(self.media.size())
                if media_size % BLOCK_SIZE:
                    raise ValueError("media size is not block aligned")
                requested = media_size // BLOCK_SIZE

            if requested is not None:
                self._validate_blocks(requested, self.media is not None)
                db.execute(
                    "INSERT OR IGNORE INTO arena VALUES (1, ?)", (requested,)
                )

            row = db.execute("SELECT blocks FROM arena WHERE id=1").fetchone()
            if row is None:
                raise ValueError("missing arena size")
            self.blocks = int(row[0])
            db.commit()

        if self.media is not None:
            # A dead maintenance process releases the SQLite lock when its
            # connection closes.  If a live shrink owns it, opening just sees
            # the last committed catalog view.
            try:
                with self._maintenance_lock(False):
                    self._recover_locked()
            except BlockingIOError:
                pass

        if (blocks is not None and type(blocks) is int and
                blocks != self.blocks and
                not (self.media is not None and
                     self._recovered_old_blocks == blocks)):
            raise ValueError("missing arena or immutable size mismatch")

    # ------------------------------------------------------------------
    # Managed extents.
    #
    # Current bytes live at the claim's own primary addresses.  The 5-block
    # history medium holds two things: staging copies for a publish batch in
    # flight, and copies of revisions that an open view still pins after they
    # stopped being current.
    #
    # Publish prepares a durable journal, copies pinned old bytes and the new
    # bytes into history staging slots, then commits a catalog switch whose
    # heads still resolve through those staging slots.  Only after the switch
    # is durable are the bytes installed at the primary addresses and the
    # heads pointed back at them.  A reader therefore never observes a
    # half-installed batch.  Recovery rolls a switched batch forward and
    # discards an unswitched one.
    # ------------------------------------------------------------------

    @staticmethod
    def _managed_claim_row(db: sqlite3.Connection, token: Any) -> tuple | None:
        if isinstance(token, Extent):
            token = token.token
        if type(token) is not int:
            return None
        row = db.execute(
            "SELECT token, start, count, managed FROM claims WHERE token=?",
            (token,),
        ).fetchone()
        if row is None or not int(row[3]):
            return None
        return row

    @staticmethod
    def _require_managed(media: Any, history: Any) -> None:
        if media is None or history is None:
            raise ValueError(
                "managed operations require both primary and history media"
            )

    # ---- history slot accounting -------------------------------------

    def _occupied_slots(self, db: sqlite3.Connection) -> set[int]:
        used = {int(row[0]) for row in db.execute(
            "SELECT slot FROM managed_versions"
        )}
        used |= {int(row[0]) for row in db.execute(
            "SELECT stage_slot FROM managed_journal"
        )}
        used |= {int(row[0]) for row in db.execute(
            "SELECT retention_slot FROM managed_journal "
            "WHERE retention_slot>=0"
        )}
        return used

    def _allocate_slots(self, db: sqlite3.Connection, count: int,
                        used: set[int]) -> list[int]:
        chosen: list[int] = []
        for slot in range(HISTORY_BLOCKS):
            if len(chosen) == count:
                break
            if slot not in used:
                chosen.append(slot)
                used.add(slot)
        if len(chosen) != count:
            raise NoSpace("history media has no free slot")
        return chosen

    def _retained_count(self, db: sqlite3.Connection) -> int:
        return int(db.execute(
            "SELECT COUNT(DISTINCT slot) FROM managed_versions"
        ).fetchone()[0])

    def _pinned_refs(self, db: sqlite3.Connection, token: int,
                     block_index: int, revision: int) -> int:
        if revision == 0:
            return 0
        return int(db.execute(
            "SELECT COUNT(*) FROM snap_claims WHERE token=? AND block_index=? "
            "AND revision=?",
            (token, block_index, revision),
        ).fetchone()[0])

    # ---- publish -----------------------------------------------------

    def publish(self, edits: Any) -> None:
        self._require_managed(self.media, self.history)
        prepared = self._normalise_edits(edits)
        with self._maintenance_lock(True):
            self._recover_managed_now()
            self._publish_locked(prepared)

    def _publish_locked(self, prepared: list[tuple[int, int, bytes]]) -> None:
        with closing(self.connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                if db.execute(
                    "SELECT 1 FROM managed_journal LIMIT 1"
                ).fetchone() is not None:
                    raise RuntimeError("a managed batch was not recovered")
                plan = self._plan_publish(db, prepared)
                batch_id = uuid.uuid4().hex
                for edit in plan:
                    db.execute(
                        "INSERT INTO managed_journal(batch_id, token, "
                        "block_index, old_revision, new_revision, target, "
                        "stage_slot, retention_slot, crc, size) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?)",
                        (batch_id, edit.token, edit.block_index,
                         edit.old_revision, edit.new_revision, edit.target,
                         edit.stage_slot, edit.retained_slot,
                         zlib.crc32(edit.data) & 0xFFFFFFFF, len(edit.data)),
                    )
                db.commit()
            except BaseException:
                db.rollback()
                raise

        try:
            self._retain_and_stage(plan)
            with closing(self.connect()) as db:
                try:
                    db.execute("BEGIN IMMEDIATE")
                    self._commit_batch(db, plan)
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
            self._install_batch(plan)
        except BaseException:
            # We still own this batch, so discard or finish it deterministically
            # instead of leaving a journal that blocks the next writer.
            try:
                with closing(self.connect()) as db:
                    self._recover_managed(db)
            except Exception:
                pass
            raise

    def _plan_publish(self, db: sqlite3.Connection,
                      prepared: list[tuple[int, int, bytes]]) -> list[_Edit]:
        used = self._occupied_slots(db)
        retained = self._retained_count(db)
        pending = []
        for token, block_index, data in prepared:
            claim = self._managed_claim_row(db, token)
            if claim is None:
                raise KeyError(token)
            token_id, start, count = int(claim[0]), int(claim[1]), int(claim[2])
            if block_index >= count:
                raise ValueError("block_index is out of range for this extent")
            head = db.execute(
                "SELECT revision FROM managed_heads WHERE token=? "
                "AND block_index=?",
                (token_id, block_index),
            ).fetchone()
            old_revision = int(head[0]) if head is not None else 0
            target = start + block_index
            # A head revision is never in managed_versions; it becomes an old
            # revision only after it stops being current.  It is retained now
            # exactly when a view pins it.
            retain = bool(old_revision) and bool(
                self._pinned_refs(db, token_id, block_index, old_revision)
            )
            if retain:
                retained += 1
                if retained > MAX_OLD_BLOCKS:
                    raise NoSpace("retained block budget exhausted")
            pending.append((token_id, block_index, data, old_revision,
                            target, retain))

        # Two staging slots (one per edit) plus one retention slot per edit
        # whose current revision is pinned by a view.
        count = len(pending) + sum(1 for item in pending if item[5])
        slots = self._allocate_slots(db, count, used)
        plan = []
        cursor = 0
        for (token_id, block_index, data, old_revision, target,
             retain) in pending:
            stage_slot = slots[cursor]
            cursor += 1
            retained_slot = -1
            if retain:
                retained_slot = slots[cursor]
                cursor += 1
            plan.append(_Edit(
                token=token_id, block_index=block_index, data=data,
                old_revision=old_revision, new_revision=old_revision + 1,
                target=target, stage_slot=stage_slot,
                retained_slot=retained_slot,
            ))
        return plan

    def _normalise_edits(self, edits: Any) -> list[tuple[int, int, bytes]]:
        if isinstance(edits, (str, bytes, bytearray, memoryview)):
            raise ValueError("edits must be a sequence of (token, index, data)")
        try:
            entries = list(edits)
        except TypeError:
            raise ValueError("edits must be a sequence of (token, index, data)")
        if not 1 <= len(entries) <= 2:
            raise ValueError("a publish batch takes one or two block writes")
        prepared: list[tuple[int, int, bytes]] = []
        seen: set[tuple[int, int]] = set()
        with closing(self.connect()) as db:
            for entry in entries:
                if not isinstance(entry, (tuple, list)) or len(entry) != 3:
                    raise ValueError("each edit is (token, block_index, data)")
                token, block_index, data = entry
                claim = self._managed_claim_row(db, token)
                if claim is None:
                    raise KeyError(token)
                token_id, start, count = (
                    int(claim[0]), int(claim[1]), int(claim[2])
                )
                if type(block_index) is not int or block_index < 0:
                    raise ValueError(
                        "block_index must be a non-negative integer"
                    )
                if block_index >= count:
                    raise ValueError(
                        "block_index is out of range for this extent"
                    )
                if not isinstance(data, (bytes, bytearray, memoryview)):
                    raise ValueError("data must be bytes")
                data = bytes(data)
                if len(data) != BLOCK_SIZE:
                    raise ValueError("data must be exactly one block")
                target = start + block_index
                if target in seen:
                    raise ValueError("duplicate target in publish batch")
                seen.add(target)
                prepared.append((token_id, block_index, data))
        return prepared

    def _retain_and_stage(self, plan: list[_Edit]) -> None:
        # Retain pinned bytes first, before any live medium is touched, then
        # stage every new block in the history medium.  No primary byte
        # changes in this phase.
        for edit in plan:
            if edit.retained_slot >= 0:
                _write_exact(
                    self.history, edit.retained_slot * BLOCK_SIZE,
                    _read_exact(self.media, edit.target * BLOCK_SIZE,
                                BLOCK_SIZE),
                )
                self.history.sync()
            _write_exact(self.history, edit.stage_slot * BLOCK_SIZE, edit.data)
            self.history.sync()

    def _commit_batch(self, db: sqlite3.Connection, plan: list[_Edit]) -> None:
        # Catalog switch: the heads name the new revisions whose bytes are
        # already durable in staging slots, so every later read sees the
        # complete new state.  Unpinned old revisions and their history
        # slots vanish from the catalog in this same transaction.
        for edit in plan:
            if edit.retained_slot >= 0:
                refs = self._pinned_refs(
                    db, edit.token, edit.block_index, edit.old_revision
                )
                db.execute(
                    "INSERT INTO managed_versions(token, block_index, "
                    "revision, slot, refs) VALUES (?,?,?,?,?)",
                    (edit.token, edit.block_index, edit.old_revision,
                     edit.retained_slot, refs),
                )
            else:
                db.execute(
                    "DELETE FROM managed_versions WHERE token=? "
                    "AND block_index=? AND revision=?",
                    (edit.token, edit.block_index, edit.old_revision),
                )
            db.execute(
                "INSERT INTO managed_heads(token, block_index, revision, "
                "loc_slot) VALUES (?,?,?,?) "
                "ON CONFLICT(token, block_index) DO UPDATE SET "
                "revision=excluded.revision, loc_slot=excluded.loc_slot",
                (edit.token, edit.block_index, edit.new_revision,
                 edit.stage_slot),
            )

    def _install_batch(self, plan: list[_Edit]) -> None:
        for edit in plan:
            _write_exact(self.media, edit.target * BLOCK_SIZE, edit.data)
        self.media.sync()
        with closing(self.connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                for edit in plan:
                    db.execute(
                        "UPDATE managed_heads SET loc_slot=-1 WHERE token=? "
                        "AND block_index=?",
                        (edit.token, edit.block_index),
                    )
                    db.execute(
                        "DELETE FROM managed_journal WHERE token=? "
                        "AND block_index=?",
                        (edit.token, edit.block_index),
                    )
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def _recover_managed_now(self) -> None:
        """Recover an orphaned batch while holding the maintenance lock."""
        with closing(self.connect()) as db:
            self._recover_managed(db)

    def _recover_managed(self, db: sqlite3.Connection) -> bool:
        # Every caller owns the maintenance mutex, so a surviving journal
        # belongs to a batch whose writer is gone.  Readers never hold it and
        # never recover; their catalog always reflects a whole batch.
        rows = db.execute(
            "SELECT token, block_index, new_revision, target, stage_slot "
            "FROM managed_journal ORDER BY token, block_index"
        ).fetchall()
        if not rows:
            return False
        forward: list[tuple[int, int, int, int]] = []
        for token, block_index, new_revision, target, stage_slot in rows:
            head = db.execute(
                "SELECT revision, loc_slot FROM managed_heads WHERE token=? "
                "AND block_index=?",
                (token, block_index),
            ).fetchone()
            if (head is not None and int(head[0]) == int(new_revision) and
                    int(head[1]) == int(stage_slot)):
                forward.append((int(token), int(block_index), int(target),
                                int(stage_slot)))
        # A batch whose journal exists but whose head still names the old
        # revision never reached the switch; its staging bytes are discarded.
        for token, block_index, target, stage_slot in forward:
            data = _read_exact(self.history, stage_slot * BLOCK_SIZE,
                               BLOCK_SIZE)
            _write_exact(self.media, target * BLOCK_SIZE, data)
        if forward:
            self.media.sync()
            for token, block_index, _target, _stage in forward:
                db.execute(
                    "UPDATE managed_heads SET loc_slot=-1 WHERE token=? "
                    "AND block_index=?",
                    (token, block_index),
                )
        db.execute("DELETE FROM managed_journal")
        db.commit()
        return True

    # ---- snapshots ---------------------------------------------------

    def snapshot(self, tokens: Any) -> str:
        self._require_managed(self.media, self.history)
        if isinstance(tokens, (str, bytes, Extent)):
            raise ValueError("snapshot takes a sequence of managed tokens")
        try:
            requested = list(tokens)
        except TypeError:
            raise ValueError("snapshot takes a sequence of managed tokens")
        if not 1 <= len(requested) <= MAX_MANAGED_EXTENTS:
            raise ValueError("snapshot needs one to six managed tokens")
        with self._maintenance_lock(True):
            self._recover_managed_now()
            return self._snapshot_locked(requested)

    def _snapshot_locked(self, requested: list[Any]) -> str:
        with closing(self.connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                if db.execute(
                    "SELECT COUNT(*) FROM snapshots"
                ).fetchone()[0] >= MAX_SNAPSHOTS:
                    raise NoSpace("at most two views may be open")
                ids = []
                for item in requested:
                    claim = self._managed_claim_row(db, item)
                    if claim is None:
                        raise KeyError(item)
                    ids.append(int(claim[0]))
                if len(set(ids)) != len(ids):
                    raise ValueError("snapshot tokens must be distinct")
                view_id = uuid.uuid4().hex
                for item in requested:
                    claim = self._managed_claim_row(db, item)
                    if claim is None:
                        raise KeyError(item)
                    token_id, _start, count = (
                        int(claim[0]), int(claim[1]), int(claim[2])
                    )
                    for block_index in range(count):
                        head = db.execute(
                            "SELECT revision FROM managed_heads WHERE "
                            "token=? AND block_index=?",
                            (token_id, block_index),
                        ).fetchone()
                        revision = int(head[0]) if head is not None else 0
                        db.execute(
                            "INSERT INTO snap_claims(view_id, token, "
                            "block_index, revision) VALUES (?,?,?,?)",
                            (view_id, token_id, block_index, revision),
                        )
                db.execute(
                    "INSERT INTO snapshots(view_id, created_at) VALUES (?,?)",
                    (view_id, time.time()),
                )
                db.commit()
                return view_id
            except BaseException:
                db.rollback()
                raise

    def drop_snapshot(self, view: str) -> None:
        self._require_managed(self.media, self.history)
        if not isinstance(view, str):
            raise KeyError(view)
        with self._maintenance_lock(True):
            self._recover_managed_now()
            self._drop_snapshot_locked(view)

    def _drop_snapshot_locked(self, view: str) -> None:
        with closing(self.connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                if db.execute(
                    "SELECT 1 FROM snapshots WHERE view_id=?", (view,)
                ).fetchone() is None:
                    raise KeyError(view)
                claimed = [
                    (int(row[0]), int(row[1]), int(row[2]))
                    for row in db.execute(
                        "SELECT token, block_index, revision FROM snap_claims "
                        "WHERE view_id=?", (view,)
                    )
                ]
                db.execute(
                    "DELETE FROM snap_claims WHERE view_id=?", (view,)
                )
                db.execute("DELETE FROM snapshots WHERE view_id=?", (view,))
                # Other views may still pin the same revision; only the last
                # reference releases its retained history slot.
                for token, block_index, revision in claimed:
                    head = db.execute(
                        "SELECT revision FROM managed_heads WHERE token=? "
                        "AND block_index=?",
                        (token, block_index),
                    ).fetchone()
                    if revision == 0 or (
                        head is not None and int(head[0]) == revision
                    ):
                        continue
                    row = db.execute(
                        "SELECT refs FROM managed_versions WHERE token=? "
                        "AND block_index=? AND revision=?",
                        (token, block_index, revision),
                    ).fetchone()
                    if row is None:
                        continue
                    if int(row[0]) <= 1:
                        db.execute(
                            "DELETE FROM managed_versions WHERE token=? "
                            "AND block_index=? AND revision=?",
                            (token, block_index, revision),
                        )
                    else:
                        db.execute(
                            "UPDATE managed_versions SET refs=refs-1 "
                            "WHERE token=? AND block_index=? AND revision=?",
                            (token, block_index, revision),
                        )
                db.commit()
            except BaseException:
                db.rollback()
                raise

    # ---- reads -------------------------------------------------------

    def read_block(self, token: Any, block_index: Any, *,
                   view: str | None = None) -> bytes:
        self._require_managed(self.media, self.history)
        if type(block_index) is not int or block_index < 0:
            raise ValueError("block_index must be a non-negative integer")
        with closing(self.connect()) as db:
            claim = self._managed_claim_row(db, token)
            if claim is None:
                raise KeyError(token)
            token_id, start, count = (
                int(claim[0]), int(claim[1]), int(claim[2])
            )
            if block_index >= count:
                raise ValueError("block_index is out of range for this extent")
            if view is None:
                head = db.execute(
                    "SELECT revision, loc_slot FROM managed_heads "
                    "WHERE token=? AND block_index=?",
                    (token_id, block_index),
                ).fetchone()
                if head is None:
                    return b"\x00" * BLOCK_SIZE
                revision, loc_slot = int(head[0]), int(head[1])
            else:
                if not isinstance(view, str) or db.execute(
                    "SELECT 1 FROM snapshots WHERE view_id=?", (view,)
                ).fetchone() is None:
                    raise KeyError(view)
                claim_row = db.execute(
                    "SELECT revision FROM snap_claims WHERE view_id=? "
                    "AND token=? AND block_index=?",
                    (view, token_id, block_index),
                ).fetchone()
                if claim_row is None:
                    raise KeyError(view)
                revision = int(claim_row[0])
                head = db.execute(
                    "SELECT revision, loc_slot FROM managed_heads "
                    "WHERE token=? AND block_index=?",
                    (token_id, block_index),
                ).fetchone()
                if head is not None and int(head[0]) == revision:
                    loc_slot = int(head[1])
                else:
                    version = db.execute(
                        "SELECT slot FROM managed_versions WHERE token=? "
                        "AND block_index=? AND revision=?",
                        (token_id, block_index, revision),
                    ).fetchone()
                    if version is None:
                        raise KeyError(view)
                    loc_slot = int(version[0])

        if revision == 0:
            return b"\x00" * BLOCK_SIZE
        if loc_slot >= 0:
            return _read_exact(self.history, loc_slot * BLOCK_SIZE, BLOCK_SIZE)
        return _read_exact(self.media, (start + block_index) * BLOCK_SIZE,
                           BLOCK_SIZE)

    @staticmethod
    def _validate_blocks(value: int, media_mode: bool) -> None:
        maximum = MAX_MEDIA_BLOCKS if media_mode else 1_000_000
        if type(value) is not int or not 1 <= value <= maximum:
            raise ValueError("invalid arena size")

    def _migrate_claims(self, db: sqlite3.Connection) -> None:
        columns = {row[1] for row in db.execute("PRAGMA table_info(claims)")}
        if "alignment" not in columns:
            db.execute(
                "ALTER TABLE claims ADD COLUMN alignment INTEGER NOT NULL DEFAULT 1"
            )
        if "movable" not in columns:
            db.execute(
                "ALTER TABLE claims ADD COLUMN movable INTEGER NOT NULL DEFAULT 0"
            )
        if "managed" not in columns:
            db.execute(
                "ALTER TABLE claims ADD COLUMN managed INTEGER NOT NULL DEFAULT 0"
            )

    def _migrate_managed(self, db: sqlite3.Connection) -> None:
        # The managed catalog is new; a database can only carry an older
        # layout if a previous build created it before a publish was ever
        # committed.  Rebuild it rather than trusting stale journal columns.
        try:
            info = {
                row[1]
                for row in db.execute("PRAGMA table_info(managed_journal)")
            }
        except sqlite3.OperationalError:
            return
        if info and ("pid" in info or "starttime" in info):
            db.execute("DROP TABLE managed_journal")

    def connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(str(self.path), timeout=5)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def _maintenance_lock_path(self) -> Path:
        # A separate tiny SQLite database gives cross-process mutex semantics
        # even on work volumes where advisory flock is not enforced.
        return self.path.with_name(self.path.name + ".maintenance.sqlite")

    @staticmethod
    def _process_starttime(pid: int) -> int:
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
            after_comm = stat[stat.rindex(")") + 2:].split()
            return int(after_comm[19])
        except (OSError, IndexError, ValueError):
            return 0

    @contextmanager
    def _maintenance_lock(self, blocking: bool = True) -> Iterator[sqlite3.Connection]:
        lock_db = sqlite3.connect(str(self._maintenance_lock_path()), timeout=30)
        try:
            lock_db.execute("PRAGMA busy_timeout=30000")
            lock_db.execute(
                "CREATE TABLE IF NOT EXISTS maintenance_lock("
                "id INTEGER PRIMARY KEY CHECK (id=1), pid INTEGER NOT NULL)"
            )
            lock_db.commit()
            if not blocking:
                lock_db.execute("PRAGMA busy_timeout=0")
            try:
                lock_db.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                raise BlockingIOError("another Arena maintenance operation is active") from exc
            yield lock_db
        finally:
            try:
                lock_db.rollback()
            finally:
                lock_db.close()

    @contextmanager
    def batch(self) -> Iterator[Mutation]:
        # Media mode uses the maintenance mutex so write batches wait while a
        # shrink/recovery owns the medium.  Metadata-only Arena keeps the
        # original direct SQLite batch behavior.
        maintenance = (
            self._maintenance_lock(True) if self.media is not None
            else nullcontext()
        )
        with maintenance:
            db = self.connect()
            mutation = Mutation(db, self.blocks, history=self.history)
            try:
                db.execute("BEGIN IMMEDIATE")
                yield mutation
                db.commit()
            except BaseException:
                db.rollback()
                raise
            finally:
                db.close()

    def layout(self) -> tuple[Extent, ...]:
        with closing(self.connect()) as db:
            rows = db.execute(
                "SELECT token, owner, start, count, alignment, movable, managed "
                "FROM claims ORDER BY start, token"
            ).fetchall()
        return tuple(Extent(*row) for row in rows)

    def _claim_row(self, db: sqlite3.Connection, token: int) -> tuple | None:
        return db.execute(
            "SELECT token, owner, start, count, alignment, movable, managed "
            "FROM claims WHERE token=?",
            (token,),
        ).fetchone()

    @contextmanager
    def borrow(self, token: int) -> Iterator[Extent]:
        if isinstance(token, Extent):
            token = token.token
        if type(token) is not int:
            raise KeyError(token)

        with closing(self.connect()) as db:
            row = self._claim_row(db, token)
        if row is None:
            raise KeyError(token)
        if len(row) > 6 and int(row[6]):
            raise ManagedExtent(
                f"managed extent token {token} is only reachable through "
                "publish and read_block"
            )

        lease_id = uuid.uuid4().hex
        pid = os.getpid()
        thread_id = threading.get_ident()
        starttime = self._process_starttime(pid)
        deadline = time.monotonic() + 60.0
        extent: Extent | None = None

        try:
            while True:
                try:
                    with closing(self.connect()) as db:
                        db.execute("BEGIN IMMEDIATE")
                        row = self._claim_row(db, token)
                        if row is None:
                            raise KeyError(token)

                        moving = db.execute(
                            "SELECT 1 FROM shrink_ops WHERE job_id=? AND token=? "
                            "LIMIT 1",
                            (_JOB_ID, token),
                        ).fetchone()
                        if moving is not None:
                            if time.monotonic() >= deadline:
                                raise TimeoutError(
                                    f"timed out waiting for shrink of token {token}"
                                )
                            time.sleep(0.02)
                            continue

                        db.execute(
                            "INSERT INTO borrow_leases(lease_id, token, pid, "
                            "thread_id, starttime, created_at) VALUES (?,?,?,?,?,?)",
                            (lease_id, token, pid, thread_id, starttime, time.time()),
                        )
                        db.commit()
                        extent = Extent(*row)
                        break
                except sqlite3.OperationalError:
                    # The shrink planning transaction can briefly hold the
                    # catalog write lock; wait and retry rather than failing.
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.02)

            assert extent is not None
            yield extent
        finally:
            try:
                with closing(self.connect()) as db:
                    db.execute(
                        "DELETE FROM borrow_leases WHERE lease_id=?",
                        (lease_id,),
                    )
                    db.commit()
            except sqlite3.Error:
                # A crashed holder leaves a stale, PID-fenced row; shrink and
                # release treat it as inactive.
                pass

    def _has_managed_claims(self) -> bool:
        with closing(self.connect()) as db:
            return db.execute(
                "SELECT 1 FROM claims WHERE managed=1 LIMIT 1"
            ).fetchone() is not None

    def recover(self) -> bool:
        if self.media is None:
            return False
        with self._maintenance_lock(True):
            return self._recover_locked()

    def shrink(self, target_blocks: int) -> tuple[Extent, ...]:
        if type(target_blocks) is not int or target_blocks <= 0:
            raise ValueError("target_blocks must be a positive integer")
        if self.media is None:
            raise ValueError("shrink requires a media object")

        with self._maintenance_lock(True):
            self._recover_locked()
            if self._has_managed_claims():
                raise Borrowed(
                    "shrink is unavailable while managed extents exist"
                )
            db = self.connect()
            try:
                # Another process may have completed a shrink while this
                # Arena object was open; the catalog is authoritative once
                # the maintenance mutex has been acquired.
                current = int(
                    db.execute("SELECT blocks FROM arena WHERE id=1").fetchone()[0]
                )
                self.blocks = current
                if target_blocks > current:
                    raise ValueError(
                        "target_blocks cannot exceed current capacity"
                    )
                if target_blocks == current:
                    return self.layout()

                # Keep the catalog write lock across the lease snapshot and
                # plan publication so a concurrent borrow cannot appear after
                # the layout has classified this token as movable.
                db.execute("BEGIN IMMEDIATE")
                claims = [Extent(*row) for row in db.execute(
                    "SELECT token, owner, start, count, alignment, movable, managed "
                    "FROM claims ORDER BY token"
                )]
                mutation = Mutation(db, self.blocks, history=self.history)
                borrowed = mutation.active_borrow_tokens()

                placement = self._solve_layout(target_blocks, claims, borrowed)
                if placement is None:
                    db.rollback()
                    raise NoSpace(
                        "no layout satisfies fixed, borrowed and alignment limits"
                    )

                plan = self._build_plan(target_blocks, claims, placement)
                self._persist_plan(db, plan)  # commits the planning transaction
                self._run_job_ops(db)
                self._commit_target_layout(db, target_blocks, placement)
                self._truncate_and_finish(db, target_blocks)
                self.blocks = target_blocks
                return self.layout()
            finally:
                db.close()

    @staticmethod
    def _solve_layout(target: int, claims: list[Extent],
                      borrowed: set[int]) -> dict[int, int] | None:
        pinned_mask = 0
        placement: dict[int, int] = {}
        variables: list[Extent] = []
        limit_mask = (1 << target) - 1

        for claim in claims:
            is_pinned = (not claim.movable) or claim.token in borrowed
            if is_pinned:
                if claim.start < 0 or claim.count <= 0:
                    return None
                mask = _block_mask(claim.start, claim.count)
                if mask & ~limit_mask:
                    return None
                pinned_mask |= mask
                placement[claim.token] = claim.start
            else:
                variables.append(claim)

        candidates: dict[int, list[tuple[int, int]]] = {}
        for claim in variables:
            options: list[tuple[int, int]] = []
            last_start = target - claim.count
            for start in range(0, last_start + 1):
                if start % claim.alignment:
                    continue
                mask = _block_mask(start, claim.count)
                if mask & pinned_mask == 0:
                    options.append((start, mask))
            if not options:
                return None
            candidates[claim.token] = options

        assignment: dict[int, int] = {}

        def search(used_mask: int) -> dict[int, int] | None:
            if len(assignment) == len(variables):
                return dict(assignment)

            best: Extent | None = None
            best_options: list[tuple[int, int]] | None = None
            for claim in variables:
                if claim.token in assignment:
                    continue
                options = [
                    (start, mask)
                    for start, mask in candidates[claim.token]
                    if mask & used_mask == 0
                ]
                if not options:
                    return None
                if (best is None or best_options is None or
                        len(options) < len(best_options) or
                        (len(options) == len(best_options) and
                         claim.token < best.token)):
                    best = claim
                    best_options = options

            assert best is not None and best_options is not None
            for start, mask in best_options:
                assignment[best.token] = start
                result = search(used_mask | mask)
                if result is not None:
                    return result
                del assignment[best.token]
            return None

        result = search(pinned_mask)
        if result is None:
            return None
        placement.update(result)
        return placement

    def _build_plan(self, target: int, claims: list[Extent],
                    placement: dict[int, int]) -> "_Plan":
        source_slots: set[int] = set()
        edges: list[_Edge] = []
        edge_id = 0

        for claim in claims:
            new_start = placement[claim.token]
            for index in range(claim.count):
                source = claim.start + index
                destination = new_start + index
                source_slots.add(source)
                if source == destination:
                    continue
                data = _read_exact(
                    self.media, source * BLOCK_SIZE, BLOCK_SIZE
                )
                crc = zlib.crc32(data) & 0xFFFFFFFF
                edges.append(_Edge(
                    edge_id, claim.token, index, source, destination, crc
                ))
                edge_id += 1

        free_slots = [block for block in range(self.blocks)
                      if block not in source_slots]
        if not free_slots:
            # A valid target packing contains every live block in [0,target),
            # and target < current capacity, so at least one old slot is free.
            raise NoSpace("no relocation workspace slot")
        temp_slot = free_slots[0]
        operations = self._sequence_operations(edges, temp_slot, placement)
        return _Plan(target, self.blocks, placement, operations)

    @staticmethod
    def _sequence_operations(edges: list[_Edge], temp_slot: int,
                             placement: dict[int, int]) -> list[_Op]:
        ordered_edges = sorted(
            edges, key=lambda e: (e.src, e.token, e.block_index)
        )
        by_source = {e.src: e for e in ordered_edges}
        follow: dict[int, int] = {}
        for e in ordered_edges:
            nxt = by_source.get(e.dst)
            if nxt is not None:
                follow[e.eid] = nxt.eid

        # Edge IDs were assigned before sorting.  Rebuild a local index keyed
        # by the sorted object's identity through its (token,index,src).
        edge_by_id = {e.eid: e for e in ordered_edges}
        # Reassign compact IDs in sorted order for graph traversal.
        compact: dict[int, int] = {e.eid: i for i, e in enumerate(ordered_edges)}
        follow_compact = {compact[old]: compact[new]
                          for old, new in follow.items()}

        cycles: list[list[int]] = []
        state: dict[int, int] = {}
        for start in range(len(ordered_edges)):
            if start in state:
                continue
            path: list[int] = []
            current: int | None = start
            while current is not None and state.get(current, 0) == 0:
                state[current] = 1
                path.append(current)
                current = follow_compact.get(current)
            if current is not None and state.get(current) == 1 and current in path:
                cycles.append(path[path.index(current):])
            for node in path:
                state[node] = 2

        cycle_nodes = {node for cycle in cycles for node in cycle}
        operations: list[_Op] = []
        seq = 0

        def add_op(edge: _Edge, src: int, dst: int, kind: str) -> None:
            nonlocal seq
            operations.append(_Op(
                seq=seq, token=edge.token, block_index=edge.block_index,
                src=src, dst=dst, crc=edge.crc, kind=kind,
                new_start=placement[edge.token],
            ))
            seq += 1

        # Resolve cycles with one free medium slot.  The cycle's first block is
        # backed up there, the rotation is copied in reverse, and the backup is
        # restored to its final destination.
        for cycle in cycles:
            first = ordered_edges[cycle[0]]
            add_op(first, first.src, temp_slot, "temp")
            for node in reversed(cycle[1:]):
                edge = ordered_edges[node]
                add_op(edge, edge.src, edge.dst, "cycle")
            last_rotation = ordered_edges[cycle[-1]]
            # The reverse loop above includes cycle[-1] when len > 1; for a
            # theoretical one-edge cycle source==destination and is absent.
            add_op(first, temp_slot, first.dst, "cycle-final")

        remaining = [i for i in range(len(ordered_edges)) if i not in cycle_nodes]
        prerequisite: dict[int, int] = {}
        dependents: dict[int, list[int]] = {i: [] for i in remaining}
        indegree = {i: 0 for i in remaining}
        remaining_set = set(remaining)

        for node in remaining:
            edge = ordered_edges[node]
            nxt_edge = by_source.get(edge.dst)
            if nxt_edge is not None:
                prereq = compact[nxt_edge.eid]
                if prereq in remaining_set:
                    prerequisite[node] = prereq
                    indegree[node] += 1
                    dependents[prereq].append(node)

        ready = [i for i in remaining if indegree[i] == 0]
        heapq.heapify(ready)
        emitted: set[int] = set()
        while ready:
            node = heapq.heappop(ready)
            if node in emitted:
                continue
            emitted.add(node)
            edge = ordered_edges[node]
            add_op(edge, edge.src, edge.dst, "direct")
            for dependent in dependents[node]:
                indegree[dependent] -= 1
                if indegree[dependent] == 0:
                    heapq.heappush(ready, dependent)

        if len(emitted) != len(remaining):
            raise RuntimeError("failed to order relocation operations")
        return operations

    def _persist_plan(self, db: sqlite3.Connection, plan: "_Plan") -> None:
        db.execute("DELETE FROM shrink_ops WHERE job_id=?", (_JOB_ID,))
        db.execute("DELETE FROM shrink_jobs WHERE id=?", (_JOB_ID,))
        db.execute(
            "INSERT INTO shrink_jobs(id, target_blocks, old_blocks, phase, "
            "plan_json) VALUES (?, ?, ?, 'copy', ?)",
            (_JOB_ID, plan.target, plan.old_blocks,
             json.dumps({"placements": {str(k): v for k, v in plan.placement.items()}},
                         sort_keys=True)),
        )
        for op in plan.operations:
            db.execute(
                "INSERT INTO shrink_ops(job_id, seq, token, block_index, "
                "src_slot, dst_slot, new_start, crc, kind, status) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)",
                (_JOB_ID, op.seq, op.token, op.block_index, op.src, op.dst,
                 op.new_start, op.crc, op.kind),
            )
        db.commit()

    def _run_job_ops(self, db: sqlite3.Connection) -> None:
        rows = db.execute(
            "SELECT seq, token, block_index, src_slot, dst_slot, crc, status "
            "FROM shrink_ops WHERE job_id=? ORDER BY seq",
            (_JOB_ID,),
        ).fetchall()
        for seq, _token, _index, src, dst, expected_crc, status in rows:
            if status:
                continue
            data = _read_exact(self.media, src * BLOCK_SIZE, BLOCK_SIZE)
            actual_crc = zlib.crc32(data) & 0xFFFFFFFF
            if actual_crc != expected_crc:
                raise OSError("relocation block checksum mismatch")
            _write_exact(self.media, dst * BLOCK_SIZE, data)
            self.media.sync()
            db.execute(
                "UPDATE shrink_ops SET status=1 WHERE job_id=? AND seq=?",
                (_JOB_ID, seq),
            )
            db.commit()

    def _commit_target_layout(self, db: sqlite3.Connection, target: int,
                               placements: dict[int, int]) -> None:
        # The final starts can temporarily overlap old starts.  Move every
        # changed row to a distinct negative holding address first so the
        # UNIQUE(start) constraint cannot reject the atomic catalog switch.
        for token_text, new_start in placements.items():
            token = int(token_text)
            row = db.execute(
                "SELECT start FROM claims WHERE token=?", (token,)
            ).fetchone()
            if row is None:
                raise KeyError(token)
            if int(row[0]) != new_start:
                db.execute(
                    "UPDATE claims SET start=? WHERE token=?",
                    (-(token + 1), token),
                )
        for token_text, new_start in placements.items():
            token = int(token_text)
            db.execute(
                "UPDATE claims SET start=? WHERE token=?",
                (new_start, token),
            )
        db.execute("UPDATE arena SET blocks=? WHERE id=?", (target, _JOB_ID))
        db.execute(
            "UPDATE shrink_jobs SET phase='truncate' WHERE id=?", (_JOB_ID,)
        )
        db.commit()

    def _truncate_and_finish(self, db: sqlite3.Connection, target: int) -> None:
        self.media.resize(target * BLOCK_SIZE)
        self.media.sync()
        actual_size = int(self.media.size())
        if actual_size != target * BLOCK_SIZE:
            raise OSError("media resize did not reach target capacity")
        db.execute("UPDATE arena SET blocks=? WHERE id=?", (target, _JOB_ID))
        db.execute("DELETE FROM shrink_ops WHERE job_id=?", (_JOB_ID,))
        db.execute("DELETE FROM shrink_jobs WHERE id=?", (_JOB_ID,))
        db.commit()
        # Keep the work volume's WAL footprint small in the tight-space case.
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def _recover_locked(self) -> bool:
        if self.media is None:
            return False

        db = self.connect()
        try:
            recovered_managed = False
            if self.history is not None:
                recovered_managed = self._recover_managed(db)
            job = db.execute(
                "SELECT target_blocks, phase, plan_json, old_blocks FROM shrink_jobs "
                "WHERE id=?", (_JOB_ID,)
            ).fetchone()
            if job is None:
                return recovered_managed

            target, phase, plan_json, old_blocks = job
            self._recovered_old_blocks = int(old_blocks)
            plan_data = json.loads(plan_json)
            placements = {
                int(token): int(start)
                for token, start in plan_data["placements"].items()
            }

            self._run_job_ops(db)
            self._commit_target_layout(db, int(target), placements)
            self._truncate_and_finish(db, int(target))
            self.blocks = int(target)
            return True
        finally:
            db.close()


@dataclass(frozen=True)
class _Plan:
    target: int
    old_blocks: int
    placement: dict[int, int]
    operations: list[_Op]
