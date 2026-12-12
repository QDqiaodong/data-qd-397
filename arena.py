"""Crash-safe aligned extent ownership and online media shrink.

The catalog is SQLite.  Media bytes are owned by the caller and addressed in
fixed 256 KiB blocks.  Shrink uses only free slots already present in the
medium plus a small durable operation journal in the catalog, so it does not
require a full-copy staging file.
"""

from __future__ import annotations

import errno
import hashlib
import heapq
import json
import os
import select
import socket
import sqlite3
import struct
import threading
import time
import uuid
import zlib
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator

BLOCK_SIZE = 256 * 1024
MAX_MEDIA_BLOCKS = 64
MAX_MOVABLE_EXTENTS = 6
HISTORY_BLOCKS = 5
MAX_MANAGED_EXTENTS = 6
MAX_SNAPSHOTS = 2
MAX_OLD_BLOCKS = 3
_JOB_ID = 1

# Offline block-delta delivery.  A package carries the receiver's base
# digests, a compact target reference map and at most two complete new
# block contents.  The framing overhead is small enough that the complete
# package remains at or below 528 KiB (two 256 KiB blocks plus header).
DELTA_FORMAT = "arena-delta/1"
DELTA_MAX_TOKENS = 6
DELTA_MAX_NEW_KINDS = 2
DELTA_MAX_VANISHED_KINDS = 2
DELTA_PACKAGE_LIMIT = 528 * 1024
_DELTA_MAGIC = b"ADLT1\x00"
_DELTA_HEADER_LIMIT = 65536

# Wire format for one exclusive-borrow delivery over a dedicated Unix stream
# socket.  The frame is a big-endian uint32 length followed by one JSON object.
_OFFER_FORMAT = "arena-offer/1"
_OFFER_FRAME_MAX = 1 << 20
_OFFER_WATCH_INTERVAL = 0.2

# Sender-side channels of deliveries created inside this process, shared by
# every Arena instance on the host process.  Keyed by the globally unique
# delivery id so a release issued through a sibling Arena can still probe the
# peer endpoint.  Durable occupancy itself lives in the catalog.
_OFFER_CHANNELS: dict[str, Any] = {}
_OFFER_CHANNELS_LOCK = threading.Lock()


class NoSpace(ValueError):
    """No valid placement exists for the requested reservation/shrink."""


class Borrowed(RuntimeError):
    """A claim is currently open through ``Arena.borrow``."""


class ManagedExtent(RuntimeError):
    """Managed extent bytes are only reachable through managed APIs."""


class DeltaBaseMismatch(RuntimeError):
    """A receiver block does not match the base digests in a delta package.

    The check is performed before any medium write, so a rejected apply
    leaves the receiver medium untouched.
    """


class RebuildIncomplete(RuntimeError):
    """A replacement medium does not yet hold every confirmed block.

    Raised by ``RebuildMedia.promote()`` while one or more blocks are not
    takeover-ready, and by ``RebuildMedia(state_path, None, replacement)``
    when the rebuild has not been promoted.
    """


class CorruptStripe(RuntimeError):
    """Both primary blocks of a guarded stripe are silently corrupt.

    One corrupt block can be reconstructed from the other block and the
    parity block.  Once both primary blocks fail their committed checksums
    every read, write and scrub on that stripe raises this error without
    touching either device; other stripes keep working normally.
    """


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


@dataclass(frozen=True)
class _DeltaPackage:
    groups: tuple[int, ...]
    base: tuple[tuple[str, ...], ...]
    target: tuple[tuple[str, int], ...]
    target_hashes: tuple[str, ...]
    new_blocks: tuple[bytes, ...]


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _normalise_delta_tokens(tokens: Any) -> list[int]:
    """Validate and flatten the ordered 1..6-token delivery list."""
    if isinstance(tokens, (str, bytes, bytearray, memoryview)):
        raise ValueError("delta tokens must be an ordered sequence of tokens")
    try:
        requested = list(tokens)
    except TypeError as exc:
        raise ValueError("delta tokens must be an ordered sequence") from exc
    if not 1 <= len(requested) <= DELTA_MAX_TOKENS:
        raise ValueError("delta delivery requires one to six distinct tokens")

    result: list[int] = []
    seen: set[int] = set()
    for item in requested:
        if isinstance(item, Extent):
            token = item.token
        elif type(item) is int and not isinstance(item, bool):
            token = item
        else:
            raise ValueError("delta tokens must be integer Arena tokens")
        if token in seen:
            raise ValueError("delta tokens must be distinct")
        seen.add(token)
        result.append(token)
    return result


def _normalise_delta_base(
    base: Any, group_counts: list[int]
) -> tuple[tuple[tuple[str, ...], ...], tuple[str, ...]]:
    if isinstance(base, (str, bytes, bytearray, memoryview)):
        raise ValueError("delta base must be grouped block digests")
    try:
        groups = list(base)
    except TypeError as exc:
        raise ValueError("delta base must be grouped block digests") from exc
    if len(groups) != len(group_counts):
        raise ValueError("delta base group count does not match tokens")

    normalised: list[tuple[str, ...]] = []
    flattened: list[str] = []
    for group, expected_count in zip(groups, group_counts):
        if isinstance(group, (str, bytes, bytearray, memoryview)):
            raise ValueError("each delta base group must be a sequence of digests")
        try:
            digests = list(group)
        except TypeError as exc:
            raise ValueError("each delta base group must be a sequence") from exc
        if len(digests) != expected_count:
            raise ValueError("delta base block count does not match an extent")
        normalised_group: list[str] = []
        for digest in digests:
            if not isinstance(digest, str):
                raise ValueError("delta base digests must be SHA-256 hex strings")
            value = digest.lower()
            if len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
                raise ValueError("delta base digests must be SHA-256 hex strings")
            normalised_group.append(value)
            flattened.append(value)
        normalised.append(tuple(normalised_group))
    return tuple(normalised), tuple(flattened)


def _build_delta_package(
    group_counts: list[int],
    base_groups: tuple[tuple[str, ...], ...],
    references: list[tuple[str, int]],
    target_hashes: list[str],
    new_digests: list[str],
    new_blocks: list[bytes],
) -> bytes:
    header = {
        "fmt": DELTA_FORMAT,
        "groups": list(group_counts),
        "base": [list(group) for group in base_groups],
        "target": [{"r": kind, "i": index} for kind, index in references],
        "hashes": list(target_hashes),
        "new": list(new_digests),
    }
    header_bytes = json.dumps(
        header, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")
    if len(header_bytes) > _DELTA_HEADER_LIMIT:
        raise ValueError("delta package header is too large")
    payload = b"".join(new_blocks)
    package = (
        _DELTA_MAGIC
        + struct.pack(">I", len(header_bytes))
        + header_bytes
        + payload
    )
    if len(package) > DELTA_PACKAGE_LIMIT:
        raise NoSpace("delta package exceeds the 528 KiB delivery limit")
    return package


def _read_delta_package(path: str | os.PathLike[str]) -> _DeltaPackage:
    package_path = Path(os.fspath(path))
    try:
        raw = package_path.read_bytes()
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise ValueError(f"cannot read delta package: {exc}") from exc

    if len(raw) > DELTA_PACKAGE_LIMIT:
        raise ValueError("delta package exceeds the 528 KiB limit")

    if len(raw) < len(_DELTA_MAGIC) + 4 or raw[: len(_DELTA_MAGIC)] != _DELTA_MAGIC:
        raise ValueError("truncated or invalid delta package magic")
    header_length = struct.unpack(
        ">I", raw[len(_DELTA_MAGIC):len(_DELTA_MAGIC) + 4]
    )[0]
    header_start = len(_DELTA_MAGIC) + 4
    if header_length > _DELTA_HEADER_LIMIT or len(raw) < header_start + header_length:
        raise ValueError("truncated or invalid delta package header")
    try:
        header = json.loads(
            raw[header_start:header_start + header_length].decode("utf-8")
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid delta package header") from exc
    if not isinstance(header, dict) or header.get("fmt") != DELTA_FORMAT:
        raise ValueError("not an Arena delta package")

    groups = header.get("groups")
    base = header.get("base")
    target = header.get("target")
    new_digests = header.get("new")
    if (
        not isinstance(groups, list)
        or not 1 <= len(groups) <= DELTA_MAX_TOKENS
        or any(type(count) is not int or not 1 <= count <= MAX_MEDIA_BLOCKS
               for count in groups)
        or sum(groups) > MAX_MEDIA_BLOCKS
    ):
        raise ValueError("delta package interval counts are invalid")
    total_blocks = sum(groups)

    if not isinstance(base, list) or len(base) != len(groups):
        raise ValueError("delta package base groups are invalid")
    base_groups: list[tuple[str, ...]] = []
    base_flat: list[str] = []
    for group, count in zip(base, groups):
        if not isinstance(group, list) or len(group) != count:
            raise ValueError("delta package base block counts do not match")
        normalized: list[str] = []
        for digest in group:
            if not isinstance(digest, str) or len(digest) != 64:
                raise ValueError("delta package base digest is invalid")
            value = digest.lower()
            if any(c not in "0123456789abcdef" for c in value):
                raise ValueError("delta package base digest is invalid")
            normalized.append(value)
            base_flat.append(value)
        base_groups.append(tuple(normalized))

    if not isinstance(target, list) or len(target) != total_blocks:
        raise ValueError("delta package target block count does not match")
    references: list[tuple[str, int]] = []
    for entry in target:
        if not isinstance(entry, dict):
            raise ValueError("delta package target reference is invalid")
        kind = entry.get("r")
        index = entry.get("i")
        if type(index) is not int or isinstance(index, bool):
            raise ValueError("delta package target reference is invalid")
        if kind == "b":
            if not 0 <= index < total_blocks:
                raise ValueError("delta package base reference is out of range")
        elif kind == "n":
            # The range is checked after the new-block table is validated.
            pass
        else:
            raise ValueError("delta package target reference kind is invalid")
        references.append((str(kind), index))

    target_hashes_raw = header.get("hashes")
    if not isinstance(target_hashes_raw, list) or len(target_hashes_raw) != total_blocks:
        raise ValueError("delta package target digest list is invalid")
    target_hashes: list[str] = []
    for digest in target_hashes_raw:
        if not isinstance(digest, str) or len(digest) != 64:
            raise ValueError("delta package target digest is invalid")
        value = digest.lower()
        if any(c not in "0123456789abcdef" for c in value):
            raise ValueError("delta package target digest is invalid")
        target_hashes.append(value)

    if not isinstance(new_digests, list) or not 0 <= len(new_digests) <= DELTA_MAX_NEW_KINDS:
        raise ValueError("delta package new-block table is invalid")
    for digest in new_digests:
        if not isinstance(digest, str) or len(digest) != 64:
            raise ValueError("delta package new-block digest is invalid")
        value = digest.lower()
        if any(c not in "0123456789abcdef" for c in value):
            raise ValueError("delta package new-block digest is invalid")
    new_count = len(new_digests)
    for kind, index in references:
        if kind == "n" and not 0 <= index < new_count:
            raise ValueError("delta package new-block reference is out of range")

    payload_start = header_start + header_length
    payload = raw[payload_start:]
    expected_payload = new_count * BLOCK_SIZE
    if len(payload) != expected_payload:
        raise ValueError("delta package is truncated or has trailing bytes")
    new_blocks = tuple(
        payload[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE]
        for i in range(new_count)
    )
    for digest, block in zip(new_digests, new_blocks):
        if _sha256_hex(block) != digest.lower():
            raise ValueError("delta package new block failed its digest")

    return _DeltaPackage(
        groups=tuple(groups),
        base=tuple(base_groups),
        target=tuple(references),
        target_hashes=tuple(target_hashes),
        new_blocks=new_blocks,
    )


def _write_file_exclusive(path: Path, payload: bytes) -> None:
    fd = os.open(os.fspath(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write to delta package")
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    try:
        directory_fd = os.open(os.fspath(path.parent or "."), os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except OSError:
        pass


def _publish_delta_package(path: Path, payload: bytes) -> None:
    """Publish a complete package without overwriting an existing path."""
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        _write_file_exclusive(temporary, payload)
        try:
            os.link(os.fspath(temporary), os.fspath(path))
        except FileExistsError:
            raise
        try:
            directory_fd = os.open(os.fspath(path.parent or "."), os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError:
            pass
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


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


def _process_starttime(pid: int) -> int:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        after_comm = stat[stat.rindex(")") + 2:].split()
        return int(after_comm[19])
    except (OSError, IndexError, ValueError):
        return 0


def _process_stat(pid: int) -> tuple[str | None, int]:
    """Return ``(state, starttime)`` from ``/proc/<pid>/stat``.

    A killed child that has not been reaped is a zombie: ``kill(pid, 0)``
    still succeeds for it, but its stat state is ``Z``.  Callers that need
    prompt release after a receiver is killed therefore consult the state.
    """
    try:
        raw = Path(f"/proc/{pid}/stat").read_bytes()
        after_comm = raw[raw.rindex(b")") + 2:].split()
        return after_comm[0].decode("ascii", "replace"), int(after_comm[19])
    except (OSError, IndexError, ValueError):
        return None, 0


def _owner_is_gone(pid: int, starttime: int = 0) -> bool:
    """True when ``pid`` no longer exists as a live process.

    Zombies count as gone: their parent has not reaped them yet, but every
    descriptor they owned is already closed and their leases must be
    reclaimable immediately.
    """
    if pid <= 0 or pid == os.getpid():
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    state, current_start = _process_stat(pid)
    if state == "Z":
        return True
    if starttime and current_start and current_start != starttime:
        # PID was recycled by a different process.
        return True
    return False


def _socket_recv_exact(channel: Any, length: int) -> bytes:
    """Read exactly ``length`` bytes from a stream socket.

    A clean end of stream before any (or all) bytes arrive raises
    :class:`EOFError`, matching the delivery protocol's empty-channel rule.
    """
    parts: list[bytes] = []
    remaining = length
    while remaining > 0:
        chunk = channel.recv(remaining)
        if not chunk:
            raise EOFError("offer channel ended before the full delivery frame")
        if len(chunk) > remaining:
            chunk = chunk[:remaining]
        parts.append(bytes(chunk))
        remaining -= len(chunk)
    return b"".join(parts)


def _socket_peer_closed(channel: Any) -> bool | None:
    """Probe a sender-side channel for peer shutdown without consuming data.

    Returns ``True`` when the peer end has closed, ``False`` when the peer is
    still connected (or the probe found no readable event), and ``None`` when
    the socket cannot be probed (for example because the local caller already
    closed it); the caller must treat ``None`` as inconclusive.
    """
    try:
        fd = channel.fileno()
    except Exception:
        return None
    if fd is None or fd < 0:
        return None
    try:
        readable, _writable, _excepted = select.select([channel], [], [], 0.0)
    except (OSError, ValueError):
        return None
    if not readable:
        return False
    try:
        peek = channel.recv(1, socket.MSG_PEEK)
    except OSError as exc:
        if exc.errno == errno.EBADF:
            return None
        # A reset/aborted connection means the peer endpoint is gone.
        return True
    if peek == b"":
        return True
    # Unexpected reverse-traffic data: the peer is demonstrably alive.
    return False


def _socket_peer_cred(channel: Any) -> tuple[int, int]:
    """Best-effort ``(pid, starttime)`` of the connected peer endpoint.

    For a ``socketpair()`` whose ends are inherited by child processes the
    credentials remain those of the process that created the pair, so this is
    only one of several liveness signals.
    """
    try:
        raw = channel.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
        pid, _uid, _gid = struct.unpack("3i", raw)
        return int(pid), _process_starttime(int(pid))
    except (OSError, struct.error, TypeError, ValueError):
        return 0, 0


# Per-block state codes in the rebuild state document.
_RB_PENDING = 0   # replacement has no current, durable copy of this block
_RB_COPYING = 1  # a copy claim is in flight (or its owner was killed)
_RB_READY = 2     # replacement holds the block's latest copied bytes


class _FileMutex:
    """Cross-process mutual exclusion via atomic ``O_CREAT|O_EXCL``.

    ``flock``/POSIX record locks are not enforced on every work volume this
    module may run on, so the lock is a tiny file whose exclusive creation is
    atomic everywhere.  A lock left by a killed owner is reclaimed after the
    owner's PID and process start time prove it is gone.  Critical sections
    never perform device I/O, so a maintenance copy parked inside a short
    device write never holds this mutex.
    """

    def __init__(self, path: str, label: str = "state") -> None:
        self.path = path
        self.label = label
        self._fd: int | None = None

    def _owner(self) -> tuple[int, int] | None:
        try:
            with open(self.path, "rb") as handle:
                info = json.loads(handle.read().decode("utf-8"))
            return int(info["pid"]), int(info.get("start", 0))
        except (OSError, ValueError, KeyError, TypeError):
            return None

    @staticmethod
    def _owner_alive(pid: int, starttime: int) -> bool:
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
                if int(after_comm[19]) != starttime:
                    return False
            except (OSError, IndexError, ValueError):
                return True
        return True

    def acquire(self, timeout: float = 30.0) -> None:
        payload = json.dumps(
            {"pid": os.getpid(), "start": _process_starttime(os.getpid())},
            separators=(",", ":"),
        ).encode("utf-8")
        deadline = time.monotonic() + timeout
        while True:
            try:
                fd = os.open(
                    self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                )
            except FileExistsError:
                owner = self._owner()
                if owner is not None and not self._owner_alive(*owner):
                    try:
                        os.unlink(self.path)
                    except FileNotFoundError:
                        pass
                    continue
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"timed out waiting for {self.label} lock {self.path}"
                    )
                time.sleep(0.02)
                continue
            try:
                view = memoryview(payload)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise OSError("short write to rebuild lock file")
                    view = view[written:]
            except BaseException:
                os.close(fd)
                try:
                    os.unlink(self.path)
                except FileNotFoundError:
                    pass
                raise
            self._fd = fd
            return

    def release(self) -> None:
        if self._fd is None:
            return
        fd, self._fd = self._fd, None
        try:
            os.close(fd)
        finally:
            try:
                os.unlink(self.path)
            except FileNotFoundError:
                pass

    def __enter__(self) -> "_FileMutex":
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


class RebuildMedia:
    """Same-capacity online rebuild of a caller-owned medium pair.

    The object implements the media protocol (``size``, ``read_at``,
    ``write_at``, ``sync``, ``resize``) and additionally drives the rebuild
    with :meth:`copy_next` and :meth:`promote`.

    Before promotion every foreground byte is served from ``source``.  A
    foreground write durably marks its block stale before touching the
    source and publishes a new block version after the bytes are durable, so
    a copied replacement block can never count as takeover progress once its
    source block changed.  ``copy_next`` claims the smallest block that is
    not ready, copies the whole 256 KiB block with short-transfer retries,
    syncs the replacement and only then commits ``ready`` under the state
    mutex.  ``promote`` atomically flips the durable switch once every block
    is ready; afterwards all I/O routes to ``replacement`` and the source
    device may be removed.  Reopening with ``source=None`` is valid only
    after promotion.

    The state document is a small atomic JSON file; together with its
    temporary and lock files it stays far below 128 KiB and never contains
    device data.
    """

    _FORMAT = "rebuild-state/1"
    _LOCK_SUFFIX = ".lock"
    _TMP_SUFFIX = ".tmp"

    def __init__(
        self,
        state_path: str | os.PathLike[str],
        source: Any,
        replacement: Any,
    ) -> None:
        self.state_path = Path(os.fspath(state_path))
        self._lock_path = os.fspath(self.state_path) + self._LOCK_SUFFIX
        self._tmp_path = os.fspath(self.state_path) + self._TMP_SUFFIX
        self._source, self._source_owned = self._coerce_device(source)
        self._replacement, self._repl_owned = self._coerce_device(replacement)
        if self._replacement is None:
            raise ValueError("RebuildMedia requires a replacement device")

        if self._source is not None:
            source_size = int(self._source.size())
            replacement_size = int(self._replacement.size())
            if source_size != replacement_size:
                raise ValueError(
                    "source and replacement devices must have the same size"
                )
            total = source_size
        else:
            total = int(self._replacement.size())
        if total < 0 or total % BLOCK_SIZE:
            raise ValueError("rebuild device size is not block aligned")
        blocks = total // BLOCK_SIZE
        if type(blocks) is not int or not (
            4 <= blocks <= MAX_MEDIA_BLOCKS
        ):
            raise ValueError(
                "rebuild devices must hold 4 to 64 256 KiB blocks"
            )
        self.blocks = blocks
        self.size_bytes = total
        self._closed = False

        state = self._load_state()
        if state is None:
            with _FileMutex(self._lock_path):
                state = self._load_state()
                if state is None:
                    state = self._fresh_state()
                    self._save_state(state)
        if not isinstance(state, dict) or state.get("format") != self._FORMAT:
            raise ValueError("invalid rebuild state file")
        if type(state.get("blocks")) is not int or state["blocks"] != blocks:
            raise ValueError("rebuild state block count does not match devices")
        entries = state.get("blocks_state")
        if not isinstance(entries, list) or len(entries) != blocks:
            raise ValueError("rebuild state block table is invalid")
        for entry in entries:
            if not (
                isinstance(entry, list)
                and len(entry) == 3
                and type(entry[0]) is int
                and type(entry[1]) is int
            ):
                raise ValueError("rebuild state block table is invalid")

        if not bool(state.get("promoted")) and self._source is None:
            raise RebuildIncomplete(
                "rebuild has not been promoted; reopen with the source device"
            )

    @staticmethod
    def _coerce_device(device: Any) -> tuple[Any, bool]:
        if device is None:
            return None, False
        if isinstance(device, (str, os.PathLike)):
            return FileMedia(os.fspath(device)), True
        return device, False

    def _fresh_state(self) -> dict[str, Any]:
        return {
            "format": self._FORMAT,
            "blocks": self.blocks,
            "promoted": False,
            # Each entry is [status, version, crc32-or-None].
            "blocks_state": [
                [_RB_PENDING, 0, None] for _ in range(self.blocks)
            ],
        }

    def _load_state(self) -> dict[str, Any] | None:
        try:
            with open(self.state_path, "rb") as handle:
                raw = handle.read()
        except FileNotFoundError:
            return None
        state = json.loads(raw.decode("utf-8"))
        if not isinstance(state, dict):
            raise ValueError("invalid rebuild state file")
        return state

    def _save_state(self, state: dict[str, Any]) -> None:
        # The caller holds the state mutex, so the fixed temporary name is
        # safe.  Replace is atomic and the directory fsync makes the switch
        # survive a host crash as well.
        payload = (
            json.dumps(state, separators=(",", ":"), sort_keys=True) + "\n"
        ).encode("utf-8")
        fd = os.open(
            self._tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600
        )
        try:
            view = memoryview(payload)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short write to rebuild state temp file")
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(self._tmp_path, self.state_path)
        try:
            directory_fd = os.open(
                os.fspath(self.state_path.parent or "."), os.O_RDONLY
            )
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError:
            pass

    @contextmanager
    def _state_section(self) -> Iterator[dict[str, Any]]:
        lock = _FileMutex(self._lock_path)
        lock.acquire()
        try:
            state = self._load_state()
            if state is None:
                raise RuntimeError("rebuild state file disappeared")
            yield state
        finally:
            lock.release()

    def _promoted(self) -> bool:
        state = self._load_state()
        return bool(state is not None and state.get("promoted"))

    def _active_device(self) -> Any:
        if self._promoted():
            return self._replacement
        if self._source is None:
            raise RebuildIncomplete("rebuild has not been promoted")
        return self._source

    @staticmethod
    def _check_range(offset: int, length: int, total: int) -> None:
        if type(offset) is not int or type(length) is not int:
            raise ValueError("offset and length must be integers")
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be non-negative")
        if offset + length > total:
            raise ValueError("I/O range is outside the rebuild medium")
        # Every ordinary I/O interval must live inside one 256 KiB block.
        if offset % BLOCK_SIZE + length > BLOCK_SIZE:
            raise ValueError(
                "I/O range crosses a 256 KiB block boundary"
            )

    # ------------------------------------------------------------------
    # Media protocol.
    # ------------------------------------------------------------------

    def size(self) -> int:
        return self.size_bytes

    def read_at(self, offset: int, size: int) -> bytes:
        self._check_range(offset, size, self.size_bytes)
        if size == 0:
            return b""
        return _read_exact(self._active_device(), offset, size)

    def write_at(self, offset: int, data: Any) -> int:
        payload = bytes(data)
        self._check_range(offset, len(payload), self.size_bytes)
        block = offset // BLOCK_SIZE

        if self._promoted():
            _write_exact(self._replacement, offset, payload)
            self._replacement.sync()
            return len(payload)

        # Phase A: invalidate the block durably before any source byte moves.
        # A promote running concurrently then observes this block as not
        # ready instead of switching while this write is in flight.
        route_to_replacement = False
        with self._state_section() as state:
            if bool(state.get("promoted")):
                route_to_replacement = True
            else:
                entry = state["blocks_state"][block]
                entry[0] = _RB_PENDING
                self._save_state(state)

        if route_to_replacement:
            _write_exact(self._replacement, offset, payload)
            self._replacement.sync()
            return len(payload)

        # The confirmed bytes land on the authoritative old device first.
        _write_exact(self._source, offset, payload)
        self._source.sync()

        # Phase B: publish a fresh block version only after the bytes are
        # durable.  A copy claimed at the old version can no longer commit
        # its result as ready.
        mirror_to_replacement = False
        with self._state_section() as state:
            if bool(state.get("promoted")):
                # Promotion won the race after our source write; apply the
                # confirmed interval to the now-authoritative replacement so
                # removing the old device cannot lose it.
                mirror_to_replacement = True
            else:
                entry = state["blocks_state"][block]
                entry[0] = _RB_PENDING
                entry[1] = int(entry[1]) + 1
                self._save_state(state)

        if mirror_to_replacement:
            _write_exact(self._replacement, offset, payload)
            self._replacement.sync()
        return len(payload)

    def sync(self) -> None:
        self._active_device().sync()

    def resize(self, size: int) -> None:
        if type(size) is not int or size < 0:
            raise ValueError("resize size must be a non-negative integer")
        if size != self.size_bytes:
            raise ValueError(
                "RebuildMedia has fixed capacity; only an equal-size resize "
                "is allowed"
            )
        self._active_device().resize(size)

    # ------------------------------------------------------------------
    # Rebuild driver.
    # ------------------------------------------------------------------

    def copy_next(self) -> bool:
        """Copy the smallest block that is not takeover-ready.

        Returns ``True`` when one block was copied in this call, ``False``
        once every block is ready (or the rebuild is already promoted).
        A block left ``copying`` by a killed maintenance process is selected
        again and rewritten wholesale, which also repairs a half-written
        replacement block.
        """
        with self._state_section() as state:
            if bool(state.get("promoted")):
                return False
            entries = state["blocks_state"]
            index = next(
                (i for i, entry in enumerate(entries) if entry[0] != _RB_READY),
                None,
            )
            if index is None:
                return False
            version = int(entries[index][1])
            entries[index] = [_RB_COPYING, version, None]
            self._save_state(state)

        if self._source is None:
            raise RebuildIncomplete(
                "source device is unavailable before promotion"
            )

        # Device I/O happens outside the state mutex: a fault or a slow short
        # write parked here must not block I/O on disjoint blocks or promote().
        data = _read_exact(
            self._source, index * BLOCK_SIZE, BLOCK_SIZE
        )
        crc = zlib.crc32(data) & 0xFFFFFFFF
        _write_exact(
            self._replacement, index * BLOCK_SIZE, data
        )
        self._replacement.sync()

        with self._state_section() as state:
            if bool(state.get("promoted")):
                # Promotion cannot have committed while this block was still
                # claimed as copying; the check keeps the terminal state
                # untouched in the defensive case.
                return False
            entry = state["blocks_state"][index]
            if entry[0] == _RB_COPYING and int(entry[1]) == version:
                entry[0] = _RB_READY
                entry[2] = crc
                self._save_state(state)
            # Otherwise a foreground write invalidated the claim (or another
            # copier took it): leave the block non-ready so the next
            # copy_next recopies the newer source bytes.
        return True

    def promote(self) -> bool:
        """Switch service to the replacement once every block is ready.

        Raises :class:`RebuildIncomplete` and keeps serving from the source
        when any block is pending or still copying.  The promoted flag is
        persisted atomically and survives process restart.  Idempotent.
        """
        self._replacement.sync()
        with self._state_section() as state:
            if bool(state.get("promoted")):
                return True
            missing = [
                i
                for i, entry in enumerate(state["blocks_state"])
                if entry[0] != _RB_READY
            ]
            if missing:
                raise RebuildIncomplete(
                    "replacement is missing takeover-ready blocks: "
                    + ", ".join(str(i) for i in missing)
                )
            state["promoted"] = True
            state["promoted_at"] = time.time()
            self._save_state(state)
        return True

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._source_owned and self._source is not None:
            self._source.close()
        if self._repl_owned:
            self._replacement.close()

    def __enter__(self) -> "RebuildMedia":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


def _xor_blocks(left: bytes, right: bytes) -> bytes:
    return (int.from_bytes(left, "big") ^ int.from_bytes(right, "big")).to_bytes(
        len(left), "big"
    )


class GuardedMedia:
    """Fixed-capacity medium with per-stripe parity and block CRC guards.

    The object presents the same media protocol (``size``, ``read_at``,
    ``write_at``, ``sync``, ``resize``) over a primary medium of an even
    number of 256 KiB blocks (4 to 64).  Adjacent primary blocks form one
    stripe; the redundancy medium holds one parity block per stripe plus
    two spare blocks used as a two-slot rollback journal.  Parity is the
    whole-block XOR of the stripe's two committed primary blocks.

    A single silently corrupted primary block is reconstructed transparently
    from the other block and the parity block: ``read_at`` returns committed
    bytes without ever rewriting the primary device, while
    :meth:`scrub` performs the durable repair at the block's original
    address.  When both primary blocks of a stripe are corrupt every
    read, write and scrub on that stripe raises :class:`CorruptStripe`
    without modifying either device; other stripes are unaffected.

    Each write is crash atomic.  The old block and old parity are staged in
    the two spare slots before either committed copy changes; a process
    killed before the write returns is rolled back (or, when nothing moved
    yet, simply forgotten) on the next open, so a reopen always exposes the
    complete old or the complete new interval.  The state document stores
    CRCs and at most one journal descriptor, never device bytes, and the
    state, lock and temp files together stay well below 128 KiB.
    """

    _FORMAT = "guarded-state/1"
    _LOCK_SUFFIX = ".lock"
    _TMP_SUFFIX = ".tmp"
    # Journal phases.  ``staging`` means the spare slots may hold partial
    # data only; ``staged`` means both spare slots are durable and any later
    # interruption rolls the stripe back from them.
    _J_STAGING = "staging"
    _J_STAGED = "staged"

    def __init__(
        self,
        state_path: str | os.PathLike[str],
        primary: Any,
        redundancy: Any,
    ) -> None:
        self.state_path = Path(os.fspath(state_path))
        self._lock_path = os.fspath(self.state_path) + self._LOCK_SUFFIX
        self._tmp_path = os.fspath(self.state_path) + self._TMP_SUFFIX
        self._primary, self._primary_owned = self._coerce_device(primary)
        self._redundancy, self._redund_owned = self._coerce_device(redundancy)
        if self._primary is None or self._redundancy is None:
            raise ValueError("GuardedMedia requires both media devices")

        total = int(self._primary.size())
        if total < 0 or total % BLOCK_SIZE:
            raise ValueError("guarded primary size is not block aligned")
        blocks = total // BLOCK_SIZE
        if type(blocks) is not int or not (4 <= blocks <= MAX_MEDIA_BLOCKS):
            raise ValueError(
                "guarded primary must hold 4 to 64 256 KiB blocks"
            )
        if blocks % 2:
            raise ValueError("guarded primary must hold an even block count")
        self.blocks = blocks
        self.groups = blocks // 2
        expected_redundancy = (self.groups + 2) * BLOCK_SIZE
        if int(self._redundancy.size()) != expected_redundancy:
            raise ValueError(
                "redundancy medium must hold one parity block per stripe "
                "plus two spare blocks"
            )
        self.size_bytes = total
        self._closed = False
        self._state_mutex = _FileMutex(self._lock_path, label="guarded state")

        state = self._load_state()
        if state is None:
            with self._state_mutex:
                state = self._load_state()
                if state is None:
                    state = self._initialise()
        self._validate_state(state)

        # Reclaim a journal left by a process that died before its write
        # returned.  A journal whose owner is still alive is left untouched;
        # all lock files are PID-fenced as well.
        journal = state.get("journal")
        if isinstance(journal, dict) and not self._owner_alive(journal):
            self._recover_dead_journal(journal)

    # ------------------------------------------------------------------
    # State document and locking helpers.
    # ------------------------------------------------------------------

    @staticmethod
    def _coerce_device(device: Any) -> tuple[Any, bool]:
        if isinstance(device, (str, os.PathLike)):
            return FileMedia(os.fspath(device)), True
        return device, False

    def _fresh_state(self) -> dict[str, Any]:
        return {
            "format": self._FORMAT,
            "blocks": self.blocks,
            # One CRC32 per primary block and one per parity block, in
            # address order.  No device bytes are ever stored here.
            "block_crc": [0 for _ in range(self.blocks)],
            "parity_crc": [0 for _ in range(self.groups)],
            "journal": None,
        }

    def _initialise(self) -> dict[str, Any]:
        # First attach: the medium is stopped and its content is complete.
        # Derive the parity blocks from the existing primary bytes and make
        # every checksum authoritative.  The spare slots start zero-filled.
        block_crc: list[int] = []
        parity_crc: list[int] = []
        for block_index in range(self.blocks):
            data = _read_exact(
                self._primary, block_index * BLOCK_SIZE, BLOCK_SIZE
            )
            block_crc.append(zlib.crc32(data) & 0xFFFFFFFF)
        for group in range(self.groups):
            first = _read_exact(
                self._primary, group * 2 * BLOCK_SIZE, BLOCK_SIZE
            )
            second = _read_exact(
                self._primary, (group * 2 + 1) * BLOCK_SIZE, BLOCK_SIZE
            )
            parity = _xor_blocks(first, second)
            _write_exact(self._redundancy, group * BLOCK_SIZE, parity)
            parity_crc.append(zlib.crc32(parity) & 0xFFFFFFFF)
        for slot in range(2):
            offset = (self.groups + slot) * BLOCK_SIZE
            _write_exact(self._redundancy, offset, b"\x00" * BLOCK_SIZE)
        self._redundancy.sync()
        state = self._fresh_state()
        state["block_crc"] = block_crc
        state["parity_crc"] = parity_crc
        self._save_state(state)
        return state

    def _validate_state(self, state: Any) -> None:
        if not isinstance(state, dict) or state.get("format") != self._FORMAT:
            raise ValueError("invalid guarded state file")
        if type(state.get("blocks")) is not int or state["blocks"] != self.blocks:
            raise ValueError("guarded state block count does not match devices")
        crcs = state.get("block_crc")
        if not isinstance(crcs, list) or len(crcs) != self.blocks:
            raise ValueError("guarded state block table is invalid")
        parities = state.get("parity_crc")
        if not isinstance(parities, list) or len(parities) != self.groups:
            raise ValueError("guarded state parity table is invalid")
        if not all(type(value) is int for value in crcs + parities):
            raise ValueError("guarded state checksum table is invalid")
        journal = state.get("journal")
        if journal is not None and not isinstance(journal, dict):
            raise ValueError("guarded state journal is invalid")

    def _load_state(self) -> dict[str, Any] | None:
        try:
            with open(self.state_path, "rb") as handle:
                raw = handle.read()
        except FileNotFoundError:
            return None
        state = json.loads(raw.decode("utf-8"))
        if not isinstance(state, dict):
            raise ValueError("invalid guarded state file")
        return state

    def _save_state(self, state: dict[str, Any]) -> None:
        # The caller holds the state mutex, so the fixed temporary name is
        # safe.  Replace is atomic and the directory fsync makes the switch
        # survive a host crash as well.
        payload = (
            json.dumps(state, separators=(",", ":"), sort_keys=True) + "\n"
        ).encode("utf-8")
        fd = os.open(
            self._tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600
        )
        try:
            view = memoryview(payload)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short write to guarded state temp file")
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(self._tmp_path, self.state_path)
        try:
            directory_fd = os.open(
                os.fspath(self.state_path.parent or "."), os.O_RDONLY
            )
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError:
            pass

    @contextmanager
    def _state_section(self) -> Iterator[dict[str, Any]]:
        self._state_mutex.acquire()
        try:
            state = self._load_state()
            if state is None:
                raise RuntimeError("guarded state file disappeared")
            yield state
        finally:
            self._state_mutex.release()

    def _block_lock(self, block_index: int) -> _FileMutex:
        return _FileMutex(
            os.fspath(self.state_path) + f".b{block_index}.lock",
            label=f"guarded block {block_index}",
        )

    def _group_lock(self, group: int) -> _FileMutex:
        return _FileMutex(
            os.fspath(self.state_path) + f".g{group}.lock",
            label=f"guarded stripe {group}",
        )

    @staticmethod
    def _process_starttime(pid: int) -> int:
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
            after_comm = stat[stat.rindex(")") + 2:].split()
            return int(after_comm[19])
        except (OSError, IndexError, ValueError):
            return 0

    @staticmethod
    def _owner_alive_pid(pid: int, starttime: int) -> bool:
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
                if int(after_comm[19]) != starttime:
                    return False
            except (OSError, IndexError, ValueError):
                return True
        return True

    def _owner_alive(self, journal: dict[str, Any]) -> bool:
        try:
            return self._owner_alive_pid(
                int(journal["pid"]), int(journal.get("start", 0))
            )
        except (KeyError, TypeError, ValueError):
            return False

    def _spare_offset(self, slot: int) -> int:
        return (self.groups + slot) * BLOCK_SIZE

    def _journal_group(self, journal: Any) -> int | None:
        if not isinstance(journal, dict):
            return None
        try:
            block_index = int(journal["block"])
        except (KeyError, TypeError, ValueError):
            return None
        if not 0 <= block_index < self.blocks:
            return None
        return block_index // 2

    def _recover_dead_journal(self, journal: dict[str, Any]) -> None:
        """Roll back (or discard) a journal whose owner process is gone.

        Runs without the state mutex.  The dead owner's block and stripe
        locks are reclaimed automatically by the PID-fenced ``_FileMutex``.
        A ``staged`` journal always restores both the block and the parity
        from the spare slots, which also repairs a torn parity write; a
        ``staging`` journal never reached the first durable checkpoint, so
        neither committed copy can have moved and it is forgotten.
        """
        group = self._journal_group(journal)
        if group is None:
            self._recover_locked(journal, -1, -1)
            return
        block_index = int(journal["block"])
        with self._group_lock(group):
            with self._block_lock(block_index):
                self._recover_locked(journal, group, block_index)

    def _recover_locked(
        self, journal: dict[str, Any], group: int, block_index: int
    ) -> None:
        """Recovery core; callers already own the block and stripe locks."""
        try:
            slot_block = int(journal["slot_block"])
            slot_parity = int(journal["slot_parity"])
            phase = journal.get("phase")
        except (KeyError, TypeError, ValueError):
            phase = None

        if phase == self._J_STAGED and group >= 0:
            old_block = _read_exact(
                self._redundancy,
                self._spare_offset(slot_block),
                BLOCK_SIZE,
            )
            old_parity = _read_exact(
                self._redundancy,
                self._spare_offset(slot_parity),
                BLOCK_SIZE,
            )
            _write_exact(
                self._primary, block_index * BLOCK_SIZE, old_block
            )
            self._primary.sync()
            _write_exact(
                self._redundancy, group * BLOCK_SIZE, old_parity
            )
            self._redundancy.sync()
        with self._state_section() as state:
            current = state.get("journal")
            if isinstance(current, dict) and not self._owner_alive(current):
                state["journal"] = None
                self._save_state(state)

    def _settle_group(self, group: int) -> None:
        """Recover a dead journal touching this group before stripe I/O."""
        state = self._load_state()
        journal = state.get("journal") if state else None
        if not isinstance(journal, dict) or self._owner_alive(journal):
            return
        if self._journal_group(journal) == group:
            self._recover_dead_journal(journal)

    def _claim_journal(self, block_index: int, group: int,
                       timeout: float = 60.0) -> None:
        """Publish this thread's write intent, waiting for the journal slot.

        The two spare blocks hold exactly one rollback journal at a time, so
        writes to different stripes serialize at this point (writes to one
        block already serialize on its block lock).  A journal owned by a
        live process is waited for; a journal left by a dead process is
        rolled back first.  Callers hold the target block lock but no stripe
        lock, so recovery can acquire every lock in the canonical order.
        """
        deadline = time.monotonic() + timeout
        while True:
            deferred: dict[str, Any] | None = None
            with self._state_section() as state:
                journal = state.get("journal")
                if journal is None:
                    state["journal"] = {
                        "block": block_index,
                        "group": group,
                        "slot_block": 0,
                        "slot_parity": 1,
                        "phase": self._J_STAGING,
                        "pid": os.getpid(),
                        "start": self._process_starttime(os.getpid()),
                    }
                    self._save_state(state)
                    return
                if not self._owner_alive(journal):
                    deferred = journal
            if deferred is not None:
                self._recover_dead_journal(deferred)
                continue
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "timed out waiting for the guarded journal slot"
                )
            time.sleep(0.02)

    # ------------------------------------------------------------------
    # Stripe helpers.
    # ------------------------------------------------------------------

    def _read_primary_block(self, block_index: int) -> bytes:
        return _read_exact(
            self._primary, block_index * BLOCK_SIZE, BLOCK_SIZE
        )

    def _read_parity(self, group: int) -> bytes:
        return _read_exact(self._redundancy, group * BLOCK_SIZE, BLOCK_SIZE)

    def _consistent_parity(
        self, group: int, state: dict[str, Any]
    ) -> tuple[bytes, bool]:
        """Return the stripe's currently consistent parity bytes.

        A live writer in the ``staged`` phase is replacing the parity block,
        so its on-disk bytes can transiently fail the committed CRC.  The
        previous parity is safely staged in spare slot 1 for the duration of
        the write, so fall back to that copy while the journal is owned by a
        live process.  Returns ``(parity, healthy)``; ``healthy`` is False
        only when no consistent copy can be established.
        """
        parity = self._read_parity(group)
        if self._parity_healthy(group, parity, state):
            return parity, True
        journal = state.get("journal")
        if isinstance(journal, dict) and self._owner_alive(journal):
            try:
                slot_parity = int(journal["slot_parity"])
            except (KeyError, TypeError, ValueError):
                return parity, False
            staged_parity = _read_exact(
                self._redundancy,
                self._spare_offset(slot_parity),
                BLOCK_SIZE,
            )
            if self._parity_healthy(group, staged_parity, state):
                return staged_parity, True
        return parity, False

    def _recoverable_parity(
        self, group: int, block_index: int
    ) -> bytes:
        """Resolve a usable parity block for a stripe.

        The caller owns the block and stripe locks.  A torn parity left by a
        dead writer is rolled back first; a parity transiently replaced by a
        live writer is served from its staged previous copy.  Raises
        :class:`CorruptStripe` when no consistent copy exists.
        """
        state = self._load_state()
        parity, healthy = self._consistent_parity(group, state)
        if healthy:
            return parity
        journal = state.get("journal")
        if isinstance(journal, dict) and not self._owner_alive(journal):
            self._recover_locked(journal, group, block_index)
            state = self._load_state()
            parity, healthy = self._consistent_parity(group, state)
        if not healthy:
            raise CorruptStripe(
                f"parity of stripe {group} is not recoverable"
            )
        return parity

    def _block_healthy(self, block_index: int, data: bytes,
                       state: dict[str, Any]) -> bool:
        return (
            zlib.crc32(data) & 0xFFFFFFFF
            == int(state["block_crc"][block_index])
        )

    def _parity_healthy(self, group: int, parity: bytes,
                        state: dict[str, Any]) -> bool:
        return (
            zlib.crc32(parity) & 0xFFFFFFFF
            == int(state["parity_crc"][group])
        )

    @staticmethod
    def _check_range(offset: int, length: int, total: int) -> None:
        if type(offset) is not int or type(length) is not int:
            raise ValueError("offset and length must be integers")
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be non-negative")
        if offset + length > total:
            raise ValueError("I/O range is outside the guarded medium")
        if offset % BLOCK_SIZE + length > BLOCK_SIZE:
            raise ValueError("I/O range crosses a 256 KiB block boundary")

    # ------------------------------------------------------------------
    # Media protocol.
    # ------------------------------------------------------------------

    def size(self) -> int:
        return self.size_bytes

    def read_at(self, offset: int, size: int) -> bytes:
        self._check_range(offset, size, self.size_bytes)
        if size == 0:
            return b""
        block_index = offset // BLOCK_SIZE
        group = block_index // 2
        self._settle_group(group)

        with self._block_lock(block_index):
            state = self._load_state()
            data = self._read_primary_block(block_index)
            if self._block_healthy(block_index, data, state):
                return data[offset % BLOCK_SIZE:offset % BLOCK_SIZE + size]

            # Silent corruption: reconstruct the committed block from the
            # partner block and the parity block.  The primary device is not
            # rewritten by reads; scrub() performs the durable repair.
            partner = block_index ^ 1
            with self._group_lock(group):
                state = self._load_state()
                partner_data = self._read_primary_block(partner)
                if not self._block_healthy(partner, partner_data, state):
                    raise CorruptStripe(
                        f"both primary blocks of stripe {group} are corrupt"
                    )
                parity = self._recoverable_parity(group, block_index)
                recovered = _xor_blocks(partner_data, parity)
                if (
                    zlib.crc32(recovered) & 0xFFFFFFFF
                    != int(state["block_crc"][block_index])
                ):
                    raise CorruptStripe(
                        f"stripe {group} reconstruction failed its checksum"
                    )
                start = offset % BLOCK_SIZE
                return recovered[start:start + size]

    def _validate_stripe_for_write(
        self, block_index: int, group: int, partner: int
    ) -> tuple[bytes, bytes, bytes, dict[str, Any]]:
        """Validate the stripe and return committed block, partner, parity.

        Raises :class:`CorruptStripe` when both primary blocks are damaged or
        the parity block cannot be recovered.  A dead writer's torn parity is
        rolled back first; the caller owns the block and stripe locks.
        """
        state = self._load_state()
        current = self._read_primary_block(block_index)
        target_healthy = self._block_healthy(block_index, current, state)
        partner_data = self._read_primary_block(partner)
        partner_healthy = self._block_healthy(partner, partner_data, state)
        if not target_healthy and not partner_healthy:
            raise CorruptStripe(
                f"both primary blocks of stripe {group} are corrupt"
            )

        parity = self._recoverable_parity(group, block_index)

        if not target_healthy:
            # Reconstruct this block's committed bytes so the write's
            # read-modify-write starts from correct data; the repair itself
            # becomes durable with the write below.
            current = _xor_blocks(partner_data, parity)
            if (
                zlib.crc32(current) & 0xFFFFFFFF
                != int(state["block_crc"][block_index])
            ):
                raise CorruptStripe(
                    f"stripe {group} reconstruction failed its checksum"
                )
        elif not partner_healthy:
            # The partner is corrupt but this block is healthy: derive the
            # partner's committed bytes so the new parity covers both blocks.
            partner_data = _xor_blocks(current, parity)
            if (
                zlib.crc32(partner_data) & 0xFFFFFFFF
                != int(state["block_crc"][partner])
            ):
                raise CorruptStripe(
                    f"stripe {group} reconstruction failed its checksum"
                )
        return current, partner_data, parity, state

    def write_at(self, offset: int, data: Any) -> int:
        payload = bytes(data)
        self._check_range(offset, len(payload), self.size_bytes)
        if not payload:
            return 0
        block_index = offset // BLOCK_SIZE
        group = block_index // 2
        partner = block_index ^ 1
        start = offset % BLOCK_SIZE
        end = start + len(payload)
        self._settle_group(group)

        # Same-block operations serialize on the block lock.
        with self._block_lock(block_index):
            # Phase 1: validate the stripe and snapshot its committed bytes.
            with self._group_lock(group):
                current, partner_data, parity, _ = (
                    self._validate_stripe_for_write(
                        block_index, group, partner
                    )
                )

            # Phase 2: claim the single global journal slot.  No stripe lock
            # is held here, so a dead writer's journal (including one on the
            # partner block) can be recovered through the canonical lock
            # order.  Writes to other stripes wait for this slot.
            self._claim_journal(block_index, group)

            # Phase 3: re-enter the stripe lock and re-validate.  A partner
            # write that committed while this thread waited for the slot
            # changed the parity, so refresh the snapshot before staging.
            with self._group_lock(group):
                current, partner_data, parity, _ = (
                    self._validate_stripe_for_write(
                        block_index, group, partner
                    )
                )

                # Stage the complete old block and old parity in the two
                # spare slots.  A kill here leaves a "staging" journal; the
                # next open simply discards it because nothing committed
                # moved yet.
                _write_exact(
                    self._redundancy, self._spare_offset(0), current
                )
                _write_exact(
                    self._redundancy, self._spare_offset(1), parity
                )
                self._redundancy.sync()

            new_block = current[:start] + payload + current[end:]
            # ``partner_data`` holds the partner's committed bytes even when
            # its primary copy is corrupt (it was reconstructed above).
            new_parity = _xor_blocks(new_block, partner_data)

            with self._state_section() as live_state:
                journal = live_state.get("journal")
                if not isinstance(journal, dict) or int(
                    journal.get("block", -1)
                ) != block_index:
                    raise RuntimeError("guarded journal was replaced")
                journal["phase"] = self._J_STAGED
                self._save_state(live_state)

            # Phase 4: parity lands before the primary bytes.  A kill at
            # either device write is repaired on reopen by restoring both
            # old copies from the spare slots.
            _write_exact(
                self._redundancy, group * BLOCK_SIZE, new_parity
            )
            self._redundancy.sync()
            _write_exact(
                self._primary, block_index * BLOCK_SIZE, new_block
            )
            self._primary.sync()

            # Commit point: the new block and new parity are durable and
            # mutually consistent; the journal is only bookkeeping now.
            with self._state_section() as live_state:
                live_state["block_crc"][block_index] = (
                    zlib.crc32(new_block) & 0xFFFFFFFF
                )
                live_state["parity_crc"][group] = (
                    zlib.crc32(new_parity) & 0xFFFFFFFF
                )
                live_state["journal"] = None
                self._save_state(live_state)

        return len(payload)

    def scrub(self, block_index: Any) -> bool:
        """Check one primary block and repair it when its CRC fails.

        Returns ``False`` when the block already holds its committed bytes.
        On corruption the block is reconstructed from its healthy partner
        block and the stripe parity, then durably written back to the
        block's original address; the method returns ``True``.  When both
        primary blocks of the stripe are corrupt, or the parity cannot be
        recovered, :class:`CorruptStripe` is raised and neither device is
        modified.
        """
        if type(block_index) is not int or not (
            0 <= block_index < self.blocks
        ):
            raise ValueError("block_index is outside the guarded medium")
        group = block_index // 2
        partner = block_index ^ 1
        self._settle_group(group)

        with self._block_lock(block_index):
            state = self._load_state()
            data = self._read_primary_block(block_index)
            if self._block_healthy(block_index, data, state):
                return False

            # Reconstruct under the stripe lock so a concurrent write of the
            # partner block cannot change the parity between the two reads.
            with self._group_lock(group):
                state = self._load_state()
                partner_data = self._read_primary_block(partner)
                if not self._block_healthy(partner, partner_data, state):
                    raise CorruptStripe(
                        f"both primary blocks of stripe {group} are corrupt"
                    )
                parity = self._recoverable_parity(group, block_index)
                state = self._load_state()
                recovered = _xor_blocks(partner_data, parity)
                if (
                    zlib.crc32(recovered) & 0xFFFFFFFF
                    != int(state["block_crc"][block_index])
                ):
                    raise CorruptStripe(
                        f"stripe {group} reconstruction failed its checksum"
                    )

            # The repair write happens outside the stripe lock: a write to
            # the healthy partner block can proceed while this write is
            # parked.  The block lock still serializes every operation on
            # this block, and the reconstructed bytes remain the correct
            # repair because partner writes only touch partner addresses and
            # re-derive parity from a healthy copy of this block.
            _write_exact(
                self._primary, block_index * BLOCK_SIZE, recovered
            )
            self._primary.sync()
            state = self._load_state()
            if not self._block_healthy(
                block_index, self._read_primary_block(block_index), state
            ):
                raise CorruptStripe(
                    f"stripe {group} repair did not persist"
                )
            return True

    def sync(self) -> None:
        self._redundancy.sync()
        self._primary.sync()

    def resize(self, size: int) -> None:
        if type(size) is not int or size < 0:
            raise ValueError("resize size must be a non-negative integer")
        if size != self.size_bytes:
            raise ValueError(
                "GuardedMedia has fixed capacity; only an equal-size resize "
                "is allowed"
            )
        self._primary.resize(size)
        self._redundancy.resize((self.groups + 2) * BLOCK_SIZE)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._primary_owned and self._primary is not None:
            self._primary.close()
        if self._redund_owned and self._redundancy is not None:
            self._redundancy.close()

    def __enter__(self) -> "GuardedMedia":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class Mutation:
    def __init__(self, db: sqlite3.Connection, blocks: int, *,
                 history: Any = None,
                 offer_sweep: Callable[[sqlite3.Connection], set[int]] | None = None,
                 ) -> None:
        self.db = db
        self.blocks = blocks
        self.history = history
        self._offer_sweep = offer_sweep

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
        state, current_starttime = _process_stat(int(pid))
        # A killed child waiting to be reaped is a zombie; its descriptors are
        # already closed and its lease must not pin the claim.
        if state == "Z":
            return False
        if starttime:
            try:
                if current_starttime and current_starttime != starttime:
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
        if self._offer_sweep is not None:
            active |= self._offer_sweep(self.db)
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
        # Process-wide registry of sender channels (see _OFFER_CHANNELS).
        self._offer_channels = _OFFER_CHANNELS
        self._offer_channels_lock = _OFFER_CHANNELS_LOCK
        # Serializes the three delta entry points on this Arena instance;
        # the maintenance SQLite lock provides cross-process exclusion.
        self._delta_thread_lock = threading.Lock()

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
                CREATE TABLE IF NOT EXISTS library_meta(
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS offer_borrows(
                    delivery_id TEXT PRIMARY KEY,
                    token INTEGER NOT NULL,
                    lib_id TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    sent INTEGER NOT NULL DEFAULT 0,
                    sender_pid INTEGER NOT NULL,
                    sender_start INTEGER NOT NULL DEFAULT 0,
                    peer_pid INTEGER NOT NULL DEFAULT 0,
                    peer_start INTEGER NOT NULL DEFAULT 0,
                    receiver_pid INTEGER NOT NULL DEFAULT 0,
                    receiver_start INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    taken_at REAL
                );
                CREATE INDEX IF NOT EXISTS idx_offer_borrows_token
                    ON offer_borrows(token);
                CREATE TABLE IF NOT EXISTS delta_runs(
                    id INTEGER PRIMARY KEY CHECK (id=1),
                    run_id TEXT NOT NULL,
                    operation TEXT NOT NULL,
                    pid INTEGER NOT NULL,
                    starttime INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS delta_jobs(
                    id INTEGER PRIMARY KEY CHECK (id=1),
                    job_id TEXT NOT NULL,
                    package_path TEXT NOT NULL,
                    tokens_json TEXT NOT NULL,
                    stage_path TEXT NOT NULL,
                    pid INTEGER NOT NULL,
                    starttime INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS delta_ops(
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    src_json TEXT NOT NULL,
                    dst_json TEXT NOT NULL,
                    status INTEGER NOT NULL DEFAULT 0,
                    UNIQUE(job_id, seq)
                );
                CREATE INDEX IF NOT EXISTS idx_delta_ops_job_seq
                    ON delta_ops(job_id, seq);
                """
            )
            self._migrate_claims(db)

            # Every catalog directory has a durable identity.  A delivery wire
            # message carries it so a receiver attached to a *different*
            # directory library refuses the delivery even when that library
            # happens to number its claims identically.
            row = db.execute(
                "SELECT value FROM library_meta WHERE key='lib_id'"
            ).fetchone()
            if row is None:
                self._lib_id = uuid.uuid4().hex
                db.execute(
                    "INSERT OR IGNORE INTO library_meta(key, value) "
                    "VALUES ('lib_id', ?)",
                    (self._lib_id,),
                )
                row = db.execute(
                    "SELECT value FROM library_meta WHERE key='lib_id'"
                ).fetchone()
            self._lib_id = str(row[0])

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
            mutation = Mutation(
                db, self.blocks, history=self.history,
                offer_sweep=self._sweep_offer_rows,
            )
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

                        if db.execute(
                            "SELECT 1 FROM delta_runs WHERE id=1 LIMIT 1"
                        ).fetchone() is not None or db.execute(
                            "SELECT 1 FROM delta_jobs WHERE id=1 LIMIT 1"
                        ).fetchone() is not None:
                            raise Borrowed(
                                f"extent token {token} is unavailable while a "
                                "delta delivery operation is active"
                            )

                        if token in self._sweep_offer_rows(db):
                            raise Borrowed(
                                f"extent token {token} has an outstanding "
                                "exclusive borrow delivery"
                            )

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

    # ------------------------------------------------------------------
    # Exclusive borrow delivery over a dedicated Unix stream socket.
    #
    # ``offer_borrow`` persists an ``offer_borrows`` row (the durable,
    # cross-process occupancy), frames the current Extent plus this catalog's
    # library identity over the caller-provided channel, and starts a daemon
    # watcher that reaps a *pending* offer the instant the receiver end
    # disappears while this sender process is alive.  ``take_borrow`` reads and
    # validates the frame, atomically turns the pending row into a
    # receiver-owned borrow lease, and removes both rows when the context
    # exits.  Every process opening the same catalog sees the token as
    # borrowed until one of those terminal events is observed.
    # ------------------------------------------------------------------

    def _require_offerable_media(self) -> None:
        if self.media is None:
            raise ValueError(
                "offer_borrow/take_borrow require a media-backed Arena using "
                "the original 256 KiB-block medium mode"
            )
        if type(self.blocks) is not int or not (
            1 <= self.blocks <= MAX_MEDIA_BLOCKS
        ):
            raise ValueError(
                f"media mode supports 1..{MAX_MEDIA_BLOCKS} 256 KiB blocks"
            )

    @staticmethod
    def _offer_frame(message: dict[str, Any]) -> bytes:
        body = json.dumps(
            message, separators=(",", ":"), sort_keys=True
        ).encode("utf-8")
        if len(body) > _OFFER_FRAME_MAX:
            raise ValueError("offer delivery frame is too large")
        return struct.pack(">I", len(body)) + body

    def _sweep_offer_rows(self, db: sqlite3.Connection) -> set[int]:
        """Reap definitively dead delivery rows; return occupied tokens.

        The deletes join the transaction the caller already opened.  Death
        signals, strongest first: a taken delivery whose receiver lease is
        missing or whose owner is a dead/zombie process; a pending delivery
        whose local (process-wide registry) sender channel reports peer EOF;
        or a pending delivery whose send never reached its durable "sent"
        checkpoint and whose sender is gone.  A fully sent pending delivery
        whose sender died stays occupied: its receiver may still claim it,
        and release must not recycle the address early.  A pending delivery
        without a conclusive death signal stays occupied as well.
        """
        rows = db.execute(
            "SELECT delivery_id, token, phase, sent, sender_pid, sender_start, "
            "peer_pid, peer_start FROM offer_borrows"
        ).fetchall()
        occupied: set[int] = set()
        dead: list[str] = []
        for (delivery_id, token, phase, sent, sender_pid, sender_start,
             peer_pid, peer_start) in rows:
            token = int(token)
            if phase == "taken":
                lease = db.execute(
                    "SELECT pid, starttime FROM borrow_leases WHERE lease_id=?",
                    (delivery_id,),
                ).fetchone()
                if lease is None or not Mutation.lease_is_alive(
                    int(lease[0]), 0, int(lease[1] or 0)
                ):
                    dead.append(delivery_id)
                    with self._offer_channels_lock:
                        self._offer_channels.pop(delivery_id, None)
                    continue
                occupied.add(token)
                continue

            reaped = False
            with self._offer_channels_lock:
                channel = self._offer_channels.get(delivery_id)
            if channel is not None and _socket_peer_closed(channel) is True:
                dead.append(delivery_id)
                with self._offer_channels_lock:
                    self._offer_channels.pop(delivery_id, None)
                reaped = True
            if (
                not reaped
                and int(sent) == 0
                and _owner_is_gone(int(sender_pid), int(sender_start or 0))
            ):
                # The frame never reached its durable "sent" checkpoint and
                # the sender is gone: this is the ambiguous crash window the
                # protocol allows to be rejected and released.  A fully sent
                # delivery (sent=1) is never reaped because its sender died.
                dead.append(delivery_id)
                with self._offer_channels_lock:
                    self._offer_channels.pop(delivery_id, None)
                reaped = True
            if not reaped:
                occupied.add(token)
        if dead:
            db.executemany(
                "DELETE FROM offer_borrows WHERE delivery_id=?",
                [(delivery_id,) for delivery_id in dead],
            )
        return occupied

    def _delete_offer_row(self, delivery_id: str, *,
                          pending_only: bool = False) -> None:
        try:
            with closing(self.connect()) as db:
                db.execute("BEGIN IMMEDIATE")
                if pending_only:
                    db.execute(
                        "DELETE FROM offer_borrows WHERE delivery_id=? "
                        "AND phase='pending'",
                        (delivery_id,),
                    )
                else:
                    db.execute(
                        "DELETE FROM offer_borrows WHERE delivery_id=?",
                        (delivery_id,),
                    )
                db.commit()
        except sqlite3.Error:
            pass
        with self._offer_channels_lock:
            self._offer_channels.pop(delivery_id, None)

    def _offer_watch(self, delivery_id: str, channel: Any) -> None:
        """Reap a pending offer promptly when its receiver end closes.

        A short select loop observes peer shutdown without holding any catalog
        lock.  A locally closed channel (the caller closed its own end, as when
        the sender process exits) is not peer closure: a successfully sent
        delivery must keep occupying the address after its sender is gone.
        """
        try:
            try:
                while True:
                    try:
                        fd = channel.fileno()
                    except Exception:
                        return
                    if fd is None or fd < 0:
                        return
                    try:
                        readable, _writable, _excepted = select.select(
                            [channel], [], [], _OFFER_WATCH_INTERVAL
                        )
                    except (OSError, ValueError):
                        return
                    if readable:
                        try:
                            peek = channel.recv(1, socket.MSG_PEEK)
                        except OSError as exc:
                            if exc.errno == errno.EBADF:
                                return
                            peek = b""
                        if peek == b"":
                            self._delete_offer_row(delivery_id, pending_only=True)
                            return
                        # No reverse protocol exists; unexpected bytes mean the
                        # peer is alive, so keep watching.
            except Exception:
                # A watcher must never escape its daemon thread.
                return
        finally:
            with self._offer_channels_lock:
                if self._offer_channels.get(delivery_id) is channel:
                    self._offer_channels.pop(delivery_id, None)

    def offer_borrow(self, token: int | Extent, channel: Any) -> None:
        """Deliver one exclusive borrow of a normal fixed media claim.

        Persists a pending delivery in the shared catalog, sends the current
        ``Extent`` together with this directory library's identity over the
        caller-provided connected Unix stream ``channel``, and returns
        ``None`` after the complete frame has been sent.  The two channel ends
        are dedicated to this delivery and stay the caller's responsibility to
        close; the library never transfers an endpoint to another process.
        """
        self._require_offerable_media()
        if isinstance(token, Extent):
            token = token.token
        if type(token) is not int:
            raise KeyError(token)

        pid = os.getpid()
        starttime = self._process_starttime(pid)
        peer_pid, peer_start = _socket_peer_cred(channel)
        delivery_id = uuid.uuid4().hex
        now = time.time()

        with closing(self.connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                row = self._claim_row(db, token)
                if row is None:
                    raise KeyError(token)
                _token_id, _owner, _start, _count, _alignment, movable, managed = row
                if int(managed):
                    raise ValueError(
                        "managed extents cannot be delivered through offer_borrow"
                    )
                if int(movable):
                    raise ValueError(
                        "only ordinary fixed (non-movable) claims may be offered"
                    )
                if db.execute(
                    "SELECT 1 FROM delta_runs WHERE id=1 LIMIT 1"
                ).fetchone() is not None or db.execute(
                    "SELECT 1 FROM delta_jobs WHERE id=1 LIMIT 1"
                ).fetchone() is not None:
                    raise Borrowed(
                        "Arena delta delivery operation is active"
                    )

                offer_tokens = self._sweep_offer_rows(db)
                if token in offer_tokens:
                    raise Borrowed(
                        f"extent token {token} already has a pending or claimed "
                        "exclusive borrow delivery"
                    )
                lease_tokens = Mutation(db, self.blocks).active_borrow_tokens()
                if token in lease_tokens:
                    raise Borrowed(f"extent token {token} is currently borrowed")

                db.execute(
                    "INSERT INTO offer_borrows(delivery_id, token, lib_id, phase, "
                    "sent, sender_pid, sender_start, peer_pid, peer_start, "
                    "created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (delivery_id, token, self._lib_id, "pending", 0,
                     pid, starttime, peer_pid, peer_start, now),
                )
                db.commit()
            except BaseException:
                db.rollback()
                raise

        with self._offer_channels_lock:
            self._offer_channels[delivery_id] = channel

        message = {
            "fmt": _OFFER_FORMAT,
            "lib": self._lib_id,
            "delivery": delivery_id,
            "token": token,
            "extent": {
                "token": int(row[0]),
                "owner": row[1],
                "start": int(row[2]),
                "count": int(row[3]),
                "alignment": int(row[4]),
                "movable": bool(row[5]),
                "managed": bool(row[6]),
            },
        }
        frame = self._offer_frame(message)
        try:
            # sendall completes the whole framed message; a closed/reset peer
            # surfaces as OSError (e.g. BrokenPipeError).
            channel.sendall(frame)
            with closing(self.connect()) as db:
                db.execute(
                    "UPDATE offer_borrows SET sent=1 WHERE delivery_id=?",
                    (delivery_id,),
                )
                db.commit()
        except BaseException:
            # A failed send must leave no occupancy behind.
            self._delete_offer_row(delivery_id)
            raise

        watcher = threading.Thread(
            target=self._offer_watch, args=(delivery_id, channel),
            name=f"arena-offer-watch-{delivery_id[:8]}", daemon=True,
        )
        watcher.start()

    @contextmanager
    def take_borrow(self, channel: Any) -> Iterator[Extent]:
        """Receive an offered exclusive borrow and yield its current ``Extent``.

        Reads the single framed delivery from the connected Unix stream
        ``channel``, verifies it belongs to this directory library, and turns
        the pending offer into a receiver-owned borrow lease for the duration
        of the context.  Exiting the context -- normally or via an exception
        -- releases the claim.  Killing the receiver process leaves a
        PID/zombie-fenced lease that the next release reclaims immediately.
        """
        self._require_offerable_media()
        try:
            header = _socket_recv_exact(channel, 4)
            length = struct.unpack(">I", header)[0]
            if length == 0 or length > _OFFER_FRAME_MAX:
                raise ValueError("invalid offer delivery frame length")
            body = _socket_recv_exact(channel, length)
            message = json.loads(body.decode("utf-8"))
        except EOFError:
            raise
        except (OSError, UnicodeDecodeError, json.JSONDecodeError,
                struct.error, ValueError) as exc:
            raise ValueError(f"invalid offer delivery message: {exc}") from exc

        if not isinstance(message, dict) or message.get("fmt") != _OFFER_FORMAT:
            raise ValueError("channel does not carry an Arena borrow delivery")
        if message.get("lib") != self._lib_id:
            # A different catalog directory -- even one whose AUTOINCREMENT has
            # the same token numbers -- must not consume this delivery.
            raise ValueError(
                "offer delivery belongs to a different Arena directory library"
            )
        try:
            token = int(message["token"])
            delivery_id = str(message["delivery"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("offer delivery message is missing identity") from exc

        pid = os.getpid()
        thread_id = threading.get_ident()
        starttime = self._process_starttime(pid)
        extent: Extent | None = None

        with closing(self.connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                row = self._claim_row(db, token)
                if row is None:
                    raise KeyError(token)
                if int(row[6]) or int(row[5]):
                    raise ValueError(
                        "delivered claim is not an ordinary fixed claim"
                    )
                if db.execute(
                    "SELECT 1 FROM delta_runs WHERE id=1 LIMIT 1"
                ).fetchone() is not None or db.execute(
                    "SELECT 1 FROM delta_jobs WHERE id=1 LIMIT 1"
                ).fetchone() is not None:
                    raise Borrowed(
                        "Arena delta delivery operation is active"
                    )
                offer = db.execute(
                    "SELECT phase, lib_id FROM offer_borrows "
                    "WHERE delivery_id=?",
                    (delivery_id,),
                ).fetchone()
                if offer is None or str(offer[1]) != self._lib_id:
                    raise KeyError(delivery_id)
                if str(offer[0]) != "pending":
                    raise Borrowed(
                        f"delivery {delivery_id} for token {token} is not pending"
                    )
                if token in Mutation(db, self.blocks).active_borrow_tokens():
                    raise Borrowed(f"extent token {token} is already borrowed")

                updated = db.execute(
                    "UPDATE offer_borrows SET phase='taken', receiver_pid=?, "
                    "receiver_start=?, taken_at=? "
                    "WHERE delivery_id=? AND phase='pending'",
                    (pid, starttime, time.time(), delivery_id),
                )
                if updated.rowcount != 1:
                    raise Borrowed(
                        f"delivery {delivery_id} for token {token} was already taken"
                    )
                # The delivery id doubles as the lease id so the existing
                # PID-fenced lease reaping (now zombie-aware) covers a
                # receiver killed inside the context.
                db.execute(
                    "INSERT INTO borrow_leases(lease_id, token, pid, thread_id, "
                    "starttime, created_at) VALUES (?,?,?,?,?,?)",
                    (delivery_id, token, pid, thread_id, starttime, time.time()),
                )
                db.commit()
                extent = Extent(*row)
            except BaseException:
                db.rollback()
                raise

        assert extent is not None
        try:
            yield extent
        finally:
            try:
                with closing(self.connect()) as db:
                    db.execute(
                        "DELETE FROM offer_borrows WHERE delivery_id=?",
                        (delivery_id,),
                    )
                    db.execute(
                        "DELETE FROM borrow_leases WHERE lease_id=?",
                        (delivery_id,),
                    )
                    db.commit()
            except sqlite3.Error:
                # A dead/killed receiver leaves rows that the sweep and the
                # zombie-aware lease reaper clean on the next occupancy check.
                pass
            with self._offer_channels_lock:
                self._offer_channels.pop(delivery_id, None)

    # ------------------------------------------------------------------
    # Offline block-delta inventory, packing and crash-safe application.
    # ------------------------------------------------------------------

    def _require_delta_media(self) -> None:
        self._require_offerable_media()

    def _delta_stage_path(self) -> Path:
        # Store an absolute stage location in the journal so a recovery
        # process with the same catalog directory can find it even if its
        # working directory differs from the original caller's.
        return self.path.resolve().with_name(self.path.name + ".delta.stage")

    def _reap_delta_runs(self, db: sqlite3.Connection) -> None:
        rows = db.execute(
            "SELECT run_id, pid, starttime FROM delta_runs"
        ).fetchall()
        dead = [
            run_id
            for run_id, pid, starttime in rows
            if not Mutation.lease_is_alive(int(pid), 0, int(starttime or 0))
        ]
        if dead:
            db.executemany(
                "DELETE FROM delta_runs WHERE run_id=?",
                [(run_id,) for run_id in dead],
            )

    @contextmanager
    def _delta_section(self, operation: str) -> Iterator[None]:
        """Serialize one delta entry point and mark it for ``borrow``.

        The thread lock serializes calls on one Arena object; the maintenance
        SQLite lock serializes catalog/media mutations across processes.  A
        durable ``delta_runs`` row lets an ordinary borrow refuse to start
        while a delta call is in progress.
        """
        self._require_delta_media()
        with self._delta_thread_lock:
            with self._maintenance_lock(True):
                with closing(self.connect()) as db:
                    self._recover_delta_jobs(db)

                run_id = uuid.uuid4().hex
                pid = os.getpid()
                starttime = self._process_starttime(pid)
                with closing(self.connect()) as db:
                    try:
                        db.execute("BEGIN IMMEDIATE")
                        self._reap_delta_runs(db)
                        if db.execute(
                            "SELECT 1 FROM delta_runs WHERE id=1 LIMIT 1"
                        ).fetchone() is not None:
                            raise Borrowed("another delta operation is active")
                        mutation = Mutation(
                            db, self.blocks, history=self.history,
                            offer_sweep=self._sweep_offer_rows,
                        )
                        occupied = mutation.active_borrow_tokens()
                        occupied.update(self._sweep_offer_rows(db))
                        if occupied:
                            raise Borrowed(
                                "a borrow or exclusive delivery is active on "
                                "this Arena"
                            )
                        db.execute(
                            "INSERT INTO delta_runs(id, run_id, operation, pid, "
                            "starttime, created_at) VALUES (1, ?, ?, ?, ?, ?)",
                            (run_id, operation, pid, starttime, time.time()),
                        )
                        db.commit()
                    except BaseException:
                        db.rollback()
                        raise
                try:
                    yield
                finally:
                    try:
                        with closing(self.connect()) as db:
                            db.execute("DELETE FROM delta_runs WHERE id=1")
                            db.commit()
                    except sqlite3.Error:
                        # A killed process leaves the PID-fenced marker; the
                        # next delta section or Arena recovery reaps it.
                        pass

    def _delta_claims(self, tokens: list[int]) -> list[Extent]:
        self._require_delta_media()
        claims: list[Extent] = []
        with closing(self.connect()) as db:
            for token in tokens:
                row = self._claim_row(db, token)
                if row is None:
                    raise KeyError(token)
                extent = Extent(*row)
                if extent.managed or extent.movable:
                    raise ValueError(
                        "delta delivery supports only ordinary fixed claims"
                    )
                if (
                    type(extent.count) is not int
                    or not 1 <= extent.count <= self.blocks
                    or extent.start < 0
                    or extent.start + extent.count > self.blocks
                ):
                    raise ValueError("delta extent geometry is outside the medium")
                claims.append(extent)
        return claims

    def inventory(self, tokens: Any) -> tuple[tuple[str, ...], ...]:
        """Return SHA-256 digests for every block of the selected extents.

        The returned tuple follows ``tokens`` order; each inner tuple starts
        at that extent's current address and contains one lowercase hex
        digest per block.
        """
        requested = _normalise_delta_tokens(tokens)
        with self._delta_section("inventory"):
            claims = self._delta_claims(requested)
            groups: list[tuple[str, ...]] = []
            for extent in claims:
                group: list[str] = []
                for block_index in range(extent.count):
                    data = _read_exact(
                        self.media,
                        (extent.start + block_index) * BLOCK_SIZE,
                        BLOCK_SIZE,
                    )
                    group.append(_sha256_hex(data))
                groups.append(tuple(group))
            return tuple(groups)

    def pack_delta(
        self, tokens: Any, base: Any, path: str | os.PathLike[str]
    ) -> None:
        """Build a self-contained differential package at ``path``.

        ``base`` is the grouped receiver inventory.  The selected sender
        blocks in token/group order become the package target.  At most two
        target-unique contents may be absent from the base and at most two
        base-unique contents may disappear from the target.
        """
        requested = _normalise_delta_tokens(tokens)
        try:
            package_path = Path(os.fspath(path))
        except TypeError as exc:
            raise ValueError("delta package path must be a filesystem path") from exc

        with self._delta_section("pack"):
            claims = self._delta_claims(requested)
            group_counts = [extent.count for extent in claims]
            base_groups, base_flat = _normalise_delta_base(base, group_counts)
            base_index_by_digest: dict[str, int] = {}
            for index, digest in enumerate(base_flat):
                base_index_by_digest.setdefault(digest, index)

            target_blocks: list[bytes] = []
            target_digests: list[str] = []
            for extent in claims:
                for block_index in range(extent.count):
                    data = _read_exact(
                        self.media,
                        (extent.start + block_index) * BLOCK_SIZE,
                        BLOCK_SIZE,
                    )
                    target_blocks.append(data)
                    target_digests.append(_sha256_hex(data))

            references: list[tuple[str, int]] = []
            new_order: list[str] = []
            new_index: dict[str, int] = {}
            new_data: dict[str, bytes] = {}
            for digest, data in zip(target_digests, target_blocks):
                if digest in base_index_by_digest:
                    references.append(("b", base_index_by_digest[digest]))
                    continue
                if digest not in new_index:
                    if len(new_order) >= DELTA_MAX_NEW_KINDS:
                        raise NoSpace(
                            "a delta delivery may introduce at most two new "
                            "block contents"
                        )
                    index = len(new_order)
                    new_index[digest] = index
                    new_order.append(digest)
                    new_data[digest] = data
                references.append(("n", new_index[digest]))

            vanished = set(base_flat) - set(target_digests)
            if len(vanished) > DELTA_MAX_VANISHED_KINDS:
                raise NoSpace(
                    "a delta delivery may make at most two base block "
                    "contents disappear"
                )

            new_blocks = [new_data[digest] for digest in new_order]
            package = _build_delta_package(
                group_counts, base_groups, references, target_digests,
                new_order, new_blocks
            )
            if os.path.lexists(package_path):
                raise FileExistsError(os.fspath(package_path))
            _publish_delta_package(package_path, package)
        return None

    def apply_delta(self, tokens: Any, path: str | os.PathLike[str]) -> None:
        """Verify the receiver base and install a packaged delta target."""
        requested = _normalise_delta_tokens(tokens)
        try:
            package_path = Path(os.fspath(path))
        except TypeError as exc:
            raise ValueError("delta package path must be a filesystem path") from exc

        with self._delta_section("apply"):
            claims = self._delta_claims(requested)
            package = _read_delta_package(package_path)
            if list(package.groups) != [extent.count for extent in claims]:
                raise ValueError(
                    "delta package interval or block counts do not match tokens"
                )

            addresses = [
                extent.start + block_index
                for extent in claims
                for block_index in range(extent.count)
            ]
            current_blocks = [
                _read_exact(self.media, block * BLOCK_SIZE, BLOCK_SIZE)
                for block in addresses
            ]
            actual_digests = [_sha256_hex(block) for block in current_blocks]
            base_flat = tuple(digest for group in package.base for digest in group)

            # A completed delivery already has the target digests.  Check
            # this before the baseline so reapplying the same immutable
            # package is a read-only no-op.
            if actual_digests == list(package.target_hashes):
                return None

            if actual_digests != list(base_flat):
                raise DeltaBaseMismatch(
                    "one or more receiver blocks do not match the package base"
                )

            target_blocks: list[bytes] = []
            for reference, current in zip(package.target, current_blocks):
                kind, index = reference
                if kind == "b":
                    target_blocks.append(current[index])
                else:
                    target_blocks.append(package.new_blocks[index])

            dirty = [
                index
                for index, (current, target) in enumerate(
                    zip(current_blocks, target_blocks)
                )
                if current != target
            ]
            operations = self._plan_delta_operations(addresses, package, dirty)
            stage_path = self._delta_stage_path()
            job_id = self._persist_delta_job(
                requested, package_path, stage_path, operations
            )
            try:
                with closing(self.connect()) as db:
                    self._run_delta_operations(db, job_id, package, stage_path)
                    self._finish_delta_job(db, job_id, stage_path)
            except BaseException:
                # Keep the immutable package, journal and stage in place.  A
                # reopened Arena recovers the job; retrying this same call
                # first performs that forward recovery.
                raise
        return None

    @staticmethod
    def _plan_delta_operations(
        addresses: list[int], package: _DeltaPackage, dirty: list[int]
    ) -> list[dict[str, Any]]:
        """Build a restartable copy schedule using one 256 KiB stage block.

        Each dirty target slot is one install operation.  A reader that
        consumes a dirty source slot is ordered before the operation that
        overwrites that source.  Dependency cycles are broken by backing up
        one cycle block into the directory-local stage and reading that
        backup for the cycle's final install.
        """
        dirty_set = set(dirty)
        indegree = {index: 0 for index in dirty}
        for job_index in dirty:
            kind, source_index = package.target[job_index]
            if kind == "b" and source_index in dirty_set:
                # Edge job_index -> source_index: the reader must run before
                # the install that overwrites the source slot.
                indegree[source_index] += 1

        ready = [index for index in dirty if indegree[index] == 0]
        heapq.heapify(ready)
        ordered: list[int] = []
        while ready:
            job_index = heapq.heappop(ready)
            ordered.append(job_index)
            kind, source_index = package.target[job_index]
            if kind == "b" and source_index in dirty_set:
                indegree[source_index] -= 1
                if indegree[source_index] == 0:
                    heapq.heappush(ready, source_index)

        operations: list[dict[str, Any]] = []

        def install_operation(job_index: int, source: dict[str, Any]) -> None:
            operations.append({
                "src": source,
                "dst": {"loc": "media", "block": addresses[job_index]},
            })

        for job_index in ordered:
            kind, source_index = package.target[job_index]
            if kind == "b":
                source = {"loc": "media", "block": addresses[source_index]}
            else:
                source = {"loc": "new", "index": source_index}
            install_operation(job_index, source)

        remaining = dirty_set - set(ordered)
        visited: set[int] = set()
        for start in sorted(remaining):
            if start in visited:
                continue
            cycle: list[int] = []
            current = start
            while current not in visited:
                visited.add(current)
                cycle.append(current)
                kind, source_index = package.target[current]
                if kind != "b" or source_index not in dirty_set:
                    raise RuntimeError("internal delta cycle planning error")
                current = source_index

            cycle_head = cycle[0]
            operations.append({
                "src": {"loc": "media", "block": addresses[cycle_head]},
                "dst": {"loc": "stage"},
            })
            for position, job_index in enumerate(cycle):
                if position == len(cycle) - 1:
                    source = {"loc": "stage"}
                else:
                    source_index = package.target[job_index][1]
                    source = {
                        "loc": "media", "block": addresses[source_index]
                    }
                install_operation(job_index, source)

        return operations

    def _persist_delta_job(
        self,
        tokens: list[int],
        package_path: Path,
        stage_path: Path,
        operations: list[dict[str, Any]],
    ) -> str:
        job_id = uuid.uuid4().hex
        pid = os.getpid()
        starttime = self._process_starttime(pid)
        with closing(self.connect()) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                db.execute("DELETE FROM delta_ops WHERE job_id IN ("
                           "SELECT job_id FROM delta_jobs WHERE id=1)")
                db.execute("DELETE FROM delta_jobs WHERE id=1")
                db.execute(
                    "INSERT INTO delta_jobs(id, job_id, package_path, "
                    "tokens_json, stage_path, pid, starttime, created_at) "
                    "VALUES (1, ?, ?, ?, ?, ?, ?, ?)",
                    (job_id, os.fspath(package_path.resolve()),
                     json.dumps(tokens), os.fspath(stage_path),
                     pid, starttime, time.time()),
                )
                db.executemany(
                    "INSERT INTO delta_ops(job_id, seq, src_json, dst_json, "
                    "status) VALUES (?, ?, ?, ?, 0)",
                    [
                        (job_id, seq, json.dumps(op["src"], sort_keys=True),
                         json.dumps(op["dst"], sort_keys=True))
                        for seq, op in enumerate(operations)
                    ],
                )
                db.commit()
                db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except BaseException:
                db.rollback()
                raise
        return job_id

    def _delta_read_location(
        self,
        location: dict[str, Any],
        package: _DeltaPackage,
        stage_media: FileMedia | None,
    ) -> bytes:
        kind = location.get("loc")
        if kind == "media":
            return _read_exact(
                self.media, int(location["block"]) * BLOCK_SIZE, BLOCK_SIZE
            )
        if kind == "new":
            index = int(location["index"])
            if not 0 <= index < len(package.new_blocks):
                raise ValueError("delta new-block reference is out of range")
            return package.new_blocks[index]
        if kind == "stage":
            if stage_media is None:
                raise RuntimeError("delta stage medium is not open")
            return _read_exact(stage_media, 0, BLOCK_SIZE)
        raise ValueError("unsupported delta operation source")

    def _delta_write_location(
        self,
        location: dict[str, Any],
        data: bytes,
        stage_media: FileMedia | None,
    ) -> None:
        kind = location.get("loc")
        if kind == "media":
            _write_exact(
                self.media, int(location["block"]) * BLOCK_SIZE, data
            )
            self.media.sync()
        elif kind == "stage":
            if stage_media is None:
                raise RuntimeError("delta stage medium is not open")
            _write_exact(stage_media, 0, data)
            stage_media.sync()
        else:
            raise ValueError("unsupported delta operation destination")

    def _run_delta_operations(
        self,
        db: sqlite3.Connection,
        job_id: str,
        package: _DeltaPackage,
        stage_path: Path,
    ) -> None:
        rows = db.execute(
            "SELECT seq, src_json, dst_json, status FROM delta_ops "
            "WHERE job_id=? ORDER BY seq",
            (job_id,),
        ).fetchall()
        parsed_rows = [
            (seq, json.loads(src_json), json.loads(dst_json), int(status))
            for seq, src_json, dst_json, status in rows
        ]
        uses_stage = any(
            source.get("loc") == "stage" or destination.get("loc") == "stage"
            for _seq, source, destination, _status in parsed_rows
        )
        stage_media: FileMedia | None = None
        if uses_stage:
            stage_media = FileMedia(stage_path, 1)
        try:
            for seq, source, destination, status in parsed_rows:
                if status:
                    continue
                data = self._delta_read_location(source, package, stage_media)
                self._delta_write_location(destination, data, stage_media)
                db.execute(
                    "UPDATE delta_ops SET status=1 WHERE job_id=? AND seq=?",
                    (job_id, seq),
                )
                db.commit()
        finally:
            if stage_media is not None:
                stage_media.close()

    def _finish_delta_job(
        self, db: sqlite3.Connection, job_id: str, stage_path: Path
    ) -> None:
        # Every operation is durable and marked complete.  Remove the local
        # stage before committing the job deletion; a crash in that narrow
        # window is recovered by skipping all completed operations.
        try:
            stage_path.unlink()
        except FileNotFoundError:
            pass
        db.execute("DELETE FROM delta_ops WHERE job_id=?", (job_id,))
        db.execute("DELETE FROM delta_jobs WHERE id=1")
        db.execute("DELETE FROM delta_runs WHERE id=1")
        db.commit()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def _recover_delta_jobs(self, db: sqlite3.Connection) -> bool:
        row = db.execute(
            "SELECT job_id, package_path, stage_path FROM delta_jobs WHERE id=1"
        ).fetchone()
        if row is None:
            self._reap_delta_runs(db)
            db.commit()
            return False
        job_id, package_text, stage_text = row
        package = _read_delta_package(Path(package_text))
        stage_path = Path(stage_text)
        self._run_delta_operations(db, job_id, package, stage_path)
        try:
            stage_path.unlink()
        except FileNotFoundError:
            pass
        db.execute("DELETE FROM delta_ops WHERE job_id=?", (job_id,))
        db.execute("DELETE FROM delta_jobs WHERE id=1")
        db.execute("DELETE FROM delta_runs WHERE id=1")
        db.commit()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        return True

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
                mutation = Mutation(
                    db, self.blocks, history=self.history,
                    offer_sweep=self._sweep_offer_rows,
                )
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
            # A delta apply killed mid-write is rolled forward from its
            # immutable package and journal before ordinary reads can see a
            # torn selected block.
            self._recover_delta_jobs(db)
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
