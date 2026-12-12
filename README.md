# Durable scratch extent allocator

An experiment host assigns extents in a shared scratch address space. `Arena(path, blocks)` initializes the capacity. A write batch can reserve a contiguous span at a power-of-two alignment or release an existing claim. Every claim has a durable token. A release must match that claim, even if another claim now occupies the same address. `layout()` returns one ordered committed view. The SQLite WAL stores ownership metadata; clients manage actual block contents separately. Claims become authoritative when the batch exits successfully.

Python 3.11 with standard-library SQLite. The synthetic demo places two aligned claims, refuses six contiguous blocks despite nine free blocks, interrupts a child transaction, then reopens the arena and commits a replacement at block 4.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

## Shared media and online shrink

Pass a caller-owned media object implementing `size()`, `read_at(offset, size)`,
`write_at(offset, data)`, `sync()`, and `resize(size)`:

```python
arena = Arena(path, 18, media=media)
with arena.batch() as tx:
    movable = tx.reserve("analysis", 2, alignment=2, movable=True)

with arena.borrow(movable.token) as extent:
    media.write_at(extent.start * 256 * 1024, data)

arena.shrink(12)
```

Blocks are 256 KiB. Media mode accepts 1–64 blocks and at most six committed
movable extents. Fixed claims never move; a claim with an active
`Arena.borrow` is pinned at its current address. `shrink(target_blocks)`
finds an exhaustive aligned layout, relocates blocks through slots already
inside the medium, records a small SQLite operation journal, commits the new
catalog/capacity before truncating the media, and finishes journal recovery
when a new `Arena(..., media=...)` is opened. A stale `Extent` from before a
move is rejected by `release()` with `KeyError`; releasing a currently borrowed
claim raises `Borrowed`.

`FileMedia` is a small real-file implementation of the media protocol.
Without `media`, `Arena(path, blocks)` retains the original metadata-only
behavior.

## Exclusive borrow delivery over Unix sockets

A scheduler process can hand one already-committed ordinary **fixed** media
claim (a non-`movable`, non-`managed` claim on an `Arena` opened with a
medium of 1–64 256 KiB blocks) to a job process that is not ready yet.  The
delivery rides one caller-provided, connected `AF_UNIX SOCK_STREAM` socket;
the two ends are dedicated to this single delivery and the caller closes
them.  The library never passes the endpoint to another process.

```python
# Scheduler/dispatcher process:
sender_end, receiver_end = socket.socketpair()   # or an established pair
# ...give receiver_end to the job process by the caller's own fd hand-off...
arena.offer_borrow(claim.token, sender_end)      # returns None; occupancy durable

# Job process, later, on its own Arena opened against the same directory
# library and the same medium:
with job_arena.take_borrow(receiver_end) as extent:
    media.write_at(extent.start * 256 * 1024, payload)
    data = media.read_at(extent.start * 256 * 1024, 256 * 1024)
```

The wire frame is a length-prefixed JSON envelope carrying a durable
per-catalog library id, the delivery id, the token and the current
`Extent`.  The occupancy is a row in the shared SQLite catalog
(`offer_borrows` plus a receiver-fenced `borrow_leases` row once taken), so
it is visible to every process opening the same directory library:

- `offer_borrow` returns `None` only after the pending delivery is durable
  **and** the complete frame has been sent.  After that point the claim is
  occupied before the receiver has read anything, and the occupancy survives
  sudden exit of the sender.  A send that fails with `OSError` (for example
  `BrokenPipeError` to an already-closed receiver) rolls the row back, so a
  failed send leaves no occupancy.
- Unknown tokens raise `KeyError`; a metadata-only Arena, a block count
  outside 1–64, a `movable` or `managed` claim, or a malformed/foreign frame
  raise `ValueError`.  A delivery envelope whose catalog id differs from this
  Arena's directory library raises `ValueError` even when the other library
  has a claim with the same token number.  An empty channel whose peer has
  ended makes `take_borrow` raise `EOFError`.
- While a delivery is pending or taken, ordinary `Arena.borrow(token)`,
  another `offer_borrow(token, ...)` and a batch `release()` of that claim
  raise `Borrowed`; `layout()` still lists the claim and every other claim
  serves normally.  Each claim has at most one pending-or-taken delivery,
  and a delivery cannot be created while an ordinary `borrow` lease is active.
- The address is returned promptly without reopening the Arena or reaping a
  dead holder: exiting the `take_borrow` context (including via an
  exception) deletes the rows; a receiver closed before taking is detected
  by a peer-EOF probe on the sender channel and by a daemon watcher in the
  offering process; a receiver killed after taking leaves a PID-fenced lease
  that the next occupancy check reclaims, treating a killed-but-unreaped
  zombie (`/proc/<pid>/stat` state `Z`) as gone.  The next `release()` then
  succeeds and the address can be re-allocated to a new token at the same
  start.

`test_offer_borrow.py` contains the contract tests and the end-to-end
two-process acceptance (sender killed while the delivery is unread, a
disjoint one-block allocation plus borrow write/read under four seconds,
receiver take/write/read at the original address, SIGKILL of the receiver
left as a zombie, immediate release and same-address re-allocation with a
new token, and receiver-close-before-take release).

## Offline block-delta delivery

Two independent Arena/media workstations can exchange an updated ordered set
of one to six ordinary fixed media claims.  Each side uses its own catalog
and medium; the receiver never needs the sender's catalog or medium.

```python
# Receiver: ask for the current SHA-256 of every selected block.
base = receiver.inventory([token_a, token_b])
# base == ((hash_a0, ...), (hash_b0, ...)), in token/block delivery order.

# Sender: base is the tuple returned by the receiver; sender tokens name the
# source extents whose current blocks form the target in the same order.
sender.pack_delta([token_a, token_b], base, "/path/to/delta.pkg")

# Receiver: verify the baseline and install the target.
receiver.apply_delta([token_a, token_b], "/path/to/delta.pkg")
```

Blocks remain 256 KiB and media capacities remain 1–64 blocks with the
existing short-read/short-write conventions.  The three entry points validate
an ordered list of one to six distinct integer tokens; unknown tokens raise
`KeyError`, while duplicate tokens, `movable`/`managed` claims, metadata-only
Arenas, bad grouping counts/digests and other parameter errors raise
`ValueError`.  A package records the receiver baseline digests, target block
digests, a compact reference map and at most two complete new block contents.
Target blocks may refer to any matching baseline position, so blocks can be
reordered across extents and one old content can be reused in several target
positions.  Packing rejects more than two unique contents absent from the
base or more than two unique base contents that disappear from the target
with `NoSpace`; the generated package is at most 528 KiB.  An existing output
path raises `FileExistsError`, and a failed pack leaves no final package.

`apply_delta` first recognizes an already-installed target by its target
digests and returns `None` without media writes.  Otherwise it checks every
current block against the package baseline before creating a journal or
writing media; any mismatch raises `DeltaBaseMismatch` with zero media writes.
The catalog/token/owner/address/capacity rows are never changed and blocks
outside the selected extents are untouched.  The package is only read and
stays at its original path.

Application uses a small SQLite operation journal plus one 256 KiB
directory-local stage block when a reorder cycle needs a temporary copy.
Each block copy is durable and its journal status is committed before the
next operation.  If the receiving process dies mid-write, opening a new
`Arena` recovers the journal by completing the immutable package plan; the
reopened extents therefore expose either the complete old batch before
recovery or the complete new batch after recovery.  A leftover old-state
attempt can be retried with the same package.  The delta journal, run marker
and stage together add only a few hundred KiB in the catalog directory (the
acceptance budget is 1152 KiB including SQLite/WAL growth), excluding the
original medium and delivery package.  Reapplying a completed package performs
no medium writes.

`test_delta.py` covers the 16-block/two-five-block rearrangement acceptance,
package size, wrong-baseline rejection with a write-counting medium,
idempotent retry, validation, `FileExistsError`, the new-content budget, and
a subprocess killed after a partial block write followed by reopen,
full-block verification, original-token borrow and retry.

## Managed extents and frozen views

Pass a second, exactly five-block history medium alongside the primary one:

```python
arena = Arena(path, 18, media=media, history=history)
with arena.batch() as tx:
    a = tx.reserve("a", 1, managed=True)

arena.publish([(a.token, 0, data)])
view = arena.snapshot([a.token])
arena.read_block(a.token, 0)              # current
arena.read_block(a.token, 0, view=view)  # frozen at snapshot time
arena.drop_snapshot(view)
```

Managed extents are zero-filled at reservation, fixed in place, and at most
six may exist; they cannot be `movable`. Their bytes are library-owned:
`borrow()` raises `ManagedExtent` for them, and `shrink()` raises `Borrowed`
while any managed extent exists. `publish(edits)` takes one or two
`(token, block_index, data)` entries, validates the whole batch first, and
commits it atomically: a crash before the return leaves either the complete
old or the complete new state. `snapshot(tokens)` returns a durable view ID
that may be passed to other processes. At most two views are open; each view
freezes every block of the selected extents.

Current bytes live on the primary medium. The history medium holds staging
copies for an in-flight batch and copies of revisions that a view still pins
after they stopped being current; a crash resumes both through a small SQLite
journal. Publishing writes staged bytes, commits a catalog switch, then
installs at primary addresses, so a reader in another process always sees a
whole batch even while the writer is paused inside media I/O. A revision
retained by several views counts once against an old-version budget of three
blocks; the current revision never does, and a second commit of one block is
a new revision even with identical bytes. Exceeding the view or old-version
limit raises `NoSpace`; dropping a view releases its claims immediately. A
view is not closed by process exit, and a claim it still covers cannot be
released — `release()` raises `Borrowed`.

## Online replacement rebuild

`RebuildMedia(state_path, source, replacement)` wraps two caller-owned,
equal-size devices of 4–64 fixed 256 KiB blocks and presents the same media
protocol (`size()`, `read_at()`, `write_at()`, `sync()`, `resize()`). It lets a
job keep reading and writing the old device while a maintainer copies blocks
onto a same-capacity replacement:

```python
rebuild = RebuildMedia("rebuild.state", old_media, new_media)
while rebuild.copy_next():   # one smallest not-ready block per call
    pass
rebuild.promote()            # switch the durable service point to new_media
reopened = RebuildMedia("rebuild.state", None, new_media)  # replacement only
```

- Ordinary I/O is one intra-block byte interval; out-of-range or
  block-crossing intervals raise `ValueError`. Device reads and writes may
  be short; the wrapper completes the full interval and `write_at()` returns
  the requested byte count only after the bytes are durable.
- Before promotion every read is served from `source`. A write to a copied
  block durably invalidates that block's takeover progress and publishes a
  new block version after the source bytes are synced, so a stale
  replacement copy can never count as ready. `copy_next()` always selects the
  smallest block that is not ready, rewrites the whole block with short
  transfer retries, syncs the replacement, and only then commits `ready`.
- A copy parked inside a device write holds no state lock; other processes
  can read and write disjoint blocks and receive receipts, while `promote()`
  immediately raises `RebuildIncomplete` while any block is pending or still
  copying (also while a slow copy is paused). A maintainer killed after a
  short write leaves a `copying` claim and a possibly half-written
  replacement block; a new process opening the same `state_path` resumes
  `copy_next()`, rewrites that block wholesale, and finishes.
- `promote()` is atomic and idempotent; its success is durable across
  process reopen. After promotion every open object (including one created
  before the switch) and every new object routes I/O to the replacement, so
  the source may be disconnected. `RebuildMedia(state_path, None,
  replacement)` is valid only after promotion and raises
  `RebuildIncomplete` beforehand. A `resize()` other than the current fixed
  capacity raises `ValueError`.
- The state document plus its lock/temp files is a few KiB (well under
  128 KiB) and stores block status, versions and CRCs only — never device
  data. The job process can attach the rebuild medium to `Arena` and keep
  borrowing fixed extents at their addresses; `Arena` metadata stays in its
  own SQLite catalog.

## Checksum-guarded fixed media

`GuardedMedia(state_path, primary, redundancy)` protects a fixed-capacity
primary medium of an even number of 256 KiB blocks (4–64) against silent
bit rot while keeping every job address valid. Adjacent primary blocks form
one stripe; the redundancy medium holds one whole-block XOR parity block per
stripe plus two spare blocks that back the crash journal:

```python
guarded = GuardedMedia("guarded.state", primary_media, redundancy_media)
guarded.write_at(3 * 256 * 1024 + 512, payload)   # same media protocol
data = guarded.read_at(offset, length)
repaired = guarded.scrub(block_index)            # maintainer repair driver
```

- The first attach runs while the medium is stopped and its content is
  complete: the wrapper derives parity from the primary blocks and records a
  CRC32 for every primary block and every parity block. Later processes
  reopen with the same state path and the same two devices. Apart from
  faults, callers only mutate data through the wrapper while protected;
  plain `FileMedia` and fixed-extent `Arena.borrow()` usage is unchanged.
- Ordinary I/O is one intra-block byte interval; out-of-range or
  block-crossing intervals raise `ValueError`, and only an equal-size
  `resize()` is accepted. Device reads and writes may be short; the wrapper
  completes the full interval and `write_at()` returns the requested byte
  count only after the bytes are durable.
- When one primary block silently diverges from its committed CRC,
  `read_at()` reconstructs the committed bytes from the healthy partner
  block and the stripe parity without rewriting the primary device.
  `scrub(block_index)` returns `False` for a healthy block; for a damaged
  block it reconstructs the bytes, durably writes them back at the block's
  original address, and returns `True`. If both primary blocks of a stripe
  are corrupt, reads, writes and scrub raise `CorruptStripe`, touch neither
  device, and never block operations on the other stripes.
- Each write is crash atomic. Before any committed byte changes, the old
  block and old parity are staged in the two redundancy spare slots and the
  state document records a PID-fenced journal; parity is synced first, then
  the primary block, then the CRCs and journal release are committed. A
  process that exits before the write returns is rolled back to the complete
  old interval (or, when it died before staging finished, simply forgotten)
  on the next open, so a reopen always shows the complete old or complete
  new interval and the other block of the stripe keeps its last confirmed
  content. The redundancy device needs no external corruption protection;
  its interrupted writes are repaired from the journaled copies.
- Block locks serialize operations on one block while a stripe lock guards
  parity read-modify-write. A repair parked inside its primary write holds
  the block lock but not the stripe lock, so another attached process can
  write the healthy partner block, receive its receipt, and read the bytes
  back without waiting for the repair; operations on the block under repair
  wait. Repair and ordinary read/write results on one block are therefore
  explainable by a single ordering.
- The state document plus its lock and temp files stays well under
  128 KiB in total at all times and stores CRCs plus at most one journal
  descriptor — never device bytes.


