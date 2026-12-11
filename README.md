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

