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
