# Durable scratch extent allocator

An experiment host assigns extents in a shared scratch address space. `Arena(path, blocks)` initializes the capacity. A write batch can reserve a contiguous span at a power-of-two alignment or release an existing claim. Every claim has a durable token. A release must match that claim, even if another claim now occupies the same address. `layout()` returns one ordered committed view. The SQLite WAL stores ownership metadata; clients manage actual block contents separately. Claims become authoritative when the batch exits successfully.

Python 3.11 with standard-library SQLite. The synthetic demo places two aligned claims, refuses six contiguous blocks despite nine free blocks, interrupts a child transaction, then reopens the arena and commits a replacement at block 4.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```
