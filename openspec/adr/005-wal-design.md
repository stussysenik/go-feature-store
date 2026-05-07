# ADR-005: Per-Shard WAL with Batched Fsync

**Status:** Accepted  
**Date:** 2026-05-08

## Context

The system must survive crashes without losing events. The write-ahead log (WAL) guarantees that every accepted event is durable before the system acknowledges it.

Options:
- Single WAL file with mutex (simpler, sequential)
- Per-shard WAL files (parallel, no contention)
- In-memory only with periodic snapshots (no WAL)

## Decision

**Per-shard WAL files with batched fsync.**

### Design

```
wal_dir/
  shard_0.wal    ← append-only, written by shard-0's WAL goroutine
  shard_1.wal    ← append-only, written by shard-1's WAL goroutine
  ...
  shard_N.wal
```

No contention: each shard's WAL writer is the sole writer to its file.

### Record format

```
[magic:4B][payload_len:varint][payload:N][ts:8B][crc32:4B]
```

- `magic` = `0xA1B2C3D4` — identifies valid record starts (corruption recovery)
- `payload_len` = varint — enables skipping corrupted records
- `payload` = binary encoded event (same format as wire protocol)
- `ts` = unix nanoseconds — for ordering verification
- `crc32` = IEEE 802.3 — validates payload + ts

### Fsync batching

`fsync()` per event is too slow (~1ms per call on spinning disk, ~0.1ms on SSD). At 100k events/sec, that's 100 seconds of fsync time per second — impossible.

Batching: accumulate events in the WAL writer goroutine, then fsync when either:
- `fsync_batch_count` events have been written, OR
- `fsync_interval` has elapsed since last fsync

Default: 100 events or 10ms, whichever comes first.

**Tradeoff:** Up to `fsync_interval` milliseconds of events may be lost on crash. This is the standard durability/batching tradeoff. For most ML feature store use cases, 10ms of data loss is acceptable (the model doesn't need perfect consistency on stale features).

### Replay algorithm

```
for each shard:
  open shard_N.wal
  offset = 0
  while offset < file_size:
    read magic at offset
    if magic != 0xA1B2C3D4:
      scan forward for next magic (corruption recovery)
      continue
    read payload_len (varint)
    if offset + payload_len + 12 > file_size:
      break  // partial write at end
    read payload (payload_len bytes)
    read ts (8 bytes)
    read crc32 (4 bytes)
    if compute_crc32(payload, ts) != crc32:
      scan forward for next magic
      continue
    decode event from payload
    apply event to feature map (direct apply, skip ring buffer)
```

### Compaction

When WAL exceeds `max_wal_size`:
1. Snapshot current feature map as compact WAL segment
2. Truncate old WAL
3. Continue appending

This keeps replay time bounded.

## Consequences

- One file descriptor per shard (N shards = N FDs). Must ensure `ulimit -n` accommodates.
- Fsync batching means at-most-10ms data loss window after crash — documented SLO
- WAL replay is sequential — O(file_size) — acceptable for restart, not for live recovery
- Compaction requires a brief write stall — acceptable for periodic maintenance
