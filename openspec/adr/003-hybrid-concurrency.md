# ADR-003: Hybrid Lock-Free Concurrency Model

**Status:** Accepted  
**Date:** 2026-05-08

## Context

The system must concurrently handle:
- High-throughput writes (event ingestion, 100k+ events/sec)
- High-throughput reads (feature vector queries, sub-5ms p99)
- Background pruning (sliding window decay)

The wrong concurrency model causes:
- Mutex contention → tail latency spikes
- Excessive allocations from copy-on-write at map granularity
- GC pressure under sustained load

Options considered:
- Single RWMutex protecting the entire feature map
- Sharded RWMutex (N shards, each with RWMutex)
- Lock-free reads via `atomic.Value` per user (with per-user copy-on-write)
- Full copy-on-write with `atomic.Value` on the entire map
- Lock-free concurrent map (like `sync.Map`)

## Decision

**Hybrid model: lock-free reads via `atomic.Value` per user, sharded write path.**

### Architecture

```
Read path (query):
  hash(UserID) → shard → featureMap.entries[UserID].Load() → FeatureVector
  Operations: 1 hash, 1 map lookup, 1 atomic pointer load
  Locks: 0

Write path (ingest):
  hash(UserID) → shard → enqueue to ring buffer → 
  copy FeatureVector → mutate copy → atomic.Store() → return old to pool
  Operations: 1 hash, 1 non-blocking enqueue, 1 copy, 1 atomic store
  Locks: 0 (lock-free SPSC ring buffer)
  Contention: only 2 concurrent writers to same UserID
```

### Why not sharded RWMutex

`RWMutex.RLock()` internally does:
1. `atomic.AddInt32(&rw.readerCount, 1)` — a contended atomic increment
2. If a writer is waiting, it blocks on a semaphore

At 100k concurrent reads/sec, the atomic increment on `readerCount` causes cache-line bouncing across cores. This shows up in p99 latency as "invisible" mutex overhead — you're not *waiting* for a lock, but you're *contending* on a cache line. `pprof -mutexprofile` doesn't even catch this because it's not a blocking mutex — it's a cache-coherency tax.

### Why not full-map copy-on-write

Copying the entire feature map per event allocates O(map_size) in the write path. For a map with 1M users, that's an allocation on every single event — GC nightmare.

### Why per-user copy-on-write works

- Copy is O(feature_vector_size) = ~100 bytes → fast, fits in L1 cache
- Only 2 writers to the same `user_id` ever contend — statistically negligible under uniform hashing
- Old feature vectors return to `sync.Pool` → zero allocation after warmup

## Consequences

- Per-user feature vectors must be immutable once stored; writers create a copy
- `sync.Pool` for FeatureVector structs must be tuned per shard
- Shard count must be configurable and benchmarked against core count
- Profile verification required: `pprof -mutexprofile` must show 0% contention in the read path
