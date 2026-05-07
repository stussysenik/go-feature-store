# Domain Context — Feature Store

## Core Concepts

### Event

The atomic unit of ingestion. An Event represents a single user action in a real-time stream.

```
Event {
    UserID: string   // entity being tracked
    Action: string   // event type (purchase, click, view, token_use)
    Value:  float64  // numeric payload (amount, score, count)
    TS:     int64    // unix nanoseconds
}
```

### Feature Vector

The output of the store on query. A slice of `float64` values representing computed aggregates for a user at the current moment. An ML model consumes these as input features.

```
FeatureVector {
    UserID:             string
    SumValueLast10m:    float64    // sum of Value for events in last 10 minutes
    CountActionsLast1h: int64      // count of Action events in last 1 hour
    LastEventTS:        int64      // timestamp of most recent event
    // extensible — add derived features here
}
```

### Sliding Window

A time-bounded view over a user's event stream. Events older than the window duration are evicted. The window "slides" forward with time: each new event extends the leading edge, and a background pruner moves the trailing edge.

### Ring Buffer

A fixed-size circular array used to store events per user. When full, the oldest entry is overwritten. Used as the underlying storage for sliding window computation — the pruner scans from the head, and the ingester appends to the tail.

**Key invariant:** The ring buffer must be large enough to hold the maximum number of events that can fall within the largest defined window (1 hour) at peak ingest rate. Buffer size = `max_events_per_window * safety_factor`.

### Write-Ahead Log (WAL)

An append-only binary log that records every ingested event to durable storage before applying it to the in-memory state. Guarantees durability: on crash recovery, the system replays the WAL to rebuild the exact pre-crash state.

### Shard

A partition of the event space by user ID hash. Each shard owns:
- A ring buffer (SPSC queue for ingestion → pruner)
- A feature map (`map[string]*atomic.Value` pointing to `FeatureVector`)
- A WAL writer goroutine

Shards are independent — no cross-shard coordination. Shard count is a power of 2, set at startup.

### Zero-Allocation Path

Code that does not trigger heap allocations. In Go, this means:
- No `make()` or `new()` in the hot loop
- Pre-allocated slices/buffers from `sync.Pool`
- Stack-allocated structs (no pointers escaping to heap)
- Direct `[]byte` manipulation without `append()` growing

The ingestion hot path must be zero-allocation after warmup.

## Architecture Diagram

```
                    ┌──────────────────────────┐
                    │    gRPC / Raw TCP Server  │
                    │    (binary frame codec)   │
                    └──────────┬───────────────┘
                               │
                    ┌──────────▼───────────────┐
                    │    Shard Router           │
                    │    hash(UserID) % N       │
                    └──┬───────┬───────┬───────┘
                       │       │       │
              ┌────────▼─┐ ┌──▼──────┐ ┌▼────────┐
              │ Shard 0   │ │ Shard 1 │ │ Shard N │
              │           │ │    ...  │ │         │
              │ ┌───────┐ │ │         │ │         │
              │ │RingBuf│ │ │         │ │         │
              │ └───┬───┘ │ │         │ │         │
              │     │     │ │         │ │         │
              │ ┌───▼───┐ │ │         │ │         │
              │ │FeatMap│ │ │         │ │         │
              │ │atomics│ │ │         │ │         │
              │ └───┬───┘ │ │         │ │         │
              │     │     │ │         │ │         │
              │ ┌───▼───┐ │ │         │ │         │
              │ │  WAL  │ │ │         │ │         │
              │ └───────┘ │ │         │ │         │
              └───────────┘ └─────────┘ └─────────┘
```

## Concurrency Model

- **Read path (inference):** Lock-free. `atomic.Value.Load()` on the per-user `FeatureVector` pointer. Contention: zero.
- **Write path (ingestion):** 
  1. Event routed to shard via hash
  2. Enqueued into ring buffer (lock-free SPSC)
  3. WAL writer appends to file (single writer per shard, no contention)
  4. Feature map writer: Copy current FeatureVector, mutate, `atomic.Value.Store()`
- **Pruner:** Single goroutine per shard. Scans ring buffer head, subtracts expired events, updates feature map atomically.

## Performance Targets

| Metric | Target |
|--------|--------|
| Ingestion throughput | 100k events/sec |
| Inference p50 | < 1ms |
| Inference p95 | < 2ms |
| Inference p99 | < 5ms |
| WAL fsync interval | 10ms (batch) |
| Recovery time (1M events) | < 5s |
| Heap allocations in hot path | 0 (post-warmup) |
