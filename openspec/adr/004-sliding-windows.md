# ADR-004: Pre-Aggregated Sliding Windows with Ring Buffer Decay

**Status:** Accepted  
**Date:** 2026-05-08

## Context

The sliding window engine must compute:
- `sum_value_last_10m`
- `count_actions_last_1h`

With sub-2ms p95 read latency and 100k events/sec ingest throughput.

Three design approaches exist:
- **Event-store**: Keep raw events, compute aggregates on read
- **Pre-aggregated**: Maintain running aggregates, subtract on decay
- **Tumbling buckets**: Fixed-time buckets, sum relevant buckets

## Decision

**Pre-aggregated approach with ring buffer decay.**

### Data Flow

```
Ingest event (value=5.0, ts=now):
  ringBuf.Push(event)                      // store for decay
  fv.SumValue10m += 5.0                    // update aggregate
  fv.CountActions1h += 1
  fv.LastEventTS = now
  atomic.Store(fv)                         // publish for readers

Pruner (every 1s):
  now = time.Now()
  for each event in ringBuf from head:
    if (now - event.ts) > window_duration:
      fv.SumValue10m -= event.value        // subtract decayed event
      fv.CountActions1h -= 1
      ringBuf.AdvanceHead()                // evict
    else:
      break                                 // ring is time-ordered
```

### Why event-store is wrong

Computing aggregates on read requires scanning all events in the window. For a user with 10k events in the last hour, a single query would iterate 10k entries — O(window_size). p99 latency would be proportional to the user's activity level. Unpredictable and violates SLOs.

### Why pre-aggregation works

Read is O(1): one map lookup + one atomic load. Latency is constant regardless of event volume. This is the pattern used by Flink, Kafka Streams, and Spark Structured Streaming.

### Why ring buffer for decay

The ring buffer stores raw events in time order. The pruner scans from the head (oldest), subtracting expired events from aggregates, then advances the head. Because events are ingested in time order, the pruner only scans until it hits a non-expired event — amortized O(1) per prune cycle.

**Key invariant:** Events are always ingested with monotonically increasing timestamps. Out-of-order events (late arrivals) are dropped or handled as a separate path (future ADR).

### Buffer sizing

```
buffer_size = (max_ingest_rate * max_window_duration) * safety_factor
            = (100,000 * 3600) * 1.5
            = 540,000,000 entries  (global)
            = 540,000,000 / 64     (per shard, 64 shards)
            ≈ 8,437,500 entries
            ≈ 337MB per shard (at 40 bytes/Event)
```

## Consequences

- Ring buffer must be large enough to hold an entire window's worth of events
- Pruner must run frequently enough to prevent buffer overflow
- Out-of-order events break the time-ordered invariant — handled by a separate "late arrival" buffer (future work)
- Aggregate drift on crash recovery: after WAL replay, aggregates are rebuilt exactly → no drift
