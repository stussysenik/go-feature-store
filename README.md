# Feature Store & Online Inference Engine

A high-performance, real-time feature store built from scratch in Go with **zero third-party dependencies**.

Ingests streaming user events, maintains sliding-window aggregates, persists to a write-ahead log, and serves feature vectors for ML inference — all in sub-5ms p99.

## Architecture

```
Events (TCP binary frames)
    │
    ▼
┌─────────────┐     ┌──────────┐     ┌──────────┐
│ Frame Codec  │ ──► │  Shard   │ ──► │  WAL     │
│ (bin proto)  │     │  Router  │     │  (append)│
└─────────────┘     └────┬─────┘     └──────────┘
                         │
              ┌──────────┼──────────┐
              ▼          ▼          ▼
         ┌────────┐ ┌────────┐ ┌────────┐
         │ Shard 0│ │ Shard 1│ │ Shard N│
         │        │ │        │ │        │
         │ RingBuf│ │ RingBuf│ │ RingBuf│
         │ FeatMap│ │ FeatMap│ │ FeatMap│
         │ Pruner │ │ Pruner │ │ Pruner │
         └────────┘ └────────┘ └────────┘
```

## Key Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Wire protocol | Custom binary frames + CRC32 | Zero-alloc deserialization, 5x smaller than JSON |
| Concurrency | Lock-free reads (atomic.Value) | No cache-line bouncing, consistent p99 |
| Aggregates | Pre-computed with ring buffer decay | O(1) reads regardless of event volume |
| Durability | Per-shard WAL with batched fsync | Crash recovery without ingestion bottleneck |
| Dependencies | 0 (stdlib + `x/sys/unix` for Fsync) | Maximum learning depth, minimal attack surface |

## Quick Start

```bash
# Build
go build -o bin/featurestore ./cmd/featurestore

# Run (defaults: 16 shards, port 9090, WAL in /tmp/fs-wal)
./bin/featurestore

# Run with custom config
./bin/featurestore --shards=64 --wal-dir=/data/fs-wal --port=7070
```

## Performance Targets

| Metric | Target |
|--------|--------|
| Ingestion throughput | 100k events/sec |
| Inference p50 | < 1ms |
| Inference p95 | < 2ms |
| Inference p99 | < 5ms |
| Hot-path allocations | 0 (post-warmup) |

## Project Structure

```
cmd/featurestore/     # Main binary
pkg/
  codec/              # Binary encoding (varints, frames, CRC32)
  engine/             # Feature map, ring buffer, sliding windows
  wal/                # Write-ahead log (append, fsync, replay)
  server/             # TCP server, frame dispatch
  shard/              # Shard router, per-shard state
  pool/               # sync.Pool for buffer reuse
test/
  integration/        # End-to-end tests
  stress/             # Load/stress scenarios
  fixtures/           # Test data generators
```

## Docs

- [`CONTEXT.md`](CONTEXT.md) — Domain language, concepts, architecture
- [`openspec/spec.md`](openspec/spec.md) — Full technical specification
- [`openspec/adr/`](openspec/adr/) — Architecture Decision Records
- [`AGENTS.md`](AGENTS.md) — Agent instructions (build, test, profile)

## License

MIT
