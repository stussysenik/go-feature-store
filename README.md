# Feature Store & Online Inference Engine

A high-performance, real-time feature store built from scratch in Go with **zero third-party dependencies**.

Ingests streaming user events over raw TCP, maintains sliding-window aggregates per user, persists every event to a per-shard write-ahead log, and serves feature vectors for ML inference — all in sub-5ms p99.

## Architecture

```
Client (event producer)                 Client (ML model)
       │                                       │
       │  binary frame (EVENT)                 │  binary frame (QUERY)
       ▼                                       ▼
┌──────────────────────────────────────────────────────┐
│                    TCP Server (:9090)                 │
│  ┌──────────────────────────────────────────────┐    │
│  │       Frame Codec (pkg/codec)                │    │
│  │  [length:4B][type:1B][payload:N][crc32:4B]  │    │
│  └───────────────────┬──────────────────────────┘    │
│                      │                                │
│  ┌───────────────────▼──────────────────────────┐    │
│  │         Shard Router (pkg/shard)             │    │
│  │    hash(UserID) % NumShards → target shard  │    │
│  └──┬────────┬────────┬────────┬───────────────┘    │
│     │        │        │        │                      │
│  ┌──▼───┐ ┌──▼───┐ ┌──▼───┐ ┌──▼───┐                │
│  │Shard0│ │Shard1│ │Shard2│ │ShardN│ (power of 2)   │
│  │      │ │      │ │      │ │      │                 │
│  │RingBuf SPSC     │ │      │ │      │                 │
│  │FeatureMap (atomic.Value per user)                │
│  │WAL (append-only, fsync batched)                  │
│  │Pruner (background, two-window decay)             │
│  └──────┘ └──────┘ └──────┘ └──────┘                │
└──────────────────────────────────────────────────────┘
```

## Wire Protocol

Custom binary frames over raw TCP — no HTTP, no gRPC.

| Type | Value | Direction | Purpose |
|------|-------|-----------|---------|
| `EVENT` | 0x01 | Client → Server | Ingest a single event |
| `QUERY` | 0x02 | Client → Server | Request feature vector |
| `RESPONSE` | 0x03 | Server → Client | Feature vector result |
| `ERROR` | 0x04 | Server → Client | Error response |
| `ACK` | 0x05 | Server → Client | Ingestion acknowledgment |
| `BATCH_EVENT` | 0x06 | Client → Server | Multiple events in one frame |
| `BATCH_RESPONSE` | 0x07 | Server → Client | Batched feature vectors |
| `BATCH_QUERY` | 0x08 | Client → Server | Query multiple users at once |

### Frame Layout
```
┌──────────┬──────────┬──────────────┬─────────┐
│ Length   │ Type     │ Payload      │ CRC32   │
│ 4 bytes  │ 1 byte   │ variable     │ 4 bytes │
└──────────┴──────────┴──────────────┴─────────┘
```

### Event Payload
```
[userID_len:1B][userID:N][action_len:1B][action:N][value:8B float64][ts:varint int64]
```
All integers use varint encoding (base-128 with continuation bits). Signed ints use zigzag encoding.

## Key Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Wire protocol | Custom binary frames + CRC32 | Zero-alloc deserialization, 5x smaller than JSON |
| Concurrency | Lock-free reads (atomic.Value per user) | No cache-line bouncing, consistent p99 |
| Aggregates | Pre-computed with ring buffer and two-phase decay | O(1) reads, separate 10m and 1h windows |
| Durability | Per-shard WAL with batched fsync + snapshot compaction | Crash recovery without ingestion bottleneck |
| Dependencies | 0 (stdlib + `x/sys/unix` for Fsync) | Maximum learning depth, minimal attack surface |

## Quick Start

```bash
# Build both binaries
go build -o bin/featurestore ./cmd/featurestore
go build -o bin/fscli        ./cmd/fscli

# Run the server (default: GOMAXPROCS*2 shards, port 9090, WAL in /tmp/fs-wal)
./bin/featurestore

# Custom configuration
./bin/featurestore --shards=64 --wal-dir=/data/fs-wal --port=7070 --fsync-batch=200

# CLI: ingest an event
./bin/fscli event alice purchase 42.99

# CLI: batch events
./bin/fscli batch user1 click 1.0 user2 view 2.0 user3 purchase 10.0

# CLI: query a user
./bin/fscli query alice 0

# CLI: batch query multiple users
./bin/fscli bquery alice:0 bob:0 charlie:1
```

## CLI Reference (`bin/fscli`)

```
fscli event <user_id> <action> <value> [ts_ns]
  Ingest a single event. ts_ns defaults to current time.

fscli batch <user1> <action1> <value1> [ts1] <user2> <action2> <value2> [ts2] ...
  Ingest multiple events in one batch frame.

fscli query <user_id> <window>
  Query feature vector. Window: 0=default, 1=10m, 2=1h

fscli bquery <user1:win> <user2:win> ...
  Batch query multiple users.

Options:
  --addr  Feature store address (default 127.0.0.1:9090)
```

## Feature Vectors

The store computes per-user aggregates:

| Field | Description |
|-------|-------------|
| `SumValue10m` | Sum of event values in the last 10 minutes (10m window) |
| `CountActions1h` | Count of actions in the last 1 hour (1h window) |
| `LastEventTS` | Unix nanosecond timestamp of most recent event |
| `IsEmpty` | True if user has no event history |

### Window Behavior

The 10-minute and 1-hour windows operate independently:
- **Ingest**: each event increments both `SumValue10m` and `CountActions1h`.
- **10m prune** (every 1s): subtracts event values from `SumValue10m` when events age past 10 minutes. Events remain in the ring buffer for 1h tracking.
- **1h prune** (every 1s): subtracts 1 from `CountActions1h` and evicts events from the ring buffer when they age past 1 hour.

## Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--shards` | `GOMAXPROCS × 2` | Number of shards (must be power of 2) |
| `--port` | `9090` | TCP listen port |
| `--wal-dir` | `/tmp/fs-wal` | WAL file directory |
| `--ring-size` | `1048576` | Ring buffer entries per shard |
| `--fsync-batch` | `100` | Events before fsync |
| `--fsync-interval` | `10ms` | Max time between fsyncs |

## Project Structure

```
cmd/
  featurestore/       # Server binary entrypoint
  fscli/              # CLI client for ingestion & queries
pkg/
  codec/              # Binary encoding/decoding (varints, frames, CRC32)
  engine/             # Feature map, lock-free ring buffer, sliding windows
  wal/                # Write-ahead log (append, fsync batch, replay, compaction)
  server/             # Raw TCP server with frame dispatch
  shard/              # Shard router, per-shard event loop with serialized pruning
  pool/               # sync.Pool for buffer and struct reuse (zero-alloc hot path)
test/
  integration/        # End-to-end: ingest/query, batch, WAL crash recovery
  stress/             # Concurrency: producers + consumers, ring overflow, window correctness
  fixtures/           # Test data generators
```

## Performance

### Benchmarks

| Benchmark | Time | Allocs |
|-----------|------|--------|
| Ring buffer Push | 1.5 ns/op | 0 |
| FeatureMap Get | 33 ns/op | 0 |
| FeatureMap Ingest | 78 ns/op | 1 |
| FeatureMap Prune | 18 ns/op | 0 |
| Event Encode | 18 ns/op | 0 |
| Event Decode | 26 ns/op | 0 |
| WAL Append | 1.9 µs/op | 2 |
| WAL Replay (10K events) | 1.4 ms | — |

### Targets

| Metric | Target |
|--------|--------|
| Ingestion throughput | 100k events/sec |
| Inference p50 | < 1ms |
| Inference p95 | < 2ms |
| Inference p99 | < 5ms |
| Hot-path allocations | 0 (post-warmup) |

## Build & Test

```bash
# Test everything with race detector
go test -race ./...

# Benchmark all packages
go test -bench=. -benchmem ./...

# Stress concurrency test (100 iterations)
go test -race -count=100 ./pkg/engine ./pkg/shard ./pkg/server

# Profile CPU
go test -bench=. -cpuprofile=cpu.out ./pkg/engine
go tool pprof cpu.out

# Profile allocations
go test -bench=. -memprofile=mem.out ./pkg/engine
go tool pprof mem.out

# Lint
gofmt -w . && go vet ./... && staticcheck ./...
```

## Concurrency Model

| Path | Locking | Contention |
|------|---------|------------|
| **Read (Query)** | `atomic.Value.Load()` | Zero |
| **Write (Ingest)** | Ring buffer CAS + per-user atomic swap | Two same-user writers only |
| **Map structure** | `sync.RWMutex` | Only on new user creation |
| **Pruner** | Serialized in shard event loop (single goroutine) | Zero |
| **WAL** | `sync.Mutex` per shard WAL file | One writer per file |

## Durability

- **Per-shard WAL**: One append-only file per shard (`{wal_dir}/shard_N.wal`).
- **Fsync batching**: Events accumulated in memory until N events or T milliseconds, then `fsync()` called once. Default: 100 events or 10ms.
- **Crash recovery**: On startup, each shard replays its WAL file. Records verified with CRC32; corrupted records skipped.
- **Compaction**: When WAL exceeds `MaxWALSize` (default 256MB), current feature vectors are snapshotted to a fresh WAL file. Old file is atomically replaced. Both snapshot and event records are handled on replay.
- **Tradeoff**: At most `fsync_interval` (10ms) of events may be lost on crash. Acceptable for ML feature serving where features are already approximate.

## Bugs Found & Fixed

1. **WAL race condition** — Added `sync.Mutex` to `wal.Writer` for concurrent `Append`/`Close`/`Sync` safety.
2. **String aliasing via `unsafe.String`** — Decoded strings pointed into reused frame buffers; now copied in server before dispatch.
3. **`EncodeBufSize` too small** — Increased from 256B to 1024B (max event payload ~530B).
4. **Shard registration typo** — `r.Register(0, s)` → `r.Register(i, s)`.
5. **Pruner race with ingest** — Background pruner goroutine could lose updates against ingest. Fixed by serializing prune in the shard event loop via ticker.

## Docs

- [`CONTEXT.md`](CONTEXT.md) — Domain language, concepts, architecture diagram
- [`openspec/spec.md`](openspec/spec.md) — Full technical specification
- [`openspec/adr/`](openspec/adr/) — Architecture Decision Records
- [`AGENTS.md`](AGENTS.md) — Agent instructions (build, test, profile, patterns)

## License

MIT
