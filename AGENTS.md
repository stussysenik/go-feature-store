# Agent Skills — Feature Store

## Build & Test Commands

```bash
# Always run with race detector
go test -race ./...

# Benchmark everything
go test -bench=. -benchmem ./...

# Profile CPU
go test -bench=. -cpuprofile=cpu.out ./pkg/engine
go tool pprof cpu.out

# Profile allocations
go test -bench=. -memprofile=mem.out ./pkg/engine
go tool pprof mem.out

# Profile mutex contention
go test -bench=. -mutexprofile=mutex.out ./pkg/engine
go tool pprof mutex.out

# Stress test concurrency
go test -race -count=100 ./pkg/engine

# Build
go build -o bin/featurestore ./cmd/featurestore

# Run
./bin/featurestore --shards=16 --wal-dir=/tmp/fs-wal --port=9090
```

## Lint & Format

```bash
gofmt -w .
goimports -w .
go vet ./...
staticcheck ./...  # if installed
```

## Project Structure

```
cmd/featurestore/     # main binary entrypoint
pkg/
  codec/             # binary encoding/decoding (varints, frame protocol)
  engine/            # core feature store (ring buffer, feature map, sliding windows)
  wal/               # write-ahead log (append, fsync, replay)
  server/            # TCP/gRPC server using raw binary frames
  shard/             # shard router and per-shard state
  pool/              # sync.Pool for buffer reuse
test/
  integration/       # end-to-end tests
  stress/            # load/stress scenarios
  fixtures/          # test data generators
```

## Commit Style

```
pkg/codec: implement varint encoding with continuation bits
pkg/engine: add lock-free feature map with atomic.Value
pkg/wal: add checksummed append-only log writer
```

## Issue Tracker

Local markdown issues in `issues/` directory.

## Domain Docs

- `CONTEXT.md` — domain language, concepts, architecture diagram
- `openspec/spec.md` — full technical specification
- `openspec/adr/` — architecture decision records
