# Feature Store — Technical Specification

> **Status:** Building  
> **Dependencies:** 0 (standard library + `golang.org/x/sys` for `unix.Fsync`)  
> **Target:** Sub-5ms p99 inference, 100k events/sec ingestion

---

## 1. System Architecture

### 1.1 Overview

The Feature Store is a standalone binary that accepts a stream of user events over a raw TCP connection using a custom binary frame protocol, maintains sliding-window aggregates in memory, persists every event to a write-ahead log for crash recovery, and serves feature vectors to ML models over the same TCP channel.

```
Client (event producer)                 Client (ML model)
       │                                       │
       │  binary frame (event)                 │  binary frame (query)
       ▼                                       ▼
┌─────────────────────────────────────────────────────┐
│                  TCP Server (:9090)                  │
│  ┌─────────────────────────────────────────────┐    │
│  │          Frame Codec (pkg/codec)             │    │
│  │  [length:4B][type:1B][payload:N][crc32:4B]  │    │
│  └──────────────┬──────────────────────────────┘    │
│                 │                                    │
│  ┌──────────────▼──────────────────────────────┐    │
│  │          Shard Router (pkg/shard)            │    │
│  │  hash(UserID) % NumShards → target shard    │    │
│  └──┬───────┬───────┬───────┬──────────────────┘    │
│     │       │       │       │                        │
│  ┌──▼──┐ ┌──▼──┐ ┌──▼──┐ ┌──▼──┐                   │
│  │Shard│ │Shard│ │Shard│ │Shard│  (N shards)        │
│  │  0  │ │  1  │ │  2  │ │ ... │                   │
│  │     │ │     │ │     │ │     │                    │
│  │ Ring Buffer (SPSC)     │ │     │                    │
│  │ Feature Map (atomic)   │ │     │                    │
│  │ WAL Writer (append)    │ │     │                    │
│  │ Pruner (background)    │ │     │                    │
│  └─────┘ └─────┘ └─────┘ └─────┘                   │
└─────────────────────────────────────────────────────┘
```

### 1.2 Component Responsibilities

| Component | Package | Purpose |
|-----------|---------|---------|
| Frame Codec | `pkg/codec` | Encode/decode binary frames with length prefix, type byte, CRC32 checksum |
| Shard Router | `pkg/shard` | Consistent hashing of UserID to shard index |
| Ring Buffer | `pkg/engine` | Lock-free SPSC queue; bounded event storage per shard |
| Feature Map | `pkg/engine` | `map[string]*atomic.Value` → per-user FeatureVector with lock-free reads |
| WAL | `pkg/wal` | Append-only binary log with fsync batching |
| Server | `pkg/server` | Raw TCP listener; dispatches frames to shard router |
| Object Pool | `pkg/pool` | `sync.Pool` for buffer reuse in hot paths |

---

## 2. Binary Encoding (pkg/codec)

### 2.1 Design Principles

- **Zero-alloc deserialization** — all data lands directly in pre-allocated structs
- **Compact on wire** — varint encoding for integers, no overhead for absent fields
- **Self-describing** — frame type byte disambiguates event vs query vs response
- **Error-detecting** — CRC32 checksum on every frame

### 2.2 Frame Layout

```
┌──────────────────────────────────────────────────────┐
│ Frame                                                │
├──────────┬──────────┬──────────────────┬─────────────┤
│ Length   │ Type     │ Payload          │ CRC32       │
│ (uint32) │ (uint8)  │ (variable)       │ (uint32)    │
│ 4 bytes  │ 1 byte   │ 0..N bytes       │ 4 bytes     │
└──────────┴──────────┴──────────────────┴─────────────┘
```

Length = size of Type + Payload + CRC32 (not including the Length field itself)

### 2.3 Frame Types

| Type | Value | Direction | Description |
|------|-------|-----------|-------------|
| `EVENT` | 0x01 | Client → Server | Ingest an event |
| `QUERY` | 0x02 | Client → Server | Request feature vector for a user |
| `RESPONSE` | 0x03 | Server → Client | Feature vector response |
| `ERROR` | 0x04 | Server → Client | Error response |
| `ACK` | 0x05 | Server → Client | Ingestion acknowledgment |
| `BATCH_EVENT` | 0x06 | Client → Server | Batched events in one frame |
| `BATCH_RESPONSE` | 0x07 | Server → Client | Batched feature vectors |

### 2.4 Event Payload Encoding

```
┌──────────────────┬──────────────────┬──────────────────┬──────────────────┐
│ Field            │ Wire Type        │ Size             │ Description      │
├──────────────────┼──────────────────┼──────────────────┼──────────────────┤
│ UserID Len       │ uint8            │ 1 byte           │ length of UserID │
│ UserID           │ UTF-8 bytes      │ 0..255 bytes     │ entity identifier│
│ Action Len       │ uint8            │ 1 byte           │ length of Action │
│ Action           │ UTF-8 bytes      │ 0..255 bytes     │ action type      │
│ Value            │ float64           │ 8 bytes          │ numeric payload  │
│ TS               │ varint (int64)    │ 1..10 bytes      │ unix ns since epoch│
└──────────────────┴──────────────────┴──────────────────┴──────────────────┘
```

### 2.5 Query Payload Encoding

```
┌──────────────────┬──────────────────┬──────────────────┐
│ Field            │ Wire Type        │ Size             │
├──────────────────┼──────────────────┼──────────────────┤
│ UserID Len       │ uint8            │ 1 byte           │
│ UserID           │ UTF-8 bytes      │ 0..255 bytes     │
│ Window           │ uint8            │ 1 byte           │
│                  │                  │ 0=default         │
│                  │                  │ 1=10m             │
│                  │                  │ 2=1h              │
└──────────────────┴──────────────────┴──────────────────┘
```

### 2.6 Response Payload Encoding

```
┌──────────────────┬──────────────────┬──────────────────┐
│ Field            │ Wire Type        │ Size             │
├──────────────────┼──────────────────┼──────────────────┤
│ UserID Len       │ uint8            │ 1 byte           │
│ UserID           │ UTF-8 bytes      │ 0..255 bytes     │
│ SumValue10m      │ float64           │ 8 bytes          │
│ CountActions1h   │ varint (int64)    │ 1..10 bytes      │
│ LastEventTS      │ varint (int64)    │ 1..10 bytes      │
│ IsEmpty          │ uint8            │ 1 byte           │
└──────────────────┴──────────────────┴──────────────────┘
```

### 2.7 Varint Encoding

Unsigned varint using base-128 with continuation bits (same as protobuf varint). Each byte uses 7 bits for data, MSB indicates more bytes follow.

```
func PutUvarint(buf []byte, x uint64) int {
    i := 0
    for x >= 0x80 {
        buf[i] = byte(x) | 0x80
        x >>= 7
        i++
    }
    buf[i] = byte(x)
    return i + 1
}
```

Signed integers (int64) use zigzag encoding: `uint64((i << 1) ^ (i >> 63))`

### 2.8 CRC32

IEEE 802.3 polynomial. Computed over Type + Payload. Verified by receiver before deserializing payload.

---

## 3. Write-Ahead Log (pkg/wal)

### 3.1 Design

One WAL file per shard: `{wal_dir}/shard_{N}.wal`

```
┌──────────┬──────────────┬──────────┬───────────┬──────────┐
│ Record                                               │
├──────────┼──────────────┼──────────┼───────────┼──────────┤
│ Magic    │ Payload Len  │ Payload  │ Timestamp │ CRC32    │
│ uint32   │ varint       │ variable │ int64     │ uint32   │
│ 4 bytes  │ 1..10 bytes  │ N bytes  │ 8 bytes   │ 4 bytes  │
└──────────┴──────────────┴──────────┴───────────┴──────────┘

Magic:  0xA1B2C3D4  (identifies start of valid record)
Payload: Encoded event (same format as §2.4 Event Payload)
Timestamp: Unix nanoseconds (for ordering verification on replay)
CRC32:   Over Payload + Timestamp
```

### 3.2 Write Path

1. Encode event to `[]byte` using frame payload encoding
2. Write record to WAL file
3. If `fsync_batch_count` events have accumulated OR `fsync_interval` has elapsed:
   - Call `unix.Fsync()` on file descriptor
   - Reset batch counter
4. Only after fsync returns, apply event to in-memory feature map

**Rationale:** The fsync-after-memory pattern is the standard durability guarantee: the WAL is the source of truth; memory is a cache. On crash, replay WAL to rebuild memory.

### 3.3 Replay Path (startup)

1. Open WAL file
2. Scan records sequentially:
   a. Read `magic` — if not 0xA1B2C3D4, skip to next magic (corruption recovery)
   b. Read `payload_len` (varint)
   c. Read `payload` (payload_len bytes)
   d. Read `timestamp` (8 bytes)
   e. Read `crc32` (4 bytes)
   f. Verify CRC32 — skip invalid record
   g. Decode payload → Event
   h. Apply event to feature map (skip ring buffer, direct apply)
3. After replay, start ingestion server

### 3.4 Compaction

When WAL file exceeds `max_wal_size`, trigger compaction:
1. Snapshot current feature map to new WAL file (compact representation)
2. Delete old WAL file
3. Continue appending to new WAL

### 3.5 Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `wal_dir` | `/tmp/fs-wal` | Directory for WAL files |
| `fsync_batch_count` | 100 | Events before fsync |
| `fsync_interval` | 10ms | Max time between fsyncs |
| `max_wal_size` | 256MB | File size before compaction |

---

## 4. Feature Map & Sliding Windows (pkg/engine)

### 4.1 Feature Map Structure

```go
type FeatureMap struct {
    entries map[string]*atomic.Value  // key: user_id, value: *FeatureVector
    rb      *RingBuffer               // per-shard ring buffer
    pool    sync.Pool                 // FeatureVector pool for zero-alloc
}
```

### 4.2 Feature Vector Structure

```go
type FeatureVector struct {
    UserID           string
    SumValue10m      float64
    CountActions1h   int64
    LastEventTS      int64
    // internal: event ring for decay computation
    events           *RingBuffer
}
```

### 4.3 Read Path (Query)

```
func (fm *FeatureMap) Get(userID string) *FeatureVector {
    entry, ok := fm.entries[userID]
    if !ok {
        return nil  // user has no events
    }
    val := entry.Load()
    if val == nil {
        return nil
    }
    // Return a copy of the feature vector (zero-alloc via pool)
    fv := fm.pool.Get().(*FeatureVector)
    copyFeatureVector(fv, val.(*FeatureVector))
    return fv
}
```

**Key property:** `atomic.Value.Load()` is a single pointer dereference. No locks. No contention. No GC pressure beyond the returned copy (which goes back to the pool).

### 4.4 Write Path (Ingest)

```
func (fm *FeatureMap) Ingest(event Event) {
    // 1. Append event to ring buffer
    fm.rb.Push(event)
    
    // 2. Get or create feature vector entry
    entry := fm.getOrCreateEntry(event.UserID)
    
    // 3. Copy current vector, mutate, atomic store
    old := entry.Load().(*FeatureVector)
    new := fm.pool.Get().(*FeatureVector)
    copyFeatureVector(new, old)
    
    new.SumValue10m += event.Value
    new.CountActions1h += 1
    new.LastEventTS = event.TS
    
    entry.Store(new)
    fm.pool.Put(old)  // return old vector to pool
}
```

**Key property:** The atomic swap is per-user. Two writers to different users never contend. Two writers to the same user_id is the only serialization point, which is statistically negligible under uniform hashing.

### 4.5 Sliding Window Pruning

A background goroutine per shard runs the pruner:

```
func (fm *FeatureMap) pruneLoop() {
    ticker := time.NewTicker(pruneInterval)
    for range ticker.C {
        now := time.Now().UnixNano()
        fm.rb.ScanAndPrune(func(event Event) bool {
            age := now - event.TS
            if age > windowsMaxAge {
                // Subtract expired event from aggregates
                entry := fm.entries[event.UserID]
                old := entry.Load().(*FeatureVector)
                new := fm.pool.Get().(*FeatureVector)
                copyFeatureVector(new, old)
                
                new.SumValue10m -= event.Value
                new.CountActions1h -= 1
                
                entry.Store(new)
                fm.pool.Put(old)
                return true // evict this event
            }
            return false // keep this event
        })
    }
}
```

### 4.6 Ring Buffer

Lock-free single-producer, single-consumer (SPSC) ring buffer.

```go
type RingBuffer struct {
    buf    []Event
    head   uint64  // consumer index (pruner)
    tail   uint64  // producer index (ingestion)
    mask   uint64  // len(buf) - 1 (must be power of 2)
}
```

Operations:
- `Push(Event)` — CAS on tail, write slot, advance tail
- `ScanAndPrune(func(Event) bool)` — walk from head to tail, evict matching events, advance head
- `Len()` — `tail - head`

**Size:** Must be >= `(max_events_per_second * max_window_seconds) * safety_factor`
For 1M events/sec over 1-hour window: `1,000,000 * 3600 * 1.5 = 5,400,000,000` entries → ~216GB at 40 bytes/Event. This is a per-shard calculation; with 64 shards, ~3.4GB per shard.

### 4.7 Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `window_10m_ns` | 600,000,000,000 | 10-minute window |
| `window_1h_ns` | 3,600,000,000,000 | 1-hour window |
| `prune_interval` | 1s | Pruner tick interval |
| `ring_buf_size` | 1,048,576 | Ring buffer entries per shard (power of 2) |

---

## 5. Shard Router (pkg/shard)

### 5.1 Hashing

```go
func Route(userID string, numShards int) int {
    h := fnv.New64a()
    h.Write([]byte(userID))
    return int(h.Sum64() % uint64(numShards))
}
```

FNV-64a is chosen for speed. It's not cryptographic but we don't need that — uniform distribution for load balancing is sufficient.

### 5.2 Shard State

```go
type Shard struct {
    id       int
    engine   *engine.FeatureMap
    wal      *wal.Writer
    events   chan Event      // ingestion channel
    queries  chan queryReq   // query channel
    done     chan struct{}
}
```

### 5.3 Shard Count

Shard count must be a power of 2 for fast modulo (`hash & (N-1)`). Default: `runtime.GOMAXPROCS(-1) * 2`.

---

## 6. Object Pool (pkg/pool)

### 6.1 Pooled Types

| Type | Pool | Size |
|------|------|------|
| `[]byte` | Frame buffer | 4KB |
| `[]byte` | Encode buffer | 256B |
| `FeatureVector` | Feature vector | struct size |
| `Event` | Event | struct size |

### 6.2 Usage Pattern

```go
var framePool = sync.Pool{
    New: func() any {
        buf := make([]byte, frameBufSize)
        return &buf
    },
}

func readFrame(conn net.Conn) (*[]byte, error) {
    bufPtr := framePool.Get().(*[]byte)
    buf := *bufPtr
    // read into buf from conn
    return bufPtr, nil
}

func releaseFrame(bufPtr *[]byte) {
    framePool.Put(bufPtr)
}
```

All hot-path allocations funnel through pools. After warmup, `alloc_space` in pprof should show 0 in the ingestion and query paths.

---

## 7. Server (pkg/server)

### 7.1 Raw TCP Protocol

No HTTP, no gRPC. Raw TCP with binary frames. One connection per client. Persistent.

### 7.2 Connection Lifecycle

```
Client                          Server
  │                               │
  │──── TCP connect ──────────────│
  │                               │
  │──── EVENT frame ──────────────│
  │──── EVENT frame ──────────────│
  │──── EVENT frame ──────────────│
  │                               │
  │<─── ACK frame ────────────────│
  │                               │
  │──── QUERY frame ──────────────│
  │<─── RESPONSE frame ───────────│
  │                               │
  │──── BATCH_EVENT frame ────────│
  │<─── ACK frame ────────────────│
  │                               │
  │──── TCP close ────────────────│
```

### 7.3 Frame Processing Loop

```go
func (s *Server) handleConn(conn net.Conn) {
    defer conn.Close()
    for {
        frame, err := codec.ReadFrame(conn)
        if err != nil {
            return
        }
        switch frame.Type {
        case codec.TypeEvent:
            event := codec.DecodeEvent(frame.Payload)
            s.router.Ingest(event)
            codec.WriteAck(conn)
        case codec.TypeBatchEvent:
            events := codec.DecodeBatchEvent(frame.Payload)
            for _, event := range events {
                s.router.Ingest(event)
            }
            codec.WriteAck(conn)
        case codec.TypeQuery:
            userID, window := codec.DecodeQuery(frame.Payload)
            fv := s.router.Query(userID, window)
            codec.WriteResponse(conn, fv)
        }
    }
}
```

### 7.4 Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `port` | 9090 | TCP listen port |
| `max_conns` | 10000 | Maximum concurrent connections |
| `read_timeout` | 30s | Idle connection timeout |
| `write_timeout` | 5s | Write deadline |

---

## 8. Configuration & Startup

### 8.1 CLI Flags

```
Usage: featurestore [flags]

Flags:
  --shards int        Number of shards (power of 2) (default GOMAXPROCS * 2)
  --port int          TCP listen port (default 9090)
  --wal-dir string    WAL directory (default "/tmp/fs-wal")
  --ring-size int     Ring buffer size per shard (default 1048576)
  --fsync-batch int   Events per fsync (default 100)
  --fsync-interval    Max time between fsyncs (default "10ms")
  --max-wal-size      Max WAL file size before compaction (default "256MB")
  --prune-interval    Pruner tick interval (default "1s")
```

### 8.2 Startup Sequence

1. Parse flags
2. Validate shard count is power of 2
3. Create WAL directory if not exists
4. Initialize shards (FeatureMap, RingBuffer, WAL writer)
5. For each shard: replay WAL into FeatureMap
6. Start pruner goroutine per shard
7. Start TCP listener
8. Accept connections

---

## 9. Performance SLOs & Verification

### 9.1 Benchmarks Required

| Benchmark | Metric | Target |
|-----------|--------|--------|
| `BenchmarkCodecEncode` | ns/op, allocs/op | < 100ns, 0 allocs |
| `BenchmarkCodecDecode` | ns/op, allocs/op | < 200ns, 0 allocs |
| `BenchmarkRingBufPush` | ns/op, allocs/op | < 50ns, 0 allocs |
| `BenchmarkFeatureMapGet` | ns/op, allocs/op | < 100ns, 0 allocs |
| `BenchmarkFeatureMapIngest` | ns/op, allocs/op | < 500ns, 0 allocs |
| `BenchmarkWALAppend` | ns/op, allocs/op | < 1us, 0 allocs |
| `BenchmarkWALReplay` | ns/op, allocs/op | < 500ns/event |
| `BenchmarkServerIngest` | ns/op, allocs/op | < 5us, 0 allocs |

### 9.2 Stress Tests Required

| Test | Description |
|------|-------------|
| `TestConcurrentIngestQuery` | 100 goroutines ingesting + 100 goroutines querying |
| `TestWALReplayCorrectness` | Ingest N events, crash, replay, verify feature map |
| `TestSlidingWindowCorrectness` | Ingest events at T+0, T+5m, T+15m, verify aggregates |
| `TestRingBufferOverflow` | Push beyond capacity, verify oldest evicted |
| `TestRaceDetectorClean` | `go test -race -count=100` must pass |

### 9.3 Profiling Gates

Before declaring any component "done":
1. `go test -bench=. -cpuprofile=cpu.out` — no unexpected hot spots
2. `go test -bench=. -memprofile=mem.out` — zero allocs in hot path
3. `go test -bench=. -mutexprofile=mutex.out` — zero contention in read path
4. `go test -race -count=100` — clean

---

## 10. Implementation Order

### Phase 1: Foundation
1. `pkg/codec` — varint encoding, frame layout, CRC32
2. `pkg/pool` — sync.Pool setup for buffers and structs
3. `pkg/engine` — Event, FeatureVector, RingBuffer types
4. Unit tests and benchmarks for all above

### Phase 2: Core Engine
5. `pkg/engine` — FeatureMap with mutex-protected reads/writes
6. Sliding window prune logic
7. `pkg/shard` — shard router
8. Integration tests for correctness

### Phase 3: Durability
9. `pkg/wal` — append, fsync batch, CRC32
10. WAL replay on startup
11. Crash recovery tests

### Phase 4: Lock-Free Upgrade
12. Replace mutex-protected FeatureMap with `atomic.Value` per-user
13. Implement SPSC ring buffer with atomics
14. Profile and verify lock contention is gone

### Phase 5: Server & Wire Protocol
15. `pkg/server` — TCP listener, frame dispatch
16. Binary frame protocol implementation
17. End-to-end integration tests

### Phase 6: Hardening
18. Stress tests at 100k events/sec
19. pprof profiling and optimization
20. GC tuning, sync.Pool verification

---

## 11. Dependencies

### 11.1 Allowed

| Package | Justification |
|---------|---------------|
| `golang.org/x/sys/unix` | `Fadvise()`, direct `Fsync()` on fd |

### 11.2 Banned

| Package | Reason |
|---------|--------|
| `encoding/json` | Not zero-alloc, too slow for hot path |
| `google.golang.org/protobuf` | Defeats "from scratch" learning goal |
| `google.golang.org/grpc` | Replaced by raw TCP binary frames |
| Any logging library | Use `log` from stdlib |
| Any metrics library | Hand-roll with atomics |
| Any ORM/database driver | We build the storage layer |

---

## 12. Open Questions

These will be resolved as ADRs during implementation:

1. Should the ring buffer store raw bytes or decoded Events? (Bytes = faster ingestion, Events = faster prune)
2. Should feature vectors be extensible (add new aggregates at runtime)?
3. Should the WAL support log rotation by time in addition to size?
4. Should the server support TLS or is raw TCP sufficient for demo purposes?
5. Should we implement a CLI client for interactive testing?
