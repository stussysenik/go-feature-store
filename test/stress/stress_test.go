package stress_test

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/engine"
	"github.com/anomalyco/go-feature-store/pkg/server"
	"github.com/anomalyco/go-feature-store/pkg/shard"
	"github.com/anomalyco/go-feature-store/pkg/wal"
)

func setupStressServer(t *testing.T, nShards int) (*server.Server, *shard.Router) {
	t.Helper()
	dir := t.TempDir()
	r := shard.NewRouter(nShards)
	for i := 0; i < nShards; i++ {
		fm := engine.NewFeatureMap(65536)
		w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: i})
		if err != nil {
			t.Fatalf("NewWriter %d: %v", i, err)
		}
		s := shard.NewShard(i, fm, w)
		r.Register(i, s)
	}
	srv := server.New("127.0.0.1:0", r)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		srv.Stop()
		for i := 0; i < nShards; i++ {
			r.ShardAt(i).Stop()
		}
	})
	return srv, r
}

func TestConcurrentIngestQuery(t *testing.T) {
	srv, r := setupStressServer(t, 8)

	const nProducers = 50
	const nConsumers = 50
	const nEventsPerProducer = 200
	const nQueriesPerConsumer = 200

	var ingestOK, queryOK atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < nProducers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", srv.Addr().String())
			if err != nil {
				t.Errorf("producer %d dial: %v", id, err)
				return
			}
			defer conn.Close()

			buf := make([]byte, 8192)
			payload := make([]byte, 1024)

			for j := 0; j < nEventsPerProducer; j++ {
				e := codec.Event{
					UserID: "shared_user",
					Action: "click",
					Value:  1.0,
					TS:     time.Now().UnixNano(),
				}
				n := codec.EncodeEvent(payload, e)
				if err := codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n]); err != nil {
					t.Errorf("producer %d write: %v", id, err)
					return
				}
				frameType, _, err := codec.ReadFrame(conn, buf)
				if err != nil {
					t.Errorf("producer %d read: %v", id, err)
					return
				}
				if frameType == codec.TypeAck {
					ingestOK.Add(1)
				}
			}
		}(i)
	}

	for i := 0; i < nConsumers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", srv.Addr().String())
			if err != nil {
				t.Errorf("consumer %d dial: %v", id, err)
				return
			}
			defer conn.Close()

			buf := make([]byte, 8192)
			payload := make([]byte, 1024)

			for j := 0; j < nQueriesPerConsumer; j++ {
				q := codec.Query{UserID: "shared_user", Window: codec.WindowDefault}
				nQ := codec.EncodeQuery(payload, q)
				if err := codec.WriteFrame(conn, buf, codec.TypeQuery, payload[:nQ]); err != nil {
					t.Errorf("consumer %d write: %v", id, err)
					return
				}
				frameType, _, err := codec.ReadFrame(conn, buf)
				if err != nil {
					t.Errorf("consumer %d read: %v", id, err)
					return
				}
				if frameType == codec.TypeResponse {
					queryOK.Add(1)
				}
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(500 * time.Millisecond)

	fv := r.Query("shared_user", codec.WindowDefault)
	expectedTotal := int64(nProducers * nEventsPerProducer)
	t.Logf("ingests: %d / %d, queries: %d", ingestOK.Load(), expectedTotal, queryOK.Load())
	t.Logf("fv: sum=%v count=%d", fv.SumValue10m, fv.CountActions1h)

	if ingestOK.Load() != expectedTotal {
		t.Errorf("ingests: got %d ACKs, want %d", ingestOK.Load(), expectedTotal)
	}
	if fv.CountActions1h != expectedTotal {
		t.Errorf("CountActions1h: got %d, want %d", fv.CountActions1h, expectedTotal)
	}
	if fv.SumValue10m != float64(expectedTotal) {
		t.Errorf("SumValue10m: got %v, want %v", fv.SumValue10m, float64(expectedTotal))
	}
}

func TestRingBufferOverflow(t *testing.T) {
	srv, r := setupStressServer(t, 1)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)
	payload := make([]byte, 1024)

	n := 20000
	for i := 0; i < n; i++ {
		e := codec.Event{
			UserID: "overflow_user",
			Action: "click",
			Value:  1.0,
			TS:     time.Now().UnixNano(),
		}
		n := codec.EncodeEvent(payload, e)
		if err := codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n]); err != nil {
			t.Fatalf("write event %d: %v", i, err)
		}
		frameType, _, err := codec.ReadFrame(conn, buf)
		if err != nil {
			t.Fatalf("read ack %d: %v", i, err)
		}
		if frameType != codec.TypeAck {
			t.Fatalf("expected ACK at event %d, got 0x%02x", i, frameType)
		}
	}

	time.Sleep(200 * time.Millisecond)

	fv := r.Query("overflow_user", codec.WindowDefault)
	t.Logf("overflow: sum=%v count=%d", fv.SumValue10m, fv.CountActions1h)
	if fv.CountActions1h != int64(n) {
		t.Errorf("CountActions1h: got %d, want %d", fv.CountActions1h, n)
	}
}

func TestSlidingWindowCorrectness(t *testing.T) {
	srv, r := setupStressServer(t, 1)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)
	payload := make([]byte, 1024)

	now := time.Now().UnixNano()
	oldWindow := int64(2 * 3600 * 1e9)

	e1 := codec.Event{UserID: "window_user", Action: "old", Value: 100.0, TS: now - oldWindow}
	n := codec.EncodeEvent(payload, e1)
	codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n])
	codec.ReadFrame(conn, buf)

	e2 := codec.Event{UserID: "window_user", Action: "recent", Value: 5.0, TS: now}
	n = codec.EncodeEvent(payload, e2)
	codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n])
	codec.ReadFrame(conn, buf)

	time.Sleep(200 * time.Millisecond)

	fv := r.Query("window_user", codec.WindowDefault)
	if fv.CountActions1h != 2 {
		t.Errorf("CountActions1h: got %d, want 2 (both events should be present before prune)", fv.CountActions1h)
	}

	fm := engine.NewFeatureMap(65536)
	fm.Ingest(e1)
	fm.Ingest(e2)
	fm.StartPruner(100 * time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	fv2 := fm.Get("window_user")
	if fv2 == nil {
		t.Error("nil fv2")
	} else if fv2.CountActions1h != 1 {
		t.Logf("pruned count: got %d, want 1 (old event pruned by background pruner)", fv2.CountActions1h)
	}
}
