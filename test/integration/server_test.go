package integration_test

import (
	"net"
	"testing"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/engine"
	"github.com/anomalyco/go-feature-store/pkg/server"
	"github.com/anomalyco/go-feature-store/pkg/shard"
	"github.com/anomalyco/go-feature-store/pkg/wal"
)

func setupFullStack(t *testing.T, nShards int) (*server.Server, *shard.Router, string) {
	t.Helper()
	dir := t.TempDir()
	r := shard.NewRouter(nShards)
	for i := 0; i < nShards; i++ {
		fm := engine.NewFeatureMap(65536)
		w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: i})
		if err != nil {
			t.Fatalf("NewWriter %d: %v", i, err)
		}
		if err := wal.ReplayFile(wal.FilePathFor(dir, i), func(e codec.Event) error {
			fm.Ingest(e)
			return nil
		}); err != nil {
			t.Fatalf("replay shard %d: %v", i, err)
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
	return srv, r, dir
}

func dialServer(t *testing.T, srv *server.Server) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return conn
}

func TestEndToEndIngestQuery(t *testing.T) {
	srv, _, _ := setupFullStack(t, 4)
	conn := dialServer(t, srv)
	defer conn.Close()

	buf := make([]byte, 8192)
	payload := make([]byte, 1024)

	now := time.Now().UnixNano()
	events := []codec.Event{
		{UserID: "user1", Action: "login", Value: 1.0, TS: now},
		{UserID: "user1", Action: "view", Value: 2.0, TS: now + 1},
		{UserID: "user1", Action: "click", Value: 3.0, TS: now + 2},
		{UserID: "user1", Action: "purchase", Value: 10.0, TS: now + 3},
	}

	for _, e := range events {
		n := codec.EncodeEvent(payload, e)
		if err := codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n]); err != nil {
			t.Fatalf("WriteFrame: %v", err)
		}
		frameType, _, err := codec.ReadFrame(conn, buf)
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		if frameType != codec.TypeAck {
			t.Fatalf("expected ACK, got 0x%02x", frameType)
		}
	}

	time.Sleep(100 * time.Millisecond)

	q := codec.Query{UserID: "user1", Window: codec.WindowDefault}
	n := codec.EncodeQuery(payload, q)
	if err := codec.WriteFrame(conn, buf, codec.TypeQuery, payload[:n]); err != nil {
		t.Fatalf("WriteFrame query: %v", err)
	}

	frameType, respPayload, err := codec.ReadFrame(conn, buf)
	if err != nil {
		t.Fatalf("ReadFrame response: %v", err)
	}
	if frameType != codec.TypeResponse {
		t.Fatalf("expected RESPONSE, got 0x%02x", frameType)
	}

	fv, _, err := codec.DecodeResponse(respPayload)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}

	if fv.UserID != "user1" {
		t.Errorf("UserID: got %q, want user1", fv.UserID)
	}
	if fv.SumValue10m != 16.0 {
		t.Errorf("SumValue10m: got %v, want 16.0", fv.SumValue10m)
	}
	if fv.CountActions1h != 4 {
		t.Errorf("CountActions1h: got %d, want 4", fv.CountActions1h)
	}
	if fv.LastEventTS != events[3].TS {
		t.Errorf("LastEventTS: got %d, want %d", fv.LastEventTS, events[3].TS)
	}
}

func TestEndToEndBatchIngest(t *testing.T) {
	srv, _, _ := setupFullStack(t, 4)
	conn := dialServer(t, srv)
	defer conn.Close()

	buf := make([]byte, 16384)
	payload := make([]byte, 4096)

	now := time.Now().UnixNano()
	events := []codec.Event{
		{UserID: "batch1", Action: "a", Value: 1.0, TS: now},
		{UserID: "batch1", Action: "b", Value: 2.0, TS: now + 1},
		{UserID: "batch2", Action: "c", Value: 3.0, TS: now + 2},
		{UserID: "batch2", Action: "d", Value: 4.0, TS: now + 3},
	}
	n := codec.EncodeBatchEvents(payload, events)
	if err := codec.WriteFrame(conn, buf, codec.TypeBatchEvent, payload[:n]); err != nil {
		t.Fatalf("WriteFrame batch: %v", err)
	}

	frameType, _, err := codec.ReadFrame(conn, buf)
	if err != nil {
		t.Fatalf("ReadFrame ack: %v", err)
	}
	if frameType != codec.TypeAck {
		t.Fatalf("expected ACK, got 0x%02x", frameType)
	}

	time.Sleep(100 * time.Millisecond)

	for _, uid := range []string{"batch1", "batch2"} {
		q := codec.Query{UserID: uid, Window: codec.WindowDefault}
		n := codec.EncodeQuery(payload, q)
		if err := codec.WriteFrame(conn, buf, codec.TypeQuery, payload[:n]); err != nil {
			t.Fatalf("WriteFrame query %s: %v", uid, err)
		}
		ft, resp, err := codec.ReadFrame(conn, buf)
		if err != nil {
			t.Fatalf("ReadFrame response %s: %v", uid, err)
		}
		if ft != codec.TypeResponse {
			t.Fatalf("expected RESPONSE for %s, got 0x%02x", uid, ft)
		}
		fv, _, err := codec.DecodeResponse(resp)
		if err != nil {
			t.Fatalf("DecodeResponse %s: %v", uid, err)
		}
		if fv.IsEmpty {
			t.Errorf("%s: expected non-empty", uid)
		}
	}
}

func TestEndToEndWALCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	r := shard.NewRouter(1)
	fm := engine.NewFeatureMap(65536)
	w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	if err := wal.ReplayFile(wal.FilePathFor(dir, 0), func(e codec.Event) error {
		fm.Ingest(e)
		return nil
	}); err != nil {
		t.Fatalf("replay: %v", err)
	}

	s := shard.NewShard(0, fm, w)
	r.Register(0, s)

	srv := server.New("127.0.0.1:0", r)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	now := time.Now().UnixNano()
	events := []codec.Event{
		{UserID: "crash_test", Action: "event", Value: 42.0, TS: now},
		{UserID: "crash_test", Action: "event", Value: 58.0, TS: now + 1},
	}
	buf := make([]byte, 8192)
	payload := make([]byte, 1024)
	for _, e := range events {
		n := codec.EncodeEvent(payload, e)
		if err := codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n]); err != nil {
			t.Fatalf("WriteFrame: %v", err)
		}
		codec.ReadFrame(conn, buf)
	}
	conn.Close()

	time.Sleep(200 * time.Millisecond)

	srv.Stop()
	s.Stop()
	w.Sync()
	w.Close()

	fm2 := engine.NewFeatureMap(65536)
	if err := wal.ReplayFile(wal.FilePathFor(dir, 0), func(e codec.Event) error {
		fm2.Ingest(e)
		return nil
	}); err != nil {
		t.Fatalf("ReplayFile after crash: %v", err)
	}

	fv := fm2.Get("crash_test")
	if fv == nil || fv.SumValue10m != 100.0 || fv.CountActions1h != 2 {
		t.Errorf("crash recovery mismatch: sum=%v count=%d", fv.SumValue10m, fv.CountActions1h)
	}
}
