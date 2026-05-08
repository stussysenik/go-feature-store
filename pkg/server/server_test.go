package server_test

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

func setupServer(t *testing.T, nShards int) (*server.Server, *shard.Router) {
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

func TestServerEventAck(t *testing.T) {
	srv, _ := setupServer(t, 1)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)

	event := codec.Event{UserID: "alice", Action: "click", Value: 10.0, TS: 12345}
	payload := make([]byte, 512)
	n := codec.EncodeEvent(payload, event)
	if err := codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n]); err != nil {
		t.Fatalf("WriteFrame event: %v", err)
	}

	frameType, ackPayload, err := codec.ReadFrame(conn, buf)
	if err != nil {
		t.Fatalf("ReadFrame ack: %v", err)
	}
	if frameType != codec.TypeAck {
		t.Errorf("expected ACK (0x05), got 0x%02x", frameType)
	}
	_ = ackPayload
}

func TestServerQueryResponse(t *testing.T) {
	srv, r := setupServer(t, 1)

	time.Sleep(50 * time.Millisecond)

	r.Ingest(codec.Event{UserID: "bob", Action: "view", Value: 7.0, TS: 200})
	r.Ingest(codec.Event{UserID: "bob", Action: "click", Value: 3.0, TS: 300})
	time.Sleep(50 * time.Millisecond)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)

	query := codec.Query{UserID: "bob", Window: codec.WindowDefault}
	payload := make([]byte, 512)
	n := codec.EncodeQuery(payload, query)
	if err := codec.WriteFrame(conn, buf, codec.TypeQuery, payload[:n]); err != nil {
		t.Fatalf("WriteFrame query: %v", err)
	}

	frameType, respPayload, err := codec.ReadFrame(conn, buf)
	if err != nil {
		t.Fatalf("ReadFrame response: %v", err)
	}
	if frameType != codec.TypeResponse {
		t.Errorf("expected RESPONSE (0x03), got 0x%02x", frameType)
	}

	fv, n, err := codec.DecodeResponse(respPayload)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	_ = n

	if fv.UserID != "bob" {
		t.Errorf("UserID: got %q, want bob", fv.UserID)
	}
	if fv.SumValue10m != 10.0 {
		t.Errorf("SumValue10m: got %v, want 10.0", fv.SumValue10m)
	}
	if fv.CountActions1h != 2 {
		t.Errorf("CountActions1h: got %d, want 2", fv.CountActions1h)
	}
	if fv.LastEventTS != 300 {
		t.Errorf("LastEventTS: got %d, want 300", fv.LastEventTS)
	}
	if fv.IsEmpty {
		t.Error("IsEmpty should be false")
	}
}

func TestServerQueryMissingUser(t *testing.T) {
	srv, _ := setupServer(t, 1)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)

	query := codec.Query{UserID: "nobody", Window: codec.WindowDefault}
	payload := make([]byte, 512)
	n := codec.EncodeQuery(payload, query)
	if err := codec.WriteFrame(conn, buf, codec.TypeQuery, payload[:n]); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}

	frameType, respPayload, err := codec.ReadFrame(conn, buf)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if frameType != codec.TypeResponse {
		t.Errorf("expected RESPONSE, got 0x%02x", frameType)
	}

	fv, _, err := codec.DecodeResponse(respPayload)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	if !fv.IsEmpty {
		t.Error("expected IsEmpty=true for missing user")
	}
}

func TestServerBatchEvent(t *testing.T) {
	srv, r := setupServer(t, 1)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)
	payload := make([]byte, 4096)

	events := []codec.Event{
		{UserID: "batch_user", Action: "a", Value: 1.0, TS: 1},
		{UserID: "batch_user", Action: "b", Value: 2.0, TS: 2},
		{UserID: "batch_user", Action: "c", Value: 3.0, TS: 3},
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
		t.Errorf("expected ACK, got 0x%02x", frameType)
	}

	time.Sleep(100 * time.Millisecond)
	fv := r.Query("batch_user", codec.WindowDefault)
	if fv.SumValue10m != 6.0 || fv.CountActions1h != 3 {
		t.Errorf("batch ingest mismatch: sum=%v count=%d", fv.SumValue10m, fv.CountActions1h)
	}
}

func TestServerBatchQuery(t *testing.T) {
	srv, r := setupServer(t, 2)

	time.Sleep(50 * time.Millisecond)

	r.Ingest(codec.Event{UserID: "alice", Action: "click", Value: 5.0, TS: 100})
	r.Ingest(codec.Event{UserID: "bob", Action: "view", Value: 3.0, TS: 200})
	r.Ingest(codec.Event{UserID: "charlie", Action: "purchase", Value: 10.0, TS: 300})
	time.Sleep(100 * time.Millisecond)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)
	payload := make([]byte, 4096)

	queries := []codec.Query{
		{UserID: "alice", Window: codec.WindowDefault},
		{UserID: "bob", Window: codec.WindowDefault},
		{UserID: "nobody", Window: codec.WindowDefault},
	}
	n := codec.EncodeBatchQuery(payload, queries)
	if err := codec.WriteFrame(conn, buf, codec.TypeBatchQuery, payload[:n]); err != nil {
		t.Fatalf("WriteFrame batch query: %v", err)
	}

	frameType, respPayload, err := codec.ReadFrame(conn, buf)
	if err != nil {
		t.Fatalf("ReadFrame batch response: %v", err)
	}
	if frameType != codec.TypeBatchResponse {
		t.Fatalf("expected BATCH_RESPONSE, got 0x%02x", frameType)
	}

	fvs, err := codec.DecodeBatchResponses(respPayload)
	if err != nil {
		t.Fatalf("DecodeBatchResponses: %v", err)
	}
	if len(fvs) != 3 {
		t.Fatalf("expected 3 responses, got %d", len(fvs))
	}
	if fvs[0].UserID != "alice" || fvs[0].SumValue10m != 5.0 || fvs[0].CountActions1h != 1 {
		t.Errorf("alice: got sum=%v count=%d", fvs[0].SumValue10m, fvs[0].CountActions1h)
	}
	if fvs[1].UserID != "bob" || fvs[1].SumValue10m != 3.0 || fvs[1].CountActions1h != 1 {
		t.Errorf("bob: got sum=%v count=%d", fvs[1].SumValue10m, fvs[1].CountActions1h)
	}
	if !fvs[2].IsEmpty {
		t.Error("nobody should be empty")
	}
}

func TestServerErrorOnBadFrame(t *testing.T) {
	srv, _ := setupServer(t, 1)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)

	payload := []byte("test")
	n := codec.EncodeFrame(buf, 0xFF, payload)
	conn.Write(buf[:n])

	frameType, _, err := codec.ReadFrame(conn, buf)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if frameType != codec.TypeError {
		t.Errorf("expected ERROR frame, got 0x%02x", frameType)
	}
}

func TestServerMultiShardRouting(t *testing.T) {
	srv, r := setupServer(t, 4)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)
	payload := make([]byte, 512)

	events := []codec.Event{
		{UserID: "alice", Action: "click", Value: 5.0, TS: 100},
		{UserID: "bob", Action: "view", Value: 3.0, TS: 200},
		{UserID: "charlie", Action: "purchase", Value: 10.0, TS: 300},
		{UserID: "diana", Action: "click", Value: 1.0, TS: 400},
	}

	for _, e := range events {
		n := codec.EncodeEvent(payload, e)
		if err := codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n]); err != nil {
			t.Fatalf("WriteFrame: %v", err)
		}
		iframeType, _, err := codec.ReadFrame(conn, buf)
		if err != nil {
			t.Fatalf("ReadFrame ack: %v", err)
		}
		if iframeType != codec.TypeAck {
			t.Errorf("expected ACK, got 0x%02x", iframeType)
		}
	}

	time.Sleep(200 * time.Millisecond)

	for _, e := range events {
		fv := r.Query(e.UserID, codec.WindowDefault)
		if fv == nil || fv.IsEmpty || fv.CountActions1h != 1 {
			t.Errorf("%s: expected count=1, got %+v", e.UserID, fv)
		}
	}
}

func TestServerConcurrentConnections(t *testing.T) {
	srv, r := setupServer(t, 4)

	const nConns = 10
	const nEvents = 100

	done := make(chan struct{}, nConns)
	for i := 0; i < nConns; i++ {
		go func(connID int) {
			defer func() { done <- struct{}{} }()

			conn, err := net.Dial("tcp", srv.Addr().String())
			if err != nil {
				t.Errorf("conn %d dial: %v", connID, err)
				return
			}
			defer conn.Close()

			buf := make([]byte, 8192)
			payload := make([]byte, 512)

			for j := 0; j < nEvents; j++ {
				e := codec.Event{
					UserID: "concurrent",
					Action: "event",
					Value:  1.0,
					TS:     int64(j),
				}
				n := codec.EncodeEvent(payload, e)
				if err := codec.WriteFrame(conn, buf, codec.TypeEvent, payload[:n]); err != nil {
					t.Errorf("conn %d event %d write: %v", connID, j, err)
					return
				}
				frameType, _, err := codec.ReadFrame(conn, buf)
				if err != nil {
					t.Errorf("conn %d event %d read: %v", connID, j, err)
					return
				}
				if frameType != codec.TypeAck {
					t.Errorf("conn %d event %d: expected ACK, got 0x%02x", connID, j, frameType)
				}
			}
		}(i)
	}

	for i := 0; i < nConns; i++ {
		<-done
	}

	time.Sleep(200 * time.Millisecond)
	fv := r.Query("concurrent", codec.WindowDefault)
	expected := int64(nConns * nEvents)
	if fv.CountActions1h != expected {
		t.Errorf("CountActions1h: got %d, want %d", fv.CountActions1h, expected)
	}
}
