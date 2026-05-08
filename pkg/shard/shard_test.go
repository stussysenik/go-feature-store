package shard_test

import (
	"math/rand"
	"testing"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/engine"
	"github.com/anomalyco/go-feature-store/pkg/shard"
	"github.com/anomalyco/go-feature-store/pkg/wal"
)

func newTestShard(t *testing.T, id int, dir string) *shard.Shard {
	t.Helper()
	fm := engine.NewFeatureMap(65536)
	w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: id})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	s := shard.NewShard(id, fm, w)
	t.Cleanup(func() {
		s.Stop()
		w.Close()
	})
	return s
}

func TestShardIngestAndQuery(t *testing.T) {
	dir := t.TempDir()
	s := newTestShard(t, 0, dir)

	events := []codec.Event{
		{UserID: "alice", Action: "click", Value: 5.0, TS: 100},
		{UserID: "alice", Action: "view", Value: 3.0, TS: 200},
		{UserID: "alice", Action: "purchase", Value: 2.0, TS: 300},
	}

	for _, e := range events {
		s.Ingest(e)
	}
	time.Sleep(50 * time.Millisecond)

	fv := s.Query("alice", codec.WindowDefault)
	if fv == nil {
		t.Fatal("alice not found")
	}
	if fv.SumValue10m != 10.0 {
		t.Errorf("SumValue10m: got %v, want 10.0", fv.SumValue10m)
	}
	if fv.CountActions1h != 3 {
		t.Errorf("CountActions1h: got %d, want 3", fv.CountActions1h)
	}
	if fv.LastEventTS != 300 {
		t.Errorf("LastEventTS: got %d, want 300", fv.LastEventTS)
	}
	if fv.IsEmpty {
		t.Error("IsEmpty should be false")
	}
}

func TestShardQueryMissingUser(t *testing.T) {
	dir := t.TempDir()
	s := newTestShard(t, 0, dir)

	fv := s.Query("nobody", codec.WindowDefault)
	if fv == nil {
		t.Fatal("expected non-nil vector for missing user")
	}
	if !fv.IsEmpty {
		t.Error("expected IsEmpty=true for missing user")
	}
}

func TestShardMultiUser(t *testing.T) {
	dir := t.TempDir()
	s := newTestShard(t, 0, dir)

	for i := 0; i < 10; i++ {
		s.Ingest(codec.Event{UserID: "user_a", Action: "click", Value: 1.0, TS: int64(i)})
	}
	for i := 0; i < 7; i++ {
		s.Ingest(codec.Event{UserID: "user_b", Action: "view", Value: 2.0, TS: int64(i)})
	}
	time.Sleep(50 * time.Millisecond)

	fvA := s.Query("user_a", codec.WindowDefault)
	if fvA.SumValue10m != 10.0 || fvA.CountActions1h != 10 {
		t.Errorf("user_a: sum=%v count=%d", fvA.SumValue10m, fvA.CountActions1h)
	}
	fvB := s.Query("user_b", codec.WindowDefault)
	if fvB.SumValue10m != 14.0 || fvB.CountActions1h != 7 {
		t.Errorf("user_b: sum=%v count=%d", fvB.SumValue10m, fvB.CountActions1h)
	}
}

func TestRouterDistribution(t *testing.T) {
	nShards := 8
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
	defer func() {
		for i := 0; i < nShards; i++ {
			r.ShardAt(i).Stop()
		}
	}()

	counts := make([]int, nShards)
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < 10000; i++ {
		userID := "user_" + string(rune('a'+rng.Intn(26))) + string(rune('0'+rng.Intn(10)))
		s := r.Route(userID)
		for j := 0; j < nShards; j++ {
			if r.ShardAt(j) == s {
				counts[j]++
				break
			}
		}
	}

	min, max := counts[0], counts[0]
	for _, c := range counts {
		if c < min {
			min = c
		}
		if c > max {
			max = c
		}
	}

	expected := 10000 / nShards
	if max > expected*2 || min < expected/2 {
		t.Errorf("uneven distribution: min=%d max=%d expected~%d", min, max, expected)
	}
}

func TestRouterConsistency(t *testing.T) {
	r := shard.NewRouter(4)
	for i := 0; i < 4; i++ {
		fm := engine.NewFeatureMap(64)
		s := shard.NewShard(i, fm, nil)
		r.Register(i, s)
		defer s.Stop()
	}

	users := []string{"alice", "bob", "charlie", "diana"}
	first := make(map[string]*shard.Shard)
	for _, u := range users {
		first[u] = r.Route(u)
	}
	for i := 0; i < 100; i++ {
		for _, u := range users {
			s := r.Route(u)
			if s != first[u] {
				t.Errorf("user %s changed shard", u)
			}
		}
	}
}

func TestShardConcurrentIngestQuery(t *testing.T) {
	dir := t.TempDir()
	s := newTestShard(t, 0, dir)

	const n = 500
	done := make(chan struct{})

	go func() {
		for i := 0; i < n; i++ {
			s.Ingest(codec.Event{UserID: "concurrent", Action: "event", Value: 1.0, TS: int64(i)})
		}
		close(done)
	}()

	time.Sleep(100 * time.Millisecond)

	for i := 0; i < 20; i++ {
		go func() {
			for j := 0; j < 10; j++ {
				s.Query("concurrent", codec.WindowDefault)
				s.Query("other", codec.WindowDefault)
			}
		}()
	}

	<-done
	time.Sleep(100 * time.Millisecond)

	fv := s.Query("concurrent", codec.WindowDefault)
	if fv.CountActions1h != n {
		t.Errorf("CountActions1h: got %d, want %d", fv.CountActions1h, n)
	}
	if fv.SumValue10m != float64(n) {
		t.Errorf("SumValue10m: got %v, want %v", fv.SumValue10m, float64(n))
	}
}

func TestShardWALPersistence(t *testing.T) {
	dir := t.TempDir()
	fm := engine.NewFeatureMap(65536)
	w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	s := shard.NewShard(0, fm, w)

	s.Ingest(codec.Event{UserID: "persist", Action: "save", Value: 42.0, TS: 999})
	time.Sleep(50 * time.Millisecond)
	s.Stop()
	w.Close()

	fm2 := engine.NewFeatureMap(65536)
	if err := wal.ReplayFile(wal.FilePathFor(dir, 0), func(e codec.Event) error {
		fm2.Ingest(e)
		return nil
	}); err != nil {
		t.Fatalf("ReplayFile: %v", err)
	}

	fv := fm2.Get("persist")
	if fv == nil || fv.SumValue10m != 42.0 || fv.CountActions1h != 1 || fv.LastEventTS != 999 {
		t.Errorf("WAL replay mismatch: %+v", fv)
	}
}
