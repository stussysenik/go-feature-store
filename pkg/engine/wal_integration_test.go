package engine_test

import (
	"testing"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/engine"
	"github.com/anomalyco/go-feature-store/pkg/wal"
)

func TestWALReplayCorrectness(t *testing.T) {
	dir := t.TempDir()
	events := []codec.Event{
		{UserID: "user_1", Action: "click", Value: 5.0, TS: 100},
		{UserID: "user_1", Action: "view", Value: 3.0, TS: 200},
		{UserID: "user_1", Action: "purchase", Value: 2.0, TS: 300},
		{UserID: "user_2", Action: "click", Value: 10.0, TS: 150},
		{UserID: "user_2", Action: "purchase", Value: 99.99, TS: 400},
	}

	w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	for _, e := range events {
		if err := w.Append(e); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	fm := engine.NewFeatureMap(65536)

	err = wal.ReplayFile(wal.FilePathFor(dir, 0), func(e codec.Event) error {
		fm.Ingest(e)
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayFile: %v", err)
	}

	fv1 := fm.Get("user_1")
	if fv1 == nil {
		t.Fatal("user_1 not found after replay")
	}
	if fv1.SumValue10m != 10.0 {
		t.Errorf("user_1 SumValue10m: got %v, want 10.0", fv1.SumValue10m)
	}
	if fv1.CountActions1h != 3 {
		t.Errorf("user_1 CountActions1h: got %d, want 3", fv1.CountActions1h)
	}
	if fv1.LastEventTS != 300 {
		t.Errorf("user_1 LastEventTS: got %d, want 300", fv1.LastEventTS)
	}

	fv2 := fm.Get("user_2")
	if fv2 == nil {
		t.Fatal("user_2 not found after replay")
	}
	if fv2.SumValue10m != 109.99 {
		t.Errorf("user_2 SumValue10m: got %v, want 109.99", fv2.SumValue10m)
	}
	if fv2.CountActions1h != 2 {
		t.Errorf("user_2 CountActions1h: got %d, want 2", fv2.CountActions1h)
	}
	if fv2.LastEventTS != 400 {
		t.Errorf("user_2 LastEventTS: got %d, want 400", fv2.LastEventTS)
	}

	if fv := fm.Get("user_3"); fv != nil {
		t.Error("user_3 should not exist")
	}
}

func TestWALReplayLargeVolume(t *testing.T) {
	dir := t.TempDir()

	w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	n := 10000
	for i := 0; i < n; i++ {
		uid := "user"
		if i%2 == 0 {
			uid = "user_even"
		} else {
			uid = "user_odd"
		}
		if err := w.Append(codec.Event{
			UserID: uid,
			Action: "click",
			Value:  1.0,
			TS:     int64(i * 100),
		}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	fm := engine.NewFeatureMap(65536)

	err = wal.ReplayFile(wal.FilePathFor(dir, 0), func(e codec.Event) error {
		fm.Ingest(e)
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayFile: %v", err)
	}

	fvEven := fm.Get("user_even")
	if fvEven == nil {
		t.Fatal("user_even not found")
	}
	if fvEven.CountActions1h != int64(n/2) {
		t.Errorf("user_even count: got %d, want %d", fvEven.CountActions1h, n/2)
	}

	fvOdd := fm.Get("user_odd")
	if fvOdd == nil {
		t.Fatal("user_odd not found")
	}
	if fvOdd.CountActions1h != int64(n/2) {
		t.Errorf("user_odd count: got %d, want %d", fvOdd.CountActions1h, n/2)
	}
}

func TestWALReplayEdgeCases(t *testing.T) {
	dir := t.TempDir()

	w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	edgeEvents := []codec.Event{
		{UserID: "", Action: "", Value: 0.0, TS: 0},
		{UserID: "user", Action: "very_long_action_name_12345", Value: -1e308, TS: -1},
		{UserID: "user", Action: "a", Value: 1e308, TS: 1 << 62},
	}

	for _, e := range edgeEvents {
		if err := w.Append(e); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	fm := engine.NewFeatureMap(65536)

	var replayed []codec.Event
	err = wal.ReplayFile(wal.FilePathFor(dir, 0), func(e codec.Event) error {
		replayed = append(replayed, e)
		fm.Ingest(e)
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayFile: %v", err)
	}

	if len(replayed) != len(edgeEvents) {
		t.Fatalf("replayed %d events, want %d", len(replayed), len(edgeEvents))
	}
	for i := range edgeEvents {
		a, b := edgeEvents[i], replayed[i]
		if a.UserID != b.UserID || a.Action != b.Action || a.Value != b.Value || a.TS != b.TS {
			t.Errorf("event[%d] mismatch: want %+v, got %+v", i, a, b)
		}
	}
}

func TestMultiShardWALReplay(t *testing.T) {
	nShards := 4
	dir := t.TempDir()

	writers := make([]*wal.Writer, nShards)
	for i := 0; i < nShards; i++ {
		w, err := wal.NewWriter(wal.Config{Dir: dir, ShardID: i})
		if err != nil {
			t.Fatalf("NewWriter shard %d: %v", i, err)
		}
		writers[i] = w
	}

	eventsPerShard := 100
	knownUsers := make([]string, nShards)
	for i := 0; i < nShards; i++ {
		knownUsers[i] = "user_" + string(rune('a'+i))
	}

	for i := 0; i < nShards; i++ {
		for j := 0; j < eventsPerShard; j++ {
			writers[i].Append(codec.Event{
				UserID: knownUsers[i],
				Action: "click",
				Value:  float64(j + 1),
				TS:     int64(j * 100),
			})
		}
	}

	for _, w := range writers {
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	fm := engine.NewFeatureMap(65536)

	for i := 0; i < nShards; i++ {
		err := wal.ReplayFile(wal.FilePathFor(dir, i), func(e codec.Event) error {
			fm.Ingest(e)
			return nil
		})
		if err != nil {
			t.Fatalf("ReplayFile shard %d: %v", i, err)
		}
	}

	for _, uid := range knownUsers {
		fv := fm.Get(uid)
		if fv == nil {
			t.Fatalf("user %s not found", uid)
		}
		expectedSum := float64(eventsPerShard*(eventsPerShard+1)) / 2.0
		if fv.SumValue10m != expectedSum {
			t.Errorf("%s SumValue10m: got %v, want %v", uid, fv.SumValue10m, expectedSum)
		}
		if fv.CountActions1h != int64(eventsPerShard) {
			t.Errorf("%s CountActions1h: got %d, want %d", uid, fv.CountActions1h, eventsPerShard)
		}
	}
}
