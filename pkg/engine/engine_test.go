package engine

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/pool"
)

func TestNewRingBuffer_Pow2(t *testing.T) {
	tests := []struct {
		cap, want int
	}{
		{0, 1},
		{1, 1},
		{2, 2},
		{3, 4},
		{7, 8},
		{100, 128},
		{1000, 1024},
		{1024, 1024},
	}
	for _, tt := range tests {
		rb := NewRingBuffer(tt.cap)
		if got := rb.Cap(); got != tt.want {
			t.Errorf("NewRingBuffer(%d): cap=%d, want %d", tt.cap, got, tt.want)
		}
	}
}

func TestRingBuffer_PushLen(t *testing.T) {
	rb := NewRingBuffer(8)
	for i := 0; i < 5; i++ {
		if !rb.Push(codec.Event{TS: int64(i)}) {
			t.Fatalf("Push %d failed", i)
		}
	}
	if got := rb.Len(); got != 5 {
		t.Errorf("Len: got %d, want 5", got)
	}
}

func TestRingBuffer_Full(t *testing.T) {
	rb := NewRingBuffer(4)
	for i := 0; i < 4; i++ {
		if !rb.Push(codec.Event{TS: int64(i)}) {
			t.Fatalf("Push %d failed before full", i)
		}
	}
	if rb.Push(codec.Event{TS: 4}) {
		t.Error("Push should fail when full")
	}
	if got := rb.Len(); got != 4 {
		t.Errorf("Len after full: got %d, want 4", got)
	}
}

func TestRingBuffer_ScanAndPrune(t *testing.T) {
	rb := NewRingBuffer(16)
	for i := int64(0); i < 10; i++ {
		rb.Push(codec.Event{TS: i * 10})
	}

	pruned := rb.ScanAndPrune(func(e codec.Event) bool {
		return e.TS < 50
	})
	if pruned != 5 {
		t.Errorf("pruned: got %d, want 5", pruned)
	}
	if got := rb.Len(); got != 5 {
		t.Errorf("Len after prune: got %d, want 5", got)
	}

	pruned = rb.ScanAndPrune(func(e codec.Event) bool {
		return true
	})
	if pruned != 5 {
		t.Errorf("pruned all: got %d, want 5", pruned)
	}
	if got := rb.Len(); got != 0 {
		t.Errorf("Len after full prune: got %d, want 0", got)
	}
}

func TestRingBuffer_ScanAndPrune_StopsOnFalse(t *testing.T) {
	rb := NewRingBuffer(16)
	for i := int64(0); i < 10; i++ {
		rb.Push(codec.Event{TS: i})
	}

	count := 0
	rb.ScanAndPrune(func(e codec.Event) bool {
		count++
		if e.TS >= 3 {
			return false
		}
		return true
	})
	if count != 4 { // visited 0,1,2,3 (3 returned false)
		t.Errorf("visited %d events, want 4", count)
	}
	if got := rb.Len(); got != 7 {
		t.Errorf("Len: got %d, want 7", got)
	}
}

func TestFeatureMap_IngestGet(t *testing.T) {
	fm := NewFeatureMap(1024)

	e := codec.Event{UserID: "user_1", Action: "click", Value: 10.0, TS: 1000}
	fm.Ingest(e)

	fv := fm.Get("user_1")
	if fv == nil {
		t.Fatal("Get returned nil")
	}
	if fv.SumValue10m != 10.0 {
		t.Errorf("SumValue10m: got %v, want 10.0", fv.SumValue10m)
	}
	if fv.CountActions1h != 1 {
		t.Errorf("CountActions1h: got %d, want 1", fv.CountActions1h)
	}
	if fv.LastEventTS != 1000 {
		t.Errorf("LastEventTS: got %d, want 1000", fv.LastEventTS)
	}
	if fv.IsEmpty {
		t.Error("IsEmpty should be false")
	}
	pool.PutFeatureVector(fv)
}

func TestFeatureMap_EmptyUser(t *testing.T) {
	fm := NewFeatureMap(1024)
	fv := fm.Get("nonexistent")
	if fv != nil {
		t.Error("Get should return nil for non-existent user")
	}
}

func TestFeatureMap_MultipleEvents(t *testing.T) {
	fm := NewFeatureMap(1024)

	fm.Ingest(codec.Event{UserID: "user_1", Action: "click", Value: 5.0, TS: 100})
	fm.Ingest(codec.Event{UserID: "user_1", Action: "view", Value: 3.0, TS: 200})
	fm.Ingest(codec.Event{UserID: "user_1", Action: "purchase", Value: 2.0, TS: 300})

	fv := fm.Get("user_1")
	if fv == nil {
		t.Fatal("Get returned nil")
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
	pool.PutFeatureVector(fv)
}

func TestFeatureMap_MultipleUsers(t *testing.T) {
	fm := NewFeatureMap(1024)

	fm.Ingest(codec.Event{UserID: "user_a", Action: "click", Value: 1.0, TS: 100})
	fm.Ingest(codec.Event{UserID: "user_a", Action: "view", Value: 2.0, TS: 200})
	fm.Ingest(codec.Event{UserID: "user_b", Action: "purchase", Value: 5.0, TS: 300})

	fva := fm.Get("user_a")
	if fva == nil || fva.CountActions1h != 2 || fva.SumValue10m != 3.0 {
		t.Errorf("user_a: count=%d sum=%v, want count=2 sum=3.0", fva.CountActions1h, fva.SumValue10m)
	}
	if fva != nil {
		pool.PutFeatureVector(fva)
	}

	fvb := fm.Get("user_b")
	if fvb == nil || fvb.CountActions1h != 1 || fvb.SumValue10m != 5.0 {
		t.Errorf("user_b: count=%d sum=%v, want count=1 sum=5.0", fvb.CountActions1h, fvb.SumValue10m)
	}
	if fvb != nil {
		pool.PutFeatureVector(fvb)
	}

	if got := fm.EntryCount(); got != 2 {
		t.Errorf("EntryCount: got %d, want 2", got)
	}
}

func TestFeatureMap_Prune(t *testing.T) {
	fm := NewFeatureMap(1024)

	baseTS := time.Now().UnixNano()
	fm.Ingest(codec.Event{UserID: "user_1", Action: "a", Value: 5.0, TS: baseTS - 2*Window1hNS})
	fm.Ingest(codec.Event{UserID: "user_1", Action: "b", Value: 10.0, TS: baseTS - Window1hNS - 1})
	fm.Ingest(codec.Event{UserID: "user_1", Action: "c", Value: 20.0, TS: baseTS - 1})

	fv := fm.Get("user_1")
	if fv == nil || fv.CountActions1h != 3 || fv.SumValue10m != 35.0 {
		t.Errorf("before prune: count=%d sum=%v, want count=3 sum=35.0", fv.CountActions1h, fv.SumValue10m)
	}
	if fv != nil {
		pool.PutFeatureVector(fv)
	}

	fm.Prune(baseTS)

	fv = fm.Get("user_1")
	if fv == nil || fv.CountActions1h != 1 {
		t.Errorf("after 1h prune: count=%d, want 1", fv.CountActions1h)
	}
	if fv != nil && fv.SumValue10m != 20.0 {
		t.Errorf("after 1h prune: sum=%v, want 20.0", fv.SumValue10m)
	}
	if fv != nil {
		pool.PutFeatureVector(fv)
	}

	if got := fm.Len(); got != 1 {
		t.Errorf("ring buffer len after prune: got %d, want 1", got)
	}
}

func TestFeatureMap_Prune10mOnly(t *testing.T) {
	fm := NewFeatureMap(1024)

	baseTS := time.Now().UnixNano()
	fm.Ingest(codec.Event{UserID: "user_2", Action: "a", Value: 100.0, TS: baseTS - Window10mNS - 1})
	fm.Ingest(codec.Event{UserID: "user_2", Action: "b", Value: 50.0, TS: baseTS - 1})

	fm.Prune(baseTS)

	fv := fm.Get("user_2")
	if fv == nil {
		t.Fatal("user_2 not found")
	}
	if fv.SumValue10m != 50.0 {
		t.Errorf("SumValue10m after 10m prune: got %v, want 50.0 (old event pruned from 10m)", fv.SumValue10m)
	}
	if fv.CountActions1h != 2 {
		t.Errorf("CountActions1h after 10m prune: got %d, want 2 (both events still within 1h)", fv.CountActions1h)
	}
	pool.PutFeatureVector(fv)

	if got := fm.Len(); got != 2 {
		t.Errorf("ring buffer len: got %d, want 2 (event kept for 1h tracking)", got)
	}
}

func TestFeatureMap_PruneNonExistentUser(t *testing.T) {
	fm := NewFeatureMap(1024)

	baseTS := time.Now().UnixNano()
	fm.Ingest(codec.Event{UserID: "u", Action: "a", Value: 1.0, TS: baseTS - 2*Window1hNS})

	fm.Prune(baseTS)

	if got := fm.Len(); got != 0 {
		t.Errorf("ring buffer len: got %d, want 0", got)
	}
}

func TestFeatureMap_ConcurrentIngestGet(t *testing.T) {
	fm := NewFeatureMap(65536)

	var wg sync.WaitGroup
	users := 100
	eventsPerUser := 100
	totalEvents := users * eventsPerUser

	wg.Add(1)
	go func() {
		defer wg.Done()
		for u := 0; u < users; u++ {
			for i := 0; i < eventsPerUser; i++ {
				uid := fmt.Sprintf("user_%d", u)
				fm.Ingest(codec.Event{
					UserID: uid,
					Action: "click",
					Value:  1.0,
					TS:     time.Now().UnixNano(),
				})
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < totalEvents; i++ {
			uid := fmt.Sprintf("user_%d", i%users)
			fv := fm.Get(uid)
			if fv != nil {
				pool.PutFeatureVector(fv)
			}
		}
	}()

	wg.Wait()

	if got := fm.EntryCount(); got != users {
		t.Errorf("EntryCount: got %d, want %d", got, users)
	}
}

func TestFeatureMap_ReadDuringPrune(t *testing.T) {
	fm := NewFeatureMap(1024)

	baseTS := time.Now().UnixNano()
	for i := 0; i < 100; i++ {
		fm.Ingest(codec.Event{
			UserID: fmt.Sprintf("user_%d", i),
			Action: "click",
			Value:  1.0,
			TS:     baseTS - Window1hNS - int64(i),
		})
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		fm.Prune(baseTS)
	}()

	for i := 0; i < 100; i++ {
		fv := fm.Get(fmt.Sprintf("user_%d", i))
		if fv != nil {
			pool.PutFeatureVector(fv)
		}
	}

	wg.Wait()
}
