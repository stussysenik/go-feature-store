package engine

import (
	"fmt"
	"testing"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/pool"
)

func BenchmarkRingBuffer_Push(b *testing.B) {
	rb := NewRingBuffer(1 << 20)
	e := codec.Event{UserID: "user_1", Action: "click", Value: 1.5, TS: 1700000000000000000}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.Push(e)
	}
}

func BenchmarkRingBuffer_ScanAndPrune_Empty(b *testing.B) {
	rb := NewRingBuffer(1 << 20)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.ScanAndPrune(func(e codec.Event) bool { return false })
	}
}

func BenchmarkRingBuffer_ScanAndPrune_All(b *testing.B) {
	rb := NewRingBuffer(1 << 20)
	for i := 0; i < 1000; i++ {
		rb.Push(codec.Event{TS: int64(i)})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.ScanAndPrune(func(e codec.Event) bool { return true })
	}
}

func BenchmarkFeatureMap_Get(b *testing.B) {
	fm := NewFeatureMap(65536)
	fm.Ingest(codec.Event{UserID: "user_1", Action: "click", Value: 1.0, TS: 1000})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fv := fm.Get("user_1")
		if fv != nil {
			pool.PutFeatureVector(fv)
		}
	}
}

func BenchmarkFeatureMap_Ingest(b *testing.B) {
	fm := NewFeatureMap(65536)
	e := codec.Event{UserID: "user_1", Action: "click", Value: 1.5, TS: 1700000000000000000}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fm.Ingest(e)
	}
}

func BenchmarkFeatureMap_Ingest_MultiUser(b *testing.B) {
	fm := NewFeatureMap(65536)
	users := 1000
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fm.Ingest(codec.Event{
			UserID: fmt.Sprintf("user_%d", i%users),
			Action: "click",
			Value:  1.0,
			TS:     int64(i),
		})
	}
}

func BenchmarkFeatureMap_Get_Missing(b *testing.B) {
	fm := NewFeatureMap(65536)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fm.Get("nonexistent")
	}
}

func BenchmarkFeatureMap_Prune(b *testing.B) {
	fm := NewFeatureMap(65536)
	ts := int64(Window1hNS * 2)
	for i := 0; i < 1000; i++ {
		fm.Ingest(codec.Event{
			UserID: fmt.Sprintf("user_%d", i),
			Action: "click",
			Value:  1.0,
			TS:     ts - int64(i),
		})
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fm.Prune(ts)
	}
}
