package pool

import (
	"testing"

	"github.com/anomalyco/go-feature-store/pkg/codec"
)

func TestFrameBufPool_GetPut(t *testing.T) {
	b1 := GetFrameBuf()
	if len(*b1) != FrameBufSize {
		t.Fatalf("frame buf size: got %d, want %d", len(*b1), FrameBufSize)
	}
	PutFrameBuf(b1)

	b2 := GetFrameBuf()
	if len(*b2) != FrameBufSize {
		t.Fatalf("frame buf size: got %d, want %d", len(*b2), FrameBufSize)
	}
	PutFrameBuf(b2)
}

func TestEncodeBufPool_GetPut(t *testing.T) {
	b1 := GetEncodeBuf()
	if len(*b1) != EncodeBufSize {
		t.Fatalf("encode buf size: got %d, want %d", len(*b1), EncodeBufSize)
	}
	PutEncodeBuf(b1)

	b2 := GetEncodeBuf()
	if len(*b2) != EncodeBufSize {
		t.Fatalf("encode buf size: got %d, want %d", len(*b2), EncodeBufSize)
	}
	PutEncodeBuf(b2)
}

func TestFeatureVectorPool_GetPut(t *testing.T) {
	fv1 := GetFeatureVector()
	fv1.UserID = "test_user"
	fv1.SumValue10m = 100.0
	fv1.CountActions1h = 5
	fv1.LastEventTS = 12345
	fv1.IsEmpty = false
	PutFeatureVector(fv1)

	fv2 := GetFeatureVector()
	if fv2.UserID != "" {
		t.Errorf("UserID not reset: got %q", fv2.UserID)
	}
	if fv2.SumValue10m != 0 {
		t.Errorf("SumValue10m not reset: got %v", fv2.SumValue10m)
	}
	if fv2.CountActions1h != 0 {
		t.Errorf("CountActions1h not reset: got %d", fv2.CountActions1h)
	}
	if fv2.LastEventTS != 0 {
		t.Errorf("LastEventTS not reset: got %d", fv2.LastEventTS)
	}
	if fv2.IsEmpty {
		t.Error("IsEmpty should be false after reset")
	}
	PutFeatureVector(fv2)
}

func TestEventPool_GetPut(t *testing.T) {
	e1 := GetEvent()
	e1.UserID = "test_user"
	e1.Action = "click"
	e1.Value = 42.0
	e1.TS = 99999
	PutEvent(e1)

	e2 := GetEvent()
	if e2.UserID != "" {
		t.Errorf("UserID not reset: got %q", e2.UserID)
	}
	if e2.Action != "" {
		t.Errorf("Action not reset: got %q", e2.Action)
	}
	if e2.Value != 0 {
		t.Errorf("Value not reset: got %v", e2.Value)
	}
	if e2.TS != 0 {
		t.Errorf("TS not reset: got %d", e2.TS)
	}
	PutEvent(e2)
}

func TestFeatureVectorPool_DistinctInstances(t *testing.T) {
	// Ensure Get returns distinct pointers (unless pooled)
	fv1 := GetFeatureVector()
	fv2 := GetFeatureVector()

	fv1.SumValue10m = 1.0
	fv2.SumValue10m = 2.0

	if fv1.SumValue10m == fv2.SumValue10m {
		t.Error("expected distinct instances from pool")
	}

	PutFeatureVector(fv1)
	PutFeatureVector(fv2)
}

func BenchmarkFrameBufPool(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		buf := GetFrameBuf()
		PutFrameBuf(buf)
	}
}

func BenchmarkFeatureVectorPool(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		fv := GetFeatureVector()
		fv.UserID = "user_1"
		fv.SumValue10m = 1.0
		fv.CountActions1h = 10
		fv.LastEventTS = 1234567890
		fv.IsEmpty = false
		PutFeatureVector(fv)
	}
}

func BenchmarkEventPool(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		e := GetEvent()
		e.UserID = "user_1"
		e.Action = "click"
		e.Value = 1.0
		e.TS = 1234567890
		PutEvent(e)
	}
}

func BenchmarkFrameBufPool_EncodeEvent(b *testing.B) {
	e := codec.Event{UserID: "user_12345", Action: "click", Value: 1.5, TS: 1700000000000000000}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf := GetEncodeBuf()
		_ = codec.EncodeEvent(*buf, e)
		PutEncodeBuf(buf)
	}
}
