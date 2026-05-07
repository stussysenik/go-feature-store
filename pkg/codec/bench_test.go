package codec

import "testing"

func BenchmarkPutUvarint(b *testing.B) {
	buf := make([]byte, 10)
	x := uint64(123456789012345)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		PutUvarint(buf, x)
	}
}

func BenchmarkUvarint(b *testing.B) {
	buf := make([]byte, 10)
	n := PutUvarint(buf, 123456789012345)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		Uvarint(buf[:n])
	}
}

func BenchmarkPutVarint(b *testing.B) {
	buf := make([]byte, 10)
	x := int64(-123456789012345)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		PutVarint(buf, x)
	}
}

func BenchmarkVarint(b *testing.B) {
	buf := make([]byte, 10)
	n := PutVarint(buf, -123456789012345)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		Varint(buf[:n])
	}
}

func BenchmarkEncodeEvent(b *testing.B) {
	e := Event{UserID: "user_12345", Action: "click", Value: 1.5, TS: 1700000000000000000}
	buf := make([]byte, EventMaxSize(len(e.UserID), len(e.Action)))
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		EncodeEvent(buf, e)
	}
}

func BenchmarkDecodeEvent(b *testing.B) {
	e := Event{UserID: "user_12345", Action: "click", Value: 1.5, TS: 1700000000000000000}
	buf := make([]byte, EventMaxSize(len(e.UserID), len(e.Action)))
	n := EncodeEvent(buf, e)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		DecodeEvent(buf[:n])
	}
}

func BenchmarkEncodeQuery(b *testing.B) {
	q := Query{UserID: "user_12345", Window: Window10m}
	buf := make([]byte, QuerySize(q))
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		EncodeQuery(buf, q)
	}
}

func BenchmarkDecodeQuery(b *testing.B) {
	q := Query{UserID: "user_12345", Window: Window10m}
	buf := make([]byte, QuerySize(q))
	n := EncodeQuery(buf, q)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		DecodeQuery(buf[:n])
	}
}

func BenchmarkEncodeResponse(b *testing.B) {
	fv := FeatureVector{UserID: "user_12345", SumValue10m: 42.5, CountActions1h: 1000, LastEventTS: 1700000000000000000, IsEmpty: false}
	buf := make([]byte, ResponseSize(fv))
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		EncodeResponse(buf, fv)
	}
}

func BenchmarkDecodeResponse(b *testing.B) {
	fv := FeatureVector{UserID: "user_12345", SumValue10m: 42.5, CountActions1h: 1000, LastEventTS: 1700000000000000000, IsEmpty: false}
	buf := make([]byte, ResponseSize(fv))
	n := EncodeResponse(buf, fv)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		DecodeResponse(buf[:n])
	}
}

func BenchmarkEncodeFrame(b *testing.B) {
	payload := []byte("hello world payload data")
	buf := make([]byte, FrameSize(len(payload)))
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		EncodeFrame(buf, TypeEvent, payload)
	}
}

func BenchmarkDecodeFrame(b *testing.B) {
	payload := []byte("hello world payload data")
	buf := make([]byte, FrameSize(len(payload)))
	EncodeFrame(buf, TypeEvent, payload)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		DecodeFrame(buf)
	}
}

func BenchmarkEncodeBatchEvents(b *testing.B) {
	events := []Event{
		{UserID: "user_1", Action: "click", Value: 1.0, TS: 100},
		{UserID: "user_2", Action: "view", Value: 0.5, TS: 200},
		{UserID: "user_3", Action: "purchase", Value: 99.99, TS: 300},
		{UserID: "user_4", Action: "share", Value: 0.1, TS: 400},
		{UserID: "user_5", Action: "like", Value: 0.2, TS: 500},
	}
	size := SizeUvarint(uint64(len(events)))
	for _, e := range events {
		size += EventMaxSize(len(e.UserID), len(e.Action))
	}
	buf := make([]byte, size)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		EncodeBatchEvents(buf, events)
	}
}

func BenchmarkDecodeBatchEvents(b *testing.B) {
	events := []Event{
		{UserID: "user_1", Action: "click", Value: 1.0, TS: 100},
		{UserID: "user_2", Action: "view", Value: 0.5, TS: 200},
		{UserID: "user_3", Action: "purchase", Value: 99.99, TS: 300},
		{UserID: "user_4", Action: "share", Value: 0.1, TS: 400},
		{UserID: "user_5", Action: "like", Value: 0.2, TS: 500},
	}
	size := SizeUvarint(uint64(len(events)))
	for _, e := range events {
		size += EventMaxSize(len(e.UserID), len(e.Action))
	}
	buf := make([]byte, size)
	n := EncodeBatchEvents(buf, events)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		DecodeBatchEvents(buf[:n])
	}
}

func BenchmarkFrameRoundtrip(b *testing.B) {
	e := Event{UserID: "user_12345", Action: "click", Value: 1.5, TS: 1700000000000000000}
	payloadSize := EventMaxSize(len(e.UserID), len(e.Action))
	frameSize := FrameSize(payloadSize)
	frameBuf := make([]byte, frameSize)
	var payloadBuf [256]byte
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		n := EncodeEvent(payloadBuf[:], e)
		EncodeFrame(frameBuf, TypeEvent, payloadBuf[:n])
		_, _, _ = DecodeFrame(frameBuf)
	}
}
