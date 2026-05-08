package codec

import (
	"bytes"
	"testing"
	"testing/quick"
)

func TestPutUvarint_Roundtrip(t *testing.T) {
	tests := []uint64{
		0, 1, 127, 128, 255, 256, 16383, 16384, 2097151, 2097152,
		268435455, 268435456, 34359738367, 34359738368, 4398046511103,
		4398046511104, 562949953421311, 562949953421312, 72057594037927935,
		72057594037927936, ^uint64(0),
	}
	for _, x := range tests {
		buf := make([]byte, 10)
		n := PutUvarint(buf, x)
		got, n2 := Uvarint(buf[:n])
		if got != x || n != n2 {
			t.Errorf("PutUvarint/Uvarint mismatch: wrote %d → %d bytes, read %d → %d bytes", x, n, got, n2)
		}
	}
}

func TestPutVarint_Roundtrip(t *testing.T) {
	tests := []int64{
		0, 1, -1, 127, -127, 128, -128, 16383, -16383, 16384, -16384,
		(1 << 62) - 1, -(1 << 62), ^int64(0) >> 1, -(^int64(0) >> 1),
	}
	for _, x := range tests {
		buf := make([]byte, 10)
		n := PutVarint(buf, x)
		got, n2 := Varint(buf[:n])
		if got != x || n != n2 {
			t.Errorf("PutVarint/Varint mismatch: wrote %d → %d bytes, read %d → %d bytes", x, n, got, n2)
		}
	}
}

func TestSizeUvarint(t *testing.T) {
	tests := []struct {
		x    uint64
		size int
	}{
		{0, 1},
		{127, 1},
		{128, 2},
		{16383, 2},
		{16384, 3},
		{2097151, 3},
		{2097152, 4},
		{268435455, 4},
		{268435456, 5},
		{^uint64(0), 10},
	}
	for _, tt := range tests {
		if got := SizeUvarint(tt.x); got != tt.size {
			t.Errorf("SizeUvarint(%d) = %d, want %d", tt.x, got, tt.size)
		}
	}
}

func TestUvarint_Underflow(t *testing.T) {
	val, n := Uvarint([]byte{})
	if n != 0 {
		t.Errorf("empty buffer: expected n=0, got n=%d", n)
	}
	_ = val
}

func TestUvarint_Overflow(t *testing.T) {
	buf := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80}
	val, n := Uvarint(buf)
	if n >= 0 {
		t.Errorf("overflow buffer: expected negative n, got n=%d val=%d", n, val)
	}
}

func TestVarint_ZigZagBoundaries(t *testing.T) {
	// Zigzag encoding of 0, -1, 1, -2, 2
	tests := []struct {
		decoded int64
		encoded uint64
	}{
		{0, 0},
		{-1, 1},
		{1, 2},
		{-2, 3},
		{2, 4},
	}
	for _, tt := range tests {
		buf := make([]byte, 10)
		n := PutVarint(buf, tt.decoded)
		got, _ := Uvarint(buf[:n])
		if got != tt.encoded {
			t.Errorf("zigzag: Varint(%d) encoded as uvarint %d, want %d", tt.decoded, got, tt.encoded)
		}
	}
}

func TestEncodeDecodeFrame_Roundtrip(t *testing.T) {
	payloads := [][]byte{
		{},
		{0x01},
		{0x01, 0x02, 0x03},
		make([]byte, 256),
	}
	types := []uint8{TypeEvent, TypeQuery, TypeResponse, TypeError, TypeAck, TypeBatchEvent, TypeBatchResponse, TypeBatchQuery}

	for _, p := range payloads {
		for _, ft := range types {
			buf := make([]byte, FrameSize(len(p)))
			n := EncodeFrame(buf, ft, p)
			if n != len(buf) {
				t.Errorf("EncodeFrame returned %d, buf len %d", n, len(buf))
			}
			gotType, gotPayload, err := DecodeFrame(buf)
			if err != nil {
				t.Errorf("DecodeFrame failed: %v", err)
				continue
			}
			if gotType != ft {
				t.Errorf("frame type mismatch: got %d, want %d", gotType, ft)
			}
			if !bytes.Equal(gotPayload, p) {
				t.Errorf("payload mismatch: got %v, want %v", gotPayload, p)
			}
		}
	}
}

func TestDecodeFrame_CRC32Corruption(t *testing.T) {
	payload := []byte("hello world")
	buf := make([]byte, FrameSize(len(payload)))
	EncodeFrame(buf, TypeEvent, payload)

	// Corrupt a byte in the payload
	buf[7] ^= 0xFF

	_, _, err := DecodeFrame(buf)
	if err != ErrCRC32Mismatch {
		t.Errorf("expected ErrCRC32Mismatch, got %v", err)
	}
}

func TestDecodeFrame_TooShort(t *testing.T) {
	_, _, err := DecodeFrame([]byte{0x01, 0x02})
	if err != ErrFrameTooShort {
		t.Errorf("expected ErrFrameTooShort, got %v", err)
	}
}

func TestDecodeFrame_InvalidLength(t *testing.T) {
	buf := make([]byte, 9)
	buf[0] = 0x02 // frameLen = 2 (< 5 = type+crc32)
	_, _, err := DecodeFrame(buf)
	if err != ErrInvalidFrame {
		t.Errorf("expected ErrInvalidFrame, got %v", err)
	}
}

func TestEncodeDecodeEvent_Roundtrip(t *testing.T) {
	tests := []Event{
		{UserID: "user_1", Action: "click", Value: 1.5, TS: 1000},
		{UserID: "", Action: "", Value: 0, TS: 0},
		{UserID: "loooooooooooooooooooooooooooooooooooooooooooooooooooooooooooooooooong_user_id", Action: "purchase", Value: -99.99, TS: 1 << 62},
		{UserID: "\x00\xFF\x80", Action: "test", Value: 0.0, TS: -1},
	}

	for _, original := range tests {
		size := EventMaxSize(len(original.UserID), len(original.Action))
		buf := make([]byte, size)
		n := EncodeEvent(buf, original)

		decoded, n2, err := DecodeEvent(buf)
		if err != nil {
			t.Errorf("DecodeEvent failed: %v", err)
			continue
		}
		if n != n2 {
			t.Errorf("byte count mismatch: wrote %d, consumed %d", n, n2)
		}
		if decoded.UserID != original.UserID {
			t.Errorf("UserID mismatch: got %q, want %q", decoded.UserID, original.UserID)
		}
		if decoded.Action != original.Action {
			t.Errorf("Action mismatch: got %q, want %q", decoded.Action, original.Action)
		}
		if decoded.Value != original.Value {
			t.Errorf("Value mismatch: got %v, want %v", decoded.Value, original.Value)
		}
		if decoded.TS != original.TS {
			t.Errorf("TS mismatch: got %d, want %d", decoded.TS, original.TS)
		}
	}
}

func TestEncodeDecodeQuery_Roundtrip(t *testing.T) {
	tests := []Query{
		{UserID: "user_1", Window: WindowDefault},
		{UserID: "user_2", Window: Window10m},
		{UserID: "", Window: Window1h},
	}

	for _, original := range tests {
		buf := make([]byte, QuerySize(original))
		n := EncodeQuery(buf, original)

		decoded, n2, err := DecodeQuery(buf)
		if err != nil {
			t.Errorf("DecodeQuery failed: %v", err)
			continue
		}
		if n != n2 {
			t.Errorf("byte count mismatch: wrote %d, consumed %d", n, n2)
		}
		if decoded.UserID != original.UserID {
			t.Errorf("UserID mismatch: got %q, want %q", decoded.UserID, original.UserID)
		}
		if decoded.Window != original.Window {
			t.Errorf("Window mismatch: got %d, want %d", decoded.Window, original.Window)
		}
	}
}

func TestEncodeDecodeResponse_Roundtrip(t *testing.T) {
	tests := []FeatureVector{
		{UserID: "user_1", SumValue10m: 42.5, CountActions1h: 100, LastEventTS: 1000, IsEmpty: false},
		{UserID: "user_2", SumValue10m: 0, CountActions1h: 0, LastEventTS: -1, IsEmpty: true},
		{UserID: "", SumValue10m: -1e308, CountActions1h: 1 << 62, LastEventTS: 1 << 62, IsEmpty: false},
	}

	for _, original := range tests {
		buf := make([]byte, ResponseSize(original))
		n := EncodeResponse(buf, original)

		decoded, n2, err := DecodeResponse(buf)
		if err != nil {
			t.Errorf("DecodeResponse failed: %v", err)
			continue
		}
		if n != n2 {
			t.Errorf("byte count mismatch: wrote %d, consumed %d", n, n2)
		}
		if decoded.UserID != original.UserID {
			t.Errorf("UserID mismatch: got %q, want %q", decoded.UserID, original.UserID)
		}
		if decoded.SumValue10m != original.SumValue10m {
			t.Errorf("SumValue10m mismatch: got %v, want %v", decoded.SumValue10m, original.SumValue10m)
		}
		if decoded.CountActions1h != original.CountActions1h {
			t.Errorf("CountActions1h mismatch: got %d, want %d", decoded.CountActions1h, original.CountActions1h)
		}
		if decoded.LastEventTS != original.LastEventTS {
			t.Errorf("LastEventTS mismatch: got %d, want %d", decoded.LastEventTS, original.LastEventTS)
		}
		if decoded.IsEmpty != original.IsEmpty {
			t.Errorf("IsEmpty mismatch: got %v, want %v", decoded.IsEmpty, original.IsEmpty)
		}
	}
}

func TestEncodeDecodeError_Roundtrip(t *testing.T) {
	tests := []struct {
		code uint8
		msg  string
	}{
		{ErrCodeUnknown, "unknown error"},
		{ErrCodeInvalidFrame, ""},
		{ErrCodeCRC32, "checksum mismatch"},
	}

	for _, tt := range tests {
		buf := make([]byte, ErrorSize(len(tt.msg)))
		n := EncodeError(buf, tt.code, tt.msg)

		code, msg, n2, err := DecodeError(buf)
		if err != nil {
			t.Errorf("DecodeError failed: %v", err)
			continue
		}
		if n != n2 {
			t.Errorf("byte count mismatch: wrote %d, consumed %d", n, n2)
		}
		if code != tt.code {
			t.Errorf("code mismatch: got %d, want %d", code, tt.code)
		}
		if msg != tt.msg {
			t.Errorf("msg mismatch: got %q, want %q", msg, tt.msg)
		}
	}
}

func TestEncodeDecodeBatchEvents_Roundtrip(t *testing.T) {
	original := []Event{
		{UserID: "user_1", Action: "click", Value: 1.0, TS: 100},
		{UserID: "user_2", Action: "view", Value: 0.5, TS: 200},
		{UserID: "user_3", Action: "purchase", Value: 99.99, TS: 300},
	}

	// Calculate required buffer size
	totalSize := SizeUvarint(uint64(len(original)))
	for _, e := range original {
		totalSize += EventMaxSize(len(e.UserID), len(e.Action))
	}
	buf := make([]byte, totalSize)
	n := EncodeBatchEvents(buf, original)

	decoded, err := DecodeBatchEvents(buf[:n])
	if err != nil {
		t.Fatalf("DecodeBatchEvents failed: %v", err)
	}
	if len(decoded) != len(original) {
		t.Fatalf("batch count mismatch: got %d, want %d", len(decoded), len(original))
	}
	for i := range original {
		if decoded[i].UserID != original[i].UserID {
			t.Errorf("event[%d] UserID mismatch: got %q, want %q", i, decoded[i].UserID, original[i].UserID)
		}
		if decoded[i].Value != original[i].Value {
			t.Errorf("event[%d] Value mismatch: got %v, want %v", i, decoded[i].Value, original[i].Value)
		}
	}
}

func TestEncodeDecodeBatchResponses_Roundtrip(t *testing.T) {
	original := []FeatureVector{
		{UserID: "user_1", SumValue10m: 1.0, CountActions1h: 10, LastEventTS: 1000, IsEmpty: false},
		{UserID: "user_2", SumValue10m: 2.0, CountActions1h: 20, LastEventTS: 2000, IsEmpty: false},
	}

	totalSize := SizeUvarint(uint64(len(original)))
	for _, fv := range original {
		totalSize += ResponseSize(fv)
	}
	buf := make([]byte, totalSize)
	n := EncodeBatchResponses(buf, original)

	decoded, err := DecodeBatchResponses(buf[:n])
	if err != nil {
		t.Fatalf("DecodeBatchResponses failed: %v", err)
	}
	if len(decoded) != len(original) {
		t.Fatalf("batch count mismatch: got %d, want %d", len(decoded), len(original))
	}
	for i := range original {
		if decoded[i].UserID != original[i].UserID {
			t.Errorf("response[%d] UserID mismatch", i)
		}
	}
}

func TestEncodeDecodeBatchQuery_Roundtrip(t *testing.T) {
	original := []Query{
		{UserID: "user_1", Window: WindowDefault},
		{UserID: "user_2", Window: Window10m},
		{UserID: "user_3", Window: Window1h},
	}

	totalSize := SizeUvarint(uint64(len(original)))
	for _, q := range original {
		totalSize += QuerySize(q)
	}
	buf := make([]byte, totalSize)
	n := EncodeBatchQuery(buf, original)

	decoded, err := DecodeBatchQuery(buf[:n])
	if err != nil {
		t.Fatalf("DecodeBatchQuery failed: %v", err)
	}
	if len(decoded) != len(original) {
		t.Fatalf("batch count mismatch: got %d, want %d", len(decoded), len(original))
	}
	for i := range original {
		if decoded[i].UserID != original[i].UserID {
			t.Errorf("query[%d] UserID mismatch: got %q, want %q", i, decoded[i].UserID, original[i].UserID)
		}
		if decoded[i].Window != original[i].Window {
			t.Errorf("query[%d] Window mismatch: got %d, want %d", i, decoded[i].Window, original[i].Window)
		}
	}
}

func TestAckEncode(t *testing.T) {
	buf := make([]byte, 1)
	n := EncodeAck(buf)
	if n != 1 {
		t.Errorf("EncodeAck returned %d, want 1", n)
	}
	if buf[0] != 0 {
		t.Errorf("EncodeAck payload should be 0, got %d", buf[0])
	}
}

func TestDecodeEvent_BufferTooShort(t *testing.T) {
	_, _, err := DecodeEvent([]byte{})
	if err != ErrBufferTooShort {
		t.Errorf("expected ErrBufferTooShort, got %v", err)
	}

	// UserID len says 5, but buffer only has 1 byte
	_, _, err = DecodeEvent([]byte{5})
	if err != ErrBufferTooShort {
		t.Errorf("expected ErrBufferTooShort, got %v", err)
	}
}

func TestDecodeResponse_BufferTooShort(t *testing.T) {
	_, _, err := DecodeResponse([]byte{0x05, 'h', 'e'})
	if err != ErrBufferTooShort {
		t.Errorf("expected ErrBufferTooShort, got %v", err)
	}
}

func TestProperty_UvarintRoundtrip(t *testing.T) {
	f := func(x uint64) bool {
		buf := make([]byte, 10)
		n := PutUvarint(buf, x)
		got, n2 := Uvarint(buf[:n])
		return got == x && n == n2
	}
	if err := quick.Check(f, nil); err != nil {
		t.Errorf("Uvarint roundtrip property failed: %v", err)
	}
}

func TestProperty_VarintRoundtrip(t *testing.T) {
	f := func(x int64) bool {
		buf := make([]byte, 10)
		n := PutVarint(buf, x)
		got, n2 := Varint(buf[:n])
		return got == x && n == n2
	}
	if err := quick.Check(f, nil); err != nil {
		t.Errorf("Varint roundtrip property failed: %v", err)
	}
}

func TestProperty_EventRoundtrip(t *testing.T) {
	f := func(userID string, action string, value float64, ts int64) bool {
		if len(userID) > 255 {
			userID = userID[:255]
		}
		if len(action) > 255 {
			action = action[:255]
		}
		original := Event{UserID: userID, Action: action, Value: value, TS: ts}
		buf := make([]byte, EventMaxSize(len(userID), len(action)))
		n := EncodeEvent(buf, original)
		decoded, n2, err := DecodeEvent(buf[:n])
		if err != nil {
			return false
		}
		return decoded.UserID == original.UserID &&
			decoded.Action == original.Action &&
			decoded.Value == original.Value &&
			decoded.TS == original.TS &&
			n == n2
	}
	if err := quick.Check(f, nil); err != nil {
		t.Errorf("Event roundtrip property failed: %v", err)
	}
}

func TestProperty_QueryRoundtrip(t *testing.T) {
	f := func(userID string, window uint8) bool {
		if len(userID) > 255 {
			userID = userID[:255]
		}
		window = window % 3
		original := Query{UserID: userID, Window: window}
		buf := make([]byte, QuerySize(original))
		n := EncodeQuery(buf, original)
		decoded, n2, err := DecodeQuery(buf[:n])
		if err != nil {
			return false
		}
		return decoded.UserID == original.UserID &&
			decoded.Window == original.Window &&
			n == n2
	}
	if err := quick.Check(f, nil); err != nil {
		t.Errorf("Query roundtrip property failed: %v", err)
	}
}

func TestReadFrame_InvalidLength_Roundtrip(t *testing.T) {
	payload := []byte("test")
	size := FrameSize(len(payload))
	buf := make([]byte, size)
	EncodeFrame(buf, TypeEvent, payload)

	r := bytes.NewReader(buf)
	readBuf := make([]byte, maxFramePayloadSize+9)
	ft, gotPayload, err := ReadFrame(r, readBuf)
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if ft != TypeEvent {
		t.Errorf("type mismatch: got %d, want %d", ft, TypeEvent)
	}
	if !bytes.Equal(gotPayload, payload) {
		t.Errorf("payload mismatch: got %v, want %v", gotPayload, payload)
	}
}

func TestWriteFrame_Roundtrip(t *testing.T) {
	var buf bytes.Buffer
	payload := []byte("hello, feature store!")
	writeBuf := make([]byte, FrameSize(len(payload)))
	if err := WriteFrame(&buf, writeBuf, TypeQuery, payload); err != nil {
		t.Fatalf("WriteFrame failed: %v", err)
	}

	readBuf := make([]byte, maxFramePayloadSize+9)
	ft, gotPayload, err := ReadFrame(&buf, readBuf)
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if ft != TypeQuery {
		t.Errorf("type mismatch: got %d, want %d", ft, TypeQuery)
	}
	if !bytes.Equal(gotPayload, payload) {
		t.Errorf("payload mismatch")
	}
}
