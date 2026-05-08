package wal

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/anomalyco/go-feature-store/pkg/codec"
)

func newEvent(userID, action string, value float64, ts int64) codec.Event {
	return codec.Event{UserID: userID, Action: action, Value: value, TS: ts}
}

func TestAppendReplayRoundtrip(t *testing.T) {
	dir := t.TempDir()
	events := []codec.Event{
		newEvent("user_1", "click", 1.0, 100),
		newEvent("user_2", "purchase", 99.99, 200),
		newEvent("user_1", "view", 0.5, 300),
	}

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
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

	var replayed []codec.Event
	err = ReplayFile(FilePathFor(dir, 0), func(e codec.Event) error {
		replayed = append(replayed, e)
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayFile: %v", err)
	}

	if len(replayed) != len(events) {
		t.Fatalf("replayed %d events, want %d", len(replayed), len(events))
	}
	for i := range events {
		a, b := events[i], replayed[i]
		if a.UserID != b.UserID || a.Action != b.Action || a.Value != b.Value || a.TS != b.TS {
			t.Errorf("event[%d] mismatch: want %+v, got %+v", i, a, b)
		}
	}
}

func TestReplayFileEmpty(t *testing.T) {
	dir := t.TempDir()

	// Create an empty WAL file
	path := FilePathFor(dir, 0)
	if err := os.WriteFile(path, []byte{}, 0644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	count := 0
	err := ReplayFile(path, func(e codec.Event) error {
		count++
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayFile: %v", err)
	}
	if count != 0 {
		t.Errorf("expected 0 events from empty file, got %d", count)
	}
}

func TestReplayFileNotExist(t *testing.T) {
	err := ReplayFile("/tmp/nonexistent_wal_test_file.wal", func(e codec.Event) error {
		return nil
	})
	if err != nil {
		t.Fatalf("ReplayFile should return nil for missing file, got: %v", err)
	}
}

func TestReplayBadMagic(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.Append(newEvent("user_1", "click", 1.0, 100))
	w.Close()

	path := FilePathFor(dir, 0)
	data, _ := os.ReadFile(path)

	// Corrupt the magic bytes of the first record
	data[1] ^= 0xFF

	var replayed []codec.Event
	Replay(data, func(e codec.Event) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 0 {
		t.Errorf("expected 0 events after magic corruption, got %d", len(replayed))
	}
}

func TestReplayCorruptedPayloadAndRecovery(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	// Write event 1 (good)
	w.Append(newEvent("user_1", "click", 1.0, 100))
	w.Sync()
	w.Close()

	// Read and append a corrupted record + a good record manually
	path := FilePathFor(dir, 0)
	original, _ := os.ReadFile(path)

	// Build a corrupted record (garbage bytes)
	garbage := []byte{0xFF, 0xEE, 0xDD, 0xCC, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}

	// Build a valid record for user_2
	w2, err := NewWriter(Config{Dir: t.TempDir(), ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w2.Append(newEvent("user_2", "view", 0.5, 200))
	w2.Close()
	w2path := filepath.Join(w2.cfg.Dir, "shard_0.wal")
	goodRecord, _ := os.ReadFile(w2path)

	// Combine: original good record + garbage + second good record
	combined := append(append(original, garbage...), goodRecord...)

	var replayed []codec.Event
	Replay(combined, func(e codec.Event) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 2 {
		t.Fatalf("expected 2 events (skipping corrupted middle section), got %d", len(replayed))
	}
	if replayed[0].UserID != "user_1" {
		t.Errorf("event[0] user mismatch: want user_1, got %s", replayed[0].UserID)
	}
	if replayed[1].UserID != "user_2" {
		t.Errorf("event[1] user mismatch: want user_2, got %s", replayed[1].UserID)
	}
}

func TestReplayPartialRecord(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.Append(newEvent("user_1", "click", 1.0, 100))
	w.Close()

	path := FilePathFor(dir, 0)
	data, _ := os.ReadFile(path)

	// Truncate the last 3 bytes (partial CRC)
	truncated := data[:len(data)-3]

	var replayed []codec.Event
	Replay(truncated, func(e codec.Event) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 0 {
		t.Errorf("expected 0 events from truncated file, got %d", len(replayed))
	}
}

func TestSyncBatchCount(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0, FsyncBatch: 3})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	for i := 0; i < 5; i++ {
		w.Append(newEvent("user_1", "click", float64(i), int64(i*100)))
	}
	// Force final sync before checking replay
	w.Sync()

	// Verify all 5 events can be replayed
	var replayed []codec.Event
	ReplayFile(FilePathFor(dir, 0), func(e codec.Event) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 5 {
		t.Errorf("expected 5 replayed events, got %d", len(replayed))
	}
	_ = w.Close()
}

func TestSyncInterval(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0, FsyncBatch: 99999, FsyncInterval: 1})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	// Write just one event — the interval is so small it should trip on any call
	w.Append(newEvent("user_1", "click", 1.0, 100))
	if w.batchSize != 0 {
		t.Errorf("batch should be synced due to interval, but batchSize=%d", w.batchSize)
	}
	_ = w.Close()
}

func TestReplayCorruptCRC(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.Append(newEvent("user_1", "click", 1.0, 100))
	w.Append(newEvent("user_2", "view", 2.0, 200))
	w.Close()

	path := FilePathFor(dir, 0)
	data, _ := os.ReadFile(path)

	// Corrupt a byte in the middle of the first record's payload.
	// Looking for the payload start:
	// Record: [magic:4][payload_len:varint][payload:N][ts:8][crc:4]
	// We need to find the payload offset
	offset := 4
	_, varintLen := codec.Uvarint(data[offset:])
	offset += varintLen
	payloadStart := offset

	// Flip one byte in the payload to invalidate the CRC
	data[payloadStart+2] ^= 0xFF

	var replayed []codec.Event
	Replay(data, func(e codec.Event) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 1 {
		t.Fatalf("expected 1 event (first skipped due to corrupt CRC), got %d", len(replayed))
	}
	if replayed[0].UserID != "user_2" {
		t.Errorf("expected user_2 after corrupt-skip, got %s", replayed[0].UserID)
	}
}

func TestWriterSize(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	w.Append(newEvent("user_1", "click", 1.0, 100))
	w.Append(newEvent("user_2", "view", 2.0, 200))
	w.Close()

	if w.Size() == 0 {
		t.Error("Size should be > 0 after appending events")
	}
}

func TestWriterCloseDoubleClose(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.Append(newEvent("user_1", "click", 1.0, 100))

	if err := w.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	// Second close should not panic but may return an error
	w.Close()
}

func TestReplaySkipsMagicInPayload(t *testing.T) {
	// If the payload happens to contain the magic byte sequence,
	// the replay algorithm should not be fooled because it processes
	// records as a whole, not scanning for magic within records.
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	// Write a valid record
	w.Append(newEvent("user_1", "click", 1.0, 100))
	w.Close()

	path := FilePathFor(dir, 0)
	data, _ := os.ReadFile(path)

	// Append raw magic bytes after a valid record (as if it were in a payload).
	// The replay should detect this as invalid magic and skip it since it will
	// try to decode from there but CRC will fail.
	magicBytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(magicBytes, Magic)
	// Append fake payload_len (0) + ts (8 bytes of zeros) + fake crc (4 bytes)
	garbage := make([]byte, 4+10+8+4) // payload_len varint(max 10) + payload + ts + crc
	garbage[4] = 1                    // payload_len as uvarint = 1
	// Payload = 1 garbage byte
	// TS = zeroed
	// CRC = zeroed (will not match)
	combined := append(data, append(magicBytes, garbage...)...)

	var replayed []codec.Event
	Replay(combined, func(e codec.Event) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != 1 {
		t.Errorf("expected 1 event (fake record skipped due to CRC), got %d", len(replayed))
	}
}

func TestEncodeRecord(t *testing.T) {
	// Verify the record encoding produces bytes that Replay can decode.
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	// These events are special values to exercise edge cases
	events := []codec.Event{
		newEvent("", "", 0.0, 0),
		newEvent("u", "a", 0.0, -1),
		newEvent("user", "purchase", -1.5, 1<<62),
	}
	for _, e := range events {
		w.Append(e)
	}
	w.Close()

	var replayed []codec.Event
	ReplayFile(FilePathFor(dir, 0), func(e codec.Event) error {
		replayed = append(replayed, e)
		return nil
	})

	if len(replayed) != len(events) {
		t.Fatalf("replayed %d events, want %d", len(replayed), len(events))
	}
	for i := range events {
		a, b := events[i], replayed[i]
		if a.UserID != b.UserID || a.Action != b.Action || a.Value != b.Value || a.TS != b.TS {
			t.Errorf("event[%d] mismatch: want %+v, got %+v", i, a, b)
		}
	}
}

func TestCompactAndReplayWithSnapshot(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0, MaxWALSize: 1})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	w.Append(newEvent("alice", "click", 5.0, 100))
	w.Append(newEvent("bob", "view", 3.0, 200))
	w.Append(newEvent("alice", "purchase", 10.0, 300))
	w.Sync()
	w.Close()

	path := FilePathFor(dir, 0)
	data, _ := os.ReadFile(path)
	t.Logf("WAL size before compact: %d bytes", len(data))

	w2, err := NewWriter(Config{Dir: dir, ShardID: 0, MaxWALSize: 1})
	if err != nil {
		t.Fatalf("NewWriter2: %v", err)
	}

	fvs := []codec.FeatureVector{
		{UserID: "alice", SumValue10m: 15.0, CountActions1h: 2, LastEventTS: 300, IsEmpty: false},
		{UserID: "bob", SumValue10m: 3.0, CountActions1h: 1, LastEventTS: 200, IsEmpty: false},
	}
	if err := w2.Compact(fvs); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	w2.Append(newEvent("charlie", "click", 7.0, 400))
	w2.Sync()
	w2.Close()

	var events []codec.Event
	var snapshots []codec.FeatureVector
	err = ReplayFileWithHandler(path, ReplayHandler{
		OnEvent: func(e codec.Event) error {
			events = append(events, e)
			return nil
		},
		OnSnapshot: func(f []codec.FeatureVector) error {
			snapshots = append(snapshots, f...)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("ReplayFile: %v", err)
	}

	if len(snapshots) != 2 {
		t.Errorf("expected 2 snapshot entries, got %d", len(snapshots))
	}
	if len(events) != 1 || events[0].UserID != "charlie" {
		t.Errorf("expected 1 event (charlie), got %d events", len(events))
	}
}

func TestNeedsCompaction(t *testing.T) {
	dir := t.TempDir()

	w, err := NewWriter(Config{Dir: dir, ShardID: 0, MaxWALSize: 500})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	for i := 0; i < 100; i++ {
		w.Append(newEvent("user", "click", 1.0, int64(i)))
	}
	w.Sync()

	if !w.NeedsCompaction() {
		t.Error("NeedsCompaction should be true when totalSize >= MaxWALSize")
	}
	w.Close()
}

func BenchmarkWriterAppend(b *testing.B) {
	dir := b.TempDir()
	w, err := NewWriter(Config{Dir: dir, ShardID: 0, FsyncBatch: b.N + 1})
	if err != nil {
		b.Fatalf("NewWriter: %v", err)
	}
	b.ResetTimer()

	e := newEvent("user_1", "click", 1.0, 100)
	for i := 0; i < b.N; i++ {
		w.Append(e)
	}

	b.StopTimer()
	w.Close()
}

func BenchmarkReplay(b *testing.B) {
	const numEvents = 10000

	dir := b.TempDir()
	w, err := NewWriter(Config{Dir: dir, ShardID: 0, FsyncBatch: numEvents + 1})
	if err != nil {
		b.Fatalf("NewWriter: %v", err)
	}
	e := newEvent("user_1", "click", 1.0, 100)
	for i := 0; i < numEvents; i++ {
		w.Append(e)
	}
	w.Close()

	data, _ := os.ReadFile(FilePathFor(dir, 0))
	b.SetBytes(int64(len(data)))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		Replay(data, func(e codec.Event) error {
			return nil
		})
	}
}
