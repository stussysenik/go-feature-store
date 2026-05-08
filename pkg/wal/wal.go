package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
)

const (
	Magic         = 0xA1B2C3D4
	SnapshotMagic = 0xB1C2D3E4

	DefaultFsyncBatch    = 100
	DefaultFsyncInterval = 10 * time.Millisecond
	DefaultMaxWALSize    = 256 * 1024 * 1024

	recordBufSize = 4096
)

var crcTable = crc32.MakeTable(crc32.IEEE)

var (
	ErrInvalidMagic = errors.New("wal: invalid magic")
	ErrCorruptCRC   = errors.New("wal: crc32 mismatch")
)

type Config struct {
	Dir           string
	ShardID       int
	FsyncBatch    int
	FsyncInterval time.Duration
	MaxWALSize    int64
}

func (c Config) defaults() Config {
	if c.FsyncBatch <= 0 {
		c.FsyncBatch = DefaultFsyncBatch
	}
	if c.FsyncInterval <= 0 {
		c.FsyncInterval = DefaultFsyncInterval
	}
	if c.MaxWALSize <= 0 {
		c.MaxWALSize = DefaultMaxWALSize
	}
	return c
}

type Writer struct {
	mu   sync.Mutex
	file *os.File
	buf  []byte
	cfg  Config

	batchCount int
	batchSize  int64
	lastSync   time.Time
	totalSize  int64
}

func NewWriter(cfg Config) (*Writer, error) {
	cfg = cfg.defaults()

	if err := os.MkdirAll(cfg.Dir, 0755); err != nil {
		return nil, err
	}

	path := FilePathFor(cfg.Dir, cfg.ShardID)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}

	return &Writer{
		file:     f,
		buf:      make([]byte, recordBufSize),
		cfg:      cfg,
		lastSync: time.Now(),
	}, nil
}

func FilePathFor(dir string, shardID int) string {
	return filepath.Join(dir, "shard_"+strconv.Itoa(shardID)+".wal")
}

func (w *Writer) Append(event codec.Event) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	n := w.encodeRecord(event)
	if _, err := w.file.Write(w.buf[:n]); err != nil {
		return err
	}

	w.batchCount++
	recordSize := int64(n)
	w.batchSize += recordSize
	w.totalSize += recordSize

	if w.batchCount >= w.cfg.FsyncBatch || time.Since(w.lastSync) >= w.cfg.FsyncInterval {
		return w.syncLocked()
	}
	return nil
}

func (w *Writer) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncLocked()
}

func (w *Writer) syncLocked() error {
	if w.batchSize == 0 {
		return nil
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.batchCount = 0
	w.batchSize = 0
	w.lastSync = time.Now()
	return nil
}

func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.syncLocked(); err != nil {
		w.file.Close()
		return err
	}
	return w.file.Close()
}

func (w *Writer) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.totalSize
}

func (w *Writer) NeedsCompaction() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.totalSize >= w.cfg.MaxWALSize
}

func (w *Writer) Compact(fvs []codec.FeatureVector) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(fvs) == 0 {
		return nil
	}

	dir := w.cfg.Dir
	id := w.cfg.ShardID
	tmpPath := filepath.Join(dir, fmt.Sprintf("shard_%d.compact_tmp", id))
	finalPath := FilePathFor(dir, id)

	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}

	payloadSize := codec.SizeUvarint(uint64(len(fvs)))
	for _, fv := range fvs {
		payloadSize += codec.ResponseSize(fv)
	}

	compactBuf := make([]byte, 4+10+payloadSize+8+4)
	pos := 0

	binary.LittleEndian.PutUint32(compactBuf[pos:], SnapshotMagic)
	pos += 4

	n := codec.PutUvarint(compactBuf[pos:], uint64(payloadSize))
	pos += n

	payloadStart := pos
	pos += codec.PutUvarint(compactBuf[pos:], uint64(len(fvs)))
	for _, fv := range fvs {
		pos += codec.EncodeResponse(compactBuf[pos:], fv)
	}

	binary.LittleEndian.PutUint64(compactBuf[pos:], uint64(time.Now().UnixNano()))
	pos += 8

	hasher := crc32.NewIEEE()
	hasher.Write(compactBuf[payloadStart:pos])
	binary.LittleEndian.PutUint32(compactBuf[pos:], hasher.Sum32())
	pos += 4

	if _, err := f.Write(compactBuf[:pos]); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return err
	}
	f.Close()

	oldFile := w.file
	if err := oldFile.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		os.Remove(tmpPath)
		return err
	}

	newF, err := os.OpenFile(finalPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	w.file = newF
	w.totalSize = int64(pos)
	w.batchCount = 0
	w.batchSize = 0
	w.lastSync = time.Now()

	return nil
}

func (w *Writer) encodeRecord(event codec.Event) int {
	var payloadBuf [530]byte
	payloadLen := codec.EncodeEvent(payloadBuf[:], event)
	payload := payloadBuf[:payloadLen]
	ts := event.TS

	pos := 0
	binary.LittleEndian.PutUint32(w.buf[pos:], Magic)
	pos += 4

	n := codec.PutUvarint(w.buf[pos:], uint64(payloadLen))
	pos += n

	copy(w.buf[pos:], payload)
	pos += payloadLen

	tsStart := pos
	binary.LittleEndian.PutUint64(w.buf[pos:], uint64(ts))
	pos += 8

	h := crc32.NewIEEE()
	h.Write(payload)
	h.Write(w.buf[tsStart:pos])
	binary.LittleEndian.PutUint32(w.buf[pos:], h.Sum32())
	pos += 4

	return pos
}

type ReplayHandler struct {
	OnEvent    func(codec.Event) error
	OnSnapshot func([]codec.FeatureVector) error
}

func ReplayFile(path string, fn func(codec.Event) error) error {
	return ReplayFileWithHandler(path, ReplayHandler{OnEvent: fn})
}

func ReplayFileWithHandler(path string, h ReplayHandler) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return ReplayWithHandler(data, h)
}

func Replay(data []byte, fn func(codec.Event) error) error {
	return ReplayWithHandler(data, ReplayHandler{OnEvent: fn})
}

func ReplayWithHandler(data []byte, handler ReplayHandler) error {
	offset := 0
	for offset < len(data) {
		if len(data[offset:]) < 4 {
			break
		}
		magic := binary.LittleEndian.Uint32(data[offset:])

		if magic == SnapshotMagic && handler.OnSnapshot != nil {
			offset += 4

			payloadLen, varintLen := codec.Uvarint(data[offset:])
			if varintLen <= 0 {
				offset++
				continue
			}
			offset += varintLen

			if offset+int(payloadLen)+8+4 > len(data) {
				break
			}

			payload := data[offset : offset+int(payloadLen)]
			offset += int(payloadLen)

			_ = int64(binary.LittleEndian.Uint64(data[offset:]))
			offset += 8

			expectedCRC := binary.LittleEndian.Uint32(data[offset:])
			offset += 4

			payloadStart := offset - int(payloadLen) - 8 - 4
			hasher := crc32.NewIEEE()
			hasher.Write(data[payloadStart : payloadStart+int(payloadLen)+8])
			if hasher.Sum32() != expectedCRC {
				continue
			}

			fvs, err := codec.DecodeBatchResponses(payload)
			if err != nil {
				continue
			}

			if err := handler.OnSnapshot(fvs); err != nil {
				return err
			}
			continue
		}

		if magic != Magic {
			offset++
			continue
		}
		offset += 4

		payloadLen, varintLen := codec.Uvarint(data[offset:])
		if varintLen <= 0 {
			offset++
			continue
		}
		offset += varintLen

		if offset+int(payloadLen)+8+4 > len(data) {
			break
		}

		payload := data[offset : offset+int(payloadLen)]
		offset += int(payloadLen)

		ts := int64(binary.LittleEndian.Uint64(data[offset:]))
		offset += 8

		expectedCRC := binary.LittleEndian.Uint32(data[offset:])
		offset += 4

		hasher := crc32.NewIEEE()
		hasher.Write(payload)
		var ts8 [8]byte
		binary.LittleEndian.PutUint64(ts8[:], uint64(ts))
		hasher.Write(ts8[:])
		if hasher.Sum32() != expectedCRC {
			continue
		}

		event, _, err := codec.DecodeEvent(payload)
		if err != nil {
			continue
		}

		if handler.OnEvent != nil {
			if err := handler.OnEvent(event); err != nil {
				return err
			}
		}
	}
	return nil
}
