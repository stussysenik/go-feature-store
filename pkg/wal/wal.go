package wal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
)

const (
	Magic = 0xA1B2C3D4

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
	n := w.encodeRecord(event)
	if _, err := w.file.Write(w.buf[:n]); err != nil {
		return err
	}

	w.batchCount++
	recordSize := int64(n)
	w.batchSize += recordSize
	w.totalSize += recordSize

	if w.batchCount >= w.cfg.FsyncBatch || time.Since(w.lastSync) >= w.cfg.FsyncInterval {
		return w.Sync()
	}
	return nil
}

func (w *Writer) Sync() error {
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
	if err := w.Sync(); err != nil {
		w.file.Close()
		return err
	}
	return w.file.Close()
}

func (w *Writer) Size() int64 {
	return w.totalSize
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

func ReplayFile(path string, fn func(codec.Event) error) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return Replay(data, fn)
}

func Replay(data []byte, fn func(codec.Event) error) error {
	offset := 0
	for offset < len(data) {
		if len(data[offset:]) < 4 {
			break
		}
		magic := binary.LittleEndian.Uint32(data[offset:])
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

		h := crc32.NewIEEE()
		h.Write(payload)
		var ts8 [8]byte
		binary.LittleEndian.PutUint64(ts8[:], uint64(ts))
		h.Write(ts8[:])
		if h.Sum32() != expectedCRC {
			continue
		}

		event, _, err := codec.DecodeEvent(payload)
		if err != nil {
			continue
		}

		if err := fn(event); err != nil {
			return err
		}
	}
	return nil
}
