package codec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

const (
	TypeEvent         uint8 = 0x01
	TypeQuery         uint8 = 0x02
	TypeResponse      uint8 = 0x03
	TypeError         uint8 = 0x04
	TypeAck           uint8 = 0x05
	TypeBatchEvent    uint8 = 0x06
	TypeBatchResponse uint8 = 0x07
	TypeBatchQuery    uint8 = 0x08
)

const (
	WindowDefault uint8 = 0
	Window10m     uint8 = 1
	Window1h      uint8 = 2
)

const (
	ErrCodeUnknown      uint8 = 0
	ErrCodeInvalidFrame uint8 = 1
	ErrCodeCRC32        uint8 = 2
	ErrCodeInternal     uint8 = 3
)

const maxFramePayloadSize = 16 * 1024 * 1024

var crcTable = crc32.MakeTable(crc32.IEEE)

var (
	ErrFrameTooShort   = errors.New("codec: frame too short")
	ErrInvalidFrame    = errors.New("codec: invalid frame length")
	ErrCRC32Mismatch   = errors.New("codec: crc32 mismatch")
	ErrBufferTooShort  = errors.New("codec: buffer too short")
	ErrInvalidVarint   = errors.New("codec: invalid varint")
	ErrPayloadTooLarge = errors.New("codec: payload too large")
)

type Event struct {
	UserID string
	Action string
	Value  float64
	TS     int64
}

type FeatureVector struct {
	UserID         string
	SumValue10m    float64
	CountActions1h int64
	LastEventTS    int64
	IsEmpty        bool
}

type Query struct {
	UserID string
	Window uint8
}

func FrameSize(payloadLen int) int {
	return 4 + 1 + payloadLen + 4
}

func EncodeFrame(buf []byte, frameType uint8, payload []byte) int {
	payloadLen := len(payload)
	frameLen := 1 + payloadLen + 4
	totalLen := 4 + frameLen

	binary.LittleEndian.PutUint32(buf[0:4], uint32(frameLen))
	buf[4] = frameType
	copy(buf[5:], payload)

	crc := crc32.Checksum(buf[4:4+1+payloadLen], crcTable)
	binary.LittleEndian.PutUint32(buf[4+1+payloadLen:], crc)

	return totalLen
}

func DecodeFrame(data []byte) (uint8, []byte, error) {
	if len(data) < 9 {
		return 0, nil, ErrFrameTooShort
	}

	frameLen := binary.LittleEndian.Uint32(data[0:4])
	if int(frameLen) < 5 {
		return 0, nil, ErrInvalidFrame
	}
	if 4+int(frameLen) > len(data) {
		return 0, nil, ErrFrameTooShort
	}

	frameType := data[4]
	payloadLen := int(frameLen) - 5

	payload := data[5 : 5+payloadLen]
	expected := binary.LittleEndian.Uint32(data[5+payloadLen : 5+payloadLen+4])
	actual := crc32.Checksum(data[4:4+1+payloadLen], crcTable)
	if expected != actual {
		return 0, nil, ErrCRC32Mismatch
	}

	return frameType, payload, nil
}

func ReadFrame(r io.Reader, buf []byte) (uint8, []byte, error) {
	if _, err := io.ReadFull(r, buf[:4]); err != nil {
		return 0, nil, err
	}
	frameLen := binary.LittleEndian.Uint32(buf[0:4])
	if int(frameLen) < 5 {
		return 0, nil, ErrInvalidFrame
	}
	if int(frameLen) > maxFramePayloadSize {
		return 0, nil, ErrPayloadTooLarge
	}
	if _, err := io.ReadFull(r, buf[4:4+int(frameLen)]); err != nil {
		return 0, nil, err
	}
	return DecodeFrame(buf[:4+int(frameLen)])
}

func WriteFrame(w io.Writer, buf []byte, frameType uint8, payload []byte) error {
	n := EncodeFrame(buf, frameType, payload)
	_, err := w.Write(buf[:n])
	return err
}
