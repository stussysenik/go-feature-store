package codec

import (
	"encoding/binary"
	"math"
)

func EncodeEvent(buf []byte, e Event) int {
	pos := 0
	buf[pos] = uint8(len(e.UserID))
	pos++
	copy(buf[pos:], e.UserID)
	pos += len(e.UserID)
	buf[pos] = uint8(len(e.Action))
	pos++
	copy(buf[pos:], e.Action)
	pos += len(e.Action)
	binary.LittleEndian.PutUint64(buf[pos:], math.Float64bits(e.Value))
	pos += 8
	pos += PutVarint(buf[pos:], e.TS)
	return pos
}

func EventSize(e Event) int {
	return 1 + len(e.UserID) + 1 + len(e.Action) + 8 + SizeVarint(e.TS)
}

func EventMaxSize(userIDLen, actionLen int) int {
	return 1 + userIDLen + 1 + actionLen + 8 + 10
}

func EncodeQuery(buf []byte, q Query) int {
	pos := 0
	buf[pos] = uint8(len(q.UserID))
	pos++
	copy(buf[pos:], q.UserID)
	pos += len(q.UserID)
	buf[pos] = q.Window
	pos++
	return pos
}

func QuerySize(q Query) int {
	return 1 + len(q.UserID) + 1
}

func EncodeResponse(buf []byte, fv FeatureVector) int {
	pos := 0
	buf[pos] = uint8(len(fv.UserID))
	pos++
	copy(buf[pos:], fv.UserID)
	pos += len(fv.UserID)
	binary.LittleEndian.PutUint64(buf[pos:], math.Float64bits(fv.SumValue10m))
	pos += 8
	pos += PutVarint(buf[pos:], fv.CountActions1h)
	pos += PutVarint(buf[pos:], fv.LastEventTS)
	if fv.IsEmpty {
		buf[pos] = 1
	} else {
		buf[pos] = 0
	}
	pos++
	return pos
}

func ResponseSize(fv FeatureVector) int {
	return 1 + len(fv.UserID) + 8 + SizeVarint(fv.CountActions1h) + SizeVarint(fv.LastEventTS) + 1
}

func EncodeAck(buf []byte) int {
	buf[0] = 0
	return 1
}

func EncodeError(buf []byte, code uint8, msg string) int {
	pos := 0
	buf[pos] = code
	pos++
	buf[pos] = uint8(len(msg))
	pos++
	copy(buf[pos:], msg)
	pos += len(msg)
	return pos
}

func ErrorSize(msgLen int) int {
	return 1 + 1 + msgLen
}

func EncodeBatchEvents(buf []byte, events []Event) int {
	pos := 0
	pos += PutUvarint(buf[pos:], uint64(len(events)))
	for _, e := range events {
		pos += EncodeEvent(buf[pos:], e)
	}
	return pos
}

func EncodeBatchResponses(buf []byte, fvs []FeatureVector) int {
	pos := 0
	pos += PutUvarint(buf[pos:], uint64(len(fvs)))
	for _, fv := range fvs {
		pos += EncodeResponse(buf[pos:], fv)
	}
	return pos
}

func EncodeBatchQuery(buf []byte, queries []Query) int {
	pos := 0
	pos += PutUvarint(buf[pos:], uint64(len(queries)))
	for _, q := range queries {
		pos += EncodeQuery(buf[pos:], q)
	}
	return pos
}
