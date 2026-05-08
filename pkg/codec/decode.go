package codec

import (
	"encoding/binary"
	"math"
	"unsafe"
)

func bytesToString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func DecodeEvent(buf []byte) (Event, int, error) {
	var e Event
	pos := 0

	if len(buf) < pos+1 {
		return e, 0, ErrBufferTooShort
	}
	userIDLen := int(buf[pos])
	pos++

	if userIDLen > 0 {
		if len(buf) < pos+userIDLen {
			return e, 0, ErrBufferTooShort
		}
		e.UserID = bytesToString(buf[pos : pos+userIDLen])
		pos += userIDLen
	}

	if len(buf) < pos+1 {
		return e, 0, ErrBufferTooShort
	}
	actionLen := int(buf[pos])
	pos++

	if actionLen > 0 {
		if len(buf) < pos+actionLen {
			return e, 0, ErrBufferTooShort
		}
		e.Action = bytesToString(buf[pos : pos+actionLen])
		pos += actionLen
	}

	if len(buf) < pos+8 {
		return e, 0, ErrBufferTooShort
	}
	e.Value = math.Float64frombits(binary.LittleEndian.Uint64(buf[pos:]))
	pos += 8

	ts, n := Varint(buf[pos:])
	if n <= 0 {
		return e, 0, ErrInvalidVarint
	}
	e.TS = ts
	pos += n

	return e, pos, nil
}

func DecodeQuery(buf []byte) (Query, int, error) {
	var q Query
	pos := 0

	if len(buf) < pos+1 {
		return q, 0, ErrBufferTooShort
	}
	userIDLen := int(buf[pos])
	pos++

	if userIDLen > 0 {
		if len(buf) < pos+userIDLen {
			return q, 0, ErrBufferTooShort
		}
		q.UserID = bytesToString(buf[pos : pos+userIDLen])
		pos += userIDLen
	}

	if len(buf) < pos+1 {
		return q, 0, ErrBufferTooShort
	}
	q.Window = buf[pos]
	pos++

	return q, pos, nil
}

func DecodeResponse(buf []byte) (FeatureVector, int, error) {
	var fv FeatureVector
	pos := 0

	if len(buf) < pos+1 {
		return fv, 0, ErrBufferTooShort
	}
	userIDLen := int(buf[pos])
	pos++

	if userIDLen > 0 {
		if len(buf) < pos+userIDLen {
			return fv, 0, ErrBufferTooShort
		}
		fv.UserID = bytesToString(buf[pos : pos+userIDLen])
		pos += userIDLen
	}

	if len(buf) < pos+8 {
		return fv, 0, ErrBufferTooShort
	}
	fv.SumValue10m = math.Float64frombits(binary.LittleEndian.Uint64(buf[pos:]))
	pos += 8

	count, n := Varint(buf[pos:])
	if n <= 0 {
		return fv, 0, ErrInvalidVarint
	}
	fv.CountActions1h = count
	pos += n

	lastTS, n := Varint(buf[pos:])
	if n <= 0 {
		return fv, 0, ErrInvalidVarint
	}
	fv.LastEventTS = lastTS
	pos += n

	if len(buf) < pos+1 {
		return fv, 0, ErrBufferTooShort
	}
	fv.IsEmpty = buf[pos] != 0
	pos++

	return fv, pos, nil
}

func DecodeError(buf []byte) (uint8, string, int, error) {
	pos := 0

	if len(buf) < pos+1 {
		return 0, "", 0, ErrBufferTooShort
	}
	code := buf[pos]
	pos++

	if len(buf) < pos+1 {
		return 0, "", 0, ErrBufferTooShort
	}
	msgLen := int(buf[pos])
	pos++

	var msg string
	if msgLen > 0 {
		if len(buf) < pos+msgLen {
			return 0, "", 0, ErrBufferTooShort
		}
		msg = bytesToString(buf[pos : pos+msgLen])
		pos += msgLen
	}

	return code, msg, pos, nil
}

func DecodeBatchEvents(buf []byte) ([]Event, error) {
	count, n := Uvarint(buf)
	if n <= 0 {
		return nil, ErrInvalidVarint
	}
	pos := n

	events := make([]Event, 0, count)
	for i := uint64(0); i < count; i++ {
		e, n, err := DecodeEvent(buf[pos:])
		if err != nil {
			return nil, err
		}
		events = append(events, e)
		pos += n
	}
	return events, nil
}

func DecodeBatchResponses(buf []byte) ([]FeatureVector, error) {
	count, n := Uvarint(buf)
	if n <= 0 {
		return nil, ErrInvalidVarint
	}
	pos := n

	fvs := make([]FeatureVector, 0, count)
	for i := uint64(0); i < count; i++ {
		fv, n, err := DecodeResponse(buf[pos:])
		if err != nil {
			return nil, err
		}
		fvs = append(fvs, fv)
		pos += n
	}
	return fvs, nil
}

func DecodeBatchQuery(buf []byte) ([]Query, error) {
	count, n := Uvarint(buf)
	if n <= 0 {
		return nil, ErrInvalidVarint
	}
	pos := n

	queries := make([]Query, 0, count)
	for i := uint64(0); i < count; i++ {
		q, n, err := DecodeQuery(buf[pos:])
		if err != nil {
			return nil, err
		}
		queries = append(queries, q)
		pos += n
	}
	return queries, nil
}
