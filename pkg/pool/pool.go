package pool

import (
	"sync"

	"github.com/anomalyco/go-feature-store/pkg/codec"
)

const (
	FrameBufSize  = 4096
	EncodeBufSize = 1024
)

var FramePool = sync.Pool{
	New: func() any {
		buf := make([]byte, FrameBufSize)
		return &buf
	},
}

var EncodePool = sync.Pool{
	New: func() any {
		buf := make([]byte, EncodeBufSize)
		return &buf
	},
}

var FeatureVectorPool = sync.Pool{
	New: func() any {
		return &codec.FeatureVector{}
	},
}

var EventPool = sync.Pool{
	New: func() any {
		return &codec.Event{}
	},
}

func GetFrameBuf() *[]byte  { return FramePool.Get().(*[]byte) }
func PutFrameBuf(b *[]byte) { FramePool.Put(b) }

func GetEncodeBuf() *[]byte  { return EncodePool.Get().(*[]byte) }
func PutEncodeBuf(b *[]byte) { EncodePool.Put(b) }

func GetFeatureVector() *codec.FeatureVector { return FeatureVectorPool.Get().(*codec.FeatureVector) }
func PutFeatureVector(fv *codec.FeatureVector) {
	fv.UserID = ""
	fv.SumValue10m = 0
	fv.CountActions1h = 0
	fv.LastEventTS = 0
	fv.IsEmpty = false
	FeatureVectorPool.Put(fv)
}

func GetEvent() *codec.Event { return EventPool.Get().(*codec.Event) }
func PutEvent(e *codec.Event) {
	e.UserID = ""
	e.Action = ""
	e.Value = 0
	e.TS = 0
	EventPool.Put(e)
}
