package engine

import (
	"math/bits"
	"sync/atomic"

	"github.com/anomalyco/go-feature-store/pkg/codec"
)

type RingBuffer struct {
	buf  []codec.Event
	head uint64
	tail uint64
	mask uint64
}

func nextPow2(v int) int {
	if v <= 1 {
		return 1
	}
	return 1 << (bits.Len(uint(v - 1)))
}

func NewRingBuffer(capacity int) *RingBuffer {
	sz := nextPow2(capacity)
	return &RingBuffer{
		buf:  make([]codec.Event, sz),
		mask: uint64(sz - 1),
	}
}

func (rb *RingBuffer) Push(e codec.Event) bool {
	for {
		t := atomic.LoadUint64(&rb.tail)
		nxt := t + 1
		h := atomic.LoadUint64(&rb.head)
		if nxt-h > uint64(len(rb.buf)) {
			return false
		}
		rb.buf[t&rb.mask] = e
		if atomic.CompareAndSwapUint64(&rb.tail, t, nxt) {
			return true
		}
	}
}

func (rb *RingBuffer) ScanAndPrune(fn func(codec.Event) bool) int {
	h := atomic.LoadUint64(&rb.head)
	t := atomic.LoadUint64(&rb.tail)
	pruned := 0
	for h < t {
		if fn(rb.buf[h&rb.mask]) {
			pruned++
			h++
		} else {
			break
		}
	}
	if pruned > 0 {
		atomic.StoreUint64(&rb.head, h)
	}
	return pruned
}

func (rb *RingBuffer) Len() uint64 {
	h := atomic.LoadUint64(&rb.head)
	t := atomic.LoadUint64(&rb.tail)
	return t - h
}

func (rb *RingBuffer) Cap() int {
	return len(rb.buf)
}
