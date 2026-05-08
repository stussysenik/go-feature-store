package engine

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/pool"
)

const (
	DefaultWindowNS = 3_600_000_000_000
)

type FeatureMap struct {
	mu      sync.RWMutex
	entries map[string]*atomic.Value
	rb      *RingBuffer
	done    chan struct{}
}

func NewFeatureMap(rbCap int) *FeatureMap {
	return &FeatureMap{
		entries: make(map[string]*atomic.Value),
		rb:      NewRingBuffer(rbCap),
		done:    make(chan struct{}),
	}
}

func (fm *FeatureMap) Get(userID string) *codec.FeatureVector {
	fm.mu.RLock()
	elem, ok := fm.entries[userID]
	fm.mu.RUnlock()
	if !ok {
		return nil
	}
	val := elem.Load()
	if val == nil {
		return nil
	}
	src := val.(*codec.FeatureVector)
	fv := pool.GetFeatureVector()
	*fv = *src
	return fv
}

func (fm *FeatureMap) Ingest(event codec.Event) {
	fm.rb.Push(event)

	fm.mu.RLock()
	elem, ok := fm.entries[event.UserID]
	fm.mu.RUnlock()
	if !ok {
		fm.mu.Lock()
		elem, ok = fm.entries[event.UserID]
		if !ok {
			elem = &atomic.Value{}
			fv := &codec.FeatureVector{UserID: event.UserID}
			elem.Store(fv)
			fm.entries[event.UserID] = elem
		}
		fm.mu.Unlock()
	}

	old := elem.Load().(*codec.FeatureVector)
	new := &codec.FeatureVector{}
	*new = *old
	new.SumValue10m += event.Value
	new.CountActions1h++
	new.LastEventTS = event.TS
	new.IsEmpty = false
	elem.Store(new)
}

func (fm *FeatureMap) StartPruner(interval time.Duration, windowNS int64) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-fm.done:
				return
			case now := <-ticker.C:
				fm.prune(now.UnixNano(), windowNS)
			}
		}
	}()
}

func (fm *FeatureMap) StopPruner() {
	close(fm.done)
}

func (fm *FeatureMap) prune(now int64, windowNS int64) {
	fm.rb.ScanAndPrune(func(e codec.Event) bool {
		if now-e.TS <= windowNS {
			return false
		}
		fm.mu.RLock()
		elem, ok := fm.entries[e.UserID]
		fm.mu.RUnlock()
		if !ok {
			return true
		}
		old := elem.Load().(*codec.FeatureVector)
		new := &codec.FeatureVector{}
		*new = *old
		new.SumValue10m -= e.Value
		new.CountActions1h--
		elem.Store(new)
		return true
	})
}

func (fm *FeatureMap) Len() uint64 {
	return fm.rb.Len()
}

func (fm *FeatureMap) EntryCount() int {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	return len(fm.entries)
}
