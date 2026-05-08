package engine

import (
	"sync"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/pool"
)

const (
	DefaultWindowNS = 3_600_000_000_000
)

type FeatureMap struct {
	mu      sync.Mutex
	entries map[string]*codec.FeatureVector
	rb      *RingBuffer
	done    chan struct{}
}

func NewFeatureMap(rbCap int) *FeatureMap {
	return &FeatureMap{
		entries: make(map[string]*codec.FeatureVector),
		rb:      NewRingBuffer(rbCap),
		done:    make(chan struct{}),
	}
}

func (fm *FeatureMap) Get(userID string) *codec.FeatureVector {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	src, ok := fm.entries[userID]
	if !ok {
		return nil
	}
	fv := pool.GetFeatureVector()
	*fv = *src
	return fv
}

func (fm *FeatureMap) Ingest(event codec.Event) {
	fm.rb.Push(event)

	fm.mu.Lock()
	defer fm.mu.Unlock()
	fv, ok := fm.entries[event.UserID]
	if !ok {
		fv = pool.GetFeatureVector()
		fv.UserID = event.UserID
		fm.entries[event.UserID] = fv
	}
	fv.SumValue10m += event.Value
	fv.CountActions1h++
	fv.LastEventTS = event.TS
	fv.IsEmpty = false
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
		fm.mu.Lock()
		defer fm.mu.Unlock()
		fv, ok := fm.entries[e.UserID]
		if !ok {
			return true
		}
		fv.SumValue10m -= e.Value
		fv.CountActions1h--
		return true
	})
}

func (fm *FeatureMap) Len() uint64 {
	return fm.rb.Len()
}

func (fm *FeatureMap) EntryCount() int {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	return len(fm.entries)
}
