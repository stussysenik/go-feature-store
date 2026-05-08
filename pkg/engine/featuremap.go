package engine

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/pool"
)

const (
	Window10mNS = 600_000_000_000
	Window1hNS  = 3_600_000_000_000
)

type FeatureMap struct {
	mu      sync.RWMutex
	entries map[string]*atomic.Value
	rb      *RingBuffer
	head10m uint64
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

	elem := fm.ensureEntry(event.UserID)

	old := elem.Load().(*codec.FeatureVector)
	new := &codec.FeatureVector{}
	*new = *old
	new.SumValue10m += event.Value
	new.CountActions1h++
	new.LastEventTS = event.TS
	new.IsEmpty = false
	elem.Store(new)
}

func (fm *FeatureMap) Restore(fv codec.FeatureVector) {
	elem := fm.ensureEntry(fv.UserID)
	copy := &codec.FeatureVector{}
	*copy = fv
	elem.Store(copy)
}

func (fm *FeatureMap) ensureEntry(userID string) *atomic.Value {
	fm.mu.RLock()
	elem, ok := fm.entries[userID]
	fm.mu.RUnlock()
	if !ok {
		fm.mu.Lock()
		elem, ok = fm.entries[userID]
		if !ok {
			elem = &atomic.Value{}
			fv := &codec.FeatureVector{UserID: userID}
			elem.Store(fv)
			fm.entries[userID] = elem
		}
		fm.mu.Unlock()
	}
	return elem
}
func (fm *FeatureMap) Prune(now int64) {
	fm.prune10m(now)
	fm.prune1h(now)
}

func (fm *FeatureMap) StartPruner(interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-fm.done:
				return
			case now := <-ticker.C:
				fm.prune10m(now.UnixNano())
				fm.prune1h(now.UnixNano())
			}
		}
	}()
}

func (fm *FeatureMap) StopPruner() {
	close(fm.done)
}

func (fm *FeatureMap) prune10m(now int64) {
	for {
		h10m := atomic.LoadUint64(&fm.head10m)
		t := atomic.LoadUint64(&fm.rb.tail)
		if h10m >= t {
			break
		}
		e := fm.rb.buf[h10m&fm.rb.mask]
		if now-e.TS <= Window10mNS {
			break
		}
		elem := fm.userEntry(e.UserID)
		if elem != nil {
			old := elem.Load().(*codec.FeatureVector)
			new := &codec.FeatureVector{}
			*new = *old
			new.SumValue10m -= e.Value
			elem.Store(new)
		}
		atomic.StoreUint64(&fm.head10m, h10m+1)
	}
}

func (fm *FeatureMap) prune1h(now int64) {
	fm.rb.ScanAndPrune(func(e codec.Event) bool {
		if now-e.TS <= Window1hNS {
			return false
		}
		elem := fm.userEntry(e.UserID)
		if elem != nil {
			old := elem.Load().(*codec.FeatureVector)
			new := &codec.FeatureVector{}
			*new = *old
			new.CountActions1h--
			elem.Store(new)
		}
		return true
	})
}

func (fm *FeatureMap) userEntry(userID string) *atomic.Value {
	fm.mu.RLock()
	elem, ok := fm.entries[userID]
	fm.mu.RUnlock()
	if !ok {
		return nil
	}
	return elem
}

func (fm *FeatureMap) Len() uint64 {
	return fm.rb.Len()
}

func (fm *FeatureMap) EntryCount() int {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	return len(fm.entries)
}

func (fm *FeatureMap) Snapshot() []codec.FeatureVector {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	fvs := make([]codec.FeatureVector, 0, len(fm.entries))
	for _, elem := range fm.entries {
		val := elem.Load()
		if val == nil {
			continue
		}
		src := val.(*codec.FeatureVector)
		fvs = append(fvs, *src)
	}
	return fvs
}
