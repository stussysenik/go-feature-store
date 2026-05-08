package shard

import (
	"hash/fnv"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/engine"
	"github.com/anomalyco/go-feature-store/pkg/wal"
)

type queryReq struct {
	userID string
	window uint8
	done   chan *codec.FeatureVector
}

type Shard struct {
	id            int
	engine        *engine.FeatureMap
	writer        *wal.Writer
	events        chan codec.Event
	queries       chan queryReq
	done          chan struct{}
	pruneInterval time.Duration
}

func NewShard(id int, fm *engine.FeatureMap, w *wal.Writer) *Shard {
	s := &Shard{
		id:            id,
		engine:        fm,
		writer:        w,
		events:        make(chan codec.Event, 256),
		queries:       make(chan queryReq, 256),
		done:          make(chan struct{}),
		pruneInterval: time.Second,
	}
	go s.loop()
	return s
}

func (s *Shard) loop() {
	ticker := time.NewTicker(s.pruneInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case now := <-ticker.C:
			s.engine.Prune(now.UnixNano())
		case e := <-s.events:
			s.writer.Append(e)
			s.engine.Ingest(e)
			if s.writer.NeedsCompaction() {
				fvs := s.engine.Snapshot()
				s.writer.Compact(fvs)
			}
		case q := <-s.queries:
			fv := s.engine.Get(q.userID)
			if fv == nil {
				fv = &codec.FeatureVector{UserID: q.userID, IsEmpty: true}
			}
			q.done <- fv
		}
	}
}

func (s *Shard) Ingest(e codec.Event) {
	s.events <- e
}

func (s *Shard) Query(userID string, window uint8) *codec.FeatureVector {
	req := queryReq{
		userID: userID,
		window: window,
		done:   make(chan *codec.FeatureVector, 1),
	}
	s.queries <- req
	return <-req.done
}

func (s *Shard) Stop() {
	close(s.done)
}

type Router struct {
	shards    []*Shard
	numShards int
}

func NewRouter(numShards int) *Router {
	return &Router{
		shards:    make([]*Shard, numShards),
		numShards: numShards,
	}
}

func (r *Router) Register(id int, s *Shard) {
	r.shards[id] = s
}

func (r *Router) ShardAt(id int) *Shard {
	return r.shards[id]
}

func (r *Router) NumShards() int {
	return r.numShards
}

func (r *Router) Route(userID string) *Shard {
	h := fnv.New64a()
	h.Write([]byte(userID))
	idx := int(h.Sum64() % uint64(r.numShards))
	return r.shards[idx]
}

func (r *Router) Ingest(e codec.Event) {
	s := r.Route(e.UserID)
	s.Ingest(e)
}

func (r *Router) Query(userID string, window uint8) *codec.FeatureVector {
	return r.Route(userID).Query(userID, window)
}

func (r *Router) QueryBatch(queries []codec.Query) []codec.FeatureVector {
	results := make([]codec.FeatureVector, len(queries))
	for i, q := range queries {
		fv := r.Route(q.UserID).Query(q.UserID, q.Window)
		if fv != nil {
			results[i] = *fv
		} else {
			results[i] = codec.FeatureVector{UserID: q.UserID, IsEmpty: true}
		}
	}
	return results
}
