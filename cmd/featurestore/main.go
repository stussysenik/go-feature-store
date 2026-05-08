package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/engine"
	"github.com/anomalyco/go-feature-store/pkg/server"
	"github.com/anomalyco/go-feature-store/pkg/shard"
	"github.com/anomalyco/go-feature-store/pkg/wal"
)

func main() {
	nShards := flag.Int("shards", 0, "number of shards (power of 2)")
	port := flag.Int("port", 9090, "TCP listen port")
	walDir := flag.String("wal-dir", "/tmp/fs-wal", "WAL directory")
	ringSize := flag.Int("ring-size", 1048576, "ring buffer size per shard")
	fsyncBatch := flag.Int("fsync-batch", 100, "events per fsync")
	fsyncInterval := flag.Duration("fsync-interval", 10*time.Millisecond, "max time between fsyncs")
	flag.Parse()

	ns := *nShards
	if ns == 0 {
		ns = runtime.GOMAXPROCS(0) * 2
	}
	if ns&(ns-1) != 0 {
		log.Fatalf("--shards must be a power of 2 (got %d)", ns)
	}

	if err := os.MkdirAll(*walDir, 0755); err != nil {
		log.Fatalf("mkdir %s: %v", *walDir, err)
	}

	router := shard.NewRouter(ns)

	for i := 0; i < ns; i++ {
		fm := engine.NewFeatureMap(*ringSize)

		w, err := wal.NewWriter(wal.Config{
			Dir:           *walDir,
			ShardID:       i,
			FsyncBatch:    *fsyncBatch,
			FsyncInterval: *fsyncInterval,
		})
		if err != nil {
			log.Fatalf("shard %d wal: %v", i, err)
		}

		if err := wal.ReplayFileWithHandler(wal.FilePathFor(*walDir, i), wal.ReplayHandler{
			OnEvent: func(e codec.Event) error {
				fm.Ingest(e)
				return nil
			},
			OnSnapshot: func(fvs []codec.FeatureVector) error {
				for _, fv := range fvs {
					fm.Restore(fv)
				}
				return nil
			},
		}); err != nil {
			log.Fatalf("shard %d replay: %v", i, err)
		}

		s := shard.NewShard(i, fm, w)
		router.Register(i, s)
	}

	addr := fmt.Sprintf(":%d", *port)
	srv := server.New(addr, router)
	if err := srv.Start(); err != nil {
		log.Fatalf("server: %v", err)
	}
	log.Printf("listening on %s, %d shards, wal=%s", addr, ns, *walDir)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	<-sigCh
	log.Println("shutting down...")

	srv.Stop()
	for i := 0; i < ns; i++ {
		s := router.ShardAt(i)
		s.Stop()
	}
}
