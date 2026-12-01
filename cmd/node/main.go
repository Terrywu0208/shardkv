// Command node runs one shardkv replica.
//
// Example (3-node group):
//
//	node -id 0 -addr 127.0.0.1:24001 -peers 127.0.0.1:24001,127.0.0.1:24002,127.0.0.1:24003 -data /tmp/skv0
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Terrywu0208/shardkv/internal/kv"
	"github.com/Terrywu0208/shardkv/internal/metrics"
	"github.com/Terrywu0208/shardkv/internal/paxos"
	"github.com/Terrywu0208/shardkv/internal/server"
	"github.com/Terrywu0208/shardkv/internal/wal"
)

func main() {
	id := flag.Int("id", 0, "node id within the group")
	addr := flag.String("addr", "127.0.0.1:24001", "listen address")
	peers := flag.String("peers", "", "comma-separated peer addresses (index = node id), including self")
	data := flag.String("data", "", "data directory for the WAL (default: temp dir)")
	batchWindow := flag.Duration("batch-window", 2*time.Millisecond, "leader batching window (0 disables)")
	leaseReads := flag.Bool("lease-reads", true, "serve linearizable reads from the leader lease")
	metricsAddr := flag.String("metrics-addr", "", "if set, serve Prometheus metrics on /metrics and health on /healthz at this address")
	snapshotEvery := flag.Int("snapshot-every", 1000, "snapshot + compact the log after this many applied entries (0 disables)")
	flag.Parse()

	peerList := strings.Split(*peers, ",")
	if len(peerList) == 0 || *peers == "" {
		peerList = []string{*addr}
	}
	dir := *data
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", fmt.Sprintf("shardkv-node%d-", *id))
		if err != nil {
			panic(err)
		}
	}
	w, snap, records, err := wal.OpenWithSnapshot(dir)
	if err != nil {
		panic(err)
	}
	store := kv.NewStore()
	pcfg := paxos.DefaultConfig()
	pcfg.SnapshotEvery = *snapshotEvery
	node := paxos.NewNode(*id, peerList, store, w, pcfg)
	if snap != nil {
		node.LoadSnapshot(snap.UpTo, snap.State)
	}
	node.LoadRecovered(records)
	reg := metrics.New()
	node.SetMetrics(reg)
	srv := server.New(node, store, server.Options{
		BatchWindow: *batchWindow, BatchMax: 128, LeaseReads: *leaseReads,
	})
	srv.SetMetrics(reg)
	if err := node.Start(*addr); err != nil {
		panic(err)
	}
	if *metricsAddr != "" {
		go func() {
			_ = http.ListenAndServe(*metricsAddr, reg.Handler())
		}()
	}
	snapNote := ""
	if snap != nil {
		snapNote = fmt.Sprintf(", snapshot at slot %d", snap.UpTo)
	}
	fmt.Printf("shardkv node %d listening on %s (data: %s, recovered %d entries%s)\n",
		*id, *addr, dir, len(records), snapNote)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	node.Stop()
}
