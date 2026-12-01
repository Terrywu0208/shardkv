// Command bench runs a YCSB-style workload against an in-process shardkv
// deployment (real TCP RPC on loopback) and reports throughput and latency
// percentiles. It exists to produce the before/after numbers for the
// performance work; every run prints its full configuration so results are
// reproducible.
package main

import (
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Terrywu0208/shardkv/internal/cluster"
	"github.com/Terrywu0208/shardkv/internal/server"
	"github.com/Terrywu0208/shardkv/internal/shard"
)

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p * float64(len(sorted)))
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}

func main() {
	groups := flag.Int("groups", 1, "number of replica groups (shards = groups for routing)")
	nodesPer := flag.Int("nodes-per-group", 3, "replicas per group")
	numClients := flag.Int("clients", 8, "concurrent clients")
	opsPerClient := flag.Int("ops", 500, "operations per client")
	readRatio := flag.Float64("read-ratio", 0.5, "fraction of reads")
	keySpace := flag.Int("keys", 1000, "key space size")
	batchWindow := flag.Duration("batch-window", 0, "leader batching window (0 = off)")
	leaseReads := flag.Bool("lease-reads", false, "enable lease reads")
	zipf := flag.Bool("zipf", false, "use zipfian key distribution (hot keys)")
	openLoopRate := flag.Int("open-loop-rate", 0, "open-loop mode: offer load at this fixed rate (ops/sec) regardless of completions; latency is measured from the intended send time, which exposes queueing that closed-loop load hides (coordinated omission). 0 = closed-loop")
	flag.Parse()

	root, err := os.MkdirTemp("", "shardkv-bench-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(root)

	opts := server.Options{BatchWindow: *batchWindow, BatchMax: 256, LeaseReads: *leaseReads}
	groupAddrs := make([][]string, *groups)
	gs := make([]*cluster.Group, *groups)
	for gi := 0; gi < *groups; gi++ {
		g, err := cluster.StartGroup(*nodesPer, fmt.Sprintf("%s/g%d", root, gi), opts)
		if err != nil {
			panic(err)
		}
		gs[gi] = g
		groupAddrs[gi] = g.Addrs
	}
	defer func() {
		for _, g := range gs {
			g.Shutdown()
		}
	}()

	// Wait for leaders.
	time.Sleep(1200 * time.Millisecond)

	sc := shard.NewClient(groupAddrs, *groups, "bench")
	defer sc.Close()

	var latMu sync.Mutex
	lat := make([]time.Duration, 0, *numClients**opsPerClient)
	var errCount atomic.Int64
	recordLat := func(d time.Duration) {
		latMu.Lock()
		lat = append(lat, d)
		latMu.Unlock()
	}

	if *openLoopRate > 0 {
		runOpenLoop(openLoopRate, numClients, opsPerClient, readRatio, keySpace, zipf, groupAddrs, groups, recordLat, &errCount)
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		fmt.Printf("config: mode=open-loop offered-rate=%d ops/sec clients(workers)=%d total-ops=%d read-ratio=%.2f keys=%d batch-window=%v lease-reads=%v zipf=%v\n",
			*openLoopRate, *numClients, *numClients**opsPerClient, *readRatio, *keySpace, *batchWindow, *leaseReads, *zipf)
		fmt.Printf("results: completed=%d errors=%d p50=%v p95=%v p99=%v max=%v (latency from intended send time)\n",
			len(lat), errCount.Load(),
			percentile(lat, 0.50), percentile(lat, 0.95), percentile(lat, 0.99), percentile(lat, 1.0))
		return
	}

	var wg sync.WaitGroup
	start := time.Now()
	for ci := 0; ci < *numClients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(ci) + 42))
			z := rand.NewZipf(rng, 1.1, 1, uint64(*keySpace-1))
			// Each goroutine uses its own sharded client so that the
			// per-group exactly-once sessions are never shared across
			// goroutines.
			mySC := shard.NewClient(groupAddrs, *groups, fmt.Sprintf("bench-%d", ci))
			defer mySC.Close()
			for i := 0; i < *opsPerClient; i++ {
				var keyIdx int
				if *zipf {
					keyIdx = int(z.Uint64())
				} else {
					keyIdx = rng.Intn(*keySpace)
				}
				key := fmt.Sprintf("key-%d", keyIdx)
				t0 := time.Now()
				var err error
				if rng.Float64() < *readRatio {
					_, _, err = mySC.Get(key)
				} else {
					err = mySC.Put(key, fmt.Sprintf("val-%d-%d", ci, i))
				}
				d := time.Since(t0)
				if err != nil {
					errCount.Add(1)
					continue
				}
				latMu.Lock()
				lat = append(lat, d)
				latMu.Unlock()
			}
		}(ci)
	}
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	total := len(lat)
	fmt.Printf("config: groups=%d nodes/group=%d clients=%d ops/client=%d read-ratio=%.2f keys=%d batch-window=%v lease-reads=%v zipf=%v\n",
		*groups, *nodesPer, *numClients, *opsPerClient, *readRatio, *keySpace, *batchWindow, *leaseReads, *zipf)
	fmt.Printf("results: completed=%d errors=%d elapsed=%v throughput=%.0f ops/sec p50=%v p95=%v p99=%v\n",
		total, errCount.Load(), elapsed.Round(time.Millisecond),
		float64(total)/elapsed.Seconds(),
		percentile(lat, 0.50), percentile(lat, 0.95), percentile(lat, 0.99))
}

type openJob struct {
	intended time.Time // scheduled send time; latency is measured from here
	key      string
	read     bool
	value    string
}

// runOpenLoop offers load at a fixed rate independent of how fast the system
// completes requests. Unlike the closed-loop mode (where a slow system
// silently throttles its own load — the coordinated omission problem), a
// system that cannot keep up here accumulates visible queueing delay, and
// the reported latency includes that delay because it is measured from each
// request's intended send time.
func runOpenLoop(rate *int, numClients, opsPerClient *int, readRatio *float64,
	keySpace *int, zipf *bool, groupAddrs [][]string, groups *int,
	recordLat func(time.Duration), errCount *atomic.Int64) {

	total := *numClients * *opsPerClient
	jobs := make(chan openJob, total)
	var wg sync.WaitGroup
	for ci := 0; ci < *numClients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			mySC := shard.NewClient(groupAddrs, *groups, fmt.Sprintf("bench-ol-%d", ci))
			defer mySC.Close()
			for j := range jobs {
				var err error
				if j.read {
					_, _, err = mySC.Get(j.key)
				} else {
					err = mySC.Put(j.key, j.value)
				}
				if err != nil {
					errCount.Add(1)
					continue
				}
				recordLat(time.Since(j.intended))
			}
		}(ci)
	}

	rng := rand.New(rand.NewSource(42))
	z := rand.NewZipf(rng, 1.1, 1, uint64(*keySpace-1))
	interval := time.Second / time.Duration(*rate)
	start := time.Now()
	for i := 0; i < total; i++ {
		intended := start.Add(time.Duration(i) * interval)
		if d := time.Until(intended); d > 0 {
			time.Sleep(d)
		}
		var keyIdx int
		if *zipf {
			keyIdx = int(z.Uint64())
		} else {
			keyIdx = rng.Intn(*keySpace)
		}
		jobs <- openJob{
			intended: intended,
			key:      fmt.Sprintf("key-%d", keyIdx),
			read:     rng.Float64() < *readRatio,
			value:    fmt.Sprintf("val-%d", i),
		}
	}
	close(jobs)
	wg.Wait()
	fmt.Printf("open-loop: offered %d ops over %v (target %d ops/sec)\n",
		total, time.Since(start).Round(time.Millisecond), *rate)
}
