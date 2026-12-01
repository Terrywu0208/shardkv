package cluster_test

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Terrywu0208/shardkv/internal/checker"
	"github.com/Terrywu0208/shardkv/internal/client"
	"github.com/Terrywu0208/shardkv/internal/cluster"
	"github.com/Terrywu0208/shardkv/internal/server"
)

// TestLinearizabilityUnderConcurrency drives concurrent appends and gets on a
// few keys, records the real-time history, and verifies it with the
// linearizability checker. Per-key histories are kept small (the checker is
// exponential in per-key concurrency), which is exactly the regime the
// checker is designed for.
func TestLinearizabilityUnderConcurrency(t *testing.T) {
	root, err := os.MkdirTemp("", "skv-lin-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	g, err := cluster.StartGroup(3, root, server.Options{BatchWindow: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Shutdown()
	waitLeader(t, g)

	var clock atomic.Int64
	var mu sync.Mutex
	var history []checker.Op
	record := func(op checker.Op) {
		mu.Lock()
		history = append(history, op)
		mu.Unlock()
	}

	keys := []string{"lin-a", "lin-b", "lin-c"}
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			c := client.New(g.Addrs, fmt.Sprintf("lin-%d", w))
			defer c.Close()
			for i := 0; i < 6; i++ {
				key := keys[(w+i)%len(keys)]
				start := clock.Add(1)
				v, err := c.Append(key, fmt.Sprintf("%d", w))
				end := clock.Add(1)
				if err != nil {
					t.Errorf("append: %v", err)
					return
				}
				record(checker.Op{Key: key, Kind: "append", Arg: fmt.Sprintf("%d", w),
					Result: v, Start: start, End: end})

				start = clock.Add(1)
				gv, found, err := c.Get(key)
				end = clock.Add(1)
				if err != nil {
					t.Errorf("get: %v", err)
					return
				}
				record(checker.Op{Key: key, Kind: "get", Result: gv, Found: found,
					Start: start, End: end})
			}
		}(w)
	}
	wg.Wait()

	if ok, badKey := checker.Check(history); !ok {
		t.Fatalf("history not linearizable (key %s):\n%s", badKey, checker.Format(history))
	}
	t.Logf("verified linearizable history of %d operations over %d keys", len(history), len(keys))
}
