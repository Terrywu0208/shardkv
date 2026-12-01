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

// TestChaosLinearizability runs client traffic against a 3-node group while
// a chaos goroutine repeatedly kills and restarts individual replicas (never
// more than one at a time, so a majority is always available). Afterwards it
// verifies (1) the recorded history is linearizable, and (2) all replicas
// converge to identical state.
func TestChaosLinearizability(t *testing.T) {
	root, err := os.MkdirTemp("", "skv-chaos-")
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

	stopChaos := make(chan struct{})
	var chaosWG sync.WaitGroup
	var kills atomic.Int64
	chaosWG.Add(1)
	go func() {
		defer chaosWG.Done()
		victim := 0
		for {
			select {
			case <-stopChaos:
				return
			case <-time.After(450 * time.Millisecond):
			}
			g.StopNode(victim % 3)
			kills.Add(1)
			select {
			case <-stopChaos:
				_ = g.StartNode(victim % 3)
				return
			case <-time.After(200 * time.Millisecond):
			}
			_ = g.StartNode(victim % 3)
			victim++
		}
	}()

	var clock atomic.Int64
	var mu sync.Mutex
	var history []checker.Op
	record := func(op checker.Op) {
		mu.Lock()
		history = append(history, op)
		mu.Unlock()
	}
	keys := []string{"chaos-a", "chaos-b", "chaos-c"}
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			c := client.New(g.Addrs, fmt.Sprintf("chaos-%d", w))
			defer c.Close()
			for i := 0; i < 5; i++ {
				// Pace the traffic so it spans several kill/restart cycles.
				time.Sleep(300 * time.Millisecond)
				key := keys[(w+i)%len(keys)]
				start := clock.Add(1)
				v, err := c.Append(key, fmt.Sprintf("%d", w))
				end := clock.Add(1)
				if err != nil {
					t.Errorf("append during chaos: %v", err)
					return
				}
				record(checker.Op{Key: key, Kind: "append", Arg: fmt.Sprintf("%d", w),
					Result: v, Start: start, End: end})
				start = clock.Add(1)
				gv, found, err := c.Get(key)
				end = clock.Add(1)
				if err != nil {
					t.Errorf("get during chaos: %v", err)
					return
				}
				record(checker.Op{Key: key, Kind: "get", Result: gv, Found: found,
					Start: start, End: end})
			}
		}(w)
	}
	wg.Wait()
	close(stopChaos)
	chaosWG.Wait()
	if kills.Load() < 2 {
		t.Fatalf("chaos did not actually fire (kills=%d); test would be vacuous", kills.Load())
	}
	t.Logf("chaos fired %d kill/restart cycles during traffic", kills.Load())

	if ok, badKey := checker.Check(history); !ok {
		t.Fatalf("history not linearizable under chaos (key %s):\n%s", badKey, checker.Format(history))
	}
	t.Logf("linearizability held over %d ops while replicas were killed/restarted", len(history))

	// Convergence: after things settle, every replica must hold the same
	// state for the chaos keys.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		want, _ := g.Stores[0].GetLocal(keys[0])
		allSame := true
		for i := 0; i < 3; i++ {
			if !g.Alive(i) {
				allSame = false
				break
			}
			for _, k := range keys {
				v0, _ := g.Stores[0].GetLocal(k)
				vi, _ := g.Stores[i].GetLocal(k)
				if v0 != vi {
					allSame = false
				}
			}
		}
		_ = want
		if allSame {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("replicas did not converge after chaos stopped")
}
