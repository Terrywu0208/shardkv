package cluster_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/Terrywu0208/shardkv/internal/client"
	"github.com/Terrywu0208/shardkv/internal/cluster"
	"github.com/Terrywu0208/shardkv/internal/server"
)

func waitLeader(t *testing.T, g *cluster.Group) int {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for i, n := range g.Nodes {
			if n != nil && g.Alive(i) && n.IsLeader() {
				return i
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no leader elected")
	return -1
}

func TestReplicationAndLeaderFailover(t *testing.T) {
	root, err := os.MkdirTemp("", "skv-test-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	g, err := cluster.StartGroup(3, root, server.Options{BatchWindow: time.Millisecond, LeaseReads: true})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Shutdown()

	leader := waitLeader(t, g)
	c := client.New(g.Addrs, "test-client")
	defer c.Close()

	for i := 0; i < 20; i++ {
		if err := c.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if v, found, err := c.Get("k7"); err != nil || !found || v != "v7" {
		t.Fatalf("get k7 = %q found=%v err=%v", v, found, err)
	}

	// Kill the leader; a new one must be elected and writes must continue.
	killAt := time.Now()
	g.StopNode(leader)
	newLeader := waitLeader(t, g)
	if newLeader == leader {
		t.Fatal("leadership did not move")
	}
	if err := c.Put("after", "failover"); err != nil {
		t.Fatalf("put after failover: %v", err)
	}
	t.Logf("leader %d killed, new leader %d, first post-failover write %v after kill",
		leader, newLeader, time.Since(killAt))

	// Previously written data survives the failover.
	if v, found, err := c.Get("k3"); err != nil || !found || v != "v3" {
		t.Fatalf("get k3 after failover = %q found=%v err=%v", v, found, err)
	}

	// Restart the killed node; it must catch up from the group.
	if err := g.StartNode(leader); err != nil {
		t.Fatalf("restart: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok := g.Stores[leader].GetLocal("after"); ok && v == "failover" {
			return // caught up
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("restarted node did not catch up")
}
