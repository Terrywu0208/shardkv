package cluster_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Terrywu0208/shardkv/internal/client"
	"github.com/Terrywu0208/shardkv/internal/cluster"
	"github.com/Terrywu0208/shardkv/internal/paxos"
	"github.com/Terrywu0208/shardkv/internal/server"
)

func snapshotCfg() paxos.Config {
	cfg := paxos.DefaultConfig()
	cfg.SnapshotEvery = 10
	return cfg
}

func writeKeys(t *testing.T, addrs []string, prefix string, n int) {
	t.Helper()
	c := client.New(addrs, "compact-writer")
	defer c.Close()
	for i := 0; i < n; i++ {
		if err := c.Put(fmt.Sprintf("%s-%02d", prefix, i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestCompactionAndRestartRecovery: with a small snapshot interval, the log
// is compacted (snapshot file exists, snapshot point advances) and a full
// cluster restart still recovers every key from snapshot + WAL tail.
func TestCompactionAndRestartRecovery(t *testing.T) {
	root, err := os.MkdirTemp("", "skv-compact-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	g, err := cluster.StartGroupCfg(3, root, server.Options{BatchWindow: time.Millisecond}, snapshotCfg())
	if err != nil {
		t.Fatal(err)
	}
	waitLeader(t, g)
	writeKeys(t, g.Addrs, "ck", 35)

	leader := waitLeader(t, g)
	waitFor(t, "leader compaction", func() bool {
		return g.Nodes[leader].SnapshotUpTo() >= 30
	})
	if _, err := os.Stat(filepath.Join(root, fmt.Sprintf("node%d", leader), "snapshot.json")); err != nil {
		t.Fatalf("snapshot file missing on leader: %v", err)
	}

	g.Shutdown()
	g2, err := cluster.StartGroupCfg(3, root, server.Options{BatchWindow: time.Millisecond}, snapshotCfg())
	if err != nil {
		t.Fatal(err)
	}
	defer g2.Shutdown()
	// Recovered snapshot state must be present immediately, before any new
	// leader commits anything.
	found := 0
	for i := 0; i < 35; i++ {
		if v, ok := g2.Stores[0].GetLocal(fmt.Sprintf("ck-%02d", i)); ok && v == fmt.Sprintf("v%d", i) {
			found++
		}
	}
	if found == 0 {
		t.Fatal("no snapshot state recovered on node 0 after restart")
	}
	c := client.New(g2.Addrs, "compact-reader")
	defer c.Close()
	for i := 0; i < 35; i++ {
		v, ok, err := c.Get(fmt.Sprintf("ck-%02d", i))
		if err != nil || !ok || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("get ck-%02d after restart: %q ok=%v err=%v", i, v, ok, err)
		}
	}
}

// TestFollowerCatchUpViaSnapshot: a follower that is down while the leader
// compacts past the entries it missed can no longer be backfilled from the
// log; it must catch up by installing the leader's snapshot.
func TestFollowerCatchUpViaSnapshot(t *testing.T) {
	root, err := os.MkdirTemp("", "skv-catchup-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	g, err := cluster.StartGroupCfg(3, root, server.Options{BatchWindow: time.Millisecond}, snapshotCfg())
	if err != nil {
		t.Fatal(err)
	}
	defer g.Shutdown()
	waitLeader(t, g)

	g.StopNode(2)
	writeKeys(t, g.Addrs, "fk", 35)
	leader := waitLeader(t, g)
	waitFor(t, "leader compaction past missed entries", func() bool {
		return g.Nodes[leader].SnapshotUpTo() >= 30
	})

	if err := g.StartNode(2); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "follower snapshot catch-up", func() bool {
		return g.Nodes[2].SnapshotUpTo() >= 30
	})
	waitFor(t, "follower state convergence", func() bool {
		for i := 0; i < 35; i++ {
			v, ok := g.Stores[2].GetLocal(fmt.Sprintf("fk-%02d", i))
			if !ok || v != fmt.Sprintf("v%d", i) {
				return false
			}
		}
		return true
	})
}
