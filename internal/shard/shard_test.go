package shard_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/Terrywu0208/shardkv/internal/cluster"
	"github.com/Terrywu0208/shardkv/internal/server"
	"github.com/Terrywu0208/shardkv/internal/shard"
)

func setup(t *testing.T, groups int) (*shard.Client, func()) {
	t.Helper()
	root, err := os.MkdirTemp("", "skv-shard-test-")
	if err != nil {
		t.Fatal(err)
	}
	addrs := make([][]string, groups)
	gs := make([]*cluster.Group, groups)
	for i := 0; i < groups; i++ {
		g, err := cluster.StartGroup(3, fmt.Sprintf("%s/g%d", root, i),
			server.Options{BatchWindow: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		gs[i] = g
		addrs[i] = g.Addrs
	}
	time.Sleep(1200 * time.Millisecond) // leader election
	sc := shard.NewClient(addrs, groups*4, "shard-test")
	return sc, func() {
		sc.Close()
		for _, g := range gs {
			g.Shutdown()
		}
		os.RemoveAll(root)
	}
}

// findCrossGroupPair returns two keys that hash to different groups.
func findCrossGroupPair(sc *shard.Client, groups int) (string, string) {
	byGroup := map[int]string{}
	for i := 0; ; i++ {
		k := fmt.Sprintf("key-%d", i)
		g := sc.ShardOf(k) % groups
		if _, ok := byGroup[g]; !ok {
			byGroup[g] = k
		}
		if len(byGroup) == 2 {
			keys := make([]string, 0, 2)
			for _, v := range byGroup {
				keys = append(keys, v)
			}
			return keys[0], keys[1]
		}
	}
}

func TestCrossShardTransactions(t *testing.T) {
	const groups = 2
	sc, cleanup := setup(t, groups)
	defer cleanup()

	k1, k2 := findCrossGroupPair(sc, groups)
	if err := sc.Put(k1, "A"); err != nil {
		t.Fatal(err)
	}
	if err := sc.Put(k2, "B"); err != nil {
		t.Fatal(err)
	}

	// Cross-shard swap must exchange values atomically.
	if err := sc.Swap(k1, k2); err != nil {
		t.Fatalf("swap: %v", err)
	}
	if v, _, _ := sc.Get(k1); v != "B" {
		t.Fatalf("%s = %q, want B", k1, v)
	}
	if v, _, _ := sc.Get(k2); v != "A" {
		t.Fatalf("%s = %q, want A", k2, v)
	}

	// Cross-shard MultiPut + MultiGet.
	k3, k4 := findCrossGroupPair(sc, groups)
	if err := sc.MultiPut(map[string]string{k3: "1", k4: "2"}); err != nil {
		t.Fatalf("multiput: %v", err)
	}
	vals, err := sc.MultiGet([]string{k3, k4})
	if err != nil {
		t.Fatalf("multiget: %v", err)
	}
	if vals[k3] != "1" || vals[k4] != "2" {
		t.Fatalf("multiget = %v", vals)
	}
}
