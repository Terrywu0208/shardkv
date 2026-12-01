// Package cluster assembles paxos nodes + KV servers into replica groups.
// It is used by the node command, the benchmark harness and the tests, so
// that all of them exercise exactly the same wiring.
package cluster

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"

	"github.com/Terrywu0208/shardkv/internal/kv"
	"github.com/Terrywu0208/shardkv/internal/metrics"
	"github.com/Terrywu0208/shardkv/internal/paxos"
	"github.com/Terrywu0208/shardkv/internal/server"
	"github.com/Terrywu0208/shardkv/internal/wal"
)

// allocPorts reserves n currently-free loopback ports. Probing with :0 and
// then closing leaves a small race before the node binds, but it keeps
// parallel test processes from colliding on a fixed port range.
func allocPorts(n int) []string {
	addrs := make([]string, n)
	for i := range addrs {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic(err)
		}
		addrs[i] = ln.Addr().String()
		ln.Close()
	}
	return addrs
}

// Group is one running replica group.
type Group struct {
	Addrs   []string
	Nodes   []*paxos.Node
	Servers []*server.Server
	Stores  []*kv.Store
	dirs    []string
	opts    server.Options
	pcfg    paxos.Config
	wals    []*wal.WAL
	Metrics []*metrics.Registry // per-replica metrics registries
	mu      sync.Mutex
	alive   []bool
}

// StartGroup starts n replicas with fresh data dirs under root (created if
// needed). Directories persist across StopNode/StartNode of the same Group,
// which is what makes crash-restart recovery testable.
func StartGroup(n int, root string, opts server.Options) (*Group, error) {
	return StartGroupCfg(n, root, opts, paxos.DefaultConfig())
}

// StartGroupCfg is StartGroup with an explicit Paxos config (tests use it to
// shrink the snapshot interval so compaction is exercised quickly).
func StartGroupCfg(n int, root string, opts server.Options, pcfg paxos.Config) (*Group, error) {
	addrs := allocPorts(n)
	g := &Group{Addrs: addrs, opts: opts, pcfg: pcfg, alive: make([]bool, n), wals: make([]*wal.WAL, n)}
	for i := 0; i < n; i++ {
		dir := filepath.Join(root, fmt.Sprintf("node%d", i))
		g.dirs = append(g.dirs, dir)
		if err := g.startNode(i); err != nil {
			return nil, err
		}
	}
	return g, nil
}

func (g *Group) startNode(i int) error {
	w, snap, records, err := wal.OpenWithSnapshot(g.dirs[i])
	if err != nil {
		return err
	}
	store := kv.NewStore()
	node := paxos.NewNode(i, g.Addrs, store, w, g.pcfg)
	if snap != nil {
		node.LoadSnapshot(snap.UpTo, snap.State)
	}
	node.LoadRecovered(records)
	g.wals[i] = w
	reg := metrics.New()
	node.SetMetrics(reg)
	srv := server.New(node, store, g.opts)
	srv.SetMetrics(reg)
	for len(g.Metrics) < len(g.Addrs) {
		g.Metrics = append(g.Metrics, nil)
	}
	g.Metrics[i] = reg
	if err := node.Start(g.Addrs[i]); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for len(g.Nodes) < len(g.Addrs) {
		g.Nodes = append(g.Nodes, nil)
		g.Servers = append(g.Servers, nil)
		g.Stores = append(g.Stores, nil)
	}
	g.Nodes[i] = node
	g.Servers[i] = srv
	g.Stores[i] = store
	g.alive[i] = true
	return nil
}

// Alive reports whether replica i is currently running.
func (g *Group) Alive(i int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.alive[i]
}

// StopNode simulates a crash of replica i (its data dir survives).
func (g *Group) StopNode(i int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.alive[i] {
		return
	}
	g.Servers[i].Close()
	g.Nodes[i].Stop()
	if g.wals[i] != nil {
		g.wals[i].Close()
		g.wals[i] = nil
	}
	g.alive[i] = false
}

// StartNode restarts a previously stopped replica from its WAL.
func (g *Group) StartNode(i int) error {
	g.mu.Lock()
	alive := g.alive[i]
	g.mu.Unlock()
	if alive {
		return nil
	}
	return g.startNode(i)
}

// Shutdown stops every replica in the group.
func (g *Group) Shutdown() {
	for i := range g.Addrs {
		g.StopNode(i)
	}
}

// Cleanup removes the group's data root (tests).
func (g *Group) Cleanup(root string) { os.RemoveAll(root) }
