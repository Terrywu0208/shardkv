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
	mu      sync.Mutex
	alive   []bool
}

// StartGroup starts n replicas with fresh data dirs under root (created if
// needed). Directories persist across StopNode/StartNode of the same Group,
// which is what makes crash-restart recovery testable.
func StartGroup(n int, root string, opts server.Options) (*Group, error) {
	addrs := allocPorts(n)
	g := &Group{Addrs: addrs, opts: opts, alive: make([]bool, n)}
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
	w, records, err := wal.Open(g.dirs[i])
	if err != nil {
		return err
	}
	store := kv.NewStore()
	node := paxos.NewNode(i, g.Addrs, store, w, paxos.DefaultConfig())
	node.LoadRecovered(records)
	srv := server.New(node, store, g.opts)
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
