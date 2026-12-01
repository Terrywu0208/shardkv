// Package paxos implements Multi-Paxos consensus over a replicated log.
//
// One stable leader runs Phase 1 once for its ballot and then drives Phase 2
// per log slot. Every replica keeps acceptor state (promised ballot, accepted
// entries), persists accepted entries to a WAL before acknowledging them, and
// applies committed entries to the kv.Store state machine in slot order.
//
// The implementation favours clarity over cleverness; the two performance
// features that matter for the benchmark story — leader-side request batching
// and lease-based reads — live in the server layer and in ProposeBatch/Lease
// handling here.
package paxos

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/rpc"
	"sync"
	"time"

	"github.com/Terrywu0208/shardkv/internal/kv"
	"github.com/Terrywu0208/shardkv/internal/metrics"
	"github.com/Terrywu0208/shardkv/internal/wal"
)

// Ballot packs (term, nodeID) into one comparable integer.
func Ballot(term, id int) int64 { return int64(term)<<32 | int64(id) }
func ballotTerm(b int64) int    { return int(b >> 32) }

// Entry is one slot of the replicated log.
type Entry struct {
	Slot   int
	Ballot int64
	Cmds   []kv.Command
}

// --- RPC wire types ---

type PrepareReq struct {
	Ballot int64
	From   int
}
type PrepareResp struct {
	OK       bool
	Promised int64
	Accepted []Entry // all accepted entries the acceptor holds
	// SnapshotUpTo tells the candidate how far this acceptor has compacted;
	// a candidate behind that point must catch up via InstallSnapshot
	// before it may lead (the intervening entries no longer exist).
	SnapshotUpTo int
}

type AcceptReq struct {
	Ballot int64
	Entry  Entry
}
type AcceptResp struct {
	OK       bool
	Promised int64
}

type CommitReq struct {
	Ballot    int64
	LeaderID  int
	CommitIdx int
}
type CommitResp struct {
	// LastContiguous is the highest slot such that the follower holds every
	// entry up to it; the leader uses it to backfill gaps.
	LastContiguous int
	CommitIdx      int
}

type SnapshotReq struct {
	Ballot    int64
	LeaderID  int
	UpTo      int    // snapshot covers log slots <= UpTo
	State     []byte // serialised state machine state
	CommitIdx int
}
type SnapshotResp struct {
	OK         bool
	AppliedIdx int
}

var ErrNotLeader = errors.New("not leader")

// Config tunes a Node.
type Config struct {
	HeartbeatInterval time.Duration
	ElectionTimeout   time.Duration // base; jittered per node
	LeaseDuration     time.Duration
	// SnapshotEvery triggers a state snapshot + log truncation after this
	// many newly applied entries (0 disables compaction).
	SnapshotEvery int
}

func DefaultConfig() Config {
	return Config{
		HeartbeatInterval: 50 * time.Millisecond,
		ElectionTimeout:   300 * time.Millisecond,
		LeaseDuration:     250 * time.Millisecond,
		SnapshotEvery:     1000,
	}
}

type Node struct {
	mu     sync.Mutex
	cond   *sync.Cond
	id     int
	peers  []string // rpc address per node id (index = id)
	cfg    Config
	store  *kv.Store
	wal    *wal.WAL
	ln     net.Listener
	rpcSrv *rpc.Server
	stopCh chan struct{}
	done   sync.WaitGroup
	conns  map[net.Conn]struct{} // live inbound conns, closed on Stop

	promised   int64
	log        map[int]*Entry
	chosen     map[int]bool // slots accepted by a majority (safe to commit)
	commitIdx  int
	appliedIdx int
	results    map[int][]kv.Result

	snapshotUpTo      int    // log slots <= this are compacted into a snapshot
	lastSnapshotState []byte // serialised state at snapshotUpTo (for followers)

	metrics *metrics.Registry // optional; set via SetMetrics

	isLeader   bool
	myBallot   int64
	nextSlot   int
	leaderID   int
	lastHeard  time.Time // last heartbeat/commit from a leader
	lastMajAck time.Time // leader: last time a majority acked a heartbeat
	clients    map[int]*rpc.Client
}

func NewNode(id int, peers []string, store *kv.Store, w *wal.WAL, cfg Config) *Node {
	n := &Node{
		id: id, peers: peers, cfg: cfg, store: store, wal: w,
		log: make(map[int]*Entry), results: make(map[int][]kv.Result),
		chosen: make(map[int]bool),
		stopCh: make(chan struct{}), clients: make(map[int]*rpc.Client),
		conns:    make(map[net.Conn]struct{}),
		leaderID: -1, lastHeard: time.Now(),
	}
	n.cond = sync.NewCond(&n.mu)
	n.rpcSrv = rpc.NewServer()
	_ = n.rpcSrv.RegisterName("Paxos", &paxosRPC{n})
	return n
}

// LoadRecovered installs WAL records replayed by the caller before Start.
func (n *Node) LoadRecovered(records []wal.Record) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, r := range records {
		var cmds []kv.Command
		if err := json.Unmarshal(r.Payload, &cmds); err == nil {
			n.log[r.Slot] = &Entry{Slot: r.Slot, Ballot: r.Ballot, Cmds: cmds}
			if r.Slot >= n.nextSlot {
				n.nextSlot = r.Slot + 1
			}
		}
	}
}

// LoadSnapshot installs a persisted snapshot before Start: the state machine
// is restored and slots up to upTo are treated as committed and applied.
func (n *Node) LoadSnapshot(upTo int, state []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.store.ImportState(state); err != nil {
		panic(fmt.Sprintf("load snapshot: %v", err))
	}
	n.snapshotUpTo = upTo
	n.lastSnapshotState = state
	n.commitIdx = upTo
	n.appliedIdx = upTo
	if n.nextSlot <= upTo {
		n.nextSlot = upTo + 1
	}
}

// SetMetrics attaches a metrics registry (observability). Optional.
func (n *Node) SetMetrics(m *metrics.Registry) { n.metrics = m }

func (n *Node) mInc(name string) {
	if n.metrics != nil {
		n.metrics.Inc(name)
	}
}
func (n *Node) mAdd(name string, v int64) {
	if n.metrics != nil {
		n.metrics.Add(name, v)
	}
}
func (n *Node) mGauge(name string, v int64) {
	if n.metrics != nil {
		n.metrics.SetGauge(name, v)
	}
}

// SnapshotUpTo reports how far log compaction has progressed.
func (n *Node) SnapshotUpTo() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.snapshotUpTo
}

// Start begins serving RPCs and running the election/heartbeat loops.
func (n *Node) Start(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	n.ln = ln
	n.done.Add(1)
	go func() {
		defer n.done.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			n.mu.Lock()
			n.conns[conn] = struct{}{}
			n.mu.Unlock()
			go func() {
				n.rpcSrv.ServeConn(conn)
				n.mu.Lock()
				delete(n.conns, conn)
				n.mu.Unlock()
			}()
		}
	}()
	n.done.Add(1)
	go n.electionLoop()
	n.done.Add(1)
	go n.heartbeatLoop()
	return nil
}

// RegisterService lets the server layer attach the client-facing KV service
// to the same listener.
func (n *Node) RegisterService(name string, svc any) error {
	return n.rpcSrv.RegisterName(name, svc)
}

func (n *Node) Stop() {
	close(n.stopCh)
	n.mu.Lock()
	n.isLeader = false
	n.cond.Broadcast() // release any Propose waiters
	for conn := range n.conns {
		conn.Close() // sever inbound RPCs so peers observe the crash
	}
	n.mu.Unlock()
	if n.ln != nil {
		n.ln.Close()
	}
	n.mu.Lock()
	for _, c := range n.clients {
		c.Close()
	}
	n.mu.Unlock()
	n.done.Wait()
}

func (n *Node) ID() int { return n.id }

func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.isLeader
}

func (n *Node) LeaderID() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// LeaseValid reports whether this node is a leader whose lease (backed by a
// majority of heartbeat acks) is currently valid, making local reads
// linearizable.
func (n *Node) LeaseValid() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.isLeader && time.Since(n.lastMajAck) < n.cfg.LeaseDuration
}

func (n *Node) call(peer int, method string, args, reply any) error {
	if peer == n.id {
		// Local shortcut through the same handlers.
		switch method {
		case "Paxos.Prepare":
			return n.handlePrepare(args.(*PrepareReq), reply.(*PrepareResp))
		case "Paxos.Accept":
			return n.handleAccept(args.(*AcceptReq), reply.(*AcceptResp))
		case "Paxos.Commit":
			return n.handleCommit(args.(*CommitReq), reply.(*CommitResp))
		case "Paxos.InstallSnapshot":
			return n.handleInstallSnapshot(args.(*SnapshotReq), reply.(*SnapshotResp))
		}
		return fmt.Errorf("unknown local method %s", method)
	}
	n.mu.Lock()
	cli := n.clients[peer]
	n.mu.Unlock()
	if cli == nil {
		c, err := rpc.Dial("tcp", n.peers[peer])
		if err != nil {
			return err
		}
		n.mu.Lock()
		n.clients[peer] = c
		n.mu.Unlock()
		cli = c
	}
	if err := cli.Call(method, args, reply); err != nil {
		n.mu.Lock()
		delete(n.clients, peer)
		n.mu.Unlock()
		cli.Close()
		return err
	}
	return nil
}

func (n *Node) majority() int { return len(n.peers)/2 + 1 }

// --- Acceptor handlers ---

type paxosRPC struct{ n *Node }

func (r *paxosRPC) Prepare(req *PrepareReq, resp *PrepareResp) error {
	return r.n.handlePrepare(req, resp)
}
func (r *paxosRPC) Accept(req *AcceptReq, resp *AcceptResp) error {
	return r.n.handleAccept(req, resp)
}
func (r *paxosRPC) Commit(req *CommitReq, resp *CommitResp) error {
	return r.n.handleCommit(req, resp)
}
func (r *paxosRPC) InstallSnapshot(req *SnapshotReq, resp *SnapshotResp) error {
	return r.n.handleInstallSnapshot(req, resp)
}

func (n *Node) handleInstallSnapshot(req *SnapshotReq, resp *SnapshotResp) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Ballot < n.promised {
		resp.OK = false
		return nil
	}
	n.promised = req.Ballot
	n.leaderID = req.LeaderID
	n.lastHeard = time.Now()
	if req.LeaderID != n.id {
		n.isLeader = false
	}
	if req.UpTo <= n.appliedIdx {
		resp.OK = true
		resp.AppliedIdx = n.appliedIdx
		return nil
	}
	if err := n.store.ImportState(req.State); err != nil {
		return err
	}
	for slot := range n.log {
		if slot <= req.UpTo {
			delete(n.log, slot)
		}
	}
	n.snapshotUpTo = req.UpTo
	n.lastSnapshotState = req.State
	n.appliedIdx = req.UpTo
	if req.CommitIdx > n.commitIdx {
		n.commitIdx = req.CommitIdx
	}
	if n.commitIdx < n.appliedIdx {
		n.commitIdx = n.appliedIdx
	}
	if n.wal != nil {
		_ = n.wal.Snapshot(req.State, req.UpTo)
	}
	n.mInc("shardkv_snapshots_received_total")
	n.mGauge("shardkv_snapshot_up_to", int64(req.UpTo))
	n.cond.Broadcast()
	resp.OK = true
	resp.AppliedIdx = n.appliedIdx
	return nil
}

func (n *Node) handlePrepare(req *PrepareReq, resp *PrepareResp) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Ballot <= n.promised {
		resp.OK = false
		resp.Promised = n.promised
		return nil
	}
	n.promised = req.Ballot
	n.isLeader = false
	resp.OK = true
	resp.Promised = n.promised
	resp.SnapshotUpTo = n.snapshotUpTo
	for _, e := range n.log {
		resp.Accepted = append(resp.Accepted, *e)
	}
	return nil
}

func (n *Node) handleAccept(req *AcceptReq, resp *AcceptResp) error {
	n.mu.Lock()
	if req.Ballot < n.promised {
		resp.OK = false
		resp.Promised = n.promised
		n.mu.Unlock()
		return nil
	}
	n.promised = req.Ballot
	e := req.Entry
	entryCopy := &Entry{Slot: e.Slot, Ballot: e.Ballot, Cmds: append([]kv.Command(nil), e.Cmds...)}
	n.log[e.Slot] = entryCopy
	if e.Slot >= n.nextSlot {
		n.nextSlot = e.Slot + 1
	}
	n.applyLocked() // no-op unless this entry fills a gap under commitIdx
	w := n.wal
	n.mu.Unlock()
	if w != nil {
		payload, _ := json.Marshal(e.Cmds)
		_ = w.Append(wal.Record{Slot: e.Slot, Ballot: e.Ballot, Payload: payload})
	}
	resp.OK = true
	return nil
}

func (n *Node) handleCommit(req *CommitReq, resp *CommitResp) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Ballot >= n.promised {
		n.promised = req.Ballot
		n.leaderID = req.LeaderID
		n.lastHeard = time.Now()
		if req.LeaderID != n.id {
			n.isLeader = false
		}
	}
	if req.CommitIdx > n.commitIdx {
		n.commitIdx = req.CommitIdx
	}
	// Always try to apply: a backfilled entry may complete the log under a
	// commit index this node already knew about.
	n.applyLocked()
	resp.CommitIdx = n.commitIdx
	resp.LastContiguous = n.lastContiguousLocked()
	return nil
}

func (n *Node) lastContiguousLocked() int {
	i := n.appliedIdx
	for {
		if _, ok := n.log[i+1]; ok {
			i++
		} else {
			return i
		}
	}
}

// applyLocked applies committed entries in order. Caller holds mu.
func (n *Node) applyLocked() {
	for n.appliedIdx < n.commitIdx {
		slot := n.appliedIdx + 1
		e, ok := n.log[slot]
		if !ok {
			return // gap; wait for backfill
		}
		res := make([]kv.Result, len(e.Cmds))
		for i, c := range e.Cmds {
			res[i] = n.store.Apply(c)
		}
		n.results[slot] = res
		n.appliedIdx = slot
		n.mAdd("shardkv_entries_applied_total", 1)
		n.mAdd("shardkv_commands_applied_total", int64(len(e.Cmds)))
	}
	n.mGauge("shardkv_applied_index", int64(n.appliedIdx))
	n.mGauge("shardkv_commit_index", int64(n.commitIdx))
	n.cond.Broadcast()
	if n.cfg.SnapshotEvery > 0 && n.appliedIdx-n.snapshotUpTo >= n.cfg.SnapshotEvery {
		n.snapshotLocked()
	}
}

// snapshotLocked compacts the log up to the applied index: it exports the
// state machine, persists snapshot + truncation through the WAL, and drops
// in-memory entries and stale results. Caller holds mu. Results are dropped
// only up to the *previous* snapshot point, so a Propose waiter for a recent
// slot can never lose its result to compaction.
func (n *Node) snapshotLocked() {
	state, err := n.store.ExportState()
	if err != nil {
		return
	}
	prev := n.snapshotUpTo
	upTo := n.appliedIdx
	if n.wal != nil {
		if err := n.wal.Snapshot(state, upTo); err != nil {
			return
		}
	}
	for slot := range n.log {
		if slot <= upTo {
			delete(n.log, slot)
		}
	}
	for slot := range n.results {
		if slot <= prev {
			delete(n.results, slot)
		}
	}
	for slot := range n.chosen {
		if slot <= upTo {
			delete(n.chosen, slot)
		}
	}
	n.snapshotUpTo = upTo
	n.lastSnapshotState = state
	n.mInc("shardkv_snapshots_total")
	n.mGauge("shardkv_snapshot_up_to", int64(upTo))
}

// --- Leader election ---

func (n *Node) electionLoop() {
	defer n.done.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-time.After(n.cfg.ElectionTimeout + time.Duration(rand.Intn(200))*time.Millisecond):
		}
		n.mu.Lock()
		leader, heard := n.isLeader, n.lastHeard
		n.mu.Unlock()
		if leader {
			continue
		}
		if time.Since(heard) > n.cfg.ElectionTimeout {
			n.startElection()
		}
	}
}

func (n *Node) startElection() {
	n.mInc("shardkv_elections_started_total")
	n.mu.Lock()
	term := ballotTerm(n.promised) + 1
	ballot := Ballot(term, n.id)
	n.promised = ballot
	n.mu.Unlock()

	oks := 1 // self
	accepted := map[int]Entry{}
	maxSnapshotSeen := 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	for p := range n.peers {
		if p == n.id {
			n.mu.Lock()
			for _, e := range n.log {
				accepted[e.Slot] = *e
			}
			maxSnapshotSeen = n.snapshotUpTo
			n.mu.Unlock()
			continue
		}
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			resp := &PrepareResp{}
			if err := n.call(p, "Paxos.Prepare", &PrepareReq{Ballot: ballot, From: n.id}, resp); err == nil && resp.OK {
				mu.Lock()
				oks++
				if resp.SnapshotUpTo > maxSnapshotSeen {
					maxSnapshotSeen = resp.SnapshotUpTo
				}
				for _, e := range resp.Accepted {
					if cur, exists := accepted[e.Slot]; !exists || e.Ballot > cur.Ballot {
						accepted[e.Slot] = e
					}
				}
				mu.Unlock()
			}
		}(p)
	}
	wg.Wait()
	if oks < n.majority() {
		return
	}
	// If a majority member has compacted beyond our applied index, the
	// entries we are missing no longer exist anywhere we can fetch them as
	// log entries. Abdicate: stay follower and let the current leader push
	// its snapshot to us via InstallSnapshot.
	n.mu.Lock()
	behind := maxSnapshotSeen > n.appliedIdx
	n.mu.Unlock()
	if behind {
		return
	}
	// Adopt the highest-ballot value per slot and re-propose to commit them.
	n.mu.Lock()
	maxSlot := 0
	for slot, e := range accepted {
		cp := e
		n.log[slot] = &cp
		if slot > maxSlot {
			maxSlot = slot
		}
	}
	n.isLeader = true
	n.mInc("shardkv_elections_won_total")
	n.myBallot = ballot
	n.leaderID = n.id
	n.lastMajAck = time.Now()
	if maxSlot >= n.nextSlot {
		n.nextSlot = maxSlot + 1
	}
	if n.nextSlot == 0 {
		n.nextSlot = 1
	}
	n.mu.Unlock()
	// Commit any adopted-but-uncommitted entries, filling gaps with no-ops
	// so the commit index can advance contiguously.
	for slot := 1; slot <= maxSlot; slot++ {
		n.mu.Lock()
		e, ok := n.log[slot]
		already := slot <= n.commitIdx
		if !ok {
			noop := Entry{Slot: slot, Ballot: ballot, Cmds: []kv.Command{{Op: kv.OpNoop}}}
			n.log[slot] = &noop
			e, ok = &noop, true
		}
		n.mu.Unlock()
		if ok && !already {
			cp := *e
			cp.Ballot = ballot
			_, _ = n.phase2(cp)
		}
	}
	n.broadcastCommit()
}

func (n *Node) heartbeatLoop() {
	defer n.done.Done()
	t := time.NewTicker(n.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
		n.mu.Lock()
		leader := n.isLeader
		n.mu.Unlock()
		if leader {
			n.broadcastCommit()
		}
	}
}

// broadcastCommit sends the current commit index to all peers (doubling as
// the leader heartbeat) and backfills followers that are missing entries.
func (n *Node) broadcastCommit() {
	n.mu.Lock()
	if !n.isLeader {
		n.mu.Unlock()
		return
	}
	ballot, commit := n.myBallot, n.commitIdx
	n.mu.Unlock()

	acks := 1
	var mu sync.Mutex
	var wg sync.WaitGroup
	for p := range n.peers {
		if p == n.id {
			continue
		}
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			resp := &CommitResp{}
			if err := n.call(p, "Paxos.Commit", &CommitReq{Ballot: ballot, LeaderID: n.id, CommitIdx: commit}, resp); err == nil {
				mu.Lock()
				acks++
				mu.Unlock()
				// If the follower fell behind the compaction point, its
				// missing entries no longer exist: send the snapshot.
				n.mu.Lock()
				snapUpTo, snapState := n.snapshotUpTo, n.lastSnapshotState
				n.mu.Unlock()
				if resp.LastContiguous < snapUpTo && snapState != nil {
					sr := &SnapshotResp{}
					_ = n.call(p, "Paxos.InstallSnapshot", &SnapshotReq{
						Ballot: ballot, LeaderID: n.id, UpTo: snapUpTo,
						State: snapState, CommitIdx: commit,
					}, sr)
					return
				}
				// Backfill missing entries.
				for slot := resp.LastContiguous + 1; slot <= commit; slot++ {
					n.mu.Lock()
					e, ok := n.log[slot]
					n.mu.Unlock()
					if !ok {
						break
					}
					ar := &AcceptResp{}
					_ = n.call(p, "Paxos.Accept", &AcceptReq{Ballot: ballot, Entry: *e}, ar)
				}
			}
		}(p)
	}
	wg.Wait()
	n.mu.Lock()
	if acks >= n.majority() && n.isLeader {
		n.lastMajAck = time.Now()
	}
	// Step down if we cannot reach a majority for a while.
	if n.isLeader && time.Since(n.lastMajAck) > n.cfg.ElectionTimeout*3 {
		n.isLeader = false
	}
	n.mu.Unlock()
}

// phase2 runs Phase 2 for one entry and, on majority acceptance, advances the
// commit index. Returns the per-command results after application.
func (n *Node) phase2(e Entry) ([]kv.Result, error) {
	acks := 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	for p := range n.peers {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			resp := &AcceptResp{}
			if err := n.call(p, "Paxos.Accept", &AcceptReq{Ballot: e.Ballot, Entry: e}, resp); err == nil && resp.OK {
				mu.Lock()
				acks++
				mu.Unlock()
			} else if err == nil && !resp.OK {
				n.mu.Lock()
				if resp.Promised > n.promised {
					n.promised = resp.Promised
				}
				n.mu.Unlock()
			}
		}(p)
	}
	wg.Wait()
	if acks < n.majority() {
		n.mu.Lock()
		if n.myBallot == e.Ballot {
			n.isLeader = false
		}
		n.mu.Unlock()
		return nil, ErrNotLeader
	}
	n.mu.Lock()
	// The entry is chosen only now (majority accepted). Advance the commit
	// index contiguously over chosen slots — never over slots that are
	// merely present in the leader's log.
	n.chosen[e.Slot] = true
	for n.chosen[n.commitIdx+1] {
		n.commitIdx++
	}
	n.applyLocked()
	slot := e.Slot
	for n.appliedIdx < slot {
		select {
		case <-n.stopCh:
			n.mu.Unlock()
			return nil, errors.New("node stopped")
		default:
		}
		n.cond.Wait()
	}
	res := n.results[slot]
	n.mu.Unlock()
	go n.broadcastCommit()
	return res, nil
}

// Propose appends one entry (possibly a batch of commands) to the log and
// returns their results once applied. Only the leader may propose.
func (n *Node) Propose(cmds []kv.Command) ([]kv.Result, error) {
	n.mu.Lock()
	if !n.isLeader {
		hint := n.leaderID
		n.mu.Unlock()
		return nil, fmt.Errorf("%w (leader hint: %d)", ErrNotLeader, hint)
	}
	slot := n.nextSlot
	n.nextSlot++
	n.mInc("shardkv_proposals_total")
	n.mAdd("shardkv_commands_proposed_total", int64(len(cmds)))
	ballot := n.myBallot
	e := Entry{Slot: slot, Ballot: ballot, Cmds: cmds}
	cp := e
	n.log[slot] = &cp
	w := n.wal
	n.mu.Unlock()
	if w != nil {
		payload, _ := json.Marshal(cmds)
		_ = w.Append(wal.Record{Slot: slot, Ballot: ballot, Payload: payload})
	}
	return n.phase2(e)
}

// AppliedIndex exposes progress for tests and monitoring.
func (n *Node) AppliedIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.appliedIdx
}
