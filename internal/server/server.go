// Package server exposes a paxos.Node as a client-facing KV service, adding
// the two performance features measured by the benchmark suite:
//
//   - Request batching: concurrent client commands arriving within a short
//     window are packed into a single Paxos log entry, amortising the cost
//     of Phase 2 across the whole batch.
//   - Lease reads: while the leader holds a valid lease (majority heartbeat
//     contact within the lease duration), Get requests are served from the
//     leader's applied state without a log entry, preserving linearizability
//     because no other leader can be elected — and therefore no write can
//     commit — until the lease expires.
package server

import (
	"errors"
	"time"

	"github.com/Terrywu0208/shardkv/internal/kv"
	"github.com/Terrywu0208/shardkv/internal/metrics"
	"github.com/Terrywu0208/shardkv/internal/paxos"
)

type Options struct {
	BatchWindow time.Duration // 0 disables batching
	BatchMax    int           // max commands per log entry when batching
	LeaseReads  bool
}

type submitReq struct {
	cmd kv.Command
	ch  chan submitResp
}
type submitResp struct {
	res kv.Result
	err error
}

type Server struct {
	node    *paxos.Node
	store   *kv.Store
	opts    Options
	queue   chan *submitReq
	done    chan struct{}
	metrics *metrics.Registry // optional; set via SetMetrics
}

// SetMetrics attaches a metrics registry (observability). Optional.
func (s *Server) SetMetrics(m *metrics.Registry) { s.metrics = m }

func New(node *paxos.Node, store *kv.Store, opts Options) *Server {
	if opts.BatchMax <= 0 {
		opts.BatchMax = 128
	}
	s := &Server{
		node: node, store: store, opts: opts,
		queue: make(chan *submitReq, 4096),
		done:  make(chan struct{}),
	}
	if err := node.RegisterService("KV", &kvRPC{s}); err != nil {
		panic(err)
	}
	go s.batchLoop()
	return s
}

func (s *Server) Close() { close(s.done) }

func (s *Server) batchLoop() {
	for {
		var first *submitReq
		select {
		case <-s.done:
			return
		case first = <-s.queue:
		}
		batch := []*submitReq{first}
		if s.opts.BatchWindow > 0 {
			deadline := time.NewTimer(s.opts.BatchWindow)
		collect:
			for len(batch) < s.opts.BatchMax {
				select {
				case r := <-s.queue:
					batch = append(batch, r)
				case <-deadline.C:
					break collect
				}
			}
			deadline.Stop()
		}
		if s.metrics != nil {
			s.metrics.Inc("shardkv_batches_total")
			s.metrics.Add("shardkv_batched_commands_total", int64(len(batch)))
		}
		cmds := make([]kv.Command, len(batch))
		for i, r := range batch {
			cmds[i] = r.cmd
		}
		results, err := s.node.Propose(cmds)
		for i, r := range batch {
			if err != nil {
				r.ch <- submitResp{err: err}
			} else {
				r.ch <- submitResp{res: results[i]}
			}
		}
	}
}

// Execute runs one command: lease-read fast path for Gets, otherwise through
// the replicated log.
func (s *Server) Execute(cmd kv.Command) (kv.Result, error) {
	if s.metrics != nil {
		s.metrics.Inc("shardkv_client_ops_total")
	}
	if cmd.Op == kv.OpGet && s.opts.LeaseReads && s.node.LeaseValid() {
		if s.metrics != nil {
			s.metrics.Inc("shardkv_lease_reads_total")
		}
		v, ok := s.store.GetLocal(cmd.Key)
		return kv.Result{Value: v, Found: ok}, nil
	}
	ch := make(chan submitResp, 1)
	select {
	case s.queue <- &submitReq{cmd: cmd, ch: ch}:
	case <-s.done:
		return kv.Result{}, errors.New("server closed")
	}
	select {
	case r := <-ch:
		return r.res, r.err
	case <-s.done:
		return kv.Result{}, errors.New("server closed")
	}
}

// --- net/rpc surface ---

type ExecuteReq struct{ Cmd kv.Command }
type ExecuteResp struct {
	Result    kv.Result
	NotLeader bool
	LeaderID  int
}

type kvRPC struct{ s *Server }

func (r *kvRPC) Execute(req *ExecuteReq, resp *ExecuteResp) error {
	res, err := r.s.Execute(req.Cmd)
	if err != nil {
		if errors.Is(err, paxos.ErrNotLeader) {
			resp.NotLeader = true
			resp.LeaderID = r.s.node.LeaderID()
			return nil
		}
		return err
	}
	resp.Result = res
	return nil
}
