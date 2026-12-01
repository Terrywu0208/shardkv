// Package kv implements the replicated state machine: a key/value store with
// exactly-once client sessions, key locks and prepared-transaction state used
// by the two-phase-commit layer in the shard package.
//
// The store is deterministic: every replica that applies the same command
// sequence reaches the same state and produces the same results.
package kv

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"sort"
	"sync"
)

// Op identifies the kind of a Command.
type Op string

const (
	OpGet    Op = "get"
	OpPut    Op = "put"
	OpAppend Op = "append"
	// OpTxnPrepare asks the store to lock Keys and snapshot their values.
	// Args carries the transaction id.
	OpTxnPrepare Op = "txn-prepare"
	// OpTxnCommit atomically applies Writes for a prepared transaction.
	OpTxnCommit Op = "txn-commit"
	// OpTxnAbort releases the locks of a prepared transaction.
	OpTxnAbort Op = "txn-abort"
	// OpNoop fills gaps in the replicated log.
	OpNoop Op = "noop"
)

// Command is a single unit of work in the replicated log. A log entry may
// carry several commands (batching); they are applied in slice order.
type Command struct {
	Op       Op
	Key      string            // single-key ops
	Value    string            // put / append
	Keys     []string          // txn-prepare: keys to lock and snapshot
	Writes   map[string]string // txn-commit: final values to apply
	Deletes  []string          // txn-commit: keys to delete
	TxnID    string            // txn-prepare / commit / abort
	ClientID string            // exactly-once session (single-key ops)
	Seq      int64             // per-client sequence number
}

// Result is the outcome of applying one Command.
type Result struct {
	Value   string            // get / append result, or snapshot for txn-prepare
	Values  map[string]string // txn-prepare snapshot of locked keys
	Found   bool
	VoteYes bool   // txn-prepare vote
	VoteWhy string // reason when VoteYes is false
	Already string // "", "prepared", "committed", "aborted" for idempotent retries
	Err     string
}

// session records the last executed sequence and its result per client.
type session struct {
	seq    int64
	result Result
}

type preparedTxn struct {
	keys   []string
	values map[string]string
	done   string // "", "committed", "aborted"
}

// Store is the state machine. It is safe for concurrent use, although the
// consensus layer applies commands serially.
type Store struct {
	mu       sync.Mutex
	data     map[string]string
	sessions map[string]*session
	locks    map[string]string // key -> txnID
	prepared map[string]*preparedTxn
}

func NewStore() *Store {
	return &Store{
		data:     make(map[string]string),
		sessions: make(map[string]*session),
		locks:    make(map[string]string),
		prepared: make(map[string]*preparedTxn),
	}
}

// Apply executes one command deterministically and returns its result.
// Exactly-once: a single-key command whose (ClientID, Seq) was already
// executed returns the cached result without re-executing.
func (s *Store) Apply(c Command) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch c.Op {
	case OpNoop:
		return Result{}
	case OpTxnPrepare:
		return s.applyTxnPrepare(c)
	case OpTxnCommit:
		return s.applyTxnCommit(c)
	case OpTxnAbort:
		return s.applyTxnAbort(c)
	}

	// Single-key ops participate in exactly-once sessions when a client id
	// is present.
	if c.ClientID != "" {
		if sess, ok := s.sessions[c.ClientID]; ok && sess.seq >= c.Seq {
			if sess.seq == c.Seq {
				return sess.result
			}
			return Result{Err: "stale sequence"}
		}
	}
	// A write to a key locked by a prepared transaction must wait: the
	// consensus log orders commands, so a conflicting write is rejected and
	// the client retries after the transaction resolves. Reads of a locked
	// key return the pre-transaction value (they linearize before the txn).
	if c.Op == OpPut || c.Op == OpAppend {
		if holder, locked := s.locks[c.Key]; locked && holder != c.TxnID {
			return Result{Err: "key locked by prepared transaction"}
		}
	}

	var r Result
	switch c.Op {
	case OpGet:
		v, ok := s.data[c.Key]
		r = Result{Value: v, Found: ok}
	case OpPut:
		s.data[c.Key] = c.Value
		r = Result{Value: c.Value, Found: true}
	case OpAppend:
		s.data[c.Key] += c.Value
		r = Result{Value: s.data[c.Key], Found: true}
	default:
		r = Result{Err: fmt.Sprintf("unknown op %q", c.Op)}
	}
	if c.ClientID != "" && r.Err == "" {
		s.sessions[c.ClientID] = &session{seq: c.Seq, result: r}
	}
	return r
}

func (s *Store) applyTxnPrepare(c Command) Result {
	if p, ok := s.prepared[c.TxnID]; ok {
		if p.done == "committed" {
			return Result{VoteYes: true, Already: "committed", Values: p.values}
		}
		if p.done == "aborted" {
			return Result{VoteYes: false, Already: "aborted", VoteWhy: "already aborted"}
		}
		return Result{VoteYes: true, Already: "prepared", Values: p.values}
	}
	keys := append([]string(nil), c.Keys...)
	sort.Strings(keys)
	for _, k := range keys {
		if holder, locked := s.locks[k]; locked && holder != c.TxnID {
			return Result{VoteYes: false, VoteWhy: "key locked"}
		}
	}
	vals := make(map[string]string, len(keys))
	for _, k := range keys {
		s.locks[k] = c.TxnID
		if v, ok := s.data[k]; ok {
			vals[k] = v
		}
	}
	s.prepared[c.TxnID] = &preparedTxn{keys: keys, values: vals}
	return Result{VoteYes: true, Values: vals}
}

func (s *Store) applyTxnCommit(c Command) Result {
	p, ok := s.prepared[c.TxnID]
	if !ok {
		return Result{Err: "commit for unknown transaction"}
	}
	if p.done == "committed" {
		return Result{Already: "committed"}
	}
	if p.done == "aborted" {
		return Result{Err: "commit after abort"}
	}
	for k, v := range c.Writes {
		s.data[k] = v
	}
	for _, k := range c.Deletes {
		delete(s.data, k)
	}
	for _, k := range p.keys {
		delete(s.locks, k)
	}
	p.done = "committed"
	return Result{}
}

func (s *Store) applyTxnAbort(c Command) Result {
	p, ok := s.prepared[c.TxnID]
	if !ok {
		// Aborting a transaction this store never prepared is a no-op so
		// that coordinator retries are idempotent.
		s.prepared[c.TxnID] = &preparedTxn{done: "aborted"}
		return Result{Already: "aborted"}
	}
	if p.done == "" {
		for _, k := range p.keys {
			delete(s.locks, k)
		}
		p.done = "aborted"
	}
	return Result{Already: p.done}
}

// --- Snapshotting (used by log compaction in the paxos layer) ---

type sessionState struct {
	Seq    int64
	Result Result
}

type preparedState struct {
	Keys   []string
	Values map[string]string
	Done   string
}

type storeState struct {
	Data     map[string]string
	Sessions map[string]sessionState
	Locks    map[string]string
	Prepared map[string]preparedState
}

// ExportState serialises the full state machine state (data, exactly-once
// sessions, transaction locks and prepared transactions) for a snapshot.
func (s *Store) ExportState() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := storeState{
		Data:     s.data,
		Locks:    s.locks,
		Sessions: make(map[string]sessionState, len(s.sessions)),
		Prepared: make(map[string]preparedState, len(s.prepared)),
	}
	for k, v := range s.sessions {
		st.Sessions[k] = sessionState{Seq: v.seq, Result: v.result}
	}
	for k, v := range s.prepared {
		st.Prepared[k] = preparedState{Keys: v.keys, Values: v.values, Done: v.done}
	}
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(st)
	return buf.Bytes(), err
}

// ImportState replaces the store's state with a previously exported
// snapshot. The store must not be applying commands concurrently.
func (s *Store) ImportState(b []byte) error {
	var st storeState
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&st); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = st.Data
	s.locks = st.Locks
	s.sessions = make(map[string]*session, len(st.Sessions))
	for k, v := range st.Sessions {
		s.sessions[k] = &session{seq: v.Seq, result: v.Result}
	}
	s.prepared = make(map[string]*preparedTxn, len(st.Prepared))
	for k, v := range st.Prepared {
		s.prepared[k] = &preparedTxn{keys: v.Keys, values: v.Values, done: v.Done}
	}
	return nil
}

// GetLocal reads the current applied state without going through the log.
// Callers (lease reads) are responsible for linearizability preconditions.
func (s *Store) GetLocal(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

// Snapshot returns a copy of the data map (used by tests and debugging).
func (s *Store) Snapshot() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}
