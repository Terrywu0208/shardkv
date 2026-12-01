package kv

import "testing"

func TestBasicOpsAndExactlyOnce(t *testing.T) {
	s := NewStore()
	r := s.Apply(Command{Op: OpPut, Key: "a", Value: "1", ClientID: "c1", Seq: 1})
	if !r.Found {
		t.Fatal("put should report found")
	}
	// Duplicate delivery of the same (client, seq) must not re-execute:
	// use Append where re-execution is observable.
	s.Apply(Command{Op: OpAppend, Key: "a", Value: "x", ClientID: "c1", Seq: 2})
	dup := s.Apply(Command{Op: OpAppend, Key: "a", Value: "x", ClientID: "c1", Seq: 2})
	if dup.Value != "1x" {
		t.Fatalf("duplicate append re-executed: got %q", dup.Value)
	}
	g := s.Apply(Command{Op: OpGet, Key: "a", ClientID: "c1", Seq: 3})
	if g.Value != "1x" || !g.Found {
		t.Fatalf("get = %q found=%v", g.Value, g.Found)
	}
}

func TestTxnPrepareCommitAbort(t *testing.T) {
	s := NewStore()
	s.Apply(Command{Op: OpPut, Key: "x", Value: "1", ClientID: "c", Seq: 1})
	s.Apply(Command{Op: OpPut, Key: "y", Value: "2", ClientID: "c", Seq: 2})

	p := s.Apply(Command{Op: OpTxnPrepare, TxnID: "t1", Keys: []string{"x", "y"}})
	if !p.VoteYes || p.Values["x"] != "1" || p.Values["y"] != "2" {
		t.Fatalf("prepare = %+v", p)
	}
	// A write to a locked key is rejected.
	w := s.Apply(Command{Op: OpPut, Key: "x", Value: "9", ClientID: "c", Seq: 3})
	if w.Err == "" {
		t.Fatal("write to locked key should be rejected")
	}
	// A competing prepare on a locked key votes no.
	p2 := s.Apply(Command{Op: OpTxnPrepare, TxnID: "t2", Keys: []string{"x"}})
	if p2.VoteYes {
		t.Fatal("competing prepare should vote no")
	}
	// Commit applies atomically and releases locks.
	s.Apply(Command{Op: OpTxnCommit, TxnID: "t1", Writes: map[string]string{"x": "2", "y": "1"}})
	if v, _ := s.GetLocal("x"); v != "2" {
		t.Fatalf("x after commit = %q", v)
	}
	// Idempotent re-prepare of a committed txn reports committed.
	p3 := s.Apply(Command{Op: OpTxnPrepare, TxnID: "t1", Keys: []string{"x"}})
	if p3.Already != "committed" {
		t.Fatalf("re-prepare = %+v", p3)
	}
	// Abort releases locks.
	s.Apply(Command{Op: OpTxnPrepare, TxnID: "t3", Keys: []string{"x"}})
	s.Apply(Command{Op: OpTxnAbort, TxnID: "t3"})
	p4 := s.Apply(Command{Op: OpTxnPrepare, TxnID: "t4", Keys: []string{"x"}})
	if !p4.VoteYes {
		t.Fatal("prepare after abort should succeed")
	}
}
