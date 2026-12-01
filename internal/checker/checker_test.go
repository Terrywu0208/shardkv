package checker

import "testing"

func TestLinearizableHistory(t *testing.T) {
	h := []Op{
		{Key: "a", Kind: "put", Arg: "1", Start: 1, End: 2},
		{Key: "a", Kind: "get", Result: "1", Found: true, Start: 3, End: 4},
		{Key: "a", Kind: "append", Arg: "x", Result: "1x", Start: 5, End: 6},
		{Key: "a", Kind: "get", Result: "1x", Found: true, Start: 7, End: 8},
	}
	if ok, key := Check(h); !ok {
		t.Fatalf("expected linearizable, failed on key %s", key)
	}
}

func TestNonLinearizableHistory(t *testing.T) {
	// The get finishes after the put completed but observes the old state.
	h := []Op{
		{Key: "a", Kind: "put", Arg: "1", Start: 1, End: 2},
		{Key: "a", Kind: "get", Result: "", Found: false, Start: 3, End: 4},
	}
	if ok, _ := Check(h); ok {
		t.Fatal("expected non-linearizable history to be rejected")
	}
}

func TestConcurrentHistoryAccepted(t *testing.T) {
	// Two overlapping appends may linearize in either order; the recorded
	// results correspond to order append("x") then append("y").
	h := []Op{
		{Key: "a", Kind: "append", Arg: "x", Result: "x", Start: 1, End: 4},
		{Key: "a", Kind: "append", Arg: "y", Result: "xy", Start: 2, End: 3},
		{Key: "a", Kind: "get", Result: "xy", Found: true, Start: 5, End: 6},
	}
	if ok, _ := Check(h); !ok {
		t.Fatal("expected concurrent history to be accepted")
	}
}
