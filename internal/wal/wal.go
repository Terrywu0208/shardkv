// Package wal is a minimal append-only write-ahead log: one JSON record per
// replicated log entry, replayed on startup so a restarted node recovers the
// entries it had accepted before crashing.
package wal

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// Record is one persisted log entry.
type Record struct {
	Slot    int             `json:"slot"`
	Ballot  int64           `json:"ballot"`
	Payload json.RawMessage `json:"payload"`
}

type WAL struct {
	mu  sync.Mutex
	dir string
	f   *os.File
	w   *bufio.Writer
}

// SnapshotData is a persisted state-machine snapshot taken at log slot UpTo.
type SnapshotData struct {
	UpTo  int    `json:"upTo"`
	State []byte `json:"state"`
}

// Open creates or opens the WAL inside dir and returns it together with the
// records already stored (in append order).
func Open(dir string) (*WAL, []Record, error) {
	w, _, records, err := OpenWithSnapshot(dir)
	return w, records, err
}

// OpenWithSnapshot additionally returns the stored snapshot, if any. Records
// returned are only those after the snapshot point (Snapshot truncates the
// log), so replay is: install snapshot, then replay records.
func OpenWithSnapshot(dir string) (*WAL, *SnapshotData, []Record, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, nil, err
	}
	var snap *SnapshotData
	if b, err := os.ReadFile(filepath.Join(dir, "snapshot.json")); err == nil {
		var sd SnapshotData
		if json.Unmarshal(b, &sd) == nil {
			snap = &sd
		}
	}
	path := filepath.Join(dir, "wal.log")
	var records []Record
	if rf, err := os.Open(path); err == nil {
		sc := bufio.NewScanner(rf)
		sc.Buffer(make([]byte, 0, 1024*1024), 16*1024*1024)
		for sc.Scan() {
			var r Record
			if err := json.Unmarshal(sc.Bytes(), &r); err == nil {
				if snap == nil || r.Slot > snap.UpTo {
					records = append(records, r)
				}
			}
		}
		rf.Close()
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, nil, nil, err
	}
	return &WAL{dir: dir, f: f, w: bufio.NewWriter(f)}, snap, records, nil
}

// Snapshot persists a state snapshot at slot upTo and truncates the WAL to
// entries after upTo. The snapshot file is written atomically (tmp + rename)
// before the log is truncated, so a crash in between loses nothing: replay
// filters records at or below the snapshot point.
func (w *WAL) Snapshot(state []byte, upTo int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	sd := SnapshotData{UpTo: upTo, State: state}
	b, err := json.Marshal(sd)
	if err != nil {
		return err
	}
	tmp := filepath.Join(w.dir, "snapshot.json.tmp")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(w.dir, "snapshot.json")); err != nil {
		return err
	}
	// Truncate: rewrite wal.log keeping only records after upTo.
	if err := w.w.Flush(); err != nil {
		return err
	}
	w.f.Close()
	path := filepath.Join(w.dir, "wal.log")
	var keep []Record
	if rf, err := os.Open(path); err == nil {
		sc := bufio.NewScanner(rf)
		sc.Buffer(make([]byte, 0, 1024*1024), 16*1024*1024)
		for sc.Scan() {
			var r Record
			if json.Unmarshal(sc.Bytes(), &r) == nil && r.Slot > upTo {
				keep = append(keep, r)
			}
		}
		rf.Close()
	}
	nf, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	bw := bufio.NewWriter(nf)
	for _, r := range keep {
		rb, _ := json.Marshal(r)
		bw.Write(append(rb, '\n'))
	}
	if err := bw.Flush(); err != nil {
		nf.Close()
		return err
	}
	if err := nf.Sync(); err != nil {
		nf.Close()
		return err
	}
	nf.Close()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	w.f = f
	w.w = bufio.NewWriter(f)
	return nil
}

// Append durably records one entry (flush + fsync before returning).
func (w *WAL) Append(r Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := w.w.Write(append(b, '\n')); err != nil {
		return err
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	return w.f.Sync()
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.w.Flush(); err != nil {
		return err
	}
	return w.f.Close()
}
