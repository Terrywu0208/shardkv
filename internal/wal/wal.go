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
	mu sync.Mutex
	f  *os.File
	w  *bufio.Writer
}

// Open creates or opens the WAL inside dir and returns it together with the
// records already stored (in append order).
func Open(dir string) (*WAL, []Record, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	path := filepath.Join(dir, "wal.log")
	var records []Record
	if rf, err := os.Open(path); err == nil {
		sc := bufio.NewScanner(rf)
		sc.Buffer(make([]byte, 0, 1024*1024), 16*1024*1024)
		for sc.Scan() {
			var r Record
			if err := json.Unmarshal(sc.Bytes(), &r); err == nil {
				records = append(records, r)
			}
		}
		rf.Close()
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, nil, err
	}
	return &WAL{f: f, w: bufio.NewWriter(f)}, records, nil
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
