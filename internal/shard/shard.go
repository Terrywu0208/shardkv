// Package shard routes keys to replica groups by hash and coordinates
// cross-shard transactions with two-phase commit:
//
//   - Phase 1 (prepare): every involved group runs a prepare command through
//     its own Paxos log, locking the transaction's keys and snapshotting
//     their values. Because prepare is a log entry, the lock state and the
//     vote are replicated and survive leader changes in the group.
//   - Phase 2: if all groups voted yes, the coordinator computes the final
//     writes (using the snapshots) and sends a commit command through each
//     group's log; otherwise it sends aborts. Writes become visible only at
//     commit, atomically per group, and the decision is unique because the
//     coordinator is the only driver of the transaction id.
//
// The coordinator here is the client library. A production design would move
// coordination into a replica group so a client crash cannot leave prepared
// transactions waiting; the abort path and idempotent prepare/commit make
// retries safe in the meantime (see docs/DESIGN.md).
package shard

import (
	"fmt"
	"hash/fnv"
	"sort"
	"sync/atomic"

	"github.com/Terrywu0208/shardkv/internal/client"
	"github.com/Terrywu0208/shardkv/internal/kv"
)

// Client is a sharded client over several replica groups.
type Client struct {
	groups    []*client.Client
	numShards int
	id        string
	txnSeq    atomic.Int64
}

func NewClient(groupAddrs [][]string, numShards int, id string) *Client {
	groups := make([]*client.Client, len(groupAddrs))
	for i, addrs := range groupAddrs {
		groups[i] = client.New(addrs, fmt.Sprintf("%s-g%d", id, i))
	}
	if numShards < len(groupAddrs) {
		numShards = len(groupAddrs)
	}
	return &Client{groups: groups, numShards: numShards, id: id}
}

func (c *Client) Close() {
	for _, g := range c.groups {
		g.Close()
	}
}

func (c *Client) ShardOf(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32()) % c.numShards
}

func (c *Client) groupOf(key string) int {
	return c.ShardOf(key) % len(c.groups)
}

func (c *Client) groupClient(key string) *client.Client { return c.groups[c.groupOf(key)] }

func (c *Client) Get(key string) (string, bool, error) {
	return c.groupClient(key).Get(key)
}

func (c *Client) Put(key, value string) error { return c.groupClient(key).Put(key, value) }

func (c *Client) Append(key, value string) (string, error) {
	return c.groupClient(key).Append(key, value)
}

// groupKeys partitions keys by owning group index.
func (c *Client) groupKeys(keys []string) map[int][]string {
	out := make(map[int][]string)
	for _, k := range keys {
		g := c.groupOf(k)
		out[g] = append(out[g], k)
	}
	return out
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// runTxn executes the 2PC protocol. computeWrites receives the merged
// snapshot of all involved keys (only keys that exist are present) and
// returns the writes and deletes to apply on commit.
func (c *Client) runTxn(keys []string, computeWrites func(snapshot map[string]string) (writes map[string]string, deletes []string)) error {
	txnID := fmt.Sprintf("%s-txn-%d", c.id, c.txnSeq.Add(1))
	byGroup := c.groupKeys(keys)

	// Phase 1: prepare in every involved group.
	snapshot := make(map[string]string)
	preparedGroups := []int{}
	abort := func() {
		for _, g := range preparedGroups {
			_, _ = c.groups[g].Execute(kv.Command{Op: kv.OpTxnAbort, TxnID: txnID})
		}
	}
	for g, gkeys := range byGroup {
		r, err := c.groups[g].Execute(kv.Command{Op: kv.OpTxnPrepare, Keys: gkeys, TxnID: txnID})
		if err != nil {
			abort()
			return fmt.Errorf("prepare in group %d: %w", g, err)
		}
		if !r.VoteYes {
			abort()
			return fmt.Errorf("transaction aborted: %s", r.VoteWhy)
		}
		preparedGroups = append(preparedGroups, g)
		for k, v := range r.Values {
			snapshot[k] = v
		}
	}

	writes, deletes := computeWrites(snapshot)

	// Phase 2: commit each group with its subset of the writes.
	writeByGroup := c.groupKeys(sortedKeys(writes))
	delByGroup := c.groupKeys(deletes)
	for _, g := range preparedGroups {
		gw := make(map[string]string)
		for _, k := range writeByGroup[g] {
			gw[k] = writes[k]
		}
		_, err := c.groups[g].Execute(kv.Command{
			Op: kv.OpTxnCommit, TxnID: txnID, Writes: gw, Deletes: delByGroup[g],
		})
		if err != nil {
			// Commit is idempotent in the store; a lost reply is retried by
			// the group client. A hard error here means the group is down;
			// the transaction stays prepared there until it recovers.
			return fmt.Errorf("commit in group %d: %w", g, err)
		}
	}
	return nil
}

// MultiPut atomically writes several keys, possibly across shards.
func (c *Client) MultiPut(writes map[string]string) error {
	return c.runTxn(sortedKeys(writes), func(map[string]string) (map[string]string, []string) {
		return writes, nil
	})
}

// MultiGet atomically reads several keys: it prepares (locking the keys),
// snapshots them, and aborts to release the locks, so the returned values
// reflect one consistent point in the serial order.
func (c *Client) MultiGet(keys []string) (map[string]string, error) {
	txnID := fmt.Sprintf("%s-txn-%d", c.id, c.txnSeq.Add(1))
	byGroup := c.groupKeys(keys)
	snapshot := make(map[string]string)
	prepared := []int{}
	for g, gkeys := range byGroup {
		r, err := c.groups[g].Execute(kv.Command{Op: kv.OpTxnPrepare, Keys: gkeys, TxnID: txnID})
		if err != nil || !r.VoteYes {
			for _, pg := range prepared {
				_, _ = c.groups[pg].Execute(kv.Command{Op: kv.OpTxnAbort, TxnID: txnID})
			}
			if err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("transaction aborted: %s", r.VoteWhy)
		}
		prepared = append(prepared, g)
		for k, v := range r.Values {
			snapshot[k] = v
		}
	}
	for _, g := range prepared {
		_, _ = c.groups[g].Execute(kv.Command{Op: kv.OpTxnAbort, TxnID: txnID})
	}
	return snapshot, nil
}

// Swap atomically exchanges the values of two keys (either may be absent),
// possibly living in different shards.
func (c *Client) Swap(k1, k2 string) error {
	return c.runTxn([]string{k1, k2}, func(snap map[string]string) (map[string]string, []string) {
		writes := make(map[string]string)
		var deletes []string
		v1, ok1 := snap[k1]
		v2, ok2 := snap[k2]
		if ok2 {
			writes[k1] = v2
		} else {
			deletes = append(deletes, k1)
		}
		if ok1 {
			writes[k2] = v1
		} else {
			deletes = append(deletes, k2)
		}
		return writes, deletes
	})
}
