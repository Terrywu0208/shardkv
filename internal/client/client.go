// Package client is the client library for one replica group: it discovers
// the leader, retries on leader changes, and stamps every command with an
// exactly-once (clientID, seq) pair.
package client

import (
	"errors"
	"fmt"
	"net/rpc"
	"sync"
	"time"

	"github.com/Terrywu0208/shardkv/internal/kv"
	"github.com/Terrywu0208/shardkv/internal/server"
)

var errNoLeader = errors.New("no leader available")

type Client struct {
	mu     sync.Mutex
	addrs  []string
	id     string
	seq    int64
	leader int
	conns  map[int]*rpc.Client
}

func New(addrs []string, id string) *Client {
	return &Client{addrs: addrs, id: id, leader: 0, conns: make(map[int]*rpc.Client)}
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cl := range c.conns {
		cl.Close()
	}
}

func (c *Client) conn(idx int) (*rpc.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cl, ok := c.conns[idx]; ok {
		return cl, nil
	}
	cl, err := rpc.Dial("tcp", c.addrs[idx])
	if err != nil {
		return nil, err
	}
	c.conns[idx] = cl
	return cl, nil
}

func (c *Client) drop(idx int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cl, ok := c.conns[idx]; ok {
		cl.Close()
		delete(c.conns, idx)
	}
}

// Execute sends one command, following leader redirects, until it succeeds
// or the overall retry budget is exhausted. Retries reuse the same sequence
// number, so a command whose reply was lost is deduplicated by the store.
func (c *Client) Execute(cmd kv.Command) (kv.Result, error) {
	c.mu.Lock()
	c.seq++
	seq := c.seq
	c.mu.Unlock()
	cmd.ClientID = c.id
	cmd.Seq = seq

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		idx := c.leader
		c.mu.Unlock()
		cl, err := c.conn(idx)
		if err != nil {
			c.drop(idx)
			c.mu.Lock()
			c.leader = (idx + 1) % len(c.addrs)
			c.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			continue
		}
		req := &server.ExecuteReq{Cmd: cmd}
		resp := &server.ExecuteResp{}
		if err := cl.Call("KV.Execute", req, resp); err != nil {
			c.drop(idx)
			c.mu.Lock()
			c.leader = (idx + 1) % len(c.addrs)
			c.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if resp.NotLeader {
			c.mu.Lock()
			if resp.LeaderID >= 0 {
				c.leader = resp.LeaderID
			} else {
				c.leader = (idx + 1) % len(c.addrs)
			}
			c.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if resp.Result.Err != "" {
			return resp.Result, fmt.Errorf("%s", resp.Result.Err)
		}
		return resp.Result, nil
	}
	return kv.Result{}, errNoLeader
}

func (c *Client) Get(key string) (string, bool, error) {
	r, err := c.Execute(kv.Command{Op: kv.OpGet, Key: key})
	return r.Value, r.Found, err
}

func (c *Client) Put(key, value string) error {
	_, err := c.Execute(kv.Command{Op: kv.OpPut, Key: key, Value: value})
	return err
}

func (c *Client) Append(key, value string) (string, error) {
	r, err := c.Execute(kv.Command{Op: kv.OpAppend, Key: key, Value: value})
	return r.Value, err
}
