package server

import (
	"bytes"
	"context"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/QuangNg14/quorum-kv/kv"
)

// Client sends one request at a time to a cluster, following leader hints
// and retrying with the same sequence number until the request succeeds or
// its context expires. Retries are safe because the state machine applies
// each (session, sequence number) at most once.
type Client struct {
	addrs   []string // HTTP base URL of node i+1
	http    *http.Client
	session uint64
	seq     uint64
	leader  int // index into addrs of the node to try first
}

func NewClient(addrs []string, hc *http.Client) *Client {
	return &Client{addrs: addrs, http: hc, session: rand.Uint64(), leader: rand.IntN(len(addrs))}
}

func (c *Client) Get(ctx context.Context, key string) (string, error) {
	r, err := c.Do(ctx, kv.Op{Kind: kv.Get, Key: key})
	return r.Value, err
}

func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.Do(ctx, kv.Op{Kind: kv.Put, Key: key, Value: value})
	return err
}

func (c *Client) CAS(ctx context.Context, key, expect, value string) (bool, error) {
	r, err := c.Do(ctx, kv.Op{Kind: kv.CAS, Key: key, Expect: expect, Value: value})
	return r.OK, err
}

// Do runs op. If it returns an error, op may or may not have taken effect.
func (c *Client) Do(ctx context.Context, op kv.Op) (kv.Result, error) {
	c.seq++
	op.Client, op.Seq = c.session, c.seq
	body, err := json.Marshal(op)
	if err != nil {
		return kv.Result{}, err
	}
	for {
		resp, err := c.try(ctx, c.addrs[c.leader], body)
		if err == nil && resp.Error == "" {
			return kv.Result{Value: resp.Value, OK: resp.OK}, nil
		}
		if resp.Leader > 0 && resp.Leader-1 != c.leader {
			c.leader = resp.Leader - 1
		} else {
			c.leader = (c.leader + 1) % len(c.addrs)
		}
		select {
		case <-ctx.Done():
			return kv.Result{}, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (c *Client) try(ctx context.Context, addr string, body []byte) (Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+"/kv", bytes.NewReader(body))
	if err != nil {
		return Response{}, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return Response{}, err
	}
	defer resp.Body.Close()
	var r Response
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return Response{}, err
	}
	return r, nil
}
