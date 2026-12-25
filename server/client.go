package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/QuangNg14/quorum-kv/kv"
)

// ErrRejected means the server refused the request as invalid, for example
// because it was too large. It did not take effect and a retry cannot help.
var ErrRejected = errors.New("request rejected")

// Client sends one request at a time to a cluster, following leader hints
// and retrying until the request succeeds or its context expires. It starts a
// session with its first write, and a retried write keeps its sequence number,
// so the state machine applies it at most once.
type Client struct {
	seeds   []string // base URLs the client was given
	urls    []string // seeds, the current members, and leader hints
	nodes   string   // the last nodesHeader seen
	http    *http.Client
	session uint64 // 0 until the first write
	seq     uint64
	leader  int // index into urls of the node to try first
}

// NewClient returns a client for the cluster whose nodes have the given base
// URLs. One reachable node is enough if the nodes advertise their own.
func NewClient(urls []string, hc *http.Client) *Client {
	return &Client{seeds: slices.Clone(urls), urls: slices.Clone(urls), http: hc, leader: rand.IntN(len(urls))}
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

// Do runs op. If it returns an error other than ErrRejected, a write may or
// may not have taken effect.
func (c *Client) Do(ctx context.Context, op kv.Op) (kv.Result, error) {
	if op.Kind != kv.Put && op.Kind != kv.CAS {
		res, _, err := c.send(ctx, op)
		return res, err
	}
	for {
		if c.session == 0 {
			res, _, err := c.send(ctx, kv.Op{Kind: kv.Register})
			if err != nil {
				return kv.Result{}, err
			}
			c.session, c.seq = res.Client, 0
		}
		c.seq++
		op.Client, op.Seq = c.session, c.seq
		res, tries, err := c.send(ctx, op)
		if !errors.Is(err, kv.ErrSessionExpired) {
			return res, err
		}
		c.session = 0
		if tries > 1 { // an earlier try may have been applied before the session expired
			return kv.Result{}, err
		}
	}
}

// send sends op until a node answers it, and returns how many tries it took.
func (c *Client) send(ctx context.Context, op kv.Op) (res kv.Result, tries int, err error) {
	body, err := json.Marshal(op)
	if err != nil {
		return kv.Result{}, 0, err
	}
	for tries = 1; ; tries++ {
		resp, err := c.try(ctx, c.urls[c.leader], body)
		if err == nil && resp.Error == "" {
			return kv.Result{Value: resp.Value, OK: resp.OK, Client: resp.Client}, tries, nil
		}
		if errors.Is(err, ErrRejected) || errors.Is(err, kv.ErrSessionExpired) {
			return kv.Result{}, tries, err
		}
		c.follow(resp.LeaderURL)
		select {
		case <-ctx.Done():
			return kv.Result{}, tries, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// follow points the client at the hinted leader, or at the next node it knows
// if there is no hint or the hinted node just failed to answer.
func (c *Client) follow(leader string) {
	if leader == "" || leader == c.urls[c.leader] {
		c.leader = (c.leader + 1) % len(c.urls)
		return
	}
	if c.leader = slices.Index(c.urls, leader); c.leader < 0 {
		c.urls = append(c.urls, leader)
		c.leader = len(c.urls) - 1
	}
}

// learn replaces the nodes the client goes through with the current members.
// It keeps the ones it was given, in case the others are ever all gone.
func (c *Client) learn(nodes string) {
	if nodes == "" || nodes == c.nodes {
		return
	}
	c.nodes = nodes
	current := c.urls[c.leader]
	c.urls = slices.Compact(slices.Sorted(slices.Values(slices.Concat(strings.Split(nodes, ","), c.seeds, []string{current}))))
	c.leader = slices.Index(c.urls, current)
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
	c.learn(resp.Header.Get(nodesHeader))
	if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusRequestEntityTooLarge {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return Response{}, fmt.Errorf("%w: %s: %s", ErrRejected, resp.Status, bytes.TrimSpace(msg))
	}
	if resp.StatusCode == http.StatusGone {
		return Response{}, kv.ErrSessionExpired
	}
	var r Response
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return Response{}, err
	}
	return r, nil
}
