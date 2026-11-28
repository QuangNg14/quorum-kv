package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/QuangNg14/quorum-kv/server"
)

// cluster runs nodes as separate qkv processes on localhost, each with its
// own data directory, so killing one is a real crash.
type cluster struct {
	dir      string
	n        int
	maxBatch int
	peers    string   // -peers flag value
	httpAddr []string // client API address of node i+1
	urls     []string
	procs    map[int]*exec.Cmd
	hc       *http.Client
}

func startCluster(n, maxBatch int) (*cluster, error) {
	dir, err := os.MkdirTemp("", "quorum-kv-")
	if err != nil {
		return nil, err
	}
	ports, err := freePorts(2 * n)
	if err != nil {
		return nil, err
	}
	c := &cluster{dir: dir, n: n, maxBatch: maxBatch, procs: map[int]*exec.Cmd{}, hc: &http.Client{Timeout: time.Second}}
	var peers []string
	for i := range n {
		peers = append(peers, fmt.Sprintf("%d=127.0.0.1:%d", i+1, ports[i]))
		c.httpAddr = append(c.httpAddr, fmt.Sprintf("127.0.0.1:%d", ports[n+i]))
		c.urls = append(c.urls, fmt.Sprintf("http://127.0.0.1:%d", ports[n+i]))
	}
	c.peers = strings.Join(peers, ",")
	for id := 1; id <= n; id++ {
		if err := c.start(id); err != nil {
			c.close()
			return nil, err
		}
	}
	return c, nil
}

func (c *cluster) start(id int) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	logf, err := os.OpenFile(filepath.Join(c.dir, fmt.Sprintf("node%d.log", id)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(exe, "node",
		"-id", fmt.Sprint(id),
		"-peers", c.peers,
		"-http", c.httpAddr[id-1],
		"-dir", filepath.Join(c.dir, fmt.Sprint(id)),
		"-max-batch", fmt.Sprint(c.maxBatch))
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		logf.Close()
		return err
	}
	c.procs[id] = cmd
	go func() { cmd.Wait(); logf.Close() }()
	return nil
}

// kill terminates a node's process without letting it shut down
// (TerminateProcess on Windows, SIGKILL elsewhere).
func (c *cluster) kill(id int) {
	if p, ok := c.procs[id]; ok {
		p.Process.Kill()
		delete(c.procs, id)
	}
}

func (c *cluster) close() {
	for id := range c.procs {
		c.kill(id)
	}
	time.Sleep(200 * time.Millisecond) // let Windows release file handles
	os.RemoveAll(c.dir)
}

func (c *cluster) status(id int) (server.Status, error) {
	var s server.Status
	resp, err := c.hc.Get(c.urls[id-1] + "/status")
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	err = json.NewDecoder(resp.Body).Decode(&s)
	return s, err
}

// waitLeader returns the node that is leader in the highest term, once there
// is one.
func (c *cluster) waitLeader(timeout time.Duration) (int, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var best server.Status
		for id := 1; id <= c.n; id++ {
			if s, err := c.status(id); err == nil && s.State == "leader" && s.Term >= best.Term {
				best = s
			}
		}
		if best.ID != 0 {
			return best.ID, nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return 0, errors.New("no leader elected")
}

// partition splits the nodes into groups that cannot reach each other.
// Calling it with all nodes in one group heals the network.
func (c *cluster) partition(groups ...[]int) error {
	group := map[int]int{}
	for g, ids := range groups {
		for _, id := range ids {
			group[id] = g
		}
	}
	for id := 1; id <= c.n; id++ {
		block := []int{}
		for other := 1; other <= c.n; other++ {
			if group[other] != group[id] {
				block = append(block, other)
			}
		}
		body, _ := json.Marshal(map[string][]int{"block": block})
		resp, err := c.hc.Post(c.urls[id-1]+"/admin/partition", "application/json", bytes.NewReader(body))
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			return fmt.Errorf("partition node %d: %s", id, resp.Status)
		}
	}
	return nil
}

func (c *cluster) all() []int {
	ids := make([]int, c.n)
	for i := range ids {
		ids[i] = i + 1
	}
	return ids
}

func (c *cluster) client(hc *http.Client) *server.Client {
	return server.NewClient(c.urls, hc)
}

func freePorts(n int) ([]int, error) {
	var ports []int
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer ln.Close()
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	return ports, nil
}

func withTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}
