package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"
)

// TestClusterOverNetwork runs three nodes in-process over real TCP and
// HTTP and checks that a client can write, read and compare-and-set.
func TestClusterOverNetwork(t *testing.T) {
	raftAddrs := map[int]string{}
	var urls []string
	for id := 1; id <= 3; id++ {
		raftAddrs[id] = freeAddr(t)
		urls = append(urls, "http://"+freeAddr(t))
	}
	runCtx, stop := context.WithCancel(context.Background())
	errs := make(chan error, 3)
	for id := 1; id <= 3; id++ {
		cfg := Config{ID: id, RaftAddrs: raftAddrs, HTTPAddr: urls[id-1][len("http://"):], Dir: t.TempDir(), MaxBatch: 64, SnapshotEvery: 50}
		go func() { errs <- Run(runCtx, cfg) }()
	}
	t.Cleanup(func() {
		stop()
		for range 3 {
			if err := <-errs; err != nil {
				t.Error(err)
			}
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c := NewClient(urls, &http.Client{Timeout: time.Second})
	for i := range 200 {
		if err := c.Put(ctx, fmt.Sprint("k", i%10), fmt.Sprint(i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if v, err := c.Get(ctx, "k9"); err != nil || v != "199" {
		t.Fatalf("get k9 = %q, %v; want 199", v, err)
	}
	if ok, err := c.CAS(ctx, "k9", "199", "x"); err != nil || !ok {
		t.Fatalf("cas = %v, %v; want true", ok, err)
	}
	if ok, err := c.CAS(ctx, "k9", "199", "y"); err != nil || ok {
		t.Fatalf("second cas = %v, %v; want false", ok, err)
	}
}

func freeAddr(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}
