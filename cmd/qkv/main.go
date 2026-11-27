// Command qkv runs a quorum-kv node, or starts a local multi-process
// cluster to measure it.
//
//	qkv node   -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -http 127.0.0.1:8001 -dir data/1
//	qkv bench  -nodes 3 -clients 64 -duration 10s -max-batch 256
//	qkv faults -nodes 5
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"

	"github.com/QuangNg14/quorum-kv/server"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: qkv node|bench|faults [flags]")
		os.Exit(2)
	}
	args := os.Args[2:]
	switch os.Args[1] {
	case "node":
		runNode(args)
	case "bench":
		runBench(args)
	case "faults":
		runFaults(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		os.Exit(2)
	}
}

func runNode(args []string) {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	id := fs.Int("id", 0, "this node's ID")
	peers := fs.String("peers", "", "Raft addresses of all nodes: id=host:port,...")
	httpAddr := fs.String("http", "", "client API address")
	dir := fs.String("dir", "", "data directory")
	maxBatch := fs.Int("max-batch", 256, "requests and messages handled per fsync (1 disables batching)")
	snapshotEvery := fs.Uint64("snapshot-every", 10000, "compact the log every N applied entries")
	fs.Parse(args)

	addrs := map[int]string{}
	for _, p := range strings.Split(*peers, ",") {
		k, v, ok := strings.Cut(p, "=")
		n, err := strconv.Atoi(k)
		if !ok || err != nil {
			log.Fatalf("bad -peers entry %q", p)
		}
		addrs[n] = v
	}
	if *id == 0 || addrs[*id] == "" || *httpAddr == "" || *dir == "" || *maxBatch < 1 {
		fs.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	err := server.Run(ctx, server.Config{
		ID:            *id,
		RaftAddrs:     addrs,
		HTTPAddr:      *httpAddr,
		Dir:           *dir,
		MaxBatch:      *maxBatch,
		SnapshotEvery: *snapshotEvery,
	})
	if err != nil {
		log.Fatal(err)
	}
}
