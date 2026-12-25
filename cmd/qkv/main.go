// Command qkv runs a quorum-kv node, changes a cluster's membership, or
// starts a local multi-process cluster to measure it.
//
//	qkv node   -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -http 127.0.0.1:8001 -dir data/1
//	qkv member -admin http://127.0.0.1:9101 add 4 127.0.0.1:7004
//	qkv bench  -nodes 3 -clients 64 -duration 10s -max-batch 256
//	qkv faults -nodes 5
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/QuangNg14/quorum-kv/raft"
	"github.com/QuangNg14/quorum-kv/server"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: qkv node|member|bench|faults [flags]")
		os.Exit(2)
	}
	args := os.Args[2:]
	switch os.Args[1] {
	case "node":
		runNode(args)
	case "member":
		runMember(args)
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
	name := fs.String("cluster", "default", "the cluster's name, the same on all of its nodes; they ignore messages from nodes with another one")
	id := fs.Int("id", 0, "this node's ID")
	peers := fs.String("peers", "", "the cluster's first members, the same on all of them: id=host:port,... A node that is not listed waits to be added")
	raftAddr := fs.String("raft-addr", "", "where peers dial this node (default: its -peers entry)")
	raftListen := fs.String("raft-listen", "", "address to bind for Raft traffic (default: -raft-addr)")
	httpAddr := fs.String("http", "", "client API address")
	clientURL := fs.String("client-url", "", "where clients reach this node, for leader hints: http://host:port")
	admin := fs.String("admin", "", "address for membership changes over plain HTTP; anyone who can connect can use it, so keep it on loopback (default: off)")
	ops := fs.String("ops", "", "address for /metrics, /healthz and /readyz over plain HTTP (default: off)")
	dir := fs.String("dir", "", "data directory")
	maxBatch := fs.Int("max-batch", 256, "requests and messages handled per fsync (1 disables batching)")
	snapshotEvery := fs.Uint64("snapshot-every", 10000, "compact the log every N applied entries")
	var peerTLS, clientTLS tlsFiles
	fs.StringVar(&peerTLS.cert, "peer-cert", "", "certificate for Raft traffic; peers must present one signed by -peer-ca")
	fs.StringVar(&peerTLS.key, "peer-key", "", "key for -peer-cert")
	fs.StringVar(&peerTLS.ca, "peer-ca", "", "CA that signs every node's -peer-cert")
	fs.StringVar(&clientTLS.cert, "tls-cert", "", "certificate for the client API")
	fs.StringVar(&clientTLS.key, "tls-key", "", "key for -tls-cert")
	fs.StringVar(&clientTLS.ca, "tls-client-ca", "", "require client certificates signed by this CA")
	faults := fs.Bool("fault-injection", false, "expose POST /admin/partition; for tests only")
	fs.Parse(args)

	var members []raft.Member
	for _, p := range strings.FieldsFunc(*peers, func(r rune) bool { return r == ',' }) {
		k, v, ok := strings.Cut(p, "=")
		n, err := strconv.Atoi(k)
		if !ok || err != nil || n < 1 || (raft.Membership{Members: members}).Has(n) {
			log.Fatalf("bad -peers entry %q", p)
		}
		members = append(members, raft.Member{ID: n, Addr: v})
	}
	slices.SortFunc(members, func(a, b raft.Member) int { return a.ID - b.ID })
	if *id < 1 || *httpAddr == "" || *dir == "" || *maxBatch < 1 {
		fs.Usage()
		os.Exit(2)
	}
	peerConf, err := peerTLS.peerConfig()
	if err != nil {
		log.Fatal(err)
	}
	clientConf, err := clientTLS.clientConfig()
	if err != nil {
		log.Fatal(err)
	}
	// Docker and Kubernetes stop a container with SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err = server.Run(ctx, server.Config{
		Cluster:        *name,
		ID:             *id,
		Members:        members,
		RaftAddr:       *raftAddr,
		RaftListen:     *raftListen,
		HTTPAddr:       *httpAddr,
		ClientURL:      *clientURL,
		AdminAddr:      *admin,
		OpsAddr:        *ops,
		Dir:            *dir,
		MaxBatch:       *maxBatch,
		SnapshotEvery:  *snapshotEvery,
		PeerTLS:        peerConf,
		ClientTLS:      clientConf,
		FaultInjection: *faults,
		Logger:         slog.New(slog.NewJSONHandler(os.Stderr, nil)),
	})
	if err != nil {
		log.Fatal(err)
	}
}
