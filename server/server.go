// Package server runs a kv replica as a network service: Raft traffic over
// TCP between nodes and a JSON-over-HTTP API for clients.
package server

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/QuangNg14/quorum-kv/kv"
	"github.com/QuangNg14/quorum-kv/raft"
)

const (
	tick           = 10 * time.Millisecond
	electionTicks  = 15 // election timeout 150-300ms
	heartbeatTicks = 3
	requestTimeout = time.Second

	// maxBody bounds a client request. A value is copied into the log, every
	// follower and every snapshot, so an unbounded one can stall heartbeats
	// long enough to cost the leader its term.
	maxBody = 1 << 20
	// stallLimit is how long the server loop may go without finishing an
	// iteration, which normally takes one tick, before /healthz fails.
	stallLimit    = 10 * time.Second
	shutdownGrace = 5 * time.Second
)

type Config struct {
	// Cluster names the cluster. Nodes ignore messages from nodes that were
	// given another name.
	Cluster string
	ID      int
	// Members is the cluster's first membership, the same on every node that
	// starts it. A node that is not in it waits to be added by the leader.
	// Once the node's data directory holds a membership, that one counts.
	Members  []raft.Member
	RaftAddr string // where peers dial this node; empty means its address in Members
	// RaftListen is the address to bind for Raft traffic. Empty means
	// RaftAddr, which is wrong when that name does not resolve locally.
	RaftListen string
	HTTPAddr   string
	// ClientURL is where clients reach this node, for the hint that sends them
	// to the leader. Without it they try nodes in turn.
	ClientURL string
	// AdminAddr serves membership changes over plain HTTP. Whoever can connect
	// can take the cluster apart, so bind it to loopback. Empty disables it.
	AdminAddr string
	// OpsAddr serves /metrics, /healthz and /readyz over plain HTTP, apart
	// from client traffic so probes need no certificate. Empty disables it.
	OpsAddr string
	Dir     string
	// MaxBatch is how many queued requests and messages the server handles
	// before each fsync and send. 1 gives one fsync per request.
	MaxBatch      int
	SnapshotEvery uint64
	PeerTLS       *tls.Config // used to accept and to dial peers; nil means plaintext
	ClientTLS     *tls.Config // nil serves the client API over plaintext
	// FaultInjection exposes POST /admin/partition, which lets any client cut
	// this node off from its peers. Only for tests.
	FaultInjection bool
	Logger         *slog.Logger // nil means slog.Default()
}

type Server struct {
	cfg       Config
	log       *slog.Logger
	replica   *kv.Replica
	transport *Transport
	metrics   *metrics
	inbox     chan envelope
	requests  chan request
	admin     chan func() // membership changes, run by the loop

	// Owned by the loop.
	clientURLs map[int]string // by node ID, learned from their messages
	nodes      string         // value of nodesHeader while this node leads

	// Written by the loop and read by HTTP handlers.
	status   atomic.Pointer[Status]
	lastLoop atomic.Int64 // Unix nanoseconds when the loop last finished an iteration
	draining atomic.Bool
}

type request struct {
	op    kv.Op
	reply chan reply
}

type reply struct {
	res       kv.Result
	err       error
	leader    int
	leaderURL string
	nodes     string
}

// nodesHeader carries the client URLs of the current members, separated by
// commas, on the leader's replies. A client that knew only the servers it
// started with would be stranded once they had all been replaced.
const nodesHeader = "X-Qkv-Nodes"

// Status is a node's view of the cluster, returned by GET /status.
type Status struct {
	ID        int    `json:"id"`
	State     string `json:"state"`
	Term      uint64 `json:"term"`
	Leader    int    `json:"leader"`
	Commit    uint64 `json:"commit"`
	LastIndex uint64 `json:"last_index"`
	// Members is the latest membership this node has seen. It has taken effect
	// everywhere once Settled is true on the leader.
	Members []raft.Member `json:"members"`
	Settled bool          `json:"members_settled"`
	// On the leader: the server being brought up to date before it is a
	// member, and how many log entries each follower is missing.
	Joining *raft.Member   `json:"joining,omitempty"`
	Lag     map[int]uint64 `json:"lag,omitempty"`
}

func (s Status) same(o Status) bool {
	return s.State == o.State && s.Term == o.Term && s.Leader == o.Leader && s.Commit == o.Commit && s.LastIndex == o.LastIndex &&
		s.Settled == o.Settled && s.samePeers(o) && maps.Equal(s.Lag, o.Lag)
}

func (s Status) samePeers(o Status) bool {
	return slices.Equal(s.Members, o.Members) &&
		(s.Joining == nil) == (o.Joining == nil) && (s.Joining == nil || *s.Joining == *o.Joining)
}

// Response is the body of every POST /kv reply that is not a rejection.
type Response struct {
	Value  string `json:"value,omitempty"`
	OK     bool   `json:"ok"`
	Client uint64 `json:"client,omitempty"` // the new session, for register
	Error  string `json:"error,omitempty"`
	// Leader and LeaderURL say where to retry, when this node knows.
	Leader    int    `json:"leader,omitempty"`
	LeaderURL string `json:"leader_url,omitempty"`
}

// Run recovers the node from cfg.Dir and serves until ctx is done or a
// listener or storage fails. When ctx is done it stops accepting requests and
// finishes the ones in flight before it returns.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	for _, m := range cfg.Members {
		if m.ID == cfg.ID && cfg.RaftAddr == "" {
			cfg.RaftAddr = m.Addr
		}
	}
	if cfg.RaftAddr == "" {
		return errors.New("a node that is not one of the first members needs its own Raft address")
	}
	if cfg.RaftListen == "" {
		cfg.RaftListen = cfg.RaftAddr
	}
	disk, err := raft.NewOSDisk(cfg.Dir)
	if err != nil {
		return err
	}
	defer disk.Close()
	st, err := raft.OpenStorage(disk)
	if err != nil {
		return err
	}
	first := raft.Membership{Members: cfg.Members}
	if !first.Has(cfg.ID) {
		first.Members = nil
	}
	node := raft.New(raft.Config{
		ID:             cfg.ID,
		Members:        first.Members,
		ElectionTicks:  electionTicks,
		HeartbeatTicks: heartbeatTicks,
		Rand:           rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(cfg.ID))),
	}, st)
	s := &Server{
		cfg:        cfg,
		log:        cfg.Logger.With("node", cfg.ID),
		replica:    kv.NewReplica(node, cfg.SnapshotEvery, kv.MaxSessions),
		inbox:      make(chan envelope, 4096),
		requests:   make(chan request, 4096),
		admin:      make(chan func()),
		clientURLs: map[int]string{cfg.ID: cfg.ClientURL},
	}
	s.metrics = newMetrics(s)
	s.transport = NewTransport(envelope{Cluster: cfg.Cluster, Addr: cfg.RaftAddr, ClientURL: cfg.ClientURL}, s.inbox, cfg.PeerTLS, s.log, s.metrics.dropped, s.metrics.foreign)
	s.publish()
	if n := len(s.status.Load().Members); n == 0 {
		s.log.Info("not a member of any cluster yet; waiting to be added")
	}

	ln, err := net.Listen("tcp", cfg.RaftListen)
	if err != nil {
		return err
	}
	defer ln.Close()
	if cfg.PeerTLS != nil {
		ln = tls.NewListener(ln, cfg.PeerTLS)
	}
	go s.transport.Serve(ln)

	failed := make(chan error, 4)
	httpLog := slog.NewLogLogger(s.log.Handler(), slog.LevelWarn)
	api := &http.Server{ErrorLog: httpLog, Handler: s.clientAPI(), TLSConfig: cfg.ClientTLS, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	if err := serve(api, cfg.HTTPAddr, failed); err != nil {
		return err
	}
	defer api.Close()
	if cfg.OpsAddr != "" {
		ops := &http.Server{ErrorLog: httpLog, Handler: s.opsAPI(), ReadHeaderTimeout: 5 * time.Second}
		if err := serve(ops, cfg.OpsAddr, failed); err != nil {
			return err
		}
		defer ops.Close()
	}

	if cfg.AdminAddr != "" {
		admin := &http.Server{ErrorLog: httpLog, Handler: s.adminAPI(), ReadHeaderTimeout: 5 * time.Second}
		if err := serve(admin, cfg.AdminAddr, failed); err != nil {
			return err
		}
		defer admin.Close()
	}

	// The loop outlives ctx so that requests already accepted can commit.
	loopCtx, stopLoop := context.WithCancel(context.WithoutCancel(ctx))
	defer stopLoop()
	loopDone := make(chan error, 1)
	go func() { loopDone <- s.loop(loopCtx) }()
	s.log.Info("serving", "cluster", cfg.Cluster, "raft", cfg.RaftListen, "http", cfg.HTTPAddr, "ops", cfg.OpsAddr,
		"peer_tls", cfg.PeerTLS != nil, "client_tls", cfg.ClientTLS != nil)
	if cfg.FaultInjection {
		s.log.Warn("fault injection is on: any client can partition this node")
	}

	select {
	case err := <-loopDone:
		return err
	case err := <-failed:
		stopLoop()
		<-loopDone // the loop must be done with the disk before it is closed
		return err
	case <-ctx.Done():
	}
	s.log.Info("shutting down")
	s.draining.Store(true)
	grace, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	if err := api.Shutdown(grace); err != nil {
		s.log.Warn("requests still open after the grace period", "err", err)
	}
	stopLoop()
	return <-loopDone
}

// serve listens on addr and serves in the background, reporting a failure
// other than a shutdown on failed.
func serve(srv *http.Server, addr string, failed chan<- error) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if srv.TLSConfig != nil {
		ln = tls.NewListener(ln, srv.TLSConfig)
	}
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()
	return nil
}

func (s *Server) clientAPI() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /kv", s.handleKV)
	mux.HandleFunc("GET /status", s.handleStatus)
	if s.cfg.FaultInjection {
		mux.HandleFunc("POST /admin/partition", s.handlePartition)
	}
	return mux
}

func (s *Server) opsAPI() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", s.metrics.handler())
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	return mux
}

// loop is the only goroutine that touches the replica. Each iteration
// handles up to MaxBatch inputs, then makes them durable with one fsync and
// sends the resulting messages, so a batch of client writes costs one fsync
// and one AppendEntries per follower.
func (s *Server) loop(ctx context.Context) error {
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		inputs := 1
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.replica.Node.Tick()
			inputs = 0
		case e := <-s.inbox:
			s.receive(e)
		case req := <-s.requests:
			s.submit(req)
		case change := <-s.admin:
			change()
		}
	drain:
		for range s.cfg.MaxBatch - 1 {
			select {
			case e := <-s.inbox:
				s.receive(e)
			case req := <-s.requests:
				s.submit(req)
			default:
				break drain
			}
			inputs++
		}
		start := time.Now()
		rd, err := s.replica.Flush()
		if err != nil {
			return fmt.Errorf("storage failed, stopping: %w", err)
		}
		if inputs > 0 { // an idle tick writes nothing and would hide slow fsyncs
			s.metrics.batch.Observe(float64(inputs))
			s.metrics.flush.Observe(time.Since(start).Seconds())
		}
		s.publish() // before Send, which needs the addresses of new members
		s.transport.Send(rd.Messages)
	}
}

func (s *Server) receive(e envelope) {
	s.transport.Reach(e.Msg.From, e.Addr)
	if s.clientURLs[e.Msg.From] != e.ClientURL {
		s.clientURLs[e.Msg.From] = e.ClientURL
		s.listNodes(s.status.Load().Members)
	}
	s.replica.Node.Step(e.Msg)
}

func (s *Server) listNodes(members []raft.Member) {
	var urls []string
	for _, m := range members {
		if u := s.clientURLs[m.ID]; u != "" {
			urls = append(urls, u)
		}
	}
	s.nodes = strings.Join(urls, ",")
}

// publish makes the node's state visible to handlers without having them
// wait on the loop, so /status and the probes answer even if a disk stalls.
func (s *Server) publish() {
	s.lastLoop.Store(time.Now().UnixNano())
	n := s.replica.Node
	config, settled := n.Members()
	now := Status{ID: n.ID(), State: n.State().String(), Term: n.Term(), Leader: n.Leader(), Commit: n.Commit(), LastIndex: n.LastIndex(),
		Members: config.Members, Settled: settled, Lag: n.Lag()}
	if m, ok := n.Joining(); ok {
		now.Joining = &m
	}
	old := s.status.Load()
	if old != nil && old.same(now) {
		return
	}
	if old == nil || !old.samePeers(now) {
		s.connect(now)
	}
	s.status.Store(&now)
	s.metrics.lag.Reset()
	for id, entries := range now.Lag {
		s.metrics.lag.WithLabelValues(strconv.Itoa(id)).Set(float64(entries))
	}
	if old != nil && now.Leader != old.Leader {
		if now.Leader != 0 {
			s.metrics.leaderChanges.Inc()
		}
		s.log.Info("leader changed", "leader", now.Leader, "state", now.State, "term", now.Term)
	}
}

// connect makes the transport's peers match the membership. An address that a
// peer gave for itself wins over the one it was added with.
func (s *Server) connect(now Status) {
	s.listNodes(now.Members)
	want := now.Members
	if now.Joining != nil {
		want = append(slices.Clone(want), *now.Joining)
	}
	s.transport.Forget(func(id int) bool {
		return id == now.Leader || slices.ContainsFunc(want, func(m raft.Member) bool { return m.ID == id })
	})
	for _, m := range want {
		if m.ID != s.cfg.ID && !s.transport.Knows(m.ID) {
			s.transport.Reach(m.ID, m.Addr)
		}
	}
	s.log.Info("membership", "members", now.Members, "joining", now.Joining)
}

func (s *Server) submit(req request) {
	s.replica.Submit(req.op, func(res kv.Result, err error) {
		leader := s.replica.Node.Leader()
		rep := reply{res: res, err: err, leader: leader, leaderURL: s.clientURLs[leader]}
		if leader == s.cfg.ID { // a node that was cut off or removed may have an old list
			rep.nodes = s.nodes
		}
		req.reply <- rep
	})
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	start, sw := time.Now(), &statusRecorder{ResponseWriter: w, code: http.StatusOK}
	w = sw
	var op kv.Op
	defer func() { s.metrics.request(op.Kind, sw.code, time.Since(start)) }()
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&op); err != nil {
		op.Kind = "" // the body may have been cut off after an arbitrary kind
		code := http.StatusBadRequest
		if tooBig := new(http.MaxBytesError); errors.As(err, &tooBig) {
			code = http.StatusRequestEntityTooLarge
		}
		http.Error(w, err.Error(), code)
		return
	}
	if !slices.Contains([]string{kv.Get, kv.Put, kv.CAS, kv.Register}, op.Kind) {
		op.Kind = ""
		http.Error(w, "kind must be get, put, cas or register", http.StatusBadRequest)
		return
	}
	if (op.Kind == kv.Put || op.Kind == kv.CAS) && (op.Client == 0) != (op.Seq == 0) {
		http.Error(w, "send both client, from register, and seq, counting from 1; or neither, and a retry may apply twice", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	req := request{op: op, reply: make(chan reply, 1)}
	select {
	case s.requests <- req:
	case <-ctx.Done():
		writeJSON(w, http.StatusServiceUnavailable, Response{Error: "server busy"})
		return
	}
	select {
	case rep := <-req.reply:
		if rep.nodes != "" {
			w.Header().Set(nodesHeader, rep.nodes)
		}
		switch {
		case rep.err == nil:
			writeJSON(w, http.StatusOK, Response{Value: rep.res.Value, OK: rep.res.OK, Client: rep.res.Client})
		case errors.Is(rep.err, kv.ErrNotLeader), errors.Is(rep.err, kv.ErrLeaderChanged):
			writeJSON(w, http.StatusServiceUnavailable, Response{Error: rep.err.Error(), Leader: rep.leader, LeaderURL: rep.leaderURL})
		case errors.Is(rep.err, kv.ErrSessionExpired):
			writeJSON(w, http.StatusGone, Response{Error: rep.err.Error()})
		default:
			writeJSON(w, http.StatusInternalServerError, Response{Error: rep.err.Error()})
		}
	case <-ctx.Done():
		writeJSON(w, http.StatusGatewayTimeout, Response{Error: "timed out; the request may or may not have taken effect"})
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.status.Load())
}

// handleHealth fails when the loop is stuck, for example on a disk that
// stopped answering, which only a restart can clear.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if stalled := time.Since(time.Unix(0, s.lastLoop.Load())); stalled > stallLimit {
		http.Error(w, "server loop stalled for "+stalled.Round(time.Second).String(), http.StatusServiceUnavailable)
		return
	}
	fmt.Fprintln(w, "ok")
}

// handleReady fails while this node knows no leader or is shutting down, so
// a load balancer sends clients elsewhere. Check-quorum makes a leader that
// lost its majority step down, so a cut-off leader fails this too.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	switch {
	case s.draining.Load():
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
	case s.status.Load().Leader == 0:
		http.Error(w, "no leader", http.StatusServiceUnavailable)
	default:
		fmt.Fprintln(w, "ok")
	}
}

// handlePartition makes this node drop all Raft traffic to and from the
// listed peers until the next call. It exists for fault-injection tests.
func (s *Server) handlePartition(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Block []int `json:"block"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.transport.Block(body.Block)
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
