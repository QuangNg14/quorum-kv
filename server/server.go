// Package server runs a kv replica as a network service: Raft traffic over
// TCP between nodes and a JSON-over-HTTP API for clients.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/QuangNg14/quorum-kv/kv"
	"github.com/QuangNg14/quorum-kv/raft"
)

const (
	tick           = 10 * time.Millisecond
	electionTicks  = 15 // election timeout 150-300ms
	heartbeatTicks = 3
	requestTimeout = time.Second
)

type Config struct {
	ID        int
	RaftAddrs map[int]string // Raft listen address of every node, by ID
	HTTPAddr  string
	Dir       string
	// MaxBatch is how many queued requests and messages the server handles
	// before each fsync and send. 1 gives one fsync per request.
	MaxBatch      int
	SnapshotEvery uint64
}

type Server struct {
	cfg       Config
	replica   *kv.Replica
	transport *Transport
	inbox     chan raft.Message
	requests  chan request
	queries   chan func()
}

type request struct {
	op    kv.Op
	reply chan reply
}

type reply struct {
	res    kv.Result
	err    error
	leader int
}

// Status is a node's view of the cluster, returned by GET /status.
type Status struct {
	ID        int    `json:"id"`
	State     string `json:"state"`
	Term      uint64 `json:"term"`
	Leader    int    `json:"leader"`
	Commit    uint64 `json:"commit"`
	LastIndex uint64 `json:"last_index"`
}

// Response is the body of every POST /kv reply.
type Response struct {
	Value  string `json:"value,omitempty"`
	OK     bool   `json:"ok"`
	Error  string `json:"error,omitempty"`
	Leader int    `json:"leader,omitempty"`
}

// Run recovers the node from cfg.Dir and serves until ctx is done or
// storage fails.
func Run(ctx context.Context, cfg Config) error {
	disk, err := raft.NewOSDisk(cfg.Dir)
	if err != nil {
		return err
	}
	defer disk.Close()
	st, err := raft.OpenStorage(disk)
	if err != nil {
		return err
	}
	peers := make([]int, 0, len(cfg.RaftAddrs))
	others := map[int]string{}
	for id, addr := range cfg.RaftAddrs {
		peers = append(peers, id)
		if id != cfg.ID {
			others[id] = addr
		}
	}
	slices.Sort(peers)
	node := raft.New(raft.Config{
		ID:             cfg.ID,
		Peers:          peers,
		ElectionTicks:  electionTicks,
		HeartbeatTicks: heartbeatTicks,
		Rand:           rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(cfg.ID))),
	}, st)
	s := &Server{
		cfg:      cfg,
		replica:  kv.NewReplica(node, cfg.SnapshotEvery),
		inbox:    make(chan raft.Message, 4096),
		requests: make(chan request, 4096),
		queries:  make(chan func()),
	}
	s.transport = NewTransport(others, s.inbox)

	ln, err := net.Listen("tcp", cfg.RaftAddrs[cfg.ID])
	if err != nil {
		return err
	}
	defer ln.Close()
	go s.transport.Serve(ln)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /kv", s.handleKV)
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("POST /admin/partition", s.handlePartition)
	hln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	defer hln.Close()
	go http.Serve(hln, mux)

	return s.loop(ctx)
}

// loop is the only goroutine that touches the replica. Each iteration
// handles up to MaxBatch inputs, then makes them durable with one fsync and
// sends the resulting messages, so a batch of client writes costs one fsync
// and one AppendEntries per follower.
func (s *Server) loop(ctx context.Context) error {
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.replica.Node.Tick()
		case m := <-s.inbox:
			s.replica.Node.Step(m)
		case req := <-s.requests:
			s.submit(req)
		case q := <-s.queries:
			q()
		}
	drain:
		for range s.cfg.MaxBatch - 1 {
			select {
			case m := <-s.inbox:
				s.replica.Node.Step(m)
			case req := <-s.requests:
				s.submit(req)
			default:
				break drain
			}
		}
		rd, err := s.replica.Flush()
		if err != nil {
			return fmt.Errorf("storage failed, stopping: %w", err)
		}
		s.transport.Send(rd.Messages)
	}
}

func (s *Server) submit(req request) {
	s.replica.Submit(req.op, func(res kv.Result, err error) {
		req.reply <- reply{res: res, err: err, leader: s.replica.Node.Leader()}
	})
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	var op kv.Op
	if err := json.NewDecoder(r.Body).Decode(&op); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if op.Kind != kv.Get && op.Kind != kv.Put && op.Kind != kv.CAS {
		http.Error(w, "kind must be get, put or cas", http.StatusBadRequest)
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
		switch {
		case rep.err == nil:
			writeJSON(w, http.StatusOK, Response{Value: rep.res.Value, OK: rep.res.OK})
		case errors.Is(rep.err, kv.ErrNotLeader), errors.Is(rep.err, kv.ErrLeaderChanged):
			writeJSON(w, http.StatusServiceUnavailable, Response{Error: rep.err.Error(), Leader: rep.leader})
		default:
			writeJSON(w, http.StatusInternalServerError, Response{Error: rep.err.Error()})
		}
	case <-ctx.Done():
		writeJSON(w, http.StatusGatewayTimeout, Response{Error: "timed out; the request may or may not have taken effect"})
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	ch := make(chan Status, 1)
	s.queries <- func() {
		n := s.replica.Node
		ch <- Status{ID: n.ID(), State: n.State().String(), Term: n.Term(), Leader: n.Leader(), Commit: n.Commit(), LastIndex: n.LastIndex()}
	}
	writeJSON(w, http.StatusOK, <-ch)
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
