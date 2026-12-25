package server

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/QuangNg14/quorum-kv/kv"
	"github.com/QuangNg14/quorum-kv/raft"
)

// changeTimeout bounds one membership change. Copying a large state to a new
// server takes most of it; the leader gives up sooner if the copy stalls.
const changeTimeout = 5 * time.Minute

func (s *Server) adminAPI() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /members", s.handleStatus)
	mux.HandleFunc("POST /members", func(w http.ResponseWriter, r *http.Request) {
		var m raft.Member
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&m); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if _, _, err := net.SplitHostPort(m.Addr); err != nil || m.ID <= 0 {
			http.Error(w, "need a positive id and addr as host:port", http.StatusBadRequest)
			return
		}
		s.change(w, r, func(done func(error)) { s.replica.AddMember(m, done) })
	})
	mux.HandleFunc("DELETE /members/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			http.Error(w, "id must be a number", http.StatusBadRequest)
			return
		}
		s.change(w, r, func(done func(error)) { s.replica.RemoveMember(id, done) })
	})
	return mux
}

// change has the loop start a membership change and waits for it to commit.
func (s *Server) change(w http.ResponseWriter, r *http.Request, start func(done func(error))) {
	ctx, cancel := context.WithTimeout(r.Context(), changeTimeout)
	defer cancel()
	result := make(chan reply, 1)
	begin := func() {
		start(func(err error) {
			leader := s.replica.Node.Leader()
			result <- reply{err: err, leader: leader, leaderURL: s.clientURLs[leader]}
		})
	}
	select {
	case s.admin <- begin:
	case <-ctx.Done():
		writeJSON(w, http.StatusServiceUnavailable, Response{Error: "server busy"})
		return
	}
	select {
	case rep := <-result:
		// A dead server is replaced right after a failover, so wait for the new
		// leader to be ready instead of having the operator try again.
		if errors.Is(rep.err, raft.ErrNewLeader) {
			time.Sleep(tick)
			s.change(w, r.WithContext(ctx), start)
			return
		}
		code := http.StatusConflict
		switch {
		case rep.err == nil:
			s.log.Info("membership change committed", "method", r.Method, "path", r.URL.Path)
			writeJSON(w, http.StatusOK, Response{OK: true})
			return
		case errors.Is(rep.err, kv.ErrNotLeader), errors.Is(rep.err, kv.ErrLeaderChanged):
			code = http.StatusServiceUnavailable
		case errors.Is(rep.err, kv.ErrJoinFailed):
			code = http.StatusGatewayTimeout
		}
		writeJSON(w, code, Response{Error: rep.err.Error(), Leader: rep.leader, LeaderURL: rep.leaderURL})
	case <-ctx.Done():
		writeJSON(w, http.StatusGatewayTimeout, Response{Error: "timed out; check /members before trying again"})
	}
}
