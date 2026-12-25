package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/QuangNg14/quorum-kv/server"
)

// TestChangeFollowsTheLeader: the node that was asked first stops leading, and
// the change goes to its successor. Any other refusal is returned at once.
func TestChangeFollowsTheLeader(t *testing.T) {
	var leader, asked atomic.Int32
	leader.Store(1)
	c := &cluster{n: 2, hc: http.DefaultClient}
	for id := int32(1); id <= 2; id++ {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
			s := server.Status{ID: int(id), Term: 1, State: "follower"}
			if leader.Load() == id {
				s.State = "leader"
			}
			json.NewEncoder(w).Encode(s)
		})
		mux.HandleFunc("DELETE /members/{id}", func(w http.ResponseWriter, r *http.Request) {
			asked.Add(1)
			code, resp := http.StatusOK, server.Response{OK: true}
			switch {
			case r.PathValue("id") == "9":
				code, resp = http.StatusConflict, server.Response{Error: "another membership change is in progress"}
			case id == 1:
				leader.Store(2)
				code, resp = http.StatusServiceUnavailable, server.Response{Error: "not the leader"}
			}
			w.WriteHeader(code)
			json.NewEncoder(w).Encode(resp)
		})
		s := httptest.NewServer(mux)
		defer s.Close()
		addr := strings.TrimPrefix(s.URL, "http://")
		c.nodes = append(c.nodes, addrs{http: addr, admin: addr})
	}

	if err := c.change("remove", "3"); err != nil || asked.Load() != 2 {
		t.Errorf("err %v after asking %d times, want success on the second node", err, asked.Load())
	}
	asked.Store(0)
	if err := c.change("remove", "9"); err == nil || err.Error() != "another membership change is in progress" || asked.Load() != 1 {
		t.Errorf("err %v after asking %d times, want the refusal after one", err, asked.Load())
	}
}
