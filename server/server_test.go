package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/QuangNg14/quorum-kv/internal/localport"
	"github.com/QuangNg14/quorum-kv/kv"
	"github.com/QuangNg14/quorum-kv/raft"
)

// startCluster runs n nodes in-process until the test ends. edit, if not
// nil, changes each node's config before it starts.
func startCluster(t *testing.T, n int, edit func(*Config)) []Config {
	t.Helper()
	var members []raft.Member
	for id := 1; id <= n; id++ {
		members = append(members, raft.Member{ID: id, Addr: freeAddr(t)})
	}
	runCtx, stop := context.WithCancel(context.Background())
	errs := make(chan error, n)
	var cfgs []Config
	for id := 1; id <= n; id++ {
		cfg := newConfig(t, id)
		cfg.Members = members
		if edit != nil {
			edit(&cfg)
		}
		cfgs = append(cfgs, cfg)
		go func() { errs <- Run(runCtx, cfg) }()
	}
	t.Cleanup(func() {
		stop()
		for range n {
			if err := <-errs; err != nil {
				t.Error(err)
			}
		}
	})
	return cfgs
}

func newConfig(t *testing.T, id int) Config {
	cfg := Config{Cluster: fmt.Sprint(t.Name(), "-", os.Getpid()), ID: id, HTTPAddr: freeAddr(t), OpsAddr: freeAddr(t), AdminAddr: freeAddr(t), Dir: t.TempDir(),
		MaxBatch: 64, SnapshotEvery: 50, Logger: slog.New(slog.DiscardHandler)}
	cfg.ClientURL = "http://" + cfg.HTTPAddr
	return cfg
}

func urls(scheme string, cfgs []Config) []string {
	var out []string
	for _, c := range cfgs {
		out = append(out, scheme+"://"+c.HTTPAddr)
	}
	return out
}

// get returns the status code and body of a GET, or 0 if it failed.
func get(url string) (int, string) {
	resp, err := http.Get(url)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// TestClusterOverNetwork runs three nodes in-process over real TCP and
// HTTP and checks that a client can write, read and compare-and-set.
func TestClusterOverNetwork(t *testing.T) {
	cfgs := startCluster(t, 3, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c := NewClient(urls("http", cfgs), &http.Client{Timeout: time.Second})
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
	port, err := localport.Free()
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("127.0.0.1:%d", port)
}

func TestFaultInjectionIsOffByDefault(t *testing.T) {
	for _, on := range []bool{false, true} {
		cfg := startCluster(t, 1, func(c *Config) { c.FaultInjection = on })[0]
		waitFor(t, "the node", func() bool { code, _ := get("http://" + cfg.HTTPAddr + "/status"); return code == 200 })
		resp, err := http.Post("http://"+cfg.HTTPAddr+"/admin/partition", "application/json", strings.NewReader(`{"block":[2]}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		want := http.StatusNotFound
		if on {
			want = http.StatusNoContent
		}
		if resp.StatusCode != want {
			t.Errorf("fault injection %v: status %d, want %d", on, resp.StatusCode, want)
		}
	}
}

// TestOversizedRequestIsRejected checks that a value too large to replicate
// never reaches the log, and that the client reports it instead of retrying
// until its context expires.
func TestOversizedRequestIsRejected(t *testing.T) {
	cfgs := startCluster(t, 1, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c := NewClient(urls("http", cfgs), http.DefaultClient)
	if err := c.Put(ctx, "k", "small"); err != nil {
		t.Fatal(err)
	}
	// /status is published just after the reply, so wait for the leader's
	// first entry, the session and the put to show.
	var before string
	for !strings.Contains(before, `"commit":3,"last_index":3`) {
		if ctx.Err() != nil {
			t.Fatalf("status never settled: %s", before)
		}
		_, before = get("http://" + cfgs[0].HTTPAddr + "/status")
	}
	if err := c.Put(ctx, "k", strings.Repeat("x", maxBody)); !errors.Is(err, ErrRejected) {
		t.Fatalf("oversized put: %v, want ErrRejected", err)
	}
	if _, after := get("http://" + cfgs[0].HTTPAddr + "/status"); after != before {
		t.Errorf("status changed from %s to %s", before, after)
	}
	if v, err := c.Get(ctx, "k"); err != nil || v != "small" {
		t.Errorf("get = %q, %v; want small", v, err)
	}
}

// TestShutdownFinishesRequestsInFlight stops a node while a client is halfway
// through sending a write, and checks that the write still commits.
func TestShutdownFinishesRequestsInFlight(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	cfg := newConfig(t, 1)
	cfg.Members = []raft.Member{{ID: 1, Addr: freeAddr(t)}}
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	waitFor(t, "readiness", func() bool { code, _ := get("http://" + cfg.OpsAddr + "/readyz"); return code == 200 })

	body, send := io.Pipe()
	type result struct {
		code int
		err  error
	}
	got := make(chan result, 1)
	go func() {
		resp, err := http.Post("http://"+cfg.HTTPAddr+"/kv", "application/json", body)
		if err != nil {
			got <- result{err: err}
			return
		}
		resp.Body.Close()
		got <- result{code: resp.StatusCode}
	}()
	io.WriteString(send, `{"kind":"put","key":"k",`)
	time.Sleep(100 * time.Millisecond) // let the server start reading the request
	stop()
	waitFor(t, "draining", func() bool {
		_, msg := get("http://" + cfg.OpsAddr + "/readyz")
		return strings.Contains(msg, "shutting down")
	})
	io.WriteString(send, `"value":"v"}`)
	send.Close()
	if r := <-got; r.err != nil || r.code != http.StatusOK {
		t.Errorf("in-flight put: status %d, %v; want 200", r.code, r.err)
	}
	if err := <-done; err != nil {
		t.Error(err)
	}
}

func TestMetricsAndProbes(t *testing.T) {
	cfgs := startCluster(t, 3, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := NewClient(urls("http", cfgs), http.DefaultClient).Put(ctx, "k", "v"); err != nil {
		t.Fatal(err)
	}
	var all string
	for _, cfg := range cfgs {
		waitFor(t, "readiness", func() bool { code, _ := get("http://" + cfg.OpsAddr + "/readyz"); return code == 200 })
		if code, msg := get("http://" + cfg.OpsAddr + "/healthz"); code != 200 {
			t.Errorf("healthz: %d %s", code, msg)
		}
		_, body := get("http://" + cfg.OpsAddr + "/metrics")
		all += body
	}
	for _, want := range []string{`qkv_requests_total{code="200",op="put"} 1`, "qkv_raft_is_leader 1", "qkv_flush_duration_seconds_count", `qkv_raft_messages_dropped_total{peer="2"}`} {
		if !strings.Contains(all, want) {
			t.Errorf("metrics lack %s", want)
		}
	}
	// Any node may have won the election, so which two peers it reports varies.
	if n := strings.Count(all, "qkv_raft_follower_lag{peer="); n != 2 {
		t.Errorf("the leader reports the lag of %d followers, want 2", n)
	}
}

// TestNoLeaderIsNotReady runs one node of a three-node cluster.
func TestNoLeaderIsNotReady(t *testing.T) {
	cfg := startCluster(t, 1, func(c *Config) {
		c.Members = append(c.Members, raft.Member{ID: 2, Addr: freeAddr(t)}, raft.Member{ID: 3, Addr: freeAddr(t)})
	})[0]
	waitFor(t, "the node", func() bool { code, _ := get("http://" + cfg.OpsAddr + "/healthz"); return code == 200 })
	time.Sleep(2 * electionTicks * tick)
	if code, msg := get("http://" + cfg.OpsAddr + "/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(msg, "no leader") {
		t.Errorf("readyz = %d %q, want 503 no leader", code, msg)
	}
}

// TestAnotherClusterIsIgnored sends a leader what a node of another cluster
// with the same IDs would send if it had been given this cluster's address:
// first a vote request from a later term, then proof that messages which do
// carry the right name are read from the same connection.
func TestAnotherClusterIsIgnored(t *testing.T) {
	cfg := startCluster(t, 1, nil)[0]
	waitFor(t, "a leader", func() bool { return status(cfg).State == "leader" })
	before := status(cfg).Term
	conn, err := net.Dial("tcp", cfg.Members[0].Addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	enc := gob.NewEncoder(conn)
	enc.Encode(envelope{Cluster: "other", Msg: raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: before + 1000}})
	waitFor(t, "the message to be counted", func() bool {
		_, body := get("http://" + cfg.OpsAddr + "/metrics")
		return strings.Contains(body, "qkv_raft_foreign_messages_total 1")
	})
	if s := status(cfg); s.Term != before || s.State != "leader" {
		t.Errorf("term %d as %s after another cluster's message, want %d as leader", s.Term, s.State, before)
	}
	enc.Encode(envelope{Cluster: cfg.Cluster, Msg: raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: before + 1000}})
	waitFor(t, "a message with the right name to be read", func() bool { return status(cfg).Term >= before+1000 })
}

// TestMutualTLS runs a cluster with TLS on both ports and checks that a
// sender without a certificate from the peer CA cannot disturb it. Without
// authentication, one forged message with a high term deposes the leader.
func TestMutualTLS(t *testing.T) {
	peerCA, clientCA, stranger := newCA(t), newCA(t), newCA(t)
	cfgs := startCluster(t, 3, func(c *Config) {
		c.PeerTLS = peerCA.mutual(t)
		c.ClientTLS = clientCA.mutual(t)
		c.ClientURL = "https://" + c.HTTPAddr
	})
	hc := func(ca *testCA) *http.Client {
		return &http.Client{Timeout: time.Second, Transport: &http.Transport{TLSClientConfig: ca.mutual(t)}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	good := hc(clientCA)
	c := NewClient(urls("https", cfgs), good)
	if err := c.Put(ctx, "k", "v"); err != nil {
		t.Fatal(err)
	}

	// A client certificate must not be accepted as a peer, nor a stranger's
	// as either. The stranger trusts the server, so only its own certificate
	// can be what fails.
	term := func() (max uint64) {
		for _, u := range urls("https", cfgs) {
			resp, err := good.Get(u + "/status")
			if err != nil {
				t.Fatal(err)
			}
			var s Status
			err = json.NewDecoder(resp.Body).Decode(&s)
			resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			if s.Term > max {
				max = s.Term
			}
		}
		return max
	}
	forged := envelope{Cluster: cfgs[0].Cluster, Msg: raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: 1 << 40}}
	for name, ca := range map[string]*testCA{"no certificate": nil, "client certificate": clientCA, "stranger": stranger} {
		conf := &tls.Config{InsecureSkipVerify: true}
		if ca != nil {
			conf.Certificates = ca.mutual(t).Certificates
		}
		conn, err := tls.Dial("tcp", cfgs[0].Members[0].Addr, conf)
		if err != nil {
			continue
		}
		gob.NewEncoder(conn).Encode(forged) // TLS 1.3 may report the rejection only on a later read
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := conn.Read(make([]byte, 1)); err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s: the peer port kept the connection open", name)
		}
		conn.Close()
	}
	if got := term(); got >= forged.Msg.Term {
		t.Errorf("a forged message moved the term to %d", got)
	}
	bad := hc(stranger)
	bad.Transport.(*http.Transport).TLSClientConfig.InsecureSkipVerify = true
	if resp, err := bad.Get("https://" + cfgs[0].HTTPAddr + "/status"); err == nil {
		resp.Body.Close()
		t.Error("the client port accepted a certificate from another CA")
	}
	if v, err := c.Get(ctx, "k"); err != nil || v != "v" {
		t.Errorf("get = %q, %v; want v", v, err)
	}
}

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newCA(t *testing.T) *testCA {
	ca := &testCA{}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"}, IsCA: true, BasicConstraintsValid: true}
	der, key := issue(t, tmpl, nil)
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	ca.cert, ca.key = cert, key
	return ca
}

// mutual returns a config that presents a certificate from ca and requires one.
func (ca *testCA) mutual(t *testing.T) *tls.Config {
	der, key := issue(t, &x509.Certificate{SerialNumber: big.NewInt(2), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}, ca)
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		RootCAs: pool, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
}

func issue(t *testing.T, tmpl *x509.Certificate, ca *testCA) ([]byte, *ecdsa.PrivateKey) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	parent, signer := tmpl, key
	if ca != nil {
		parent, signer = ca.cert, ca.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	return der, key
}

// status returns a node's /status, or the zero Status if it did not answer.
func status(cfg Config) (s Status) {
	if code, body := get("http://" + cfg.HTTPAddr + "/status"); code == http.StatusOK {
		json.Unmarshal([]byte(body), &s)
	}
	return s
}

// changeMembers sends one request to the admin port of whichever node leads
// and returns the status code and body.
func changeMembers(t *testing.T, cfgs []Config, method, path, body string) (int, string) {
	t.Helper()
	for range 100 {
		for _, cfg := range cfgs {
			req, err := http.NewRequest(method, "http://"+cfg.AdminAddr+path, strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				continue
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusServiceUnavailable {
				return resp.StatusCode, string(b)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s %s: no leader answered", method, path)
	return 0, ""
}

// TestChangeWaitsForANewLeader has the leader answer the way it does in the
// few milliseconds after its election.
func TestChangeWaitsForANewLeader(t *testing.T) {
	st, err := raft.OpenStorage(raft.NewMemDisk())
	if err != nil {
		t.Fatal(err)
	}
	node := raft.New(raft.Config{ID: 1, ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks, Rand: mrand.New(mrand.NewPCG(1, 1))}, st)
	s := &Server{log: slog.New(slog.DiscardHandler), replica: kv.NewReplica(node, 50, kv.MaxSessions), admin: make(chan func())}
	go func() {
		for f := range s.admin {
			f()
		}
	}()
	defer close(s.admin)
	calls := 0
	w := httptest.NewRecorder()
	s.change(w, httptest.NewRequest("DELETE", "/members/2", nil), func(done func(error)) {
		if calls++; calls < 3 {
			done(raft.ErrNewLeader)
			return
		}
		done(nil)
	})
	if w.Code != http.StatusOK || calls != 3 {
		t.Errorf("status %d after %d tries: %s; want 200 after 3", w.Code, calls, w.Body)
	}
}

// TestReplaceEveryServer moves a running cluster from nodes 1, 2, 3 to nodes
// 4, 5, 6 one server at a time while a client that was only ever told about
// node 1 keeps writing. Nothing it wrote may be missing at the end.
func TestReplaceEveryServer(t *testing.T) {
	cfgs := startCluster(t, 3, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	stop := make(chan struct{})
	type result struct {
		n   int
		err error
	}
	wrote := make(chan result, 1)
	c := NewClient(urls("http", cfgs[:1]), &http.Client{Timeout: time.Second})
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				wrote <- result{n: i}
				return
			default:
			}
			if err := c.Put(ctx, fmt.Sprint("k", i), fmt.Sprint(i)); err != nil {
				wrote <- result{n: i, err: err}
				return
			}
		}
	}()

	for old := 1; old <= 3; old++ {
		id := old + 3
		raftAddr := freeAddr(t)
		added := startCluster(t, 1, func(c *Config) {
			*c = newConfig(t, id)
			c.RaftAddr = raftAddr
		})[0]
		if code, body := changeMembers(t, cfgs, "POST", "/members", fmt.Sprintf(`{"id":%d,"addr":%q}`, id, raftAddr)); code != http.StatusOK {
			t.Fatalf("add node %d: %d %s", id, code, body)
		}
		cfgs = append(cfgs, added)
		if code, body := changeMembers(t, cfgs, "DELETE", fmt.Sprint("/members/", old), ""); code != http.StatusOK {
			t.Fatalf("remove node %d: %d %s", old, code, body)
		}
	}
	close(stop)
	r := <-wrote
	if r.err != nil || r.n == 0 {
		t.Fatalf("after %d writes: %v", r.n, r.err)
	}
	for i := range r.n {
		if v, err := c.Get(ctx, fmt.Sprint("k", i)); err != nil || v != fmt.Sprint(i) {
			t.Fatalf("k%d = %q, %v", i, v, err)
		}
	}
	waitFor(t, "every new node to know the membership", func() bool {
		for _, cfg := range cfgs[3:] {
			if s := status(cfg); len(s.Members) != 3 || s.Members[0].ID != 4 || s.Members[2].ID != 6 || !s.Settled {
				return false
			}
		}
		return true
	})
	if code, body := changeMembers(t, cfgs, "POST", "/members", `{"id":2,"addr":"127.0.0.1:1"}`); code != http.StatusConflict || !strings.Contains(body, "removed before") {
		t.Errorf("adding a removed ID again: %d %s, want 409", code, body)
	}
}

// TestUnreachableServerIsNotAdded checks that adding a server that never
// answers fails and leaves the cluster as it was.
func TestUnreachableServerIsNotAdded(t *testing.T) {
	cfgs := startCluster(t, 3, nil)
	code, body := changeMembers(t, cfgs, "POST", "/members", fmt.Sprintf(`{"id":4,"addr":%q}`, freeAddr(t)))
	if code != http.StatusGatewayTimeout {
		t.Errorf("add: %d %s, want 504", code, body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := NewClient(urls("http", cfgs), http.DefaultClient).Put(ctx, "k", "v"); err != nil {
		t.Error(err)
	}
	if s := status(cfgs[0]); len(s.Members) != 3 {
		t.Errorf("members %v, want the first three", s.Members)
	}
}

// TestWritesWithoutSession sends plain requests, as curl would.
func TestWritesWithoutSession(t *testing.T) {
	url := "http://" + startCluster(t, 1, nil)[0].HTTPAddr
	post := func(body string) (code int, r Response) {
		resp, err := http.Post(url+"/kv", "application/json", strings.NewReader(body))
		if err != nil {
			return 0, r
		}
		defer resp.Body.Close()
		json.NewDecoder(resp.Body).Decode(&r)
		return resp.StatusCode, r
	}
	waitFor(t, "the first write", func() bool { code, _ := post(`{"kind":"put","key":"k","value":"1"}`); return code == 200 })
	post(`{"kind":"put","key":"k","value":"2"}`)
	if _, r := post(`{"kind":"get","key":"k"}`); r.Value != "2" {
		t.Errorf("k = %q, want the second write", r.Value)
	}
	if code, _ := post(`{"kind":"put","key":"k","value":"3","client":7}`); code != http.StatusBadRequest {
		t.Errorf("client without seq: %d, want 400", code)
	}
	if code, _ := post(`{"kind":"put","key":"k","value":"3","client":7,"seq":1}`); code != http.StatusGone {
		t.Errorf("a session that was never registered: %d, want 410", code)
	}
}
