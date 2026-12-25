package server

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/QuangNg14/quorum-kv/raft"
)

// metrics holds one node's Prometheus collectors. Each server has its own
// registry, so several nodes can run in one process.
type metrics struct {
	reg           *prometheus.Registry
	requests      *prometheus.CounterVec
	latency       *prometheus.HistogramVec
	batch         prometheus.Histogram
	flush         prometheus.Histogram
	leaderChanges prometheus.Counter
	dropped       *prometheus.CounterVec
	foreign       prometheus.Counter
	lag           *prometheus.GaugeVec
}

func newMetrics(s *Server) *metrics {
	// From 0.1ms, under one NVMe fsync, to 1.6s, past the request timeout.
	seconds := prometheus.ExponentialBuckets(0.0001, 2, 15)
	m := &metrics{
		reg: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "qkv_requests_total", Help: "Client requests by operation and HTTP status.",
		}, []string{"op", "code"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "qkv_request_duration_seconds", Help: "Time to answer a client request.", Buckets: seconds,
		}, []string{"op"}),
		batch: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "qkv_batch_inputs", Help: "Requests and Raft messages made durable by one flush.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 10),
		}),
		flush: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "qkv_flush_duration_seconds", Help: "Time to fsync one batch and apply what it committed.", Buckets: seconds,
		}),
		leaderChanges: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "qkv_leader_changes_total", Help: "Times this node learned of a new leader.",
		}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "qkv_raft_messages_dropped_total", Help: "Raft messages dropped because the peer's send queue was full.",
		}, []string{"peer"}),
		foreign: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "qkv_raft_foreign_messages_total", Help: "Raft messages ignored because they came from another cluster.",
		}),
		lag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "qkv_raft_follower_lag", Help: "On the leader: log entries that each follower has not confirmed.",
		}, []string{"peer"}),
	}
	gauge := func(name, help string, value func(Status) float64) prometheus.Collector {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help},
			func() float64 { return value(*s.status.Load()) })
	}
	m.reg.MustRegister(m.requests, m.latency, m.batch, m.flush, m.leaderChanges, m.dropped, m.foreign, m.lag,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		gauge("qkv_raft_term", "Current Raft term.", func(s Status) float64 { return float64(s.Term) }),
		gauge("qkv_raft_commit_index", "Highest log index known to be committed.", func(s Status) float64 { return float64(s.Commit) }),
		gauge("qkv_raft_last_index", "Highest log index on this node.", func(s Status) float64 { return float64(s.LastIndex) }),
		gauge("qkv_raft_members", "Voting members in this node's latest membership.", func(s Status) float64 { return float64(len(s.Members)) }),
		gauge("qkv_raft_leader_id", "ID of the leader this node follows, or 0 if it knows none.", func(s Status) float64 { return float64(s.Leader) }),
		gauge("qkv_raft_is_leader", "1 if this node is the leader.", func(s Status) float64 {
			if s.State == raft.Leader.String() {
				return 1
			}
			return 0
		}))
	return m
}

func (m *metrics) handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// request records one client request. op is empty when the request was
// rejected before its operation was known to be valid, which keeps label
// values that a client controls out of the metrics.
func (m *metrics) request(op string, code int, d time.Duration) {
	if op == "" {
		op = "invalid"
	}
	m.requests.WithLabelValues(op, strconv.Itoa(code)).Inc()
	m.latency.WithLabelValues(op).Observe(d.Seconds())
}

// statusRecorder remembers the status code a handler sent.
type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}
