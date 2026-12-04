// Package metrics holds the queue server's Prometheus metrics. State gauges
// are read from the store on every scrape, so they are ground truth rather
// than counters that can drift.
package metrics

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/monishchaparla/go-task-queue/internal/store"
)

// Counter names, also used as keys of Totals.
const (
	Enqueued     = "enqueued"
	Deduped      = "enqueue_deduped"
	Leased       = "leased"
	Acked        = "acked"
	Nacked       = "nacked"
	Retried      = "retried"
	DeadLettered = "dead_lettered"
	LeaseExpired = "lease_expired"
	StaleLease   = "stale_lease_rejected"
	Replayed     = "replayed"
	Purged       = "purged"
)

var counterHelp = map[string]string{
	Enqueued:     "Jobs created by Enqueue.",
	Deduped:      "Enqueue calls collapsed onto an existing job by idempotency key.",
	Leased:       "Jobs handed to workers by Lease.",
	Acked:        "Jobs completed by Ack.",
	Nacked:       "Failed attempts reported by Nack.",
	Retried:      "Jobs returned to ready with backoff (after Nack or lease expiry).",
	DeadLettered: "Jobs moved to the dead-letter queue.",
	LeaseExpired: "Leases that expired and were taken back by the reaper.",
	StaleLease:   "Ack/Nack/Heartbeat calls rejected for a stale lease token.",
	Replayed:     "Dead jobs replayed.",
	Purged:       "Finished jobs deleted by retention.",
}

// Metrics is safe for concurrent use. A nil *Metrics is a no-op.
type Metrics struct {
	Registry *prometheus.Registry

	counters map[string]prometheus.Counter
	totals   map[string]*atomic.Int64

	enqueueToLease *prometheus.HistogramVec
	enqueueToAck   prometheus.Histogram
	handler        prometheus.Histogram
	rpc            *prometheus.HistogramVec
}

// New registers all metrics. Gauges are collected from s on each scrape.
func New(s store.Store, log *slog.Logger) *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		counters: map[string]prometheus.Counter{},
		totals:   map[string]*atomic.Int64{},
		enqueueToLease: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "queue_enqueue_to_lease_seconds", Help: "Time from a job becoming due (run_at) to being leased, on the store clock.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2.5, 14),
		}, []string{"queue"}),
		enqueueToAck: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "queue_enqueue_to_ack_seconds", Help: "Time from enqueue to successful Ack, on the store clock.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2.5, 14),
		}),
		handler: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "queue_handler_seconds", Help: "Handler duration reported by workers in Ack/Nack.",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2.5, 14),
		}),
		rpc: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "queue_rpc_seconds", Help: "gRPC handling latency by method and status code.",
			Buckets: prometheus.ExponentialBuckets(0.0002, 2.5, 14),
		}, []string{"method", "code"}),
	}
	for name, help := range counterHelp {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: "queue_" + name + "_total", Help: help})
		m.counters[name] = c
		m.totals[name] = &atomic.Int64{}
		reg.MustRegister(c)
	}
	reg.MustRegister(m.enqueueToLease, m.enqueueToAck, m.handler, m.rpc,
		&stateCollector{s: s, log: log},
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Add increments counter name by n.
func (m *Metrics) Add(name string, n int) {
	if m == nil || n == 0 {
		return
	}
	m.counters[name].Add(float64(n))
	m.totals[name].Add(int64(n))
}

// Totals returns this process's counter values (for the dashboard).
func (m *Metrics) Totals() map[string]int64 {
	out := map[string]int64{}
	if m == nil {
		return out
	}
	for k, v := range m.totals {
		out[k] = v.Load()
	}
	return out
}

func (m *Metrics) ObserveLease(queue string, wait time.Duration) {
	if m != nil {
		m.enqueueToLease.WithLabelValues(queue).Observe(max(wait, 0).Seconds())
	}
}

func (m *Metrics) ObserveAck(e2e time.Duration) {
	if m != nil {
		m.enqueueToAck.Observe(e2e.Seconds())
	}
}

func (m *Metrics) ObserveHandler(d time.Duration) {
	if m != nil && d > 0 {
		m.handler.Observe(d.Seconds())
	}
}

func (m *Metrics) ObserveRPC(method, code string, d time.Duration) {
	if m != nil {
		m.rpc.WithLabelValues(method, code).Observe(d.Seconds())
	}
}

var (
	jobsDesc   = prometheus.NewDesc("queue_jobs", "Jobs by queue and state (ready = due now, scheduled = ready with a future run_at).", []string{"queue", "state"}, nil)
	oldestDesc = prometheus.NewDesc("queue_oldest_ready_age_seconds", "Age of the oldest due job.", []string{"queue"}, nil)
	upDesc     = prometheus.NewDesc("queue_store_up", "1 if the last stats query succeeded.", nil, nil)
)

// stateCollector reads job counts from the store at scrape time.
type stateCollector struct {
	s   store.Store
	log *slog.Logger
}

func (c *stateCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- jobsDesc
	ch <- oldestDesc
	ch <- upDesc
}

func (c *stateCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stats, err := c.s.Stats(ctx)
	if err != nil {
		c.log.Warn("stats for metrics failed", "err", err)
		ch <- prometheus.MustNewConstMetric(upDesc, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(upDesc, prometheus.GaugeValue, 1)
	for _, q := range stats {
		for state, n := range map[string]int64{"ready": q.Ready, "scheduled": q.Scheduled, "leased": q.Leased, "done": q.Done, "dead": q.Dead} {
			ch <- prometheus.MustNewConstMetric(jobsDesc, prometheus.GaugeValue, float64(n), q.Queue, state)
		}
		ch <- prometheus.MustNewConstMetric(oldestDesc, prometheus.GaugeValue, q.OldestReadyAge.Seconds(), q.Queue)
	}
}
