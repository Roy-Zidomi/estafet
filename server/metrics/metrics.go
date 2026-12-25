// Package metrics defines what the server reports to Prometheus.
package metrics

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Roy-Zidomi/estafet/server/store"
)

// Metrics holds everything that is counted while the server works. Facts that belong to a transaction are counted
// after its commit, so a crash or a rollback never leaves a number without the change it stands for.
type Metrics struct {
	QueueWait       *prometheus.HistogramVec // kind
	ActivityAttempt *prometheus.HistogramVec // activity_type, outcome
	ActivityRetries *prometheus.CounterVec   // activity_type
	RunDuration     *prometheus.HistogramVec // workflow_type, status
	RunsStarted     *prometheus.CounterVec   // workflow_type
	LeasesExpired   *prometheus.CounterVec   // kind
	LateReports     *prometheus.CounterVec   // kind
	DecisionsFailed *prometheus.CounterVec   // workflow_type
	ClosesRefused   prometheus.Counter
	TimerLag        prometheus.Histogram
	RPCDuration     *prometheus.HistogramVec // method, code
}

// New registers all metrics. Use a registry of its own in tests.
func New(reg prometheus.Registerer) *Metrics {
	f := promauto.With(reg)
	latency := prometheus.ExponentialBuckets(0.001, 2, 17) // 1 ms to 65 s
	counter := func(name, help string) prometheus.CounterOpts { return prometheus.CounterOpts{Name: name, Help: help} }
	histogram := func(name, help string, buckets []float64) prometheus.HistogramOpts {
		return prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}
	}
	return &Metrics{
		QueueWait: f.NewHistogramVec(histogram("estafet_queue_wait_seconds",
			"Time from the moment a task became available until a worker got it.", latency), []string{"kind"}),
		ActivityAttempt: f.NewHistogramVec(histogram("estafet_activity_attempt_seconds",
			"Duration of activity attempts. The outcome is completed, failed or timeout.", latency), []string{"activity_type", "outcome"}),
		ActivityRetries: f.NewCounterVec(counter("estafet_activity_retries_total",
			"Failed attempts that are followed by another attempt."), []string{"activity_type"}),
		RunDuration: f.NewHistogramVec(histogram("estafet_run_duration_seconds",
			"Time from the start to the end of a run.", prometheus.ExponentialBuckets(0.01, 3, 16)), []string{"workflow_type", "status"}),
		RunsStarted: f.NewCounterVec(counter("estafet_runs_started_total", "Runs that were created."), []string{"workflow_type"}),
		LeasesExpired: f.NewCounterVec(counter("estafet_leases_expired_total",
			"Tasks taken away from a worker that did not report in time."), []string{"kind"}),
		LateReports: f.NewCounterVec(counter("estafet_late_reports_total",
			"Reports that were rejected because the worker had lost its lease."), []string{"kind"}),
		DecisionsFailed: f.NewCounterVec(counter("estafet_workflow_task_failures_total",
			"Workflow tasks that failed, for example because the code does not match the history."), []string{"workflow_type"}),
		ClosesRefused: f.NewCounter(counter("estafet_refused_closes_total",
			"Decisions to close a run that were refused because the worker had not seen the newest events.")),
		TimerLag: f.NewHistogram(histogram("estafet_timer_lag_seconds",
			"How long after its due time a timer fired.", latency)),
		RPCDuration: f.NewHistogramVec(histogram("estafet_rpc_duration_seconds",
			"Duration of gRPC calls. Long polls are not included.", latency), []string{"method", "code"}),
	}
}

// Discard returns metrics that nobody reads.
func Discard() *Metrics { return New(prometheus.NewRegistry()) }

// RegisterStore adds metrics that are read from the database when Prometheus asks for them, and the state of the
// connection pool. All servers report the same numbers for the queues: use max(), not sum().
func RegisterStore(reg prometheus.Registerer, s *store.Store) {
	reg.MustRegister(&queueCollector{store: s}, collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	gauge := func(name, help string, value func() float64) {
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, value))
	}
	gauge("estafet_db_connections_in_use", "Database connections that are busy.", func() float64 {
		return float64(s.Pool().Stat().AcquiredConns())
	})
	gauge("estafet_db_connections_max", "Size of the connection pool.", func() float64 {
		return float64(s.Pool().Stat().MaxConns())
	})
}

type queueCollector struct{ store *store.Store }

var (
	tasksDesc = prometheus.NewDesc("estafet_tasks",
		"Open tasks. The state is ready (waiting for a worker), delayed (waiting for the next attempt) or leased.",
		[]string{"kind", "queue", "state"}, nil)
	oldestDesc = prometheus.NewDesc("estafet_queue_oldest_seconds",
		"How long the first ready task of the queue has been waiting.", []string{"kind", "queue"}, nil)
)

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- tasksDesc
	ch <- oldestDesc
}

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	states, err := c.store.QueueStates(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(tasksDesc, err)
		return
	}
	gauge := func(desc *prometheus.Desc, value float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...)
	}
	for _, s := range states {
		kind := string(s.Kind)
		gauge(tasksDesc, float64(s.Ready), kind, s.TaskQueue, "ready")
		gauge(tasksDesc, float64(s.Delayed), kind, s.TaskQueue, "delayed")
		gauge(tasksDesc, float64(s.Leased), kind, s.TaskQueue, "leased")
		gauge(oldestDesc, s.OldestReady.Seconds(), kind, s.TaskQueue)
	}
}
