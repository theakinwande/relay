// Package observability provides Prometheus metrics for Relay processes.
//
// Label discipline: labels use only fixed, bounded enum values (normalized
// HTTP method, HTTP status class). Job IDs, request IDs, project IDs, queue
// and task names are never used as labels, keeping cardinality bounded.
package observability

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Sources provides live gauge values collected at scrape time. Any field
// may be nil, in which case that gauge is not registered. Logger is used to
// report scrape-time collection failures; nil discards them.
type Sources struct {
	Logger                *slog.Logger
	Pool                  *pgxpool.Pool
	RedisPending          func(ctx context.Context) (int64, error)
	WorkerHeartbeats      func(ctx context.Context) (int, error)
	QueueDepth            func(ctx context.Context) (int64, error)
	OldestPendingAge      func(ctx context.Context) (time.Duration, error)
	OutboxBacklog         func(ctx context.Context) (int64, error)
	SchedulerDueSchedules func(ctx context.Context) (int64, error)
	StreamLength          func(ctx context.Context) (int64, error)
}

type Metrics struct {
	registry *prometheus.Registry

	jobsSubmitted               prometheus.Counter
	jobsCompleted               prometheus.Counter
	jobsRetried                 prometheus.Counter
	jobsFailed                  prometheus.Counter
	attemptsFailed              prometheus.Counter
	executionDuration           prometheus.Histogram
	httpRequests                *prometheus.CounterVec
	httpDuration                *prometheus.HistogramVec
	workerConcurrency           prometheus.Gauge
	heartbeatAgeSeconds         prometheus.Gauge
	schedulerTicks              *prometheus.CounterVec
	schedulerTickDuration       prometheus.Histogram
	schedulerOccurrencesCreated prometheus.Counter
	schedulerOccurrencesSkipped prometheus.Counter
	schedulerFailures           prometheus.Counter

	streamRetentionRuns        *prometheus.CounterVec
	streamRetentionRemoved     prometheus.Counter
	streamRetentionDuration    prometheus.Histogram
	streamRetentionLastSuccess prometheus.Gauge
}

func New(sources Sources) *Metrics {
	logger := sources.Logger
	if logger == nil {
		logger = slog.Default()
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{
		registry: reg,
		jobsSubmitted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_jobs_submitted_total", Help: "Jobs submitted (new, excluding idempotent replays).",
		}),
		jobsCompleted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_jobs_completed_total", Help: "Jobs completed.",
		}),
		jobsRetried: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_jobs_retried_total", Help: "Failed attempts scheduled for retry.",
		}),
		jobsFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_jobs_failed_total", Help: "Jobs moved to dead (terminal failure).",
		}),
		attemptsFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_attempts_failed_total", Help: "Failed job attempts.",
		}),
		executionDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "relay_execution_duration_seconds", Help: "Job handler execution duration.",
			Buckets: prometheus.DefBuckets,
		}),
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_http_requests_total", Help: "HTTP requests by normalized method and status class.",
		}, []string{"method", "code"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "relay_http_request_duration_seconds", Help: "HTTP request duration by normalized method and status class.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "code"}),
		workerConcurrency: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "relay_worker_concurrency", Help: "Configured handler concurrency of this worker process.",
		}),
		heartbeatAgeSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "relay_worker_heartbeat_age_seconds", Help: "Seconds since this worker last refreshed its heartbeat.",
		}),
		schedulerTicks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_scheduler_ticks_total", Help: "Scheduler ticks by outcome (ok or error).",
		}, []string{"outcome"}),
		schedulerTickDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "relay_scheduler_tick_duration_seconds", Help: "Duration of one scheduler tick.",
			Buckets: prometheus.DefBuckets,
		}),
		schedulerOccurrencesCreated: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_scheduler_occurrences_created_total", Help: "Scheduled occurrences materialized into jobs.",
		}),
		schedulerOccurrencesSkipped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_scheduler_occurrences_skipped_total", Help: "Scheduled occurrences already present and skipped.",
		}),
		schedulerFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_scheduler_occurrence_failures_total", Help: "Due schedule processing failures retried on later ticks.",
		}),
		streamRetentionRuns: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_redis_stream_retention_runs_total", Help: "Redis stream retention passes by bounded outcome.",
		}, []string{"outcome"}),
		streamRetentionRemoved: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_redis_stream_retention_entries_removed_total", Help: "Acknowledged Redis stream entries removed by retention.",
		}),
		streamRetentionDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "relay_redis_stream_retention_duration_seconds", Help: "Duration of one Redis stream retention pass.",
			Buckets: prometheus.DefBuckets,
		}),
		streamRetentionLastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "relay_redis_stream_retention_last_success_timestamp_seconds", Help: "Unix timestamp of the last successful Redis stream retention pass.",
		}),
	}
	for _, c := range []prometheus.Collector{
		m.jobsSubmitted, m.jobsCompleted, m.jobsRetried, m.jobsFailed,
		m.attemptsFailed, m.executionDuration, m.httpRequests, m.httpDuration,
		m.workerConcurrency, m.heartbeatAgeSeconds,
		m.schedulerTicks, m.schedulerTickDuration, m.schedulerOccurrencesCreated,
		m.schedulerOccurrencesSkipped, m.schedulerFailures,
		m.streamRetentionRuns, m.streamRetentionRemoved, m.streamRetentionDuration,
		m.streamRetentionLastSuccess,
	} {
		reg.MustRegister(c)
	}

	registerGauge := func(name, help string, fn func(ctx context.Context) (float64, error)) {
		if fn == nil {
			return
		}
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, func() float64 {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			v, err := fn(ctx)
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					logger.Warn("metrics collection failed", "metric", name, "error", err)
				}
				return 0
			}
			return v
		}))
	}

	if pool := sources.Pool; pool != nil {
		poolGauge := func(name, help string, value func() float64) {
			reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, value))
		}
		poolGauge("relay_db_pool_connections_total", "Total PostgreSQL pool connections.", func() float64 {
			return float64(pool.Stat().TotalConns())
		})
		poolGauge("relay_db_pool_connections_idle", "Idle PostgreSQL pool connections.", func() float64 {
			return float64(pool.Stat().IdleConns())
		})
		poolGauge("relay_db_pool_connections_acquired", "PostgreSQL pool connections currently acquired.", func() float64 {
			return float64(pool.Stat().AcquiredConns())
		})
		poolGauge("relay_db_pool_connections_max", "Configured maximum PostgreSQL pool connections.", func() float64 {
			return float64(pool.Stat().MaxConns())
		})
	}
	if sources.RedisPending != nil {
		registerGauge("relay_redis_pending_messages", "Pending entries in the Redis Streams consumer group.", func(ctx context.Context) (float64, error) {
			v, err := sources.RedisPending(ctx)
			return float64(v), err
		})
	}
	if sources.WorkerHeartbeats != nil {
		registerGauge("relay_worker_heartbeats_active", "Workers with a live heartbeat key in Redis.", func(ctx context.Context) (float64, error) {
			v, err := sources.WorkerHeartbeats(ctx)
			return float64(v), err
		})
	}
	if sources.QueueDepth != nil {
		registerGauge("relay_queue_depth", "Jobs awaiting execution (pending + scheduled).", func(ctx context.Context) (float64, error) {
			v, err := sources.QueueDepth(ctx)
			return float64(v), err
		})
	}
	if sources.OldestPendingAge != nil {
		registerGauge("relay_oldest_pending_age_seconds", "Age of the oldest pending job.", func(ctx context.Context) (float64, error) {
			v, err := sources.OldestPendingAge(ctx)
			return v.Seconds(), err
		})
	}
	if sources.OutboxBacklog != nil {
		registerGauge("relay_outbox_backlog", "Unpublished outbox events.", func(ctx context.Context) (float64, error) {
			v, err := sources.OutboxBacklog(ctx)
			return float64(v), err
		})
	}
	if sources.SchedulerDueSchedules != nil {
		registerGauge("relay_scheduler_due_schedules", "Enabled schedules currently due for materialization.", func(ctx context.Context) (float64, error) {
			v, err := sources.SchedulerDueSchedules(ctx)
			return float64(v), err
		})
	}
	if sources.StreamLength != nil {
		registerGauge("relay_redis_stream_length", "Entries currently stored in the Redis Streams transport.", func(ctx context.Context) (float64, error) {
			v, err := sources.StreamLength(ctx)
			return float64(v), err
		})
	}
	return m
}

// Handler returns the Prometheus exposition handler for this registry.
func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{DisableCompression: true})
}

func (m *Metrics) IncJobSubmitted() {
	if m != nil {
		m.jobsSubmitted.Inc()
	}
}

func (m *Metrics) IncJobCompleted() {
	if m != nil {
		m.jobsCompleted.Inc()
	}
}

func (m *Metrics) IncJobRetried() {
	if m != nil {
		m.jobsRetried.Inc()
	}
}

func (m *Metrics) IncJobFailed() {
	if m != nil {
		m.jobsFailed.Inc()
	}
}

func (m *Metrics) IncAttemptFailed() {
	if m != nil {
		m.attemptsFailed.Inc()
	}
}

func (m *Metrics) ObserveExecution(d time.Duration) {
	if m != nil {
		m.executionDuration.Observe(d.Seconds())
	}
}

// ObserveHTTP records one HTTP request. Both label values are normalized
// into bounded sets so arbitrary client input cannot grow cardinality.
func (m *Metrics) ObserveHTTP(method string, code int, d time.Duration) {
	if m == nil {
		return
	}
	method = normalizeMethod(method)
	codeStr := httpCode(code)
	m.httpRequests.WithLabelValues(method, codeStr).Inc()
	m.httpDuration.WithLabelValues(method, codeStr).Observe(d.Seconds())
}

func (m *Metrics) SetWorkerConcurrency(n int) {
	if m != nil {
		m.workerConcurrency.Set(float64(n))
	}
}

func (m *Metrics) SetHeartbeatAge(d time.Duration) {
	if m != nil {
		if d < 0 {
			d = 0
		}
		m.heartbeatAgeSeconds.Set(d.Seconds())
	}
}

// ObserveSchedulerTick records one scheduler tick. The outcome label is
// derived from success so it only ever takes the bounded values ok or error.
func (m *Metrics) ObserveSchedulerTick(success bool, d time.Duration, created, skipped, failures int) {
	if m == nil {
		return
	}
	outcome := "error"
	if success {
		outcome = "ok"
	}
	if d < 0 {
		d = 0
	}
	m.schedulerTicks.WithLabelValues(outcome).Inc()
	m.schedulerTickDuration.Observe(d.Seconds())
	if created > 0 {
		m.schedulerOccurrencesCreated.Add(float64(created))
	}
	if skipped > 0 {
		m.schedulerOccurrencesSkipped.Add(float64(skipped))
	}
	if failures > 0 {
		m.schedulerFailures.Add(float64(failures))
	}
}

// ObserveStreamRetention records one retention pass. Outcome is normalized to
// a bounded set so labels cannot grow from caller input.
func (m *Metrics) ObserveStreamRetention(outcome string, removed int64, d time.Duration) {
	if m == nil {
		return
	}
	switch outcome {
	case "success", "error", "skipped":
	default:
		outcome = "error"
	}
	if d < 0 {
		d = 0
	}
	m.streamRetentionRuns.WithLabelValues(outcome).Inc()
	m.streamRetentionDuration.Observe(d.Seconds())
	if removed > 0 {
		m.streamRetentionRemoved.Add(float64(removed))
	}
	if outcome == "success" {
		m.streamRetentionLastSuccess.SetToCurrentTime()
	}
}

func normalizeMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodHead, http.MethodOptions:
		return method
	default:
		return "OTHER"
	}
}

func httpCode(code int) string {
	// Bounded: class label keeps cardinality fixed.
	switch {
	case code >= 200 && code < 300:
		return "2xx"
	case code >= 300 && code < 400:
		return "3xx"
	case code >= 400 && code < 500:
		return "4xx"
	case code >= 500:
		return "5xx"
	default:
		return "1xx"
	}
}

// DBSources builds the Postgres-backed gauge sources for a pool.
func DBSources(pool *pgxpool.Pool) Sources {
	return Sources{
		Pool: pool,
		QueueDepth: func(ctx context.Context) (int64, error) {
			var n int64
			err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE status IN ('pending','scheduled')`).Scan(&n)
			return n, err
		},
		OldestPendingAge: func(ctx context.Context) (time.Duration, error) {
			var secs *float64
			err := pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM (NOW() - MIN(created_at))) FROM jobs WHERE status = 'pending'`).Scan(&secs)
			if err != nil || secs == nil {
				return 0, err
			}
			return time.Duration(*secs * float64(time.Second)), nil
		},
		OutboxBacklog: func(ctx context.Context) (int64, error) {
			var n int64
			err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&n)
			return n, err
		},
	}
}

// SchedulerDBSources builds Postgres-backed gauges for the scheduler process,
// including the number of enabled schedules currently due.
func SchedulerDBSources(pool *pgxpool.Pool) Sources {
	sources := DBSources(pool)
	sources.SchedulerDueSchedules = func(ctx context.Context) (int64, error) {
		var n int64
		err := pool.QueryRow(ctx, `
			SELECT COUNT(*) FROM schedules
			WHERE enabled = TRUE AND next_run_at IS NOT NULL AND next_run_at <= NOW()
		`).Scan(&n)
		return n, err
	}
	return sources
}

// StartServer binds and serves m on addr synchronously so bind failures are
// returned to the caller and fail process startup instead of silently running
// without metrics. Addr should be loopback-bound in default deployments. The
// returned server must be shut down by the caller.
func StartServer(addr string, m *Metrics, logger *slog.Logger) (*http.Server, error) {
	if logger == nil {
		logger = slog.Default()
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen metrics on %s: %w", addr, err)
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           m.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	started := make(chan struct{})
	go func() {
		close(started)
		logger.Info("metrics server starting", "addr", ln.Addr().String())
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", "addr", addr, "error", err)
		}
	}()
	// Wait until the serving goroutine has started before returning. The
	// listener is already bound, so callers can connect as soon as StartServer
	// returns without polling for the server to come up.
	<-started
	return srv, nil
}
