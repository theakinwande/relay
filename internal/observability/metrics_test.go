package observability

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/theakinwande/relay/internal/database"
)

func TestMetricsEndpointAndCardinality(t *testing.T) {
	m := New(Sources{})
	m.IncJobSubmitted()
	m.IncJobCompleted()
	m.IncAttemptFailed()
	m.ObserveExecution(100 * time.Millisecond)
	m.ObserveHTTP(http.MethodGet, 200, 5*time.Millisecond)
	m.ObserveHTTP(http.MethodPost, 429, 5*time.Millisecond)
	m.ObserveHTTP("BREW", 503, time.Millisecond)
	m.SetWorkerConcurrency(4)
	m.SetHeartbeatAge(3 * time.Second)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"relay_jobs_submitted_total 1",
		"relay_jobs_completed_total 1",
		"relay_attempts_failed_total 1",
		"relay_execution_duration_seconds",
		`relay_http_requests_total{code="2xx",method="GET"} 1`,
		`relay_http_requests_total{code="4xx",method="POST"} 1`,
		"relay_worker_concurrency 4",
		"relay_worker_heartbeat_age_seconds 3",
		`relay_http_requests_total{code="5xx",method="OTHER"} 1`,
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q", want)
		}
	}
	for _, banned := range []string{"job_id=", "request_id=", "project_id=", "queue=", "task_name="} {
		if strings.Contains(body, banned) {
			t.Errorf("metrics body contains unbounded label %q", banned)
		}
	}
}

func TestNilMetricsSafe(t *testing.T) {
	var m *Metrics
	m.IncJobSubmitted()
	m.ObserveExecution(time.Second)
	m.ObserveHTTP("GET", 200, time.Second)
	m.SetWorkerConcurrency(1)
	if m.Handler() == nil {
		t.Fatal("nil handler")
	}
}

func TestMetricsScrapeTimeGauges(t *testing.T) {
	m := New(Sources{
		RedisPending: func(context.Context) (int64, error) { return 3, nil },
		WorkerHeartbeats: func(context.Context) (int, error) {
			return 2, nil
		},
		QueueDepth:            func(context.Context) (int64, error) { return 7, nil },
		OldestPendingAge:      func(context.Context) (time.Duration, error) { return 90 * time.Second, nil },
		OutboxBacklog:         func(context.Context) (int64, error) { return 4, nil },
		SchedulerDueSchedules: func(context.Context) (int64, error) { return 5, nil },
	})
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"relay_redis_pending_messages 3",
		"relay_worker_heartbeats_active 2",
		"relay_queue_depth 7",
		"relay_oldest_pending_age_seconds 90",
		"relay_outbox_backlog 4",
		"relay_scheduler_due_schedules 5",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q", want)
		}
	}
}

func TestSchedulerMetricsRecording(t *testing.T) {
	m := New(Sources{})
	m.ObserveSchedulerTick(true, 100*time.Millisecond, 3, 2, 1)
	m.ObserveSchedulerTick(false, 50*time.Millisecond, 0, 0, 0)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`relay_scheduler_ticks_total{outcome="ok"} 1`,
		`relay_scheduler_ticks_total{outcome="error"} 1`,
		"relay_scheduler_tick_duration_seconds_count 2",
		"relay_scheduler_occurrences_created_total 3",
		"relay_scheduler_occurrences_skipped_total 2",
		"relay_scheduler_occurrence_failures_total 1",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q in:\n%s", want, body)
		}
	}
	for _, banned := range []string{"schedule_id=", "job_id=", "project_id=", "outcome=\"other\""} {
		if strings.Contains(body, banned) {
			t.Errorf("scheduler metrics body contains banned label/content %q", banned)
		}
	}
}

func TestMetricsRegistriesAreIndependentPerInstance(t *testing.T) {
	// Multiple processes (and tests) construct their own registry; creation
	// must not collide and observations must stay isolated per instance.
	m1 := New(Sources{})
	m2 := New(Sources{})
	m1.IncJobSubmitted()
	m1.ObserveSchedulerTick(true, time.Millisecond, 1, 0, 0)
	m2.ObserveSchedulerTick(false, time.Millisecond, 0, 0, 0)

	scrape := func(m *Metrics) string {
		rec := httptest.NewRecorder()
		m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return rec.Body.String()
	}
	body1 := scrape(m1)
	body2 := scrape(m2)
	if !strings.Contains(body1, "relay_jobs_submitted_total 1") || strings.Contains(body1, `outcome="error"`) {
		t.Fatalf("instance 1 metrics leaked or missing values:\n%s", body1)
	}
	if !strings.Contains(body2, "relay_jobs_submitted_total 0") || !strings.Contains(body2, `relay_scheduler_ticks_total{outcome="error"} 1`) || strings.Contains(body2, `outcome="ok"`) {
		t.Fatalf("instance 2 metrics leaked or missing values:\n%s", body2)
	}
}

func TestStartServerReturnsBindError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	srv, err := StartServer(ln.Addr().String(), New(Sources{}), logger)
	if err == nil {
		if srv != nil {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = srv.Shutdown(shutdownCtx)
		}
		t.Fatal("StartServer succeeded on an already-bound address, want bind error")
	}
	if srv != nil {
		t.Fatal("StartServer returned a server alongside bind error")
	}
}

func TestDBSourcesMetrics(t *testing.T) {
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping PostgreSQL integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)

	m := New(SchedulerDBSources(pool))
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"relay_db_pool_connections_total",
		"relay_db_pool_connections_idle",
		"relay_db_pool_connections_acquired",
		"relay_db_pool_connections_max",
		"relay_queue_depth",
		"relay_oldest_pending_age_seconds",
		"relay_outbox_backlog",
		"relay_scheduler_due_schedules",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q", want)
		}
	}
}

func TestStartMetricsServerLifecycle(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close probe listener: %v", err)
	}
	m := New(Sources{})
	m.IncJobSubmitted()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	srv, err := StartServer(addr, m, logger)
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	})

	client := &http.Client{Timeout: 200 * time.Millisecond}
	deadline := time.Now().Add(2 * time.Second)
	var resp *http.Response
	for {
		resp, err = client.Get("http://" + addr + "/metrics")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("metrics server did not start: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "relay_jobs_submitted_total 1") {
		t.Fatalf("metrics response = %d %s", resp.StatusCode, body)
	}
}
