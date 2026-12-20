package relayclient_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/theakinwande/relay/sdk"
)

func fakeServer(t *testing.T, handler http.HandlerFunc) (*relayclient.Client, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	client, err := relayclient.NewClient(relayclient.Config{BaseURL: srv.URL, APIKey: "rl_live_testkey"})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client, srv
}

func TestClientSubmitGetCancel(t *testing.T) {
	var authHeader, method, path string
	var submitted relayclient.SubmitJobRequest
	client, _ := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
		authHeader = r.Header.Get("Authorization")
		method, path = r.Method, r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", "req-1")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/jobs":
			if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil {
				t.Errorf("decode submit: %v", err)
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"00000000-0000-4000-8000-000000000001","queue":"emails","task_name":"send","payload":{},"status":"pending","priority":0,"attempts":0,"max_attempts":3,"created_at":"2026-12-20T10:00:00Z","updated_at":"2026-12-20T10:00:00Z"}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
			_, _ = w.Write([]byte(`{"id":"00000000-0000-4000-8000-000000000001","status":"canceled","canceled_at":"2026-12-20T10:01:00Z","payload":{},"max_attempts":3,"created_at":"2026-12-20T10:00:00Z","updated_at":"2026-12-20T10:01:00Z"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/jobs/00000000-0000-4000-8000-000000000001":
			_, _ = w.Write([]byte(`{"id":"00000000-0000-4000-8000-000000000001","queue":"emails","task_name":"send","payload":{},"status":"completed","max_attempts":3,"attempts":1,"created_at":"2026-12-20T10:00:00Z","updated_at":"2026-12-20T10:00:30Z"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"job not found"}`))
		}
	})

	ctx := context.Background()
	job, created, err := client.SubmitJob(ctx, relayclient.SubmitJobRequest{
		Queue: "emails", TaskName: "send", Payload: json.RawMessage(`{"email":"dev@example.com"}`),
		MaxAttempts: relayclient.Int(3), IdempotencyKey: "k1",
	})
	if err != nil || !created || job.Status != relayclient.StatusPending {
		t.Fatalf("SubmitJob = %+v created=%v err=%v", job, created, err)
	}
	if authHeader != "Bearer rl_live_testkey" {
		t.Fatalf("Authorization = %q", authHeader)
	}
	if submitted.IdempotencyKey != "k1" || submitted.MaxAttempts == nil || *submitted.MaxAttempts != 3 {
		t.Fatalf("submitted = %+v", submitted)
	}

	got, err := client.GetJob(ctx, job.ID)
	if err != nil || got.Status != relayclient.StatusCompleted {
		t.Fatalf("GetJob = %+v err=%v", got, err)
	}

	canceled, err := client.CancelJob(ctx, job.ID)
	if err != nil || canceled.Status != relayclient.StatusCanceled || canceled.CanceledAt == nil {
		t.Fatalf("CancelJob = %+v err=%v", canceled, err)
	}
	if method != http.MethodPost || !strings.HasSuffix(path, "/cancel") {
		t.Fatalf("cancel request = %s %s", method, path)
	}
}

func TestClientTypedErrors(t *testing.T) {
	client, _ := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-Id", "req-9")
		switch r.URL.Path {
		case "/v1/jobs/missing":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"job not found"}`))
		default:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
		}
	})
	_, err := client.GetJob(context.Background(), "missing")
	if !relayclient.IsNotFound(err) {
		t.Fatalf("err = %v, want IsNotFound", err)
	}
	var apiErr *relayclient.Error
	if !errors.As(err, &apiErr) || apiErr.RequestID != "req-9" || apiErr.Message != "job not found" {
		t.Fatalf("typed err = %+v", apiErr)
	}
	_, err = client.GetJob(context.Background(), "other")
	if !relayclient.IsUnauthorized(err) {
		t.Fatalf("err = %v, want IsUnauthorized", err)
	}
}

func TestClientQueueConfigAndListQuery(t *testing.T) {
	var rawQuery string
	client, _ := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
		rawQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPut {
			var in relayclient.QueueConfig
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				t.Errorf("decode queue: %v", err)
			}
			if in.RetryBaseDelay == nil || in.RetryBaseDelay.Duration != 200*time.Millisecond {
				t.Errorf("retry base = %+v, want 200ms", in.RetryBaseDelay)
			}
			_, _ = w.Write([]byte(`{"name":"emails","max_concurrency":2,"retry_base_delay":"200ms"}`))
			return
		}
		_, _ = w.Write([]byte(`{"jobs":[],"limit":10,"offset":0}`))
	})
	ctx := context.Background()
	base := relayclient.Duration{Duration: 200 * time.Millisecond}
	cfg, err := client.UpdateQueue(ctx, "emails", relayclient.QueueConfig{Name: "emails", MaxConcurrency: relayclient.Int(2), RetryBaseDelay: &base})
	if err != nil || cfg.MaxConcurrency == nil || *cfg.MaxConcurrency != 2 || cfg.RetryBaseDelay == nil || cfg.RetryBaseDelay.Duration != 200*time.Millisecond {
		t.Fatalf("UpdateQueue = %+v err=%v", cfg, err)
	}
	if _, err := client.ListJobs(ctx, relayclient.ListJobsOptions{Queue: "emails", Status: relayclient.StatusDead, Limit: 10, Offset: 5}); err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if !strings.Contains(rawQuery, "status=dead") || !strings.Contains(rawQuery, "limit=10") || !strings.Contains(rawQuery, "offset=5") || !strings.Contains(rawQuery, "queue=emails") {
		t.Fatalf("query = %s", rawQuery)
	}
}

func TestClientValidationAndTimeout(t *testing.T) {
	if _, err := relayclient.NewClient(relayclient.Config{BaseURL: "", APIKey: "k"}); err == nil {
		t.Fatal("expected BaseURL validation error")
	}
	if _, err := relayclient.NewClient(relayclient.Config{BaseURL: "http://localhost:8080"}); err == nil {
		t.Fatal("expected APIKey validation error")
	}
	if _, err := relayclient.NewClient(relayclient.Config{BaseURL: "ftp://x", APIKey: "k"}); err == nil {
		t.Fatal("expected scheme validation error")
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer slow.Close()
	client, err := relayclient.NewClient(relayclient.Config{BaseURL: slow.URL, APIKey: "k", Timeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := client.GetJob(context.Background(), "x"); err == nil {
		t.Fatal("expected timeout error")
	}
	// Context cancellation also surfaces as an error.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.GetJob(ctx, "x"); err == nil {
		t.Fatal("expected context error")
	}
}

func TestDurationJSON(t *testing.T) {
	d := relayclient.Duration{Duration: 1500 * time.Millisecond}
	data, err := json.Marshal(d)
	if err != nil || string(data) != `"1.5s"` {
		t.Fatalf("marshal = %s err=%v", data, err)
	}
	var out relayclient.Duration
	if err := json.Unmarshal([]byte(`"200ms"`), &out); err != nil || out.Duration != 200*time.Millisecond {
		t.Fatalf("unmarshal = %+v err=%v", out, err)
	}
}

func TestClient429HandlingAndRetryPolicy(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		if calls == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate limit exceeded","code":"rate_limited"}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"j1","queue":"emails","task_name":"send","payload":{},"status":"pending","max_attempts":3,"created_at":"2026-12-20T10:00:00Z","updated_at":"2026-12-20T10:00:00Z"}`))
	}))
	defer srv.Close()

	// Default: no retry.
	plain, err := relayclient.NewClient(relayclient.Config{BaseURL: srv.URL, APIKey: "k"})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	calls = 0
	_, err = plain.GetJob(context.Background(), "j1")
	if !relayclient.IsRateLimited(err) {
		t.Fatalf("err = %v, want IsRateLimited", err)
	}
	var apiErr *relayclient.Error
	if !errors.As(err, &apiErr) || apiErr.Code != "rate_limited" || apiErr.RetryAfter != time.Second {
		t.Fatalf("typed err = %+v", apiErr)
	}
	if calls != 1 {
		t.Fatalf("calls without retry policy = %d, want 1", calls)
	}

	// Opt-in retry (capped wait) on a safe method.
	retrying, err := relayclient.NewClient(relayclient.Config{
		BaseURL: srv.URL, APIKey: "k",
		Retry: &relayclient.RetryPolicy{MaxRetries: 2, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("NewClient retry: %v", err)
	}
	calls = 0
	job, err := retrying.GetJob(context.Background(), "j1")
	if err != nil || job.ID != "j1" {
		t.Fatalf("GetJob with retry = %+v err=%v", job, err)
	}
	if calls != 2 {
		t.Fatalf("calls with retry = %d, want 2", calls)
	}

	// Submissions without an idempotency key are never retried.
	calls = 0
	_, _, err = retrying.SubmitJob(context.Background(), relayclient.SubmitJobRequest{
		Queue: "emails", TaskName: "send", Payload: json.RawMessage(`{}`),
	})
	if !relayclient.IsRateLimited(err) {
		t.Fatalf("submit no-key err = %v, want rate limited", err)
	}
	if calls != 1 {
		t.Fatalf("submit without key calls = %d, want 1 (no retry)", calls)
	}
	// With an idempotency key, submission retries.
	calls = 0
	if _, _, err := retrying.SubmitJob(context.Background(), relayclient.SubmitJobRequest{
		Queue: "emails", TaskName: "send", Payload: json.RawMessage(`{}`), IdempotencyKey: "abc",
	}); err != nil {
		t.Fatalf("submit with key err = %v", err)
	}
	if calls != 2 {
		t.Fatalf("submit with key calls = %d, want 2", calls)
	}
}

func TestClientQuotaError(t *testing.T) {
	client, _ := fakeServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"project quota exceeded: maximum active jobs (2) reached","code":"quota_exceeded"}`))
	})
	_, _, err := client.SubmitJob(context.Background(), relayclient.SubmitJobRequest{
		Queue: "emails", TaskName: "send", Payload: json.RawMessage(`{}`),
	})
	if !relayclient.IsQuotaExceeded(err) {
		t.Fatalf("err = %v, want IsQuotaExceeded", err)
	}
	if relayclient.IsRateLimited(err) {
		t.Fatalf("quota err classified as rate_limited: %v", err)
	}
}
