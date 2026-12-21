package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/observability"
	"github.com/theakinwande/relay/internal/queue"
)

type fakeReadiness struct {
	err error
}

func (f fakeReadiness) Ping(_ context.Context) error {
	return f.err
}

type fakeJobStore struct {
	createFn       func(ctx context.Context, input jobs.CreateInput) (jobs.Job, bool, error)
	getFn          func(ctx context.Context, id string) (jobs.Job, error)
	listFn         func(ctx context.Context, filter jobs.ListFilter) ([]jobs.Job, error)
	listAttemptsFn func(ctx context.Context, jobID string) ([]jobs.Attempt, error)
	cancelFn       func(ctx context.Context, id string) (jobs.Job, error)
	getQueueFn     func(ctx context.Context, name string) (jobs.QueueConfig, error)
	updateQueueFn  func(ctx context.Context, name string, update jobs.QueueConfigUpdate) (jobs.QueueConfig, error)
}

func (f fakeJobStore) CancelForProject(ctx context.Context, _ string, id string) (jobs.Job, error) {
	if f.cancelFn == nil {
		return jobs.Job{}, jobs.ErrNotFound
	}
	return f.cancelFn(ctx, id)
}

func (f fakeJobStore) GetQueueConfigForProject(ctx context.Context, _ string, name string) (jobs.QueueConfig, error) {
	if f.getQueueFn == nil {
		return jobs.QueueConfig{}, jobs.ErrNotFound
	}
	return f.getQueueFn(ctx, name)
}

func (f fakeJobStore) UpdateQueueConfigForProject(ctx context.Context, _ string, name string, update jobs.QueueConfigUpdate) (jobs.QueueConfig, error) {
	if f.updateQueueFn == nil {
		return jobs.QueueConfig{Name: name}, nil
	}
	return f.updateQueueFn(ctx, name, update)
}

func (f fakeJobStore) Create(ctx context.Context, input jobs.CreateInput) (jobs.Job, bool, error) {
	return f.createFn(ctx, input)
}

func (f fakeJobStore) GetByIDForProject(ctx context.Context, _ string, id string) (jobs.Job, error) {
	return f.getFn(ctx, id)
}

type testAuthenticator struct{}

func (testAuthenticator) Verify(_ context.Context, _ string) (auth.Principal, error) {
	return auth.Principal{ProjectID: "00000000-0000-4000-8000-000000000001", APIKeyID: "00000000-0000-4000-8000-000000000002"}, nil
}

func (f fakeJobStore) ListJobs(ctx context.Context, filter jobs.ListFilter) ([]jobs.Job, error) {
	if f.listFn == nil {
		return nil, nil
	}
	return f.listFn(ctx, filter)
}

func (f fakeJobStore) ListAttemptsForProject(ctx context.Context, _ string, jobID string) ([]jobs.Attempt, error) {
	if f.listAttemptsFn == nil {
		return nil, nil
	}
	return f.listAttemptsFn(ctx, jobID)
}

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestHealthAndReadyz(t *testing.T) {
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(testAuthenticator{}, ""))

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "OK" {
		t.Fatalf("/healthz = %d %q, want 200 OK", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("/healthz Content-Type = %q, want text/plain", ct)
	}
	if rec.Header().Get(requestIDHeader) == "" {
		t.Error("expected X-Request-ID header on response")
	}

	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "READY" {
		t.Fatalf("/readyz healthy = %d %q, want 200 READY", rec.Code, rec.Body.String())
	}

	downSrv := NewServer(newTestLogger(), fakeReadiness{err: errors.New("db down")}, fakeJobStore{}, WithAuth(testAuthenticator{}, ""))
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	downSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "NOT READY" {
		t.Fatalf("/readyz down = %d %q, want 503 NOT READY", rec.Code, rec.Body.String())
	}
}

func TestNotFoundAndMethodNotAllowedReturnJSON(t *testing.T) {
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(testAuthenticator{}, ""))

	req := httptest.NewRequest(http.MethodGet, "/v1/does-not-exist", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("404 status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("404 Content-Type = %q, want application/json", ct)
	}
	var errResp errorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp.Error == "" {
		t.Fatalf("404 body = %s, want JSON error", rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodDelete, "/v1/jobs", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("405 status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("405 Content-Type = %q, want application/json", ct)
	}
}

func TestCreateJob(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	store := fakeJobStore{
		createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, bool, error) {
			if input.MaxAttempts == 0 {
				input.MaxAttempts = jobs.DefaultMaxAttempts
			}
			return jobs.Job{
				ID:             "00000000-0000-4000-8000-000000000001",
				Queue:          input.Queue,
				TaskName:       input.TaskName,
				Payload:        input.Payload,
				Status:         jobs.StatusPending,
				Priority:       input.Priority,
				Attempts:       0,
				MaxAttempts:    input.MaxAttempts,
				ScheduledAt:    input.ScheduledAt,
				IdempotencyKey: input.IdempotencyKey,
				CorrelationID:  input.CorrelationID,
				CreatedAt:      now,
				UpdatedAt:      now,
			}, true, nil
		},
	}

	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))

	t.Run("valid request", func(t *testing.T) {
		body := `{"queue":"emails","task_name":"send_welcome_email","payload":{"email":"dev@example.com"},"priority":5}`
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(requestIDHeader, "req-123")
		rec := httptest.NewRecorder()

		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", ct)
		}
		if got := rec.Header().Get(requestIDHeader); got != "req-123" {
			t.Errorf("X-Request-ID = %q, want req-123", got)
		}

		var got jobs.Job
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if got.Status != jobs.StatusPending || got.MaxAttempts != 3 || got.Priority != 5 {
			t.Fatalf("unexpected job response: %+v", got)
		}
		if got.CorrelationID != "req-123" {
			t.Fatalf("correlation_id = %q, want req-123", got.CorrelationID)
		}
	})

	t.Run("non-object JSON payload accepted", func(t *testing.T) {
		for _, payload := range []string{`"hello"`, `42`, `true`, `[1,2,3]`} {
			body := `{"queue":"emails","task_name":"send","payload":` + payload + `}`
			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusCreated {
				t.Fatalf("payload %s: status = %d, body = %s", payload, rec.Code, rec.Body.String())
			}
		}
	})

	badCases := []struct {
		name    string
		body    string
		wantSub string
	}{
		{"empty body", "", "invalid JSON"},
		{"malformed JSON", "{", "invalid JSON"},
		{"top-level null", "null", "must be a JSON object"},
		{"top-level array", "[]", "must be a JSON object"},
		{"unknown field", `{"queue":"emails","task_name":"send","payload":{},"extra":true}`, "invalid JSON"},
		{"trailing JSON", `{"queue":"emails","task_name":"send","payload":{}}{"extra":1}`, "single JSON object"},
		{"missing payload", `{"queue":"emails","task_name":"send"}`, "payload is required"},
		{"null payload", `{"queue":"emails","task_name":"send","payload":null}`, "cannot be null"},
		{"null byte in payload", `{"queue":"emails","task_name":"send","payload":"bad\u0000"}`, "null characters"},
		{"control char in queue", `{"queue":"emails\nbad","task_name":"send","payload":{}}`, "control characters"},
		{"explicit zero max_attempts", `{"queue":"emails","task_name":"send","payload":{},"max_attempts":0}`, "max_attempts"},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body: %s)", rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), tc.wantSub) {
				t.Fatalf("body = %s, want substring %q", rec.Body.String(), tc.wantSub)
			}
		})
	}

	t.Run("oversized body rejected with 400", func(t *testing.T) {
		oversized := bytes.NewBuffer(nil)
		oversized.WriteString(`{"queue":"emails","task_name":"send","payload":"`)
		oversized.Write(bytes.Repeat([]byte("a"), maxJobBodyBytes+1))
		oversized.WriteString(`"}`)

		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", oversized)
		rec := httptest.NewRecorder()

		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("store error hides internal details", func(t *testing.T) {
		errStore := fakeJobStore{
			createFn: func(_ context.Context, _ jobs.CreateInput) (jobs.Job, bool, error) {
				return jobs.Job{}, false, errors.New("pq: secret internal detail")
			},
		}
		errSrv := NewServer(newTestLogger(), fakeReadiness{}, errStore, WithAuth(testAuthenticator{}, ""))
		body := `{"queue":"emails","task_name":"send","payload":{}}`
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
		rec := httptest.NewRecorder()

		errSrv.ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "secret internal detail") {
			t.Fatalf("response leaked internal error: %s", rec.Body.String())
		}
	})
}

func TestCreateJobIdempotencyResponses(t *testing.T) {
	job := jobs.Job{
		ID:             "00000000-0000-4000-8000-000000000001",
		Queue:          "emails",
		TaskName:       "send",
		Payload:        json.RawMessage(`{}`),
		Status:         jobs.StatusPending,
		IdempotencyKey: "key-1",
	}
	t.Run("replayed request returns 200", func(t *testing.T) {
		store := fakeJobStore{
			createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, bool, error) {
				if input.IdempotencyKey != "key-1" {
					t.Fatalf("idempotency key = %q", input.IdempotencyKey)
				}
				return job, false, nil
			},
		}
		srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"emails","task_name":"send","payload":{},"idempotency_key":"key-1"}`))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("conflicting request returns 409", func(t *testing.T) {
		store := fakeJobStore{
			createFn: func(_ context.Context, _ jobs.CreateInput) (jobs.Job, bool, error) {
				return jobs.Job{}, false, jobs.ErrIdempotencyConflict
			},
		}
		srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"emails","task_name":"send","payload":{},"idempotency_key":"key-1"}`))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409, body = %s", rec.Code, rec.Body.String())
		}
	})
}

func TestListJobsAndAttempts(t *testing.T) {
	id := "00000000-0000-4000-8000-000000000001"
	var gotFilter jobs.ListFilter
	store := fakeJobStore{
		listFn: func(_ context.Context, filter jobs.ListFilter) ([]jobs.Job, error) {
			gotFilter = filter
			return []jobs.Job{{ID: id, Queue: "emails", TaskName: "send", Status: jobs.StatusDead, Payload: json.RawMessage(`{}`)}}, nil
		},
		listAttemptsFn: func(_ context.Context, jobID string) ([]jobs.Attempt, error) {
			if jobID != id {
				return nil, jobs.ErrNotFound
			}
			message := "failed"
			return []jobs.Attempt{{AttemptNumber: 1, Status: "failed", ErrorMessage: &message}}, nil
		},
	}
	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))

	t.Run("list jobs applies filters and pagination", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs?queue=emails&status=dead&limit=10&offset=20", nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if gotFilter.Queue != "emails" || gotFilter.Status != jobs.StatusDead || gotFilter.Limit != 10 || gotFilter.Offset != 20 {
			t.Fatalf("filter = %+v", gotFilter)
		}
		var resp struct {
			Jobs   []jobs.Job `json:"jobs"`
			Limit  int        `json:"limit"`
			Offset int        `json:"offset"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if len(resp.Jobs) != 1 || resp.Limit != 10 || resp.Offset != 20 {
			t.Fatalf("response = %+v", resp)
		}
	})

	t.Run("invalid list query returns 400", func(t *testing.T) {
		for _, query := range []string{"status=unknown", "limit=0", "limit=101", "limit=abc", "offset=-1", "queue=%20", "queue=bad%0Aqueue"} {
			req := httptest.NewRequest(http.MethodGet, "/v1/jobs?"+query, nil)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("query %q: status = %d, want 400, body = %s", query, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("attempts endpoint returns history", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+id+"/attempts", nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		var resp struct {
			Attempts []jobs.Attempt `json:"attempts"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if len(resp.Attempts) != 1 || *resp.Attempts[0].ErrorMessage != "failed" {
			t.Fatalf("response = %+v", resp)
		}
	})

	t.Run("attempts endpoint validates id and handles not found", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs/not-a-uuid/attempts", nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid id status = %d, want 400", rec.Code)
		}

		req = httptest.NewRequest(http.MethodGet, "/v1/jobs/00000000-0000-4000-8000-000000000099/attempts", nil)
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("missing job status = %d, want 404", rec.Code)
		}
	})
}

func TestGetJob(t *testing.T) {
	id := "00000000-0000-4000-8000-000000000001"
	store := fakeJobStore{
		getFn: func(_ context.Context, reqID string) (jobs.Job, error) {
			if reqID == id {
				return jobs.Job{ID: id, Queue: "emails", TaskName: "send", Status: jobs.StatusPending, Payload: json.RawMessage(`{}`)}, nil
			}
			return jobs.Job{}, jobs.ErrNotFound
		},
	}

	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))

	t.Run("invalid uuid returns 400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs/not-a-uuid", nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("missing job returns 404", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs/00000000-0000-4000-8000-000000000099", nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
	})

	t.Run("found job returns 200", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+id, nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("store error hides internal details", func(t *testing.T) {
		errStore := fakeJobStore{
			getFn: func(_ context.Context, _ string) (jobs.Job, error) {
				return jobs.Job{}, errors.New("pq: secret db error")
			},
		}
		errSrv := NewServer(newTestLogger(), fakeReadiness{}, errStore, WithAuth(testAuthenticator{}, ""))
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+id, nil)
		rec := httptest.NewRecorder()
		errSrv.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "secret db error") {
			t.Fatalf("response leaked internal error: %s", rec.Body.String())
		}
	})
}

func TestRequestIDSanitizationAndLoggerAndRecover(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	store := fakeJobStore{
		createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, bool, error) {
			if input.MaxAttempts == 0 {
				input.MaxAttempts = jobs.DefaultMaxAttempts
			}
			return jobs.Job{ID: "00000000-0000-4000-8000-000000000001", Queue: input.Queue, TaskName: input.TaskName, Payload: input.Payload, Status: jobs.StatusPending}, true, nil
		},
		getFn: func(_ context.Context, _ string) (jobs.Job, error) {
			panic("boom")
		},
	}

	srv := NewServer(logger, fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))

	// Unsafe X-Request-ID should be replaced.
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"emails","task_name":"send","payload":{"secret":"do-not-log"}}`))
	req.Header.Set(requestIDHeader, "bad id\nwith newline")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if got := rec.Header().Get(requestIDHeader); got == "" || strings.ContainsAny(got, " \n") {
		t.Fatalf("unsafe request id was not replaced: %q", got)
	}
	if strings.Contains(logBuf.String(), "do-not-log") {
		t.Fatalf("access log leaked job payload: %s", logBuf.String())
	}

	// Panic before write returns 500 JSON.
	req = httptest.NewRequest(http.MethodGet, "/v1/jobs/00000000-0000-4000-8000-000000000001", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want 500", rec.Code)
	}

	// Panic after write must not append JSON error body or change status.
	partial := srv.recoverMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("partial"))
		panic("after write")
	}))
	w := &statusRecorder{ResponseWriter: httptest.NewRecorder(), status: http.StatusOK}
	partial.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	inner := w.ResponseWriter.(*httptest.ResponseRecorder)
	if inner.Code != http.StatusCreated || inner.Body.String() != "partial" {
		t.Fatalf("partial panic response = %d %q, want 201 %q", inner.Code, inner.Body.String(), "partial")
	}
}

func TestCancelJobEndpoint(t *testing.T) {
	id := "00000000-0000-4000-8000-000000000001"
	canceledAt := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	store := fakeJobStore{
		cancelFn: func(_ context.Context, jobID string) (jobs.Job, error) {
			switch jobID {
			case id:
				return jobs.Job{ID: id, Queue: "emails", TaskName: "send", Status: jobs.StatusCanceled, CanceledAt: &canceledAt, Payload: json.RawMessage(`{}`)}, nil
			case "00000000-0000-4000-8000-000000000099":
				return jobs.Job{}, jobs.ErrNotFound
			default:
				return jobs.Job{}, jobs.ErrNotCancelable
			}
		},
	}
	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))

	req := httptest.NewRequest(http.MethodPost, "/v1/jobs/"+id+"/cancel", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var got jobs.Job
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got.Status != jobs.StatusCanceled {
		t.Fatalf("cancel response = %+v err %v", got, err)
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/jobs/00000000-0000-4000-8000-000000000099/cancel", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing cancel status = %d, want 404", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/jobs/00000000-0000-4000-8000-000000000002/cancel", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("terminal cancel status = %d, want 409", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/jobs/not-a-uuid/cancel", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid id cancel status = %d, want 400", rec.Code)
	}
}

func TestQueueConfigEndpoints(t *testing.T) {
	one, seven := 1, 7
	base := 200 * time.Millisecond
	cfg := jobs.QueueConfig{Name: "emails", MaxConcurrency: &one, DefaultMaxAttempts: &seven, RetryBaseDelay: &base}
	var gotUpdate jobs.QueueConfigUpdate
	store := fakeJobStore{
		getQueueFn: func(_ context.Context, name string) (jobs.QueueConfig, error) {
			if name == "emails" {
				return cfg, nil
			}
			return jobs.QueueConfig{}, jobs.ErrNotFound
		},
		updateQueueFn: func(_ context.Context, name string, update jobs.QueueConfigUpdate) (jobs.QueueConfig, error) {
			gotUpdate = update
			return jobs.QueueConfig{Name: name, MaxConcurrency: update.MaxConcurrency, DefaultMaxAttempts: update.DefaultMaxAttempts, RetryBaseDelay: cfg.RetryBaseDelay}, nil
		},
	}
	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))

	req := httptest.NewRequest(http.MethodGet, "/v1/queues/emails", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"max_concurrency":1`) {
		t.Fatalf("get queue status = %d body = %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/queues/missing", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing queue status = %d, want 404", rec.Code)
	}

	body := `{"max_concurrency":1,"default_max_attempts":7,"retry_base_delay":"200ms","retry_max_delay":"5s"}`
	req = httptest.NewRequest(http.MethodPut, "/v1/queues/emails", strings.NewReader(body))
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("put queue status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotUpdate.RetryBaseDelayMs == nil || *gotUpdate.RetryBaseDelayMs != 200 || gotUpdate.RetryMaxDelayMs == nil || *gotUpdate.RetryMaxDelayMs != 5000 {
		t.Fatalf("update = %+v", gotUpdate)
	}

	// `name` is accepted for echo-compatibility but ignored: the path name wins.
	req = httptest.NewRequest(http.MethodPut, "/v1/queues/emails", strings.NewReader(`{"name":"other","max_concurrency":2}`))
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("put queue with name status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotUpdate.MaxConcurrency == nil || *gotUpdate.MaxConcurrency != 2 {
		t.Fatalf("update = %+v, want max_concurrency 2", gotUpdate)
	}
	if !strings.Contains(rec.Body.String(), `"name":"emails"`) {
		t.Fatalf("response name = %s, want path name emails", rec.Body.String())
	}

	for _, bad := range []string{
		`{"max_concurrency":0}`,
		`{"default_max_attempts":21}`,
		`{"retry_base_delay":"nope"}`,
		`{"retry_base_delay":"2s","retry_max_delay":"1s"}`,
		`{"unknown":true}`,
	} {
		req = httptest.NewRequest(http.MethodPut, "/v1/queues/emails", strings.NewReader(bad))
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad queue body %s: status = %d, want 400", bad, rec.Code)
		}
	}
}

type strictAuthenticator struct{}

func (strictAuthenticator) Verify(_ context.Context, token string) (auth.Principal, error) {
	if token == "good-key" {
		return auth.Principal{ProjectID: "00000000-0000-4000-8000-000000000001", APIKeyID: "00000000-0000-4000-8000-000000000002"}, nil
	}
	return auth.Principal{}, auth.ErrInvalidKey
}

type fakeKeyManager struct {
	projects map[string]auth.Project
	keys     map[string]auth.CreatedKey // by key id
}

func newFakeKeyManager() *fakeKeyManager {
	return &fakeKeyManager{projects: map[string]auth.Project{}, keys: map[string]auth.CreatedKey{}}
}

func (f *fakeKeyManager) CreateProject(_ context.Context, name string) (auth.Project, error) {
	for _, p := range f.projects {
		if p.Name == name {
			return auth.Project{}, auth.ErrProjectExists
		}
	}
	p := auth.Project{ID: "00000000-0000-4000-8000-0000000000aa", Name: name, CreatedAt: time.Now()}
	f.projects[p.ID] = p
	return p, nil
}

func (f *fakeKeyManager) CreateAPIKey(_ context.Context, projectID, name string, _ *time.Time) (auth.CreatedKey, error) {
	if _, ok := f.projects[projectID]; !ok {
		if projectID != "00000000-0000-4000-8000-000000000001" {
			return auth.CreatedKey{}, auth.ErrNotFound
		}
		f.projects[projectID] = auth.Project{ID: projectID, Name: "default"}
	}
	created := auth.CreatedKey{
		APIKey:    auth.APIKey{ID: "00000000-0000-4000-8000-000000000003", ProjectID: projectID, Name: name, Prefix: "rl_live_abcd1234", CreatedAt: time.Now()},
		Plaintext: "rl_live_secretplaintext123",
	}
	f.keys[created.APIKey.ID] = created
	return created, nil
}

func (f *fakeKeyManager) ListAPIKeys(_ context.Context, projectID string) ([]auth.APIKey, error) {
	out := []auth.APIKey{}
	for _, k := range f.keys {
		if k.APIKey.ProjectID == projectID {
			out = append(out, k.APIKey)
		}
	}
	return out, nil
}

func (f *fakeKeyManager) RevokeAPIKey(_ context.Context, projectID, keyID string) error {
	k, ok := f.keys[keyID]
	if !ok || k.APIKey.ProjectID != projectID {
		return auth.ErrNotFound
	}
	return nil
}

func (f *fakeKeyManager) RotateAPIKey(ctx context.Context, projectID, keyID string, expiresAt *time.Time) (auth.CreatedKey, error) {
	k, ok := f.keys[keyID]
	if !ok || k.APIKey.ProjectID != projectID {
		return auth.CreatedKey{}, auth.ErrNotFound
	}
	return f.CreateAPIKey(ctx, projectID, k.APIKey.Name, expiresAt)
}

func TestAuthMiddlewareRejectsInvalidKeys(t *testing.T) {
	store := fakeJobStore{
		createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, bool, error) {
			return jobs.Job{ID: "00000000-0000-4000-8000-000000000001", Queue: input.Queue, TaskName: input.TaskName, Payload: input.Payload, ProjectID: input.ProjectID}, true, nil
		},
	}
	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(strictAuthenticator{}, ""))

	for _, tc := range []struct {
		name   string
		header string
		want   int
	}{
		{"missing header", "", http.StatusUnauthorized},
		{"wrong key", "Bearer bad", http.StatusUnauthorized},
		{"malformed scheme", "Token good-key", http.StatusUnauthorized},
		{"good key", "Bearer good-key", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Create returns 201 on success; normalize expectation.
			want := tc.want
			if want == http.StatusOK {
				want = http.StatusCreated
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"emails","task_name":"send","payload":{}}`))
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != want {
				t.Fatalf("status = %d, want %d, body = %s", rec.Code, want, rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "good-key") {
				t.Fatal("response leaked api key")
			}
		})
	}
}

func TestBootstrapAdminAndKeyManagement(t *testing.T) {
	km := newFakeKeyManager()
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(strictAuthenticator{}, "bootstrap-secret-token"), WithKeyManager(km))

	adminReq := func(token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/admin/projects", strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}
	if rec := adminReq("", `{"name":"acme"}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no bootstrap token status = %d, want 401", rec.Code)
	}
	if rec := adminReq("wrong-token-value", `{"name":"acme"}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong bootstrap token status = %d, want 401", rec.Code)
	}
	if rec := adminReq("bootstrap-secret-token", `{"name":"acme"}`); rec.Code != http.StatusCreated {
		t.Fatalf("bootstrap create project status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := adminReq("bootstrap-secret-token", `{"name":"acme"}`); rec.Code != http.StatusConflict {
		t.Fatalf("duplicate project status = %d, want 409", rec.Code)
	}

	// Admin routes disappear when the bootstrap token is unset.
	srvNoBootstrap := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(strictAuthenticator{}, ""), WithKeyManager(km))
	req := httptest.NewRequest(http.MethodPost, "/v1/admin/projects", strings.NewReader(`{"name":"acme2"}`))
	req.Header.Set("Authorization", "Bearer anything-at-all")
	rec := httptest.NewRecorder()
	srvNoBootstrap.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("admin without bootstrap status = %d, want 404", rec.Code)
	}

	// Project key management with a valid project key.
	req = httptest.NewRequest(http.MethodPost, "/v1/auth/api-keys", strings.NewReader(`{"name":"primary"}`))
	req.Header.Set("Authorization", "Bearer good-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated || !strings.Contains(rec.Body.String(), `"api_key":"rl_live_secretplaintext123"`) {
		t.Fatalf("create api key = %d %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/auth/api-keys", nil)
	req.Header.Set("Authorization", "Bearer good-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "rl_live_secretplaintext123") {
		t.Fatalf("list api keys leaked plaintext or failed: %d %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/auth/api-keys/00000000-0000-4000-8000-000000000003/revoke", nil)
	req.Header.Set("Authorization", "Bearer good-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("revoke = %d %s", rec.Code, rec.Body.String())
	}
}

type fakeLimiter struct {
	mu     sync.Mutex
	counts map[string]int
	err    error
}

func (f *fakeLimiter) AllowRateLimit(_ context.Context, bucket string, limit int, _ time.Duration) (queue.RateLimitResult, error) {
	if f.err != nil {
		return queue.RateLimitResult{}, f.err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.counts == nil {
		f.counts = map[string]int{}
	}
	f.counts[bucket]++
	count := f.counts[bucket]
	remaining := limit - count
	if remaining < 0 {
		remaining = 0
	}
	return queue.RateLimitResult{
		Allowed: count <= limit, Limit: limit, Remaining: remaining,
		ResetUnix: time.Now().Add(time.Minute).Unix(), RetryAfter: time.Minute,
	}, nil
}

type multiAuthenticator struct{}

func (multiAuthenticator) Verify(_ context.Context, token string) (auth.Principal, error) {
	switch token {
	case "key-a":
		return auth.Principal{ProjectID: "00000000-0000-4000-8000-00000000000a", APIKeyID: "00000000-0000-4000-8000-000000000101"}, nil
	case "key-b":
		return auth.Principal{ProjectID: "00000000-0000-4000-8000-00000000000b", APIKeyID: "00000000-0000-4000-8000-000000000102"}, nil
	}
	return auth.Principal{}, auth.ErrInvalidKey
}

func TestRateLimitPerProject(t *testing.T) {
	store := fakeJobStore{
		createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, bool, error) {
			return jobs.Job{ID: "00000000-0000-4000-8000-000000000001", Queue: input.Queue, TaskName: input.TaskName, Payload: input.Payload, ProjectID: input.ProjectID}, true, nil
		},
	}
	limiter := &fakeLimiter{}
	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(multiAuthenticator{}, ""), WithRateLimiter(limiter, 2, time.Minute))

	do := func(token, ip string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"emails","task_name":"send","payload":{}}`))
		req.Header.Set("Authorization", "Bearer "+token)
		req.RemoteAddr = ip
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	rec := do("key-a", "10.0.0.1:1000")
	if rec.Code != http.StatusCreated {
		t.Fatalf("first status = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-RateLimit-Limit") != "2" || rec.Header().Get("X-RateLimit-Remaining") == "" || rec.Header().Get("X-RateLimit-Reset") == "" {
		t.Fatalf("missing rate-limit headers on success: %v", rec.Header())
	}
	if rec := do("key-a", "10.0.0.2:1000"); rec.Code != http.StatusCreated {
		t.Fatalf("second status = %d", rec.Code)
	}
	rec = do("key-a", "10.0.0.3:1000")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("third status = %d, want 429 body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" || rec.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("429 headers = %v", rec.Header())
	}
	if !strings.Contains(rec.Body.String(), `"code":"rate_limited"`) {
		t.Fatalf("429 body = %s", rec.Body.String())
	}
	// Other project has an independent bucket.
	if rec := do("key-b", "10.0.0.4:1000"); rec.Code != http.StatusCreated {
		t.Fatalf("other project status = %d, want 201", rec.Code)
	}
}

func TestRateLimitIPBucketAndFailOpen(t *testing.T) {
	limiter := &fakeLimiter{}
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(multiAuthenticator{}, ""), WithRateLimiter(limiter, 2, time.Minute))
	doBad := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
		req.Header.Set("Authorization", "Bearer bad")
		req.RemoteAddr = "9.9.9.9:1000"
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}
	if rec := doBad(); rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad auth 1 = %d, want 401", rec.Code)
	}
	if rec := doBad(); rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad auth 2 = %d, want 401", rec.Code)
	}
	if rec := doBad(); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("bad auth 3 = %d, want 429 from IP bucket", rec.Code)
	}

	// Redis failure fails open.
	failing := &fakeLimiter{err: errors.New("redis down")}
	srv2 := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{
		createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, bool, error) {
			return jobs.Job{ID: "00000000-0000-4000-8000-000000000001", ProjectID: input.ProjectID}, true, nil
		},
	}, WithAuth(multiAuthenticator{}, ""), WithRateLimiter(failing, 1, time.Minute))
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"q","task_name":"t","payload":{}}`))
		req.Header.Set("Authorization", "Bearer key-a")
		req.RemoteAddr = "8.8.8.8:1000"
		rec := httptest.NewRecorder()
		srv2.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("fail-open request %d = %d, want 201", i, rec.Code)
		}
	}
}

func TestQuotaExceededMapsTo429(t *testing.T) {
	store := fakeJobStore{
		createFn: func(_ context.Context, _ jobs.CreateInput) (jobs.Job, bool, error) {
			return jobs.Job{}, false, jobs.ErrQuotaExceeded
		},
	}
	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""))
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"emails","task_name":"send","payload":{}}`))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), `"code":"quota_exceeded"`) {
		t.Fatalf("quota response = %d %s, want 429 quota_exceeded", rec.Code, rec.Body.String())
	}
}

func TestServerHTTPMetrics(t *testing.T) {
	metrics := observability.New(observability.Sources{})
	store := fakeJobStore{
		createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, bool, error) {
			return jobs.Job{ID: "00000000-0000-4000-8000-000000000001", Queue: input.Queue, TaskName: input.TaskName, Payload: input.Payload, ProjectID: input.ProjectID}, true, nil
		},
	}
	srv := NewServer(newTestLogger(), fakeReadiness{}, store, WithAuth(testAuthenticator{}, ""), WithMetrics(metrics))

	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"emails","task_name":"send","payload":{}}`))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/missing", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d", rec.Code)
	}
	// Non-standard methods must map to the bounded OTHER label.
	req = httptest.NewRequest("BREW", "/healthz", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	scrape := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := scrape.Body.String()
	for _, want := range []string{
		`relay_http_requests_total{code="2xx",method="POST"} 1`,
		`relay_http_requests_total{code="4xx",method="GET"} 1`,
		`relay_http_requests_total{code="4xx",method="OTHER"} 1`,
		"relay_jobs_submitted_total 1",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
	for _, banned := range []string{"BREW", "job_id", "project_id", "request_id"} {
		if strings.Contains(body, banned) {
			t.Errorf("metrics leaked unbounded value %q", banned)
		}
	}
}
