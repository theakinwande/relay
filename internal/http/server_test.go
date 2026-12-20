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
	"testing"
	"time"

	"relay/internal/jobs"
)

type fakeReadiness struct {
	err error
}

func (f fakeReadiness) Ping(_ context.Context) error {
	return f.err
}

type fakeJobStore struct {
	createFn func(ctx context.Context, input jobs.CreateInput) (jobs.Job, error)
	getFn    func(ctx context.Context, id string) (jobs.Job, error)
}

func (f fakeJobStore) Create(ctx context.Context, input jobs.CreateInput) (jobs.Job, error) {
	return f.createFn(ctx, input)
}

func (f fakeJobStore) GetByID(ctx context.Context, id string) (jobs.Job, error) {
	return f.getFn(ctx, id)
}

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestHealthAndReadyz(t *testing.T) {
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "OK" {
		t.Fatalf("/healthz = %d %q, want 200 OK", rec.Code, rec.Body.String())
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

	downSrv := NewServer(newTestLogger(), fakeReadiness{err: errors.New("db down")}, fakeJobStore{})
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	downSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz down = %d, want 503", rec.Code)
	}
}

func TestCreateJob(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	store := fakeJobStore{
		createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, error) {
			return jobs.Job{
				ID:          "00000000-0000-4000-8000-000000000001",
				Queue:       input.Queue,
				TaskName:    input.TaskName,
				Payload:     input.Payload,
				Status:      jobs.StatusPending,
				Priority:    input.Priority,
				Attempts:    0,
				MaxAttempts: input.MaxAttempts,
				CreatedAt:   now,
				UpdatedAt:   now,
			}, nil
		},
	}

	srv := NewServer(newTestLogger(), fakeReadiness{}, store)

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
	})

	t.Run("unknown field rejected", func(t *testing.T) {
		body := `{"queue":"emails","task_name":"send","payload":{},"extra":true}`
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
		rec := httptest.NewRecorder()

		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("trailing JSON rejected", func(t *testing.T) {
		body := `{"queue":"emails","task_name":"send","payload":{}}{"extra":1}`
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
		rec := httptest.NewRecorder()

		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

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

	t.Run("explicit zero max_attempts rejected", func(t *testing.T) {
		body := `{"queue":"emails","task_name":"send","payload":{},"max_attempts":0}`
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
		rec := httptest.NewRecorder()

		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("store error hides internal details", func(t *testing.T) {
		errStore := fakeJobStore{
			createFn: func(_ context.Context, _ jobs.CreateInput) (jobs.Job, error) {
				return jobs.Job{}, errors.New("pq: secret internal detail")
			},
		}
		errSrv := NewServer(newTestLogger(), fakeReadiness{}, errStore)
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

	srv := NewServer(newTestLogger(), fakeReadiness{}, store)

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
}

func TestRequestLoggerOmitsPayloadAndRecoversPanic(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	store := fakeJobStore{
		createFn: func(_ context.Context, input jobs.CreateInput) (jobs.Job, error) {
			return jobs.Job{ID: "00000000-0000-4000-8000-000000000001", Queue: input.Queue, TaskName: input.TaskName, Payload: input.Payload, Status: jobs.StatusPending}, nil
		},
		getFn: func(_ context.Context, _ string) (jobs.Job, error) {
			panic("boom")
		},
	}

	srv := NewServer(logger, fakeReadiness{}, store)

	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"queue":"emails","task_name":"send","payload":{"secret":"do-not-log"}}`))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if strings.Contains(logBuf.String(), "do-not-log") {
		t.Fatalf("access log leaked job payload: %s", logBuf.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/jobs/00000000-0000-4000-8000-000000000001", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want 500", rec.Code)
	}
}
