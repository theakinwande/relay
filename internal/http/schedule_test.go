package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/theakinwande/relay/internal/auth"
	relayschedule "github.com/theakinwande/relay/internal/schedule"
)

type fakeScheduleStore struct {
	createFn func(ctx context.Context, input relayschedule.CreateInput) (relayschedule.Schedule, error)
	getFn    func(ctx context.Context, projectID, id string) (relayschedule.Schedule, error)
	listFn   func(ctx context.Context, projectID string, limit, offset int) ([]relayschedule.Schedule, error)
	updateFn func(ctx context.Context, projectID, id string, update relayschedule.UpdateInput) (relayschedule.Schedule, error)
	pauseFn  func(ctx context.Context, projectID, id string) (relayschedule.Schedule, error)
	resumeFn func(ctx context.Context, projectID, id string) (relayschedule.Schedule, error)
	deleteFn func(ctx context.Context, projectID, id string) error
}

func (f fakeScheduleStore) Create(ctx context.Context, input relayschedule.CreateInput) (relayschedule.Schedule, error) {
	if f.createFn == nil {
		return relayschedule.Schedule{}, errors.New("unexpected Create")
	}
	return f.createFn(ctx, input)
}

func (f fakeScheduleStore) GetForProject(ctx context.Context, projectID, id string) (relayschedule.Schedule, error) {
	if f.getFn == nil {
		return relayschedule.Schedule{}, relayschedule.ErrNotFound
	}
	return f.getFn(ctx, projectID, id)
}

func (f fakeScheduleStore) ListForProject(ctx context.Context, projectID string, limit, offset int) ([]relayschedule.Schedule, error) {
	if f.listFn == nil {
		return nil, nil
	}
	return f.listFn(ctx, projectID, limit, offset)
}

func (f fakeScheduleStore) UpdateForProject(ctx context.Context, projectID, id string, update relayschedule.UpdateInput) (relayschedule.Schedule, error) {
	if f.updateFn == nil {
		return relayschedule.Schedule{}, relayschedule.ErrNotFound
	}
	return f.updateFn(ctx, projectID, id, update)
}

func (f fakeScheduleStore) PauseForProject(ctx context.Context, projectID, id string) (relayschedule.Schedule, error) {
	if f.pauseFn == nil {
		return relayschedule.Schedule{}, relayschedule.ErrNotFound
	}
	return f.pauseFn(ctx, projectID, id)
}

func (f fakeScheduleStore) ResumeForProject(ctx context.Context, projectID, id string) (relayschedule.Schedule, error) {
	if f.resumeFn == nil {
		return relayschedule.Schedule{}, relayschedule.ErrNotFound
	}
	return f.resumeFn(ctx, projectID, id)
}

func (f fakeScheduleStore) DeleteForProject(ctx context.Context, projectID, id string) error {
	if f.deleteFn == nil {
		return relayschedule.ErrNotFound
	}
	return f.deleteFn(ctx, projectID, id)
}

func TestScheduleEndpoints(t *testing.T) {
	const projectID = "00000000-0000-4000-8000-000000000001"
	const scheduleID = "00000000-0000-4000-8000-000000000011"
	nextRun := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	base := relayschedule.Schedule{
		ID:          scheduleID,
		ProjectID:   projectID,
		Cron:        "0 12 * * *",
		Queue:       "emails",
		TaskName:    "send",
		Payload:     json.RawMessage(`{"a":1}`),
		Priority:    0,
		MaxAttempts: 3,
		Enabled:     true,
		NextRunAt:   &nextRun,
		CreatedAt:   nextRun,
		UpdatedAt:   nextRun,
	}

	var gotCreate relayschedule.CreateInput
	deleted := false
	store := fakeScheduleStore{
		createFn: func(_ context.Context, input relayschedule.CreateInput) (relayschedule.Schedule, error) {
			gotCreate = input
			return base, nil
		},
		getFn: func(_ context.Context, pid, id string) (relayschedule.Schedule, error) {
			if pid != projectID || id != scheduleID {
				return relayschedule.Schedule{}, relayschedule.ErrNotFound
			}
			return base, nil
		},
		listFn: func(_ context.Context, pid string, limit, offset int) ([]relayschedule.Schedule, error) {
			if pid != projectID || limit != 10 || offset != 5 {
				t.Fatalf("list args = %s %d %d", pid, limit, offset)
			}
			return []relayschedule.Schedule{base}, nil
		},
		updateFn: func(_ context.Context, pid, id string, update relayschedule.UpdateInput) (relayschedule.Schedule, error) {
			if pid != projectID || id != scheduleID || update.Cron == nil || *update.Cron != "*/5 * * * *" {
				t.Fatalf("update args = %s %s %+v", pid, id, update)
			}
			updated := base
			updated.Cron = *update.Cron
			return updated, nil
		},
		pauseFn: func(_ context.Context, pid, id string) (relayschedule.Schedule, error) {
			paused := base
			paused.Enabled = false
			paused.NextRunAt = nil
			return paused, nil
		},
		resumeFn: func(_ context.Context, pid, id string) (relayschedule.Schedule, error) {
			return base, nil
		},
		deleteFn: func(_ context.Context, pid, id string) error {
			if pid != projectID || id != scheduleID || deleted {
				return relayschedule.ErrNotFound
			}
			deleted = true
			return nil
		},
	}
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(testAuthenticator{}, ""), WithSchedules(store))

	// Create
	req := httptest.NewRequest(http.MethodPost, "/v1/schedules", strings.NewReader(`{"cron":"0 12 * * *","queue":"emails","task_name":"send","payload":{"a":1},"priority":2,"max_attempts":4,"enabled":true}`))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body.String())
	}
	if gotCreate.ProjectID != projectID || gotCreate.Cron != "0 12 * * *" || gotCreate.Priority == nil || *gotCreate.Priority != 2 || gotCreate.MaxAttempts == nil || *gotCreate.MaxAttempts != 4 {
		t.Fatalf("create input = %+v", gotCreate)
	}
	var created relayschedule.Schedule
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil || created.ID != scheduleID || !created.Enabled || created.NextRunAt == nil {
		t.Fatalf("create response = %s err=%v", rec.Body.String(), err)
	}

	// Get
	req = httptest.NewRequest(http.MethodGet, "/v1/schedules/"+scheduleID, nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("get = %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/v1/schedules/not-a-uuid", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("get invalid id = %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/v1/schedules/00000000-0000-4000-8000-000000000099", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("get missing = %d", rec.Code)
	}

	// List
	req = httptest.NewRequest(http.MethodGet, "/v1/schedules?limit=10&offset=5", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"schedules"`) || !strings.Contains(rec.Body.String(), `"limit":10`) {
		t.Fatalf("list = %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/v1/schedules?limit=101", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("list bad limit = %d", rec.Code)
	}

	// Update
	req = httptest.NewRequest(http.MethodPut, "/v1/schedules/"+scheduleID, strings.NewReader(`{"cron":"*/5 * * * *"}`))
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"cron":"*/5 * * * *"`) {
		t.Fatalf("update = %d %s", rec.Code, rec.Body.String())
	}

	// Pause / Resume
	req = httptest.NewRequest(http.MethodPost, "/v1/schedules/"+scheduleID+"/pause", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"enabled":false`) {
		t.Fatalf("pause = %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/schedules/"+scheduleID+"/resume", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"enabled":true`) {
		t.Fatalf("resume = %d %s", rec.Code, rec.Body.String())
	}

	// Delete
	req = httptest.NewRequest(http.MethodDelete, "/v1/schedules/"+scheduleID, nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("delete = %d %q, want 204 empty", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodDelete, "/v1/schedules/"+scheduleID, nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("delete missing = %d", rec.Code)
	}

	// Validation errors map to 400 without internal prefix.
	badStore := fakeScheduleStore{
		createFn: func(context.Context, relayschedule.CreateInput) (relayschedule.Schedule, error) {
			return relayschedule.Schedule{}, fmt.Errorf("%w: cron is invalid", relayschedule.ErrInvalidInput)
		},
		updateFn: func(context.Context, string, string, relayschedule.UpdateInput) (relayschedule.Schedule, error) {
			return relayschedule.Schedule{}, fmt.Errorf("%w: queue is required", relayschedule.ErrInvalidInput)
		},
	}
	badSrv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(testAuthenticator{}, ""), WithSchedules(badStore))
	req = httptest.NewRequest(http.MethodPost, "/v1/schedules", strings.NewReader(`{"cron":"bad","queue":"q","task_name":"t","payload":{}}`))
	rec = httptest.NewRecorder()
	badSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad create = %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), relayschedule.ErrInvalidInput.Error()+":") || !strings.Contains(rec.Body.String(), "cron is invalid") {
		t.Fatalf("unexpected validation error: %s", rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodPut, "/v1/schedules/"+scheduleID, strings.NewReader(`{"queue":""}`))
	rec = httptest.NewRecorder()
	badSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad update = %d", rec.Code)
	}

	// Payload null is passed through for repository validation (not silently dropped).
	nullPayloadStore := fakeScheduleStore{
		updateFn: func(_ context.Context, _, _ string, update relayschedule.UpdateInput) (relayschedule.Schedule, error) {
			if update.Payload == nil {
				t.Fatal("payload null was dropped instead of passed for validation")
			}
			return relayschedule.Schedule{}, relayschedule.ErrInvalidInput
		},
	}
	nullSrv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(testAuthenticator{}, ""), WithSchedules(nullPayloadStore))
	req = httptest.NewRequest(http.MethodPut, "/v1/schedules/"+scheduleID, strings.NewReader(`{"payload":null}`))
	rec = httptest.NewRecorder()
	nullSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("null payload update = %d %s", rec.Code, rec.Body.String())
	}
}

func TestScheduleEndpointsRequireStore(t *testing.T) {
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(testAuthenticator{}, ""))
	req := httptest.NewRequest(http.MethodGet, "/v1/schedules", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

func TestScheduleEndpointsAuthCorrelationAndQuota(t *testing.T) {
	const projectID = "00000000-0000-4000-8000-000000000001"
	nextRun := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	base := relayschedule.Schedule{
		ID:          "00000000-0000-4000-8000-000000000011",
		ProjectID:   projectID,
		Cron:        "0 12 * * *",
		Queue:       "emails",
		TaskName:    "send",
		Payload:     json.RawMessage(`{"a":1}`),
		MaxAttempts: 3,
		Enabled:     true,
		NextRunAt:   &nextRun,
		CreatedAt:   nextRun,
		UpdatedAt:   nextRun,
	}
	store := fakeScheduleStore{
		createFn: func(_ context.Context, input relayschedule.CreateInput) (relayschedule.Schedule, error) {
			if input.ProjectID != projectID {
				return relayschedule.Schedule{}, relayschedule.ErrNotFound
			}
			return base, nil
		},
		listFn: func(_ context.Context, pid string, limit, offset int) ([]relayschedule.Schedule, error) {
			if pid != projectID || limit != 50 || offset != 0 {
				t.Fatalf("default pagination = project %s limit %d offset %d, want %s/50/0", pid, limit, offset, projectID)
			}
			return []relayschedule.Schedule{}, nil
		},
	}
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(strictAuthenticator{}, ""), WithSchedules(store))

	// Authentication is required and responses still carry a request ID.
	req := httptest.NewRequest(http.MethodGet, "/v1/schedules", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated schedules status = %d, want 401", rec.Code)
	}
	if rec.Header().Get(requestIDHeader) == "" {
		t.Fatal("401 schedule response missing X-Request-ID")
	}

	// A valid request ID is echoed on schedule responses.
	req = httptest.NewRequest(http.MethodGet, "/v1/schedules", nil)
	req.Header.Set("Authorization", "Bearer good-key")
	req.Header.Set(requestIDHeader, "sched-req-123")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list schedules status = %d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(requestIDHeader); got != "sched-req-123" {
		t.Fatalf("X-Request-ID = %q, want echoed sched-req-123", got)
	}

	// Invalid request IDs are replaced rather than echoed.
	req = httptest.NewRequest(http.MethodGet, "/v1/schedules", nil)
	req.Header.Set("Authorization", "Bearer good-key")
	req.Header.Set(requestIDHeader, "bad id")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if got := rec.Header().Get(requestIDHeader); got == "" || got == "bad id" {
		t.Fatalf("unsafe request ID not replaced: %q", got)
	}

	// Quota errors map to 429 quota_exceeded.
	quotaStore := fakeScheduleStore{
		createFn: func(context.Context, relayschedule.CreateInput) (relayschedule.Schedule, error) {
			return relayschedule.Schedule{}, fmt.Errorf("%w: maximum schedules (2) reached", relayschedule.ErrQuotaExceeded)
		},
	}
	quotaSrv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithAuth(strictAuthenticator{}, ""), WithSchedules(quotaStore))
	req = httptest.NewRequest(http.MethodPost, "/v1/schedules", strings.NewReader(`{"cron":"0 12 * * *","queue":"q","task_name":"t","payload":{}}`))
	req.Header.Set("Authorization", "Bearer good-key")
	rec = httptest.NewRecorder()
	quotaSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), `"code":"quota_exceeded"`) {
		t.Fatalf("schedule quota response = %d %s, want 429 quota_exceeded", rec.Code, rec.Body.String())
	}

	// Pagination and validation edge cases.
	for _, query := range []string{"limit=0", "limit=101", "offset=-1", "limit=abc"} {
		req = httptest.NewRequest(http.MethodGet, "/v1/schedules?"+query, nil)
		req.Header.Set("Authorization", "Bearer good-key")
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("query %q status = %d, want 400", query, rec.Code)
		}
	}
	badBody := `{"cron":"0 12 * * *","queue":"q","task_name":"t","payload":{},"extra":true}`
	req = httptest.NewRequest(http.MethodPost, "/v1/schedules", strings.NewReader(badBody))
	req.Header.Set("Authorization", "Bearer good-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown field create status = %d, want 400", rec.Code)
	}

	// Oversized bodies get the same specific message as job submission.
	oversized := `{"cron":"0 12 * * *","queue":"q","task_name":"t","payload":"` + strings.Repeat("a", maxJobBodyBytes+1) + `"}`
	for _, tc := range []struct {
		name, method, path string
	}{
		{"create", http.MethodPost, "/v1/schedules"},
		{"update", http.MethodPut, "/v1/schedules/00000000-0000-4000-8000-000000000011"},
	} {
		t.Run("oversized "+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(oversized))
			req.Header.Set("Authorization", "Bearer good-key")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "exceeds 1 MiB") {
				t.Fatalf("status = %d body = %s, want 400 with size message", rec.Code, rec.Body.String())
			}
		})
	}
}

type quotaKeyManager struct {
	fakeKeyManager
}

func (quotaKeyManager) CreateAPIKey(context.Context, string, string, *time.Time) (auth.CreatedKey, error) {
	return auth.CreatedKey{}, fmt.Errorf("%w: maximum api keys (1) reached", auth.ErrQuotaExceeded)
}

func (quotaKeyManager) RotateAPIKey(context.Context, string, string, *time.Time) (auth.CreatedKey, error) {
	return auth.CreatedKey{}, fmt.Errorf("%w: maximum api keys (1) reached", auth.ErrQuotaExceeded)
}

func TestAPIKeyQuotaMappedOnCreateAndAdminCreate(t *testing.T) {
	km := &quotaKeyManager{fakeKeyManager: *newFakeKeyManager()}
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{},
		WithAuth(strictAuthenticator{}, "bootstrap-secret-token"), WithKeyManager(km))
	for _, tc := range []struct{ name, path, token string }{
		{"create", "/v1/auth/api-keys", "good-key"},
		{"admin create", "/v1/admin/projects/00000000-0000-4000-8000-000000000001/api-keys", "bootstrap-secret-token"},
		{"rotate", "/v1/auth/api-keys/00000000-0000-4000-8000-000000000003/rotate", "good-key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(`{"name":"k"}`))
			req.Header.Set("Authorization", "Bearer "+tc.token)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), `"code":"quota_exceeded"`) {
				t.Fatalf("%s status = %d body=%s, want 429 quota_exceeded", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}
