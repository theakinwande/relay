package http

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/observability"
	"github.com/theakinwande/relay/internal/queue"
	relayschedule "github.com/theakinwande/relay/internal/schedule"
)

const (
	maxJobBodyBytes  = 1 << 20 // 1 MiB
	readinessTimeout = 2 * time.Second
	requestIDHeader  = "X-Request-ID"
	defaultListLimit = 50
	maxListLimit     = 100
)

type requestIDKey struct{}

type jobStore interface {
	Create(ctx context.Context, input jobs.CreateInput) (jobs.Job, bool, error)
	GetByIDForProject(ctx context.Context, projectID, id string) (jobs.Job, error)
	ListJobs(ctx context.Context, filter jobs.ListFilter) ([]jobs.Job, error)
	ListAttemptsForProject(ctx context.Context, projectID, jobID string) ([]jobs.Attempt, error)
	CancelForProject(ctx context.Context, projectID, id string) (jobs.Job, error)
	GetQueueConfigForProject(ctx context.Context, projectID, name string) (jobs.QueueConfig, error)
	UpdateQueueConfigForProject(ctx context.Context, projectID, name string, update jobs.QueueConfigUpdate) (jobs.QueueConfig, error)
}

type authenticator interface {
	Verify(ctx context.Context, plaintext string) (auth.Principal, error)
}

type keyManager interface {
	CreateProject(ctx context.Context, name string) (auth.Project, error)
	CreateAPIKey(ctx context.Context, projectID, name string, expiresAt *time.Time) (auth.CreatedKey, error)
	ListAPIKeys(ctx context.Context, projectID string) ([]auth.APIKey, error)
	RevokeAPIKey(ctx context.Context, projectID, keyID string) error
	RotateAPIKey(ctx context.Context, projectID, keyID string, expiresAt *time.Time) (auth.CreatedKey, error)
}

type scheduleStore interface {
	Create(ctx context.Context, input relayschedule.CreateInput) (relayschedule.Schedule, error)
	GetForProject(ctx context.Context, projectID, id string) (relayschedule.Schedule, error)
	ListForProject(ctx context.Context, projectID string, limit, offset int) ([]relayschedule.Schedule, error)
	UpdateForProject(ctx context.Context, projectID, id string, update relayschedule.UpdateInput) (relayschedule.Schedule, error)
	PauseForProject(ctx context.Context, projectID, id string) (relayschedule.Schedule, error)
	ResumeForProject(ctx context.Context, projectID, id string) (relayschedule.Schedule, error)
	DeleteForProject(ctx context.Context, projectID, id string) error
}

type principalKey struct{}

// Option configures optional Server behavior.
type Option func(*Server)

// WithAuth enables Bearer API-key authentication for /v1 routes. The
// bootstrap token (may be empty) guards admin provisioning routes.
func WithAuth(a authenticator, bootstrapToken string) Option {
	return func(s *Server) {
		s.authenticator = a
		s.bootstrapToken = bootstrapToken
		if km, ok := a.(keyManager); ok {
			s.keys = km
		}
	}
}

// WithKeyManager sets the API-key management backend (defaults to the
// authenticator when it also implements key management).
func WithKeyManager(km keyManager) Option {
	return func(s *Server) { s.keys = km }
}

type rateLimiter interface {
	AllowRateLimit(ctx context.Context, bucket string, limit int, window time.Duration) (queue.RateLimitResult, error)
}

// WithSchedules enables project-scoped recurring schedule endpoints.
func WithSchedules(store scheduleStore) Option {
	return func(s *Server) { s.schedules = store }
}

// WithMetrics enables Prometheus instrumentation (HTTP metrics).
func WithMetrics(m *observability.Metrics) Option {
	return func(s *Server) { s.metrics = m }
}

// WithRateLimiter enables fixed-window rate limiting. requests <= 0 or a
// nil limiter disables it. Bucketing is per client IP (pre-auth) and per
// project (post-auth); see the rate-limit middleware below.
func WithRateLimiter(l rateLimiter, requests int, window time.Duration) Option {
	return func(s *Server) {
		s.limiter = l
		s.rateLimitRequests = requests
		s.rateLimitWindow = window
	}
}

// WithTrustedProxies configures proxy networks whose X-Forwarded-For and
// X-Real-IP headers are trusted for client-IP resolution. Without trusted
// proxies, forwarded headers are ignored and the direct peer address is used.
func WithTrustedProxies(prefixes []netip.Prefix) Option {
	return func(s *Server) {
		s.trustedProxies = append([]netip.Prefix(nil), prefixes...)
	}
}

type readinessChecker interface {
	Ping(ctx context.Context) error
}

type Server struct {
	logger            *slog.Logger
	readiness         readinessChecker
	jobs              jobStore
	router            chi.Router
	authenticator     authenticator
	keys              keyManager
	schedules         scheduleStore
	bootstrapToken    string
	metrics           *observability.Metrics
	limiter           rateLimiter
	rateLimitRequests int
	rateLimitWindow   time.Duration
	trustedProxies    []netip.Prefix
}

func NewServer(logger *slog.Logger, readiness readinessChecker, store jobStore, opts ...Option) *Server {
	s := &Server{
		logger:    logger,
		readiness: readiness,
		jobs:      store,
		router:    chi.NewRouter(),
	}
	for _, opt := range opts {
		opt(s)
	}

	s.router.Use(requestIDMiddleware)
	s.router.Use(s.metricsMiddleware)
	s.router.Use(s.accessLogMiddleware)
	s.router.Use(s.recoverMiddleware)

	s.router.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		writeJSONError(w, http.StatusNotFound, "route not found")
	})
	s.router.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
	})

	s.router.Get("/healthz", s.handleHealthz)
	s.router.Get("/readyz", s.handleReadyz)
	s.router.Route("/v1", func(r chi.Router) {
		r.Use(s.ipRateLimitMiddleware)
		r.Group(func(r chi.Router) {
			r.Use(s.authMiddleware)
			r.Use(s.projectRateLimitMiddleware)
			r.Post("/jobs", s.handleCreateJob)
			r.Get("/jobs", s.handleListJobs)
			r.Get("/jobs/{id}", s.handleGetJob)
			r.Post("/jobs/{id}/cancel", s.handleCancelJob)
			r.Get("/jobs/{id}/attempts", s.handleListAttempts)
			r.Get("/queues/{name}", s.handleGetQueue)
			r.Put("/queues/{name}", s.handleUpdateQueue)
			r.Post("/auth/api-keys", s.handleCreateAPIKey)
			r.Get("/auth/api-keys", s.handleListAPIKeys)
			r.Post("/auth/api-keys/{id}/revoke", s.handleRevokeAPIKey)
			r.Post("/auth/api-keys/{id}/rotate", s.handleRotateAPIKey)
			r.Post("/schedules", s.handleCreateSchedule)
			r.Get("/schedules", s.handleListSchedules)
			r.Get("/schedules/{id}", s.handleGetSchedule)
			r.Put("/schedules/{id}", s.handleUpdateSchedule)
			r.Post("/schedules/{id}/pause", s.handlePauseSchedule)
			r.Post("/schedules/{id}/resume", s.handleResumeSchedule)
			r.Delete("/schedules/{id}", s.handleDeleteSchedule)
		})
		r.Group(func(r chi.Router) {
			r.Use(s.bootstrapMiddleware)
			r.Post("/admin/projects", s.handleCreateProject)
			r.Post("/admin/projects/{id}/api-keys", s.handleAdminCreateAPIKey)
		})
	})

	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
	defer cancel()

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if err := s.readiness.Ping(ctx); err != nil {
		s.logger.Error("readiness check failed", "request_id", requestIDFromContext(r.Context()), "error", err)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("NOT READY"))
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("READY"))
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxJobBodyBytes)

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var raw json.RawMessage
	if err := dec.Decode(&raw); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSONError(w, http.StatusBadRequest, "request body exceeds 1 MiB limit")
			return
		}
		writeJSONError(w, http.StatusBadRequest, "invalid JSON request body")
		return
	}

	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSONError(w, http.StatusBadRequest, "request body exceeds 1 MiB limit")
			return
		}
		writeJSONError(w, http.StatusBadRequest, "request body must contain a single JSON object")
		return
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		writeJSONError(w, http.StatusBadRequest, "request body must be a JSON object")
		return
	}

	objDec := json.NewDecoder(bytes.NewReader(trimmed))
	objDec.DisallowUnknownFields()

	var req jobs.CreateRequest
	if err := objDec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON request body")
		return
	}

	input, err := req.Validate()
	if err != nil {
		msg := strings.TrimPrefix(err.Error(), jobs.ErrInvalidInput.Error()+": ")
		writeJSONError(w, http.StatusBadRequest, msg)
		return
	}
	principal, _ := principalFromContext(r.Context())
	input.ProjectID = principal.ProjectID
	input.CorrelationID = requestIDFromContext(r.Context())

	job, created, err := s.jobs.Create(r.Context(), input)
	if err != nil {
		if errors.Is(err, jobs.ErrQuotaExceeded) {
			writeQuotaExceeded(w, err)
			return
		}
		if errors.Is(err, jobs.ErrIdempotencyConflict) {
			writeJSONError(w, http.StatusConflict, "idempotency key was already used with a different request")
			return
		}
		s.logger.Error("failed to create job",
			"request_id", requestIDFromContext(r.Context()),
			"queue", input.Queue,
			"task_name", input.TaskName,
			"error", err,
		)
		writeJSONError(w, http.StatusInternalServerError, "failed to create job")
		return
	}

	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	} else {
		s.metrics.IncJobSubmitted()
	}
	writeJSON(w, status, job)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid job id")
		return
	}

	principal, _ := principalFromContext(r.Context())
	job, err := s.jobs.GetByIDForProject(r.Context(), principal.ProjectID, id)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "job not found")
			return
		}
		s.logger.Error("failed to fetch job",
			"request_id", requestIDFromContext(r.Context()),
			"job_id", id,
			"error", err,
		)
		writeJSONError(w, http.StatusInternalServerError, "failed to retrieve job")
		return
	}

	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()

	queue := ""
	if raw := query.Get("queue"); raw != "" {
		normalized, err := jobs.NormalizeQueueName(raw)
		if err != nil {
			msg := strings.TrimPrefix(err.Error(), jobs.ErrInvalidInput.Error()+": ")
			writeJSONError(w, http.StatusBadRequest, msg)
			return
		}
		queue = normalized
	}

	status := jobs.Status(strings.TrimSpace(query.Get("status")))
	if status != "" && !status.Valid() {
		writeJSONError(w, http.StatusBadRequest, "invalid status")
		return
	}

	limit := defaultListLimit
	if raw := query.Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > maxListLimit {
			writeJSONError(w, http.StatusBadRequest, "limit must be an integer between 1 and 100")
			return
		}
		limit = parsed
	}

	offset := 0
	if raw := query.Get("offset"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			writeJSONError(w, http.StatusBadRequest, "offset must be a non-negative integer")
			return
		}
		offset = parsed
	}

	principal, _ := principalFromContext(r.Context())
	listed, err := s.jobs.ListJobs(r.Context(), jobs.ListFilter{
		ProjectID: principal.ProjectID,
		Queue:     queue,
		Status:    status,
		Limit:     limit,
		Offset:    offset,
	})
	if err != nil {
		s.logger.Error("failed to list jobs",
			"request_id", requestIDFromContext(r.Context()),
			"queue", queue,
			"status", status,
			"error", err,
		)
		writeJSONError(w, http.StatusInternalServerError, "failed to list jobs")
		return
	}
	if listed == nil {
		listed = []jobs.Job{}
	}

	writeJSON(w, http.StatusOK, struct {
		Jobs   []jobs.Job `json:"jobs"`
		Limit  int        `json:"limit"`
		Offset int        `json:"offset"`
	}{
		Jobs:   listed,
		Limit:  limit,
		Offset: offset,
	})
}

func (s *Server) handleListAttempts(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid job id")
		return
	}

	principal, _ := principalFromContext(r.Context())
	attempts, err := s.jobs.ListAttemptsForProject(r.Context(), principal.ProjectID, id)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "job not found")
			return
		}
		s.logger.Error("failed to list job attempts",
			"request_id", requestIDFromContext(r.Context()),
			"job_id", id,
			"error", err,
		)
		writeJSONError(w, http.StatusInternalServerError, "failed to retrieve job attempts")
		return
	}
	if attempts == nil {
		attempts = []jobs.Attempt{}
	}

	writeJSON(w, http.StatusOK, struct {
		Attempts []jobs.Attempt `json:"attempts"`
	}{Attempts: attempts})
}

func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid job id")
		return
	}
	principal, _ := principalFromContext(r.Context())
	job, err := s.jobs.CancelForProject(r.Context(), principal.ProjectID, id)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "job not found")
			return
		}
		if errors.Is(err, jobs.ErrNotCancelable) {
			writeJSONError(w, http.StatusConflict, "job cannot be canceled in its current state")
			return
		}
		s.logger.Error("failed to cancel job", "request_id", requestIDFromContext(r.Context()), "job_id", id, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to cancel job")
		return
	}
	writeJSON(w, http.StatusOK, job)
}

type queueConfigRequest struct {
	Name               string  `json:"name"` // accepted for echo-compatibility; the path name wins
	MaxConcurrency     *int    `json:"max_concurrency"`
	DefaultMaxAttempts *int    `json:"default_max_attempts"`
	RetryBaseDelay     *string `json:"retry_base_delay"`
	RetryMaxDelay      *string `json:"retry_max_delay"`
}

type queueConfigResponse struct {
	Name               string  `json:"name"`
	MaxConcurrency     *int    `json:"max_concurrency,omitempty"`
	DefaultMaxAttempts *int    `json:"default_max_attempts,omitempty"`
	RetryBaseDelay     *string `json:"retry_base_delay,omitempty"`
	RetryMaxDelay      *string `json:"retry_max_delay,omitempty"`
}

func toQueueConfigResponse(cfg jobs.QueueConfig) queueConfigResponse {
	resp := queueConfigResponse{Name: cfg.Name, MaxConcurrency: cfg.MaxConcurrency, DefaultMaxAttempts: cfg.DefaultMaxAttempts}
	if cfg.RetryBaseDelay != nil {
		s := cfg.RetryBaseDelay.String()
		resp.RetryBaseDelay = &s
	}
	if cfg.RetryMaxDelay != nil {
		s := cfg.RetryMaxDelay.String()
		resp.RetryMaxDelay = &s
	}
	return resp
}

func (s *Server) handleGetQueue(w http.ResponseWriter, r *http.Request) {
	name, err := jobs.NormalizeQueueName(chi.URLParam(r, "name"))
	if err != nil {
		msg := strings.TrimPrefix(err.Error(), jobs.ErrInvalidInput.Error()+": ")
		writeJSONError(w, http.StatusBadRequest, msg)
		return
	}
	principal, _ := principalFromContext(r.Context())
	cfg, err := s.jobs.GetQueueConfigForProject(r.Context(), principal.ProjectID, name)
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "queue not found")
			return
		}
		s.logger.Error("failed to get queue", "request_id", requestIDFromContext(r.Context()), "queue", name, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to retrieve queue")
		return
	}
	writeJSON(w, http.StatusOK, toQueueConfigResponse(cfg))
}

func (s *Server) handleUpdateQueue(w http.ResponseWriter, r *http.Request) {
	name, err := jobs.NormalizeQueueName(chi.URLParam(r, "name"))
	if err != nil {
		msg := strings.TrimPrefix(err.Error(), jobs.ErrInvalidInput.Error()+": ")
		writeJSONError(w, http.StatusBadRequest, msg)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxJobBodyBytes)
	var req queueConfigRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON request body")
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeJSONError(w, http.StatusBadRequest, "request body must contain a single JSON object")
		return
	}

	update := jobs.QueueConfigUpdate{MaxConcurrency: req.MaxConcurrency, DefaultMaxAttempts: req.DefaultMaxAttempts}
	if req.MaxConcurrency != nil && (*req.MaxConcurrency < 1 || *req.MaxConcurrency > 10000) {
		writeJSONError(w, http.StatusBadRequest, "max_concurrency must be between 1 and 10000")
		return
	}
	if req.DefaultMaxAttempts != nil && (*req.DefaultMaxAttempts < jobs.MinAttempts || *req.DefaultMaxAttempts > jobs.MaxAttempts) {
		writeJSONError(w, http.StatusBadRequest, "default_max_attempts must be between 1 and 20")
		return
	}
	parseDelay := func(raw *string, field string) (*int64, error) {
		if raw == nil {
			return nil, nil
		}
		d, err := time.ParseDuration(strings.TrimSpace(*raw))
		if err != nil || d <= 0 {
			return nil, err
		}
		ms := d.Milliseconds()
		if ms <= 0 {
			return nil, err
		}
		return &ms, nil
	}
	baseMs, err := parseDelay(req.RetryBaseDelay, "retry_base_delay")
	if err != nil || (req.RetryBaseDelay != nil && baseMs == nil) {
		writeJSONError(w, http.StatusBadRequest, "retry_base_delay must be a positive duration")
		return
	}
	maxMs, err := parseDelay(req.RetryMaxDelay, "retry_max_delay")
	if err != nil || (req.RetryMaxDelay != nil && maxMs == nil) {
		writeJSONError(w, http.StatusBadRequest, "retry_max_delay must be a positive duration")
		return
	}
	if baseMs != nil && maxMs != nil && *maxMs < *baseMs {
		writeJSONError(w, http.StatusBadRequest, "retry_max_delay must be greater than or equal to retry_base_delay")
		return
	}
	update.RetryBaseDelayMs = baseMs
	update.RetryMaxDelayMs = maxMs

	principal, _ := principalFromContext(r.Context())
	cfg, err := s.jobs.UpdateQueueConfigForProject(r.Context(), principal.ProjectID, name, update)
	if err != nil {
		if errors.Is(err, jobs.ErrQuotaExceeded) {
			writeQuotaExceeded(w, err)
			return
		}
		s.logger.Error("failed to update queue", "request_id", requestIDFromContext(r.Context()), "queue", name, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to update queue")
		return
	}
	writeJSON(w, http.StatusOK, toQueueConfigResponse(cfg))
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"failed to encode response"}`))
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func writeJSONError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{Error: message})
}

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.wroteHeader {
		return
	}
	r.status = status
	r.wroteHeader = true
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(p)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(requestIDHeader)
		if !isSafeRequestID(id) {
			id = generateRequestID()
		}

		w.Header().Set(requestIDHeader, id)
		ctx := context.WithValue(r.Context(), requestIDKey{}, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) accessLogMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		next.ServeHTTP(rec, r)

		s.logger.Info("http request",
			"request_id", requestIDFromContext(r.Context()),
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func (s *Server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("http handler panicked",
					"request_id", requestIDFromContext(r.Context()),
					"method", r.Method,
					"path", r.URL.Path,
					"panic", rec,
				)
				if sr, ok := w.(*statusRecorder); ok && sr.wroteHeader {
					return
				}
				writeJSONError(w, http.StatusInternalServerError, "internal server error")
			}
		}()

		next.ServeHTTP(w, r)
	})
}

func requestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

func isSafeRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

func generateRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// --- Authentication ---

func principalFromContext(ctx context.Context) (auth.Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(auth.Principal)
	return p, ok
}

func bearerToken(r *http.Request) string {
	header := r.Header.Get("Authorization")
	if len(header) < 8 || !strings.EqualFold(header[:7], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(header[7:])
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.authenticator == nil {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		token := bearerToken(r)
		principal, err := s.authenticator.Verify(r.Context(), token)
		if err != nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		ctx := context.WithValue(r.Context(), principalKey{}, principal)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) bootstrapMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.bootstrapToken == "" {
			writeJSONError(w, http.StatusNotFound, "route not found")
			return
		}
		provided := bearerToken(r)
		if subtle.ConstantTimeCompare([]byte(s.bootstrapToken), []byte(provided)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}

type createdKeyResponse struct {
	ID        string     `json:"id"`
	ProjectID string     `json:"project_id"`
	Name      string     `json:"name"`
	Prefix    string     `json:"prefix"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	APIKey    string     `json:"api_key"`
}

func toCreatedKeyResponse(created auth.CreatedKey) createdKeyResponse {
	return createdKeyResponse{
		ID:        created.APIKey.ID,
		ProjectID: created.APIKey.ProjectID,
		Name:      created.APIKey.Name,
		Prefix:    created.APIKey.Prefix,
		CreatedAt: created.APIKey.CreatedAt,
		ExpiresAt: created.APIKey.ExpiresAt,
		APIKey:    created.Plaintext,
	}
}

type createAPIKeyRequest struct {
	Name      string     `json:"name"`
	ExpiresAt *time.Time `json:"expires_at"`
}

func decodeAPIKeyRequest(w http.ResponseWriter, r *http.Request) (createAPIKeyRequest, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxJobBodyBytes)
	var req createAPIKeyRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON request body")
		return req, false
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeJSONError(w, http.StatusBadRequest, "request body must contain a single JSON object")
		return req, false
	}
	if _, err := auth.NormalizeKeyName(req.Name); err != nil {
		msg := strings.TrimPrefix(err.Error(), auth.ErrInvalidInput.Error()+": ")
		writeJSONError(w, http.StatusBadRequest, msg)
		return req, false
	}
	return req, true
}

func (s *Server) handleCreateAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keys == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "api key management unavailable")
		return
	}
	req, ok := decodeAPIKeyRequest(w, r)
	if !ok {
		return
	}
	principal, _ := principalFromContext(r.Context())
	created, err := s.keys.CreateAPIKey(r.Context(), principal.ProjectID, req.Name, req.ExpiresAt)
	if err != nil {
		if errors.Is(err, auth.ErrQuotaExceeded) {
			writeQuotaExceeded(w, err)
			return
		}
		s.logger.Error("failed to create api key", "request_id", requestIDFromContext(r.Context()), "project_id", principal.ProjectID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to create api key")
		return
	}
	writeJSON(w, http.StatusCreated, toCreatedKeyResponse(created))
}

func (s *Server) handleListAPIKeys(w http.ResponseWriter, r *http.Request) {
	if s.keys == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "api key management unavailable")
		return
	}
	principal, _ := principalFromContext(r.Context())
	keys, err := s.keys.ListAPIKeys(r.Context(), principal.ProjectID)
	if err != nil {
		s.logger.Error("failed to list api keys", "request_id", requestIDFromContext(r.Context()), "project_id", principal.ProjectID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list api keys")
		return
	}
	if keys == nil {
		keys = []auth.APIKey{}
	}
	writeJSON(w, http.StatusOK, struct {
		APIKeys []auth.APIKey `json:"api_keys"`
	}{APIKeys: keys})
}

func (s *Server) handleRevokeAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keys == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "api key management unavailable")
		return
	}
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid api key id")
		return
	}
	principal, _ := principalFromContext(r.Context())
	if err := s.keys.RevokeAPIKey(r.Context(), principal.ProjectID, id); err != nil {
		if errors.Is(err, auth.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "api key not found")
			return
		}
		s.logger.Error("failed to revoke api key", "request_id", requestIDFromContext(r.Context()), "project_id", principal.ProjectID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to revoke api key")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "revoked": true})
}

func (s *Server) handleRotateAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keys == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "api key management unavailable")
		return
	}
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid api key id")
		return
	}
	var req createAPIKeyRequest
	if r.ContentLength != 0 {
		var ok bool
		req, ok = decodeAPIKeyRequest(w, r)
		if !ok {
			return
		}
	}
	principal, _ := principalFromContext(r.Context())
	created, err := s.keys.RotateAPIKey(r.Context(), principal.ProjectID, id, req.ExpiresAt)
	if err != nil {
		if errors.Is(err, auth.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "api key not found")
			return
		}
		if errors.Is(err, auth.ErrInvalidKey) {
			writeJSONError(w, http.StatusConflict, "api key is already revoked")
			return
		}
		if errors.Is(err, auth.ErrQuotaExceeded) {
			writeQuotaExceeded(w, err)
			return
		}
		s.logger.Error("failed to rotate api key", "request_id", requestIDFromContext(r.Context()), "project_id", principal.ProjectID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to rotate api key")
		return
	}
	writeJSON(w, http.StatusCreated, toCreatedKeyResponse(created))
}

func (s *Server) handleCreateProject(w http.ResponseWriter, r *http.Request) {
	if s.keys == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "project provisioning unavailable")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxJobBodyBytes)
	var req struct {
		Name string `json:"name"`
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON request body")
		return
	}
	name, err := auth.NormalizeProjectName(req.Name)
	if err != nil {
		msg := strings.TrimPrefix(err.Error(), auth.ErrInvalidInput.Error()+": ")
		writeJSONError(w, http.StatusBadRequest, msg)
		return
	}
	project, err := s.keys.CreateProject(r.Context(), name)
	if err != nil {
		if errors.Is(err, auth.ErrProjectExists) {
			writeJSONError(w, http.StatusConflict, "project already exists")
			return
		}
		s.logger.Error("failed to create project", "request_id", requestIDFromContext(r.Context()), "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to create project")
		return
	}
	writeJSON(w, http.StatusCreated, project)
}

func (s *Server) handleAdminCreateAPIKey(w http.ResponseWriter, r *http.Request) {
	if s.keys == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "api key provisioning unavailable")
		return
	}
	projectID := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(projectID) {
		writeJSONError(w, http.StatusBadRequest, "invalid project id")
		return
	}
	req, ok := decodeAPIKeyRequest(w, r)
	if !ok {
		return
	}
	created, err := s.keys.CreateAPIKey(r.Context(), projectID, req.Name, req.ExpiresAt)
	if err != nil {
		if errors.Is(err, auth.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "project not found")
			return
		}
		if errors.Is(err, auth.ErrQuotaExceeded) {
			writeQuotaExceeded(w, err)
			return
		}
		s.logger.Error("failed to create api key (admin)", "request_id", requestIDFromContext(r.Context()), "project_id", projectID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to create api key")
		return
	}
	writeJSON(w, http.StatusCreated, toCreatedKeyResponse(created))
}

// --- Rate limiting ---
//
// Two independent fixed-window buckets guard /v1: a per-IP bucket applied
// before authentication (so unauthenticated floods are throttled too) and
// a per-project bucket applied after authentication. Redis failures fail
// open (request allowed, structured warning logged); Postgres quotas
// remain authoritative for resource protection.

// applyRateLimit checks one bucket. It returns false when the request must
// be rejected (429 already written). Headers are set for both outcomes.
func (s *Server) applyRateLimit(w http.ResponseWriter, r *http.Request, bucket string) bool {
	if s.limiter == nil || s.rateLimitRequests <= 0 || s.rateLimitWindow <= 0 {
		return true
	}
	result, err := s.limiter.AllowRateLimit(r.Context(), bucket, s.rateLimitRequests, s.rateLimitWindow)
	if err != nil {
		s.logger.Warn("rate limiter unavailable; failing open",
			"request_id", requestIDFromContext(r.Context()),
			"bucket_kind", strings.SplitN(bucket, ":", 2)[0],
			"error", err,
		)
		return true
	}
	w.Header().Set("X-RateLimit-Limit", strconv.Itoa(result.Limit))
	w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(result.Remaining))
	w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(result.ResetUnix, 10))
	if !result.Allowed {
		retryAfter := int(result.RetryAfter.Seconds())
		if result.RetryAfter > 0 && retryAfter < 1 {
			retryAfter = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		writeJSONErrorWithCode(w, http.StatusTooManyRequests, "rate limit exceeded", "rate_limited")
		return false
	}
	return true
}

func (s *Server) ipRateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.applyRateLimit(w, r, "ip:"+s.clientIP(r)) {
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) projectRateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := principalFromContext(r.Context())
		if !ok {
			next.ServeHTTP(w, r)
			return
		}
		if !s.applyRateLimit(w, r, "project:"+principal.ProjectID) {
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSONErrorWithCode(w http.ResponseWriter, status int, message, code string) {
	writeJSON(w, status, struct {
		Error string `json:"error"`
		Code  string `json:"code,omitempty"`
	}{Error: message, Code: code})
}

func writeQuotaExceeded(w http.ResponseWriter, err error) {
	writeJSONErrorWithCode(w, http.StatusTooManyRequests, err.Error(), "quota_exceeded")
}

func (s *Server) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.metrics == nil {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			s.metrics.ObserveHTTP(r.Method, rec.status, time.Since(start))
		}()
		next.ServeHTTP(rec, r)
	})
}

type scheduleCreateRequest struct {
	Cron        string          `json:"cron"`
	Queue       string          `json:"queue"`
	TaskName    string          `json:"task_name"`
	Payload     json.RawMessage `json:"payload"`
	Priority    *int            `json:"priority"`
	MaxAttempts *int            `json:"max_attempts"`
	Enabled     *bool           `json:"enabled"`
}

type scheduleUpdateRequest struct {
	Cron        *string         `json:"cron"`
	Queue       *string         `json:"queue"`
	TaskName    *string         `json:"task_name"`
	Payload     json.RawMessage `json:"payload"`
	Priority    *int            `json:"priority"`
	MaxAttempts *int            `json:"max_attempts"`
}

func decodeStrictJSONBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxJobBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSONError(w, http.StatusBadRequest, "request body exceeds 1 MiB limit")
			return false
		}
		writeJSONError(w, http.StatusBadRequest, "invalid JSON request body")
		return false
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeJSONError(w, http.StatusBadRequest, "request body must contain a single JSON object")
		return false
	}
	return true
}

func parseSchedulePagination(r *http.Request) (limit, offset int, message string) {
	limit = defaultListLimit
	if raw := r.URL.Query().Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > maxListLimit {
			return 0, 0, "limit must be an integer between 1 and 100"
		}
		limit = parsed
	}
	if raw := r.URL.Query().Get("offset"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			return 0, 0, "offset must be a non-negative integer"
		}
		offset = parsed
	}
	return limit, offset, ""
}

func writeScheduleInputError(w http.ResponseWriter, err error) {
	msg := strings.TrimPrefix(err.Error(), relayschedule.ErrInvalidInput.Error()+": ")
	writeJSONError(w, http.StatusBadRequest, msg)
}

func (s *Server) handleCreateSchedule(w http.ResponseWriter, r *http.Request) {
	if s.schedules == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "schedule management unavailable")
		return
	}
	var req scheduleCreateRequest
	if !decodeStrictJSONBody(w, r, &req) {
		return
	}
	principal, _ := principalFromContext(r.Context())
	created, err := s.schedules.Create(r.Context(), relayschedule.CreateInput{
		ProjectID:   principal.ProjectID,
		Cron:        req.Cron,
		Queue:       req.Queue,
		TaskName:    req.TaskName,
		Payload:     req.Payload,
		Priority:    req.Priority,
		MaxAttempts: req.MaxAttempts,
		Enabled:     req.Enabled,
	})
	if err != nil {
		if errors.Is(err, relayschedule.ErrInvalidInput) {
			writeScheduleInputError(w, err)
			return
		}
		if errors.Is(err, relayschedule.ErrQuotaExceeded) {
			writeQuotaExceeded(w, err)
			return
		}
		if errors.Is(err, relayschedule.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "project not found")
			return
		}
		s.logger.Error("failed to create schedule", "request_id", requestIDFromContext(r.Context()), "project_id", principal.ProjectID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to create schedule")
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleGetSchedule(w http.ResponseWriter, r *http.Request) {
	if s.schedules == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "schedule management unavailable")
		return
	}
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid schedule id")
		return
	}
	principal, _ := principalFromContext(r.Context())
	found, err := s.schedules.GetForProject(r.Context(), principal.ProjectID, id)
	if err != nil {
		if errors.Is(err, relayschedule.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "schedule not found")
			return
		}
		s.logger.Error("failed to get schedule", "request_id", requestIDFromContext(r.Context()), "schedule_id", id, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to retrieve schedule")
		return
	}
	writeJSON(w, http.StatusOK, found)
}

func (s *Server) handleListSchedules(w http.ResponseWriter, r *http.Request) {
	if s.schedules == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "schedule management unavailable")
		return
	}
	limit, offset, msg := parseSchedulePagination(r)
	if msg != "" {
		writeJSONError(w, http.StatusBadRequest, msg)
		return
	}
	principal, _ := principalFromContext(r.Context())
	listed, err := s.schedules.ListForProject(r.Context(), principal.ProjectID, limit, offset)
	if err != nil {
		s.logger.Error("failed to list schedules", "request_id", requestIDFromContext(r.Context()), "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list schedules")
		return
	}
	if listed == nil {
		listed = []relayschedule.Schedule{}
	}
	writeJSON(w, http.StatusOK, struct {
		Schedules []relayschedule.Schedule `json:"schedules"`
		Limit     int                      `json:"limit"`
		Offset    int                      `json:"offset"`
	}{Schedules: listed, Limit: limit, Offset: offset})
}

func (s *Server) handleUpdateSchedule(w http.ResponseWriter, r *http.Request) {
	if s.schedules == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "schedule management unavailable")
		return
	}
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid schedule id")
		return
	}
	var req scheduleUpdateRequest
	if !decodeStrictJSONBody(w, r, &req) {
		return
	}
	principal, _ := principalFromContext(r.Context())
	var payload *json.RawMessage
	if req.Payload != nil {
		p := req.Payload
		payload = &p
	}
	updated, err := s.schedules.UpdateForProject(r.Context(), principal.ProjectID, id, relayschedule.UpdateInput{
		Cron:        req.Cron,
		Queue:       req.Queue,
		TaskName:    req.TaskName,
		Payload:     payload,
		Priority:    req.Priority,
		MaxAttempts: req.MaxAttempts,
	})
	if err != nil {
		if errors.Is(err, relayschedule.ErrInvalidInput) {
			writeScheduleInputError(w, err)
			return
		}
		if errors.Is(err, relayschedule.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "schedule not found")
			return
		}
		s.logger.Error("failed to update schedule", "request_id", requestIDFromContext(r.Context()), "schedule_id", id, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to update schedule")
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handlePauseSchedule(w http.ResponseWriter, r *http.Request) {
	if s.schedules == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "schedule management unavailable")
		return
	}
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid schedule id")
		return
	}
	principal, _ := principalFromContext(r.Context())
	paused, err := s.schedules.PauseForProject(r.Context(), principal.ProjectID, id)
	if err != nil {
		if errors.Is(err, relayschedule.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "schedule not found")
			return
		}
		s.logger.Error("failed to pause schedule", "request_id", requestIDFromContext(r.Context()), "schedule_id", id, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to pause schedule")
		return
	}
	writeJSON(w, http.StatusOK, paused)
}

func (s *Server) handleResumeSchedule(w http.ResponseWriter, r *http.Request) {
	if s.schedules == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "schedule management unavailable")
		return
	}
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid schedule id")
		return
	}
	principal, _ := principalFromContext(r.Context())
	resumed, err := s.schedules.ResumeForProject(r.Context(), principal.ProjectID, id)
	if err != nil {
		if errors.Is(err, relayschedule.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "schedule not found")
			return
		}
		if errors.Is(err, relayschedule.ErrInvalidInput) {
			writeScheduleInputError(w, err)
			return
		}
		s.logger.Error("failed to resume schedule", "request_id", requestIDFromContext(r.Context()), "schedule_id", id, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to resume schedule")
		return
	}
	writeJSON(w, http.StatusOK, resumed)
}

func (s *Server) handleDeleteSchedule(w http.ResponseWriter, r *http.Request) {
	if s.schedules == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "schedule management unavailable")
		return
	}
	id := chi.URLParam(r, "id")
	if !jobs.IsValidUUID(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid schedule id")
		return
	}
	principal, _ := principalFromContext(r.Context())
	err := s.schedules.DeleteForProject(r.Context(), principal.ProjectID, id)
	if err != nil {
		if errors.Is(err, relayschedule.ErrNotFound) {
			writeJSONError(w, http.StatusNotFound, "schedule not found")
			return
		}
		s.logger.Error("failed to delete schedule", "request_id", requestIDFromContext(r.Context()), "schedule_id", id, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to delete schedule")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
