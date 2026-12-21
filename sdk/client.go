// Package relayclient is the Go SDK for the Relay job processing API.
//
//	client, err := relayclient.NewClient(relayclient.Config{
//		BaseURL: "http://localhost:8080",
//		APIKey:  os.Getenv("RELAY_API_KEY"),
//	})
//	job, err := client.SubmitJob(ctx, relayclient.SubmitJobRequest{
//		Queue: "emails", TaskName: "send_welcome",
//		Payload: json.RawMessage(`{"email":"dev@example.com"}`),
//	})
package relayclient

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const defaultTimeout = 10 * time.Second
const maxResponseBytes = 1 << 20

type Status string

const (
	StatusPending    Status = "pending"
	StatusScheduled  Status = "scheduled"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	StatusDead       Status = "dead"
	StatusCanceled   Status = "canceled"
)

type Job struct {
	ID             string          `json:"id"`
	ProjectID      string          `json:"project_id"`
	Queue          string          `json:"queue"`
	TaskName       string          `json:"task_name"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	Priority       int             `json:"priority"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	ScheduledAt    *time.Time      `json:"scheduled_at,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	CorrelationID  string          `json:"correlation_id,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
	CanceledAt     *time.Time      `json:"canceled_at,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

type Attempt struct {
	AttemptNumber int        `json:"attempt_number"`
	Status        string     `json:"status"`
	ErrorMessage  *string    `json:"error_message"`
	StartedAt     time.Time  `json:"started_at"`
	FinishedAt    *time.Time `json:"finished_at"`
	CreatedAt     time.Time  `json:"created_at"`
}

// Duration marshals as a Go duration string (e.g. "200ms") to match the API.
type Duration struct {
	time.Duration
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.Duration.String())
}

func (d *Duration) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = parsed
	return nil
}

type QueueConfig struct {
	Name               string    `json:"name,omitempty"`
	MaxConcurrency     *int      `json:"max_concurrency,omitempty"`
	DefaultMaxAttempts *int      `json:"default_max_attempts,omitempty"`
	RetryBaseDelay     *Duration `json:"retry_base_delay,omitempty"`
	RetryMaxDelay      *Duration `json:"retry_max_delay,omitempty"`
}

type SubmitJobRequest struct {
	Queue          string          `json:"queue"`
	TaskName       string          `json:"task_name"`
	Payload        json.RawMessage `json:"payload"`
	Priority       *int            `json:"priority,omitempty"`
	MaxAttempts    *int            `json:"max_attempts,omitempty"`
	ScheduledAt    *time.Time      `json:"scheduled_at,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
}

func Int(v int) *int { return &v }

type ListJobsOptions struct {
	Queue  string
	Status Status
	Limit  int
	Offset int
}

type ListJobsResponse struct {
	Jobs   []Job `json:"jobs"`
	Limit  int   `json:"limit"`
	Offset int   `json:"offset"`
}

// Schedule is a recurring cron-based job definition evaluated in UTC.
type Schedule struct {
	ID          string          `json:"id"`
	ProjectID   string          `json:"project_id"`
	Cron        string          `json:"cron"`
	Queue       string          `json:"queue"`
	TaskName    string          `json:"task_name"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	MaxAttempts int             `json:"max_attempts"`
	Enabled     bool            `json:"enabled"`
	NextRunAt   *time.Time      `json:"next_run_at,omitempty"`
	LastRunAt   *time.Time      `json:"last_run_at,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

type CreateScheduleRequest struct {
	Cron        string          `json:"cron"`
	Queue       string          `json:"queue"`
	TaskName    string          `json:"task_name"`
	Payload     json.RawMessage `json:"payload"`
	Priority    *int            `json:"priority,omitempty"`
	MaxAttempts *int            `json:"max_attempts,omitempty"`
	Enabled     *bool           `json:"enabled,omitempty"`
}

type UpdateScheduleRequest struct {
	Cron        *string          `json:"cron,omitempty"`
	Queue       *string          `json:"queue,omitempty"`
	TaskName    *string          `json:"task_name,omitempty"`
	Payload     *json.RawMessage `json:"payload,omitempty"`
	Priority    *int             `json:"priority,omitempty"`
	MaxAttempts *int             `json:"max_attempts,omitempty"`
}

type ListSchedulesOptions struct {
	Limit  int
	Offset int
}

type ListSchedulesResponse struct {
	Schedules []Schedule `json:"schedules"`
	Limit     int        `json:"limit"`
	Offset    int        `json:"offset"`
}

// Error is returned for non-2xx API responses.
type Error struct {
	StatusCode int
	Message    string
	// Code is the machine-readable error code ("rate_limited",
	// "quota_exceeded", ...) when the API provides one.
	Code       string
	RequestID  string
	RetryAfter time.Duration
}

func (e *Error) Error() string {
	return fmt.Sprintf("relay api error: status %d: %s (request_id=%s)", e.StatusCode, e.Message, e.RequestID)
}

func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.StatusCode == http.StatusNotFound
}
func IsUnauthorized(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.StatusCode == http.StatusUnauthorized
}
func IsConflict(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.StatusCode == http.StatusConflict
}
func IsBadRequest(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.StatusCode == http.StatusBadRequest
}
func IsRateLimited(err error) bool {
	var e *Error
	return errors.As(err, &e) && (e.Code == "rate_limited" || (e.StatusCode == http.StatusTooManyRequests && e.Code != "quota_exceeded"))
}
func IsQuotaExceeded(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == "quota_exceeded"
}

// RetryPolicy optionally enables automatic retries on HTTP 429 responses.
// Retries are disabled by default. Even when enabled, job submissions are
// retried only when the request carries an idempotency key.
type RetryPolicy struct {
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

type Config struct {
	BaseURL    string
	APIKey     string
	Timeout    time.Duration
	HTTPClient *http.Client
	Retry      *RetryPolicy
}

type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
	retry      *RetryPolicy
}

func NewClient(cfg Config) (*Client, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		return nil, errors.New("relayclient: BaseURL is required")
	}
	parsed, err := url.Parse(base)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("relayclient: invalid BaseURL %q", cfg.BaseURL)
	}
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, errors.New("relayclient: APIKey is required")
	}
	timeout := cfg.Timeout
	if timeout < 0 {
		return nil, errors.New("relayclient: Timeout must not be negative")
	}
	hc := cfg.HTTPClient
	if hc == nil {
		if timeout == 0 {
			timeout = defaultTimeout
		}
		hc = &http.Client{Timeout: timeout}
	}
	return &Client{baseURL: base, apiKey: cfg.APIKey, httpClient: hc, retry: cfg.Retry}, nil
}

func (c *Client) SubmitJob(ctx context.Context, req SubmitJobRequest) (Job, bool, error) {
	var job Job
	// Submissions are retried only with an idempotency key, so a retry
	// cannot create a duplicate job.
	created, err := c.doRetryable(ctx, http.MethodPost, "/v1/jobs", req, &job, req.IdempotencyKey != "")
	return job, created == http.StatusCreated, err
}

func (c *Client) GetJob(ctx context.Context, id string) (Job, error) {
	var job Job
	_, err := c.doRetryable(ctx, http.MethodGet, "/v1/jobs/"+url.PathEscape(id), nil, &job, true)
	return job, err
}

func (c *Client) ListJobs(ctx context.Context, opts ListJobsOptions) (ListJobsResponse, error) {
	query := url.Values{}
	if opts.Queue != "" {
		query.Set("queue", opts.Queue)
	}
	if opts.Status != "" {
		query.Set("status", string(opts.Status))
	}
	if opts.Limit != 0 {
		query.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Offset != 0 {
		query.Set("offset", strconv.Itoa(opts.Offset))
	}
	path := "/v1/jobs"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp ListJobsResponse
	_, err := c.doRetryable(ctx, http.MethodGet, path, nil, &resp, true)
	return resp, err
}

func (c *Client) CancelJob(ctx context.Context, id string) (Job, error) {
	var job Job
	_, err := c.doRetryable(ctx, http.MethodPost, "/v1/jobs/"+url.PathEscape(id)+"/cancel", nil, &job, true)
	return job, err
}

func (c *Client) ListAttempts(ctx context.Context, id string) ([]Attempt, error) {
	var resp struct {
		Attempts []Attempt `json:"attempts"`
	}
	_, err := c.doRetryable(ctx, http.MethodGet, "/v1/jobs/"+url.PathEscape(id)+"/attempts", nil, &resp, true)
	if err != nil {
		return nil, err
	}
	return resp.Attempts, nil
}

func (c *Client) GetQueue(ctx context.Context, name string) (QueueConfig, error) {
	var cfg QueueConfig
	_, err := c.doRetryable(ctx, http.MethodGet, "/v1/queues/"+url.PathEscape(name), nil, &cfg, true)
	return cfg, err
}

func (c *Client) UpdateQueue(ctx context.Context, name string, cfg QueueConfig) (QueueConfig, error) {
	var out QueueConfig
	_, err := c.doRetryable(ctx, http.MethodPut, "/v1/queues/"+url.PathEscape(name), cfg, &out, true)
	return out, err
}

func (c *Client) CreateSchedule(ctx context.Context, req CreateScheduleRequest) (Schedule, error) {
	var out Schedule
	_, err := c.doRetryable(ctx, http.MethodPost, "/v1/schedules", req, &out, true)
	return out, err
}

func (c *Client) GetSchedule(ctx context.Context, id string) (Schedule, error) {
	var out Schedule
	_, err := c.doRetryable(ctx, http.MethodGet, "/v1/schedules/"+url.PathEscape(id), nil, &out, true)
	return out, err
}

func (c *Client) ListSchedules(ctx context.Context, opts ListSchedulesOptions) (ListSchedulesResponse, error) {
	query := url.Values{}
	if opts.Limit != 0 {
		query.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.Offset != 0 {
		query.Set("offset", strconv.Itoa(opts.Offset))
	}
	path := "/v1/schedules"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var out ListSchedulesResponse
	_, err := c.doRetryable(ctx, http.MethodGet, path, nil, &out, true)
	return out, err
}

func (c *Client) UpdateSchedule(ctx context.Context, id string, req UpdateScheduleRequest) (Schedule, error) {
	var out Schedule
	_, err := c.doRetryable(ctx, http.MethodPut, "/v1/schedules/"+url.PathEscape(id), req, &out, true)
	return out, err
}

func (c *Client) PauseSchedule(ctx context.Context, id string) (Schedule, error) {
	var out Schedule
	_, err := c.doRetryable(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(id)+"/pause", nil, &out, true)
	return out, err
}

func (c *Client) ResumeSchedule(ctx context.Context, id string) (Schedule, error) {
	var out Schedule
	_, err := c.doRetryable(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(id)+"/resume", nil, &out, true)
	return out, err
}

func (c *Client) DeleteSchedule(ctx context.Context, id string) error {
	_, err := c.doRetryable(ctx, http.MethodDelete, "/v1/schedules/"+url.PathEscape(id), nil, nil, true)
	return err
}

// doRetryable executes the request, retrying rate-limited HTTP 429 responses
// only when retryable is true, a RetryPolicy is configured, and attempts
// remain. Quota-exceeded responses are never retried because waiting for a
// project's resources to drain is not something an automatic retry can fix.
// Waits honor Retry-After, capped by the policy MaxDelay when set, and abort
// promptly when the context is canceled.
//
// Every logical call sends an X-Request-ID header (stable across retries so
// server logs and responses can be correlated with one client operation).
func (c *Client) doRetryable(ctx context.Context, method, path string, body any, target any, retryable bool) (int, error) {
	var bodyBytes []byte
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("relayclient: encode request: %w", err)
		}
		bodyBytes = data
	}
	requestID := newRequestID()
	attempt := 0
	for {
		status, err := c.doOnce(ctx, method, path, bodyBytes, target, requestID)
		if err == nil {
			return status, nil
		}
		var apiErr *Error
		if !retryable || c.retry == nil || c.retry.MaxRetries <= 0 || attempt >= c.retry.MaxRetries ||
			!errors.As(err, &apiErr) || !shouldRetryAPIError(apiErr) {
			return status, err
		}
		attempt++
		wait := apiErr.RetryAfter
		if wait <= 0 {
			base := c.retry.BaseDelay
			if base <= 0 {
				base = 100 * time.Millisecond
			}
			wait = base << (attempt - 1)
		}
		if c.retry.MaxDelay > 0 && wait > c.retry.MaxDelay {
			wait = c.retry.MaxDelay
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return status, fmt.Errorf("relayclient: retry wait: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

// shouldRetryAPIError reports whether an API error is a retryable rate-limit
// response. HTTP 429 is shared with project quota errors, which must not be
// retried automatically.
func shouldRetryAPIError(err *Error) bool {
	if err == nil || err.StatusCode != http.StatusTooManyRequests {
		return false
	}
	if err.Code == "quota_exceeded" {
		return false
	}
	return err.Code == "rate_limited" || err.Code == ""
}

func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func parseRetryAfter(header string) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	if secs, err := strconv.Atoi(header); err == nil {
		if secs < 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(header); err == nil {
		d := time.Until(t)
		if d < 0 {
			return 0
		}
		return d
	}
	return 0
}

func (c *Client) doOnce(ctx context.Context, method, path string, bodyBytes []byte, target any, requestID string) (int, error) {
	var reader io.Reader
	if bodyBytes != nil {
		reader = bytes.NewReader(bodyBytes)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return 0, fmt.Errorf("relayclient: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Accept", "application/json")
	if requestID != "" {
		req.Header.Set("X-Request-ID", requestID)
	}
	if bodyBytes != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("relayclient: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return resp.StatusCode, fmt.Errorf("relayclient: read response: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		apiErr := &Error{StatusCode: resp.StatusCode, Message: strings.TrimSpace(string(data)), RequestID: resp.Header.Get("X-Request-Id"), RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"))}
		var payload struct {
			Error string `json:"error"`
			Code  string `json:"code"`
		}
		if json.Unmarshal(data, &payload) == nil && payload.Error != "" {
			apiErr.Message = payload.Error
			apiErr.Code = payload.Code
		}
		if apiErr.Message == "" {
			apiErr.Message = http.StatusText(resp.StatusCode)
		}
		return resp.StatusCode, apiErr
	}
	if target != nil && len(data) > 0 {
		if err := json.Unmarshal(data, target); err != nil {
			return resp.StatusCode, fmt.Errorf("relayclient: decode response: %w", err)
		}
	}
	return resp.StatusCode, nil
}
