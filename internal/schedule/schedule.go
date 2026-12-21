// Package schedule manages recurring cron-based jobs. Schedules are durable
// PostgreSQL records; the scheduler materializes due occurrences into normal
// jobs through the transactional outbox. It never executes jobs itself.
package schedule

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/theakinwande/relay/internal/jobs"
)

const (
	MaxCronLen = 128
	// MaxCorrelationIDLen matches jobs.MaxCorrelationIDLen.
	MaxCorrelationIDLen = 128
)

var (
	ErrNotFound      = errors.New("schedule not found")
	ErrInvalidInput  = errors.New("invalid schedule input")
	ErrQuotaExceeded = errors.New("project quota exceeded")
)

// Schedule is a recurring job definition. Scheduling is evaluated in UTC.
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

// Occurrence is the durable record of one schedule occurrence and the job it
// created. The unique (schedule_id, scheduled_for) constraint is the final
// duplicate protection across scheduler instances and restarts.
type Occurrence struct {
	ID           string    `json:"id"`
	ScheduleID   string    `json:"schedule_id"`
	ProjectID    string    `json:"project_id"`
	ScheduledFor time.Time `json:"scheduled_for"`
	JobID        *string   `json:"job_id,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

// CreateInput holds validated-by-caller raw schedule fields.
type CreateInput struct {
	ProjectID   string
	Cron        string
	Queue       string
	TaskName    string
	Payload     json.RawMessage
	Priority    *int
	MaxAttempts *int
	Enabled     *bool
}

// UpdateInput holds partial schedule updates; nil fields are left unchanged.
type UpdateInput struct {
	Cron        *string
	Queue       *string
	TaskName    *string
	Payload     *json.RawMessage
	Priority    *int
	MaxAttempts *int
}

// parseCronUTC parses a cron expression and forces UTC evaluation. The
// robfig/cron parser otherwise accepts TZ=/CRON_TZ= prefixes (and panics on a
// bare prefix without a trailing space), so those are rejected before parsing
// to preserve the UTC-only schedule contract.
func parseCronUTC(expr string) (cron.Schedule, error) {
	trimmed := strings.TrimSpace(expr)
	upper := strings.ToUpper(trimmed)
	if strings.HasPrefix(upper, "TZ=") || strings.HasPrefix(upper, "CRON_TZ=") {
		return nil, fmt.Errorf("%w: timezone prefixes are not supported; cron is evaluated in UTC", ErrInvalidInput)
	}
	sched, err := cron.ParseStandard(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid cron expression", ErrInvalidInput)
	}
	if spec, ok := sched.(*cron.SpecSchedule); ok {
		spec.Location = time.UTC
	}
	return sched, nil
}

// NormalizeCron validates and trims a cron expression. Supported syntax is
// robfig/cron's standard 5-field UTC syntax plus descriptors such as
// @hourly, @daily, @midnight, and @every <duration>. Timezone prefixes are
// rejected because schedules are always evaluated in UTC.
func NormalizeCron(raw string) (string, error) {
	expr := strings.TrimSpace(raw)
	if expr == "" || len(expr) > MaxCronLen {
		return "", fmt.Errorf("%w: cron must be between 1 and %d characters", ErrInvalidInput, MaxCronLen)
	}
	if strings.ContainsAny(expr, "\x00\n\r\t") {
		return "", fmt.Errorf("%w: cron must not contain control characters", ErrInvalidInput)
	}
	if _, err := parseCronUTC(expr); err != nil {
		return "", err
	}
	return expr, nil
}

// NextRun returns the first occurrence strictly after from, in UTC. Both
// input and result are truncated to whole seconds for stable occurrence keys.
func NextRun(expr string, from time.Time) (time.Time, error) {
	sched, err := parseCronUTC(expr)
	if err != nil {
		return time.Time{}, err
	}
	from = from.UTC().Truncate(time.Second)
	next := sched.Next(from)
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("%w: cron expression has no upcoming run", ErrInvalidInput)
	}
	return next.UTC().Truncate(time.Second), nil
}

func validateJobFields(queue, taskName string, payload json.RawMessage, priority, maxAttempts *int) (jobs.CreateInput, error) {
	req := jobs.CreateRequest{
		Queue:       queue,
		TaskName:    taskName,
		Payload:     payload,
		Priority:    priority,
		MaxAttempts: maxAttempts,
	}
	input, err := req.Validate()
	if err != nil {
		msg := strings.TrimPrefix(err.Error(), jobs.ErrInvalidInput.Error()+": ")
		return jobs.CreateInput{}, fmt.Errorf("%w: %s", ErrInvalidInput, msg)
	}
	if input.MaxAttempts == 0 {
		input.MaxAttempts = jobs.DefaultMaxAttempts
	}
	return input, nil
}

// DeterministicIdempotencyKey derives the job idempotency key for an
// occurrence. Re-running the same occurrence can never create a second job.
func DeterministicIdempotencyKey(scheduleID string, scheduledFor time.Time) string {
	return "schedule:" + scheduleID + ":" + scheduledFor.UTC().Format(time.RFC3339)
}

// DeterministicCorrelationID derives the correlation ID stored on jobs
// generated from an occurrence so scheduler logs and worker logs line up.
func DeterministicCorrelationID(scheduleID string, scheduledFor time.Time) string {
	id := "schedule:" + scheduleID + ":" + scheduledFor.UTC().Format(time.RFC3339)
	if len(id) > MaxCorrelationIDLen {
		id = id[:MaxCorrelationIDLen]
	}
	return id
}
