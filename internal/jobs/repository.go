package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"relay/internal/outbox"
)

type Repository struct {
	pool *pgxpool.Pool
}

type Claim struct {
	Job           Job
	AttemptNumber int
}

var (
	ErrNotRunnable      = errors.New("job is not runnable")
	ErrAttemptNotActive = errors.New("job attempt is no longer active")
)

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

func (r *Repository) Create(ctx context.Context, input CreateInput) (Job, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Job{}, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	queueID, err := ensureQueue(ctx, tx, input.Queue)
	if err != nil {
		return Job{}, err
	}

	const insertJobQuery = `
		INSERT INTO jobs (queue_id, task_name, payload, status, priority, attempts, max_attempts)
		VALUES ($1, $2, $3, $4, $5, 0, $6)
		RETURNING id, task_name, payload, status, priority, attempts, max_attempts, created_at, updated_at
	`

	var job Job
	var status string
	err = tx.QueryRow(
		ctx,
		insertJobQuery,
		queueID,
		input.TaskName,
		[]byte(input.Payload),
		string(StatusPending),
		input.Priority,
		input.MaxAttempts,
	).Scan(
		&job.ID,
		&job.TaskName,
		&job.Payload,
		&status,
		&job.Priority,
		&job.Attempts,
		&job.MaxAttempts,
		&job.CreatedAt,
		&job.UpdatedAt,
	)
	if err != nil {
		return Job{}, fmt.Errorf("insert job: %w", err)
	}

	if err := insertDispatchEvent(ctx, tx, job.ID); err != nil {
		return Job{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return Job{}, fmt.Errorf("commit transaction: %w", err)
	}

	job.Queue = input.Queue
	job.Status = Status(status)
	job.CreatedAt = job.CreatedAt.UTC()
	job.UpdatedAt = job.UpdatedAt.UTC()
	return job, nil
}

func (r *Repository) GetByID(ctx context.Context, id string) (Job, error) {
	const selectJobQuery = `
		SELECT j.id, q.name, j.task_name, j.payload, j.status, j.priority, j.attempts, j.max_attempts, j.created_at, j.updated_at
		FROM jobs j
		JOIN queues q ON q.id = j.queue_id
		WHERE j.id = $1
	`

	var job Job
	var status string
	err := r.pool.QueryRow(ctx, selectJobQuery, id).Scan(
		&job.ID,
		&job.Queue,
		&job.TaskName,
		&job.Payload,
		&status,
		&job.Priority,
		&job.Attempts,
		&job.MaxAttempts,
		&job.CreatedAt,
		&job.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Job{}, ErrNotFound
		}
		return Job{}, fmt.Errorf("query job %s: %w", id, err)
	}

	job.Status = Status(status)
	job.CreatedAt = job.CreatedAt.UTC()
	job.UpdatedAt = job.UpdatedAt.UTC()
	return job, nil
}

// BeginAttempt atomically claims a pending job, or a processing job whose
// execution lease has expired, and records a new processing attempt.
func (r *Repository) BeginAttempt(ctx context.Context, jobID string, lease time.Duration) (Claim, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Claim{}, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	const selectJobQuery = `
		SELECT j.id, q.name, j.task_name, j.payload, j.status, j.priority, j.attempts, j.max_attempts,
		       j.created_at, j.updated_at,
		       COALESCE((
		           SELECT a.started_at
		           FROM job_attempts a
		           WHERE a.job_id = j.id
		           ORDER BY a.attempt_number DESC
		           LIMIT 1
		       ), to_timestamp(0))
		FROM jobs j
		JOIN queues q ON q.id = j.queue_id
		WHERE j.id = $1
		FOR UPDATE OF j
	`

	var job Job
	var status string
	var lastAttemptStarted time.Time
	err = tx.QueryRow(ctx, selectJobQuery, jobID).Scan(
		&job.ID,
		&job.Queue,
		&job.TaskName,
		&job.Payload,
		&status,
		&job.Priority,
		&job.Attempts,
		&job.MaxAttempts,
		&job.CreatedAt,
		&job.UpdatedAt,
		&lastAttemptStarted,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Claim{}, ErrNotFound
		}
		return Claim{}, fmt.Errorf("claim job %s: %w", jobID, err)
	}
	job.Status = Status(status)

	switch job.Status {
	case StatusPending:
	case StatusProcessing:
		if time.Since(lastAttemptStarted) < lease {
			return Claim{}, ErrNotRunnable
		}
		if _, err := tx.Exec(ctx, `
			UPDATE job_attempts
			SET status = 'failed', error_message = 'execution lease expired', finished_at = NOW()
			WHERE job_id = $1 AND status = 'processing'
		`, jobID); err != nil {
			return Claim{}, fmt.Errorf("expire stale attempt for job %s: %w", jobID, err)
		}
	default:
		return Claim{}, ErrNotRunnable
	}

	if job.Attempts >= job.MaxAttempts {
		if _, err := tx.Exec(ctx, `
			UPDATE jobs SET status = 'dead', updated_at = NOW() WHERE id = $1
		`, jobID); err != nil {
			return Claim{}, fmt.Errorf("mark job %s dead: %w", jobID, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return Claim{}, fmt.Errorf("commit transaction: %w", err)
		}
		return Claim{}, ErrNotRunnable
	}

	attemptNumber := job.Attempts + 1
	if err := tx.QueryRow(ctx, `
		UPDATE jobs
		SET status = 'processing', attempts = $2, updated_at = NOW()
		WHERE id = $1
		RETURNING updated_at
	`, jobID, attemptNumber).Scan(&job.UpdatedAt); err != nil {
		return Claim{}, fmt.Errorf("start attempt for job %s: %w", jobID, err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO job_attempts (job_id, attempt_number, status)
		VALUES ($1, $2, 'processing')
	`, jobID, attemptNumber); err != nil {
		return Claim{}, fmt.Errorf("insert attempt for job %s: %w", jobID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return Claim{}, fmt.Errorf("commit transaction: %w", err)
	}

	job.Status = StatusProcessing
	job.Attempts = attemptNumber
	job.CreatedAt = job.CreatedAt.UTC()
	job.UpdatedAt = job.UpdatedAt.UTC()
	return Claim{Job: job, AttemptNumber: attemptNumber}, nil
}

func (r *Repository) CompleteAttempt(ctx context.Context, jobID string, attemptNumber int) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	tag, err := tx.Exec(ctx, `
		UPDATE job_attempts
		SET status = 'completed', finished_at = NOW()
		WHERE job_id = $1 AND attempt_number = $2 AND status = 'processing'
	`, jobID, attemptNumber)
	if err != nil {
		return fmt.Errorf("complete attempt for job %s: %w", jobID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrAttemptNotActive
	}

	tag, err = tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'completed', updated_at = NOW()
		WHERE id = $1 AND status = 'processing' AND attempts = $2
	`, jobID, attemptNumber)
	if err != nil {
		return fmt.Errorf("complete job %s: %w", jobID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrAttemptNotActive
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

func (r *Repository) FailAttempt(ctx context.Context, jobID string, attemptNumber int, errorMessage string) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var status string
	var attempts, maxAttempts int
	err = tx.QueryRow(ctx, `
		SELECT status, attempts, max_attempts
		FROM jobs
		WHERE id = $1
		FOR UPDATE
	`, jobID).Scan(&status, &attempts, &maxAttempts)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("lock job %s: %w", jobID, err)
	}
	if status != string(StatusProcessing) || attempts != attemptNumber {
		return ErrAttemptNotActive
	}

	tag, err := tx.Exec(ctx, `
		UPDATE job_attempts
		SET status = 'failed', error_message = $3, finished_at = NOW()
		WHERE job_id = $1 AND attempt_number = $2 AND status = 'processing'
	`, jobID, attemptNumber, errorMessage)
	if err != nil {
		return fmt.Errorf("fail attempt for job %s: %w", jobID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrAttemptNotActive
	}

	if attempts >= maxAttempts {
		if _, err := tx.Exec(ctx, `
			UPDATE jobs SET status = 'dead', updated_at = NOW() WHERE id = $1
		`, jobID); err != nil {
			return fmt.Errorf("mark job %s dead: %w", jobID, err)
		}
	} else {
		if _, err := tx.Exec(ctx, `
			UPDATE jobs SET status = 'pending', updated_at = NOW() WHERE id = $1
		`, jobID); err != nil {
			return fmt.Errorf("requeue job %s: %w", jobID, err)
		}
		if err := insertDispatchEvent(ctx, tx, jobID); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

func insertDispatchEvent(ctx context.Context, tx pgx.Tx, jobID string) error {
	payload, err := json.Marshal(outbox.JobDispatchEvent{JobID: jobID})
	if err != nil {
		return fmt.Errorf("marshal dispatch event: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events (job_id, event_type, payload)
		VALUES ($1, $2, $3)
	`, jobID, outbox.EventJobDispatch, payload); err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

// ensureQueue inserts the queue if missing and fetches its ID without triggering
// row-level update contention on existing hot queues.
func ensureQueue(ctx context.Context, tx pgx.Tx, name string) (string, error) {
	const insertQueueQuery = `
		INSERT INTO queues (name)
		VALUES ($1)
		ON CONFLICT (name) DO NOTHING
		RETURNING id
	`

	var queueID string
	err := tx.QueryRow(ctx, insertQueueQuery, name).Scan(&queueID)
	if err == nil {
		return queueID, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("insert queue %q: %w", name, err)
	}

	const selectQueueQuery = `SELECT id FROM queues WHERE name = $1`
	if err := tx.QueryRow(ctx, selectQueueQuery, name).Scan(&queueID); err != nil {
		return "", fmt.Errorf("select queue %q: %w", name, err)
	}
	return queueID, nil
}
