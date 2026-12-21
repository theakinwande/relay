package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/theakinwande/relay/internal/outbox"
)

// Quotas holds global default project quotas. Zero means unlimited; a
// per-project column (when set) overrides the corresponding default.
type Quotas struct {
	MaxActiveJobs int
	MaxQueues     int
}

type Repository struct {
	pool   *pgxpool.Pool
	quotas Quotas
}

type Claim struct {
	Job           Job
	AttemptNumber int
}

type ListFilter struct {
	ProjectID string
	Queue     string
	Status    Status
	Limit     int
	Offset    int
}

var (
	ErrNotRunnable      = errors.New("job is not runnable")
	ErrAttemptNotActive = errors.New("job attempt is no longer active")
	ErrNotCancelable    = errors.New("job cannot be canceled")
	ErrQueueFull        = errors.New("queue concurrency limit reached")
	ErrQuotaExceeded    = errors.New("project quota exceeded")
)

const jobSelectColumns = `
	j.id, j.project_id, q.name, j.task_name, j.payload, j.status, j.priority, j.attempts, j.max_attempts,
	j.scheduled_at, j.idempotency_key, j.correlation_id, j.finished_at, j.canceled_at, j.created_at, j.updated_at`

const MaxCorrelationIDLen = 128

const selectJobByIDQuery = `
	SELECT ` + jobSelectColumns + `
	FROM jobs j
	JOIN queues q ON q.id = j.queue_id
	WHERE j.id = $1`

const selectJobForUpdateQuery = selectJobByIDQuery + `
	FOR UPDATE OF j`

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func scanJob(row pgx.Row) (Job, error) {
	var job Job
	var status string
	var scheduledAt pgtype.Timestamptz
	var idempotencyKey pgtype.Text
	var correlationID pgtype.Text
	var finishedAt pgtype.Timestamptz
	var canceledAt pgtype.Timestamptz
	err := row.Scan(
		&job.ID,
		&job.ProjectID,
		&job.Queue,
		&job.TaskName,
		&job.Payload,
		&status,
		&job.Priority,
		&job.Attempts,
		&job.MaxAttempts,
		&scheduledAt,
		&idempotencyKey,
		&correlationID,
		&finishedAt,
		&canceledAt,
		&job.CreatedAt,
		&job.UpdatedAt,
	)
	if err != nil {
		return Job{}, err
	}
	job.Status = Status(status)
	if scheduledAt.Valid {
		t := scheduledAt.Time.UTC()
		job.ScheduledAt = &t
	}
	if idempotencyKey.Valid {
		job.IdempotencyKey = idempotencyKey.String
	}
	if correlationID.Valid {
		job.CorrelationID = correlationID.String
	}
	if finishedAt.Valid {
		t := finishedAt.Time.UTC()
		job.FinishedAt = &t
	}
	if canceledAt.Valid {
		t := canceledAt.Time.UTC()
		job.CanceledAt = &t
	}
	job.CreatedAt = job.CreatedAt.UTC()
	job.UpdatedAt = job.UpdatedAt.UTC()
	return job, nil
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

func NewRepositoryWithQuotas(pool *pgxpool.Pool, quotas Quotas) *Repository {
	return &Repository{pool: pool, quotas: quotas}
}

// lockProjectQuotas locks the project row (serializing quota-sensitive
// mutations per project) and returns effective quota values.
func (r *Repository) lockProjectQuotas(ctx context.Context, tx pgx.Tx, projectID string) (maxActiveJobs, maxQueues int, err error) {
	var pActive, pQueues pgtype.Int4
	err = tx.QueryRow(ctx, `
		SELECT max_active_jobs, max_queues FROM projects WHERE id = $1 FOR UPDATE
	`, projectID).Scan(&pActive, &pQueues)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, 0, ErrNotFound
		}
		return 0, 0, fmt.Errorf("lock project %s: %w", projectID, err)
	}
	maxActiveJobs = r.quotas.MaxActiveJobs
	if pActive.Valid {
		maxActiveJobs = int(pActive.Int32)
	}
	maxQueues = r.quotas.MaxQueues
	if pQueues.Valid {
		maxQueues = int(pQueues.Int32)
	}
	return maxActiveJobs, maxQueues, nil
}

var errIdempotencyInsertRace = errors.New("idempotency insert race")

func (r *Repository) Create(ctx context.Context, input CreateInput) (Job, bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Job{}, false, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	job, created, err := r.createJobTx(ctx, tx, &input)
	if err != nil {
		if errors.Is(err, errIdempotencyInsertRace) {
			_ = tx.Rollback(ctx)
			_, scheduledAt := jobCreateStatus(input, time.Now().UTC())
			existing, same, findErr := findIdempotentJob(ctx, r.pool, input, scheduledAt)
			if findErr != nil {
				return Job{}, false, fmt.Errorf("load existing idempotent job: %w", findErr)
			}
			if !same {
				return Job{}, false, ErrIdempotencyConflict
			}
			return existing, false, nil
		}
		return Job{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Job{}, false, fmt.Errorf("commit transaction: %w", err)
	}
	return job, created, nil
}

// CreateInTx creates a job (plus its dispatch outbox event when pending)
// inside a caller-managed transaction. Quota locking, queue creation, and
// idempotency checks follow the same rules as Create. The caller owns
// commit/rollback and must pass a unique, deterministic idempotency key
// when it needs duplicate-safe creation across retries.
func (r *Repository) CreateInTx(ctx context.Context, tx pgx.Tx, input CreateInput) (Job, bool, error) {
	return r.createJobTx(ctx, tx, &input)
}

func jobCreateStatus(input CreateInput, now time.Time) (Status, *time.Time) {
	status := StatusPending
	var scheduledAt *time.Time
	if input.ScheduledAt != nil {
		t := input.ScheduledAt.UTC()
		if t.After(now) {
			status = StatusScheduled
			scheduledAt = &t
		}
	}
	return status, scheduledAt
}

func (r *Repository) createJobTx(ctx context.Context, tx pgx.Tx, input *CreateInput) (Job, bool, error) {
	status, scheduledAt := jobCreateStatus(*input, time.Now().UTC())

	if input.ProjectID == "" {
		var pid string
		if err := tx.QueryRow(ctx, `SELECT id FROM projects WHERE name = 'default'`).Scan(&pid); err != nil {
			return Job{}, false, fmt.Errorf("resolve default project: %w", err)
		}
		input.ProjectID = pid
	}

	// Serialize quota-sensitive mutations per project. Locking the project
	// row makes the count-then-insert sequence below atomic against
	// concurrent creations for this project only.
	maxActiveJobs, maxQueues, err := r.lockProjectQuotas(ctx, tx, input.ProjectID)
	if err != nil {
		return Job{}, false, err
	}

	// Resolve the effective max_attempts early so idempotency comparison
	// matches the stored value when the request omitted the field.
	if input.MaxAttempts <= 0 {
		input.MaxAttempts = DefaultMaxAttempts
		var queueDefault pgtype.Int4
		err := tx.QueryRow(ctx, `SELECT default_max_attempts FROM queues WHERE project_id = $1 AND name = $2`, input.ProjectID, input.Queue).Scan(&queueDefault)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return Job{}, false, fmt.Errorf("load queue default max_attempts: %w", err)
		}
		if err == nil && queueDefault.Valid {
			input.MaxAttempts = int(queueDefault.Int32)
		}
	}

	// Idempotent replays return the existing job even at quota: check
	// before any quota accounting for a new job.
	if input.IdempotencyKey != "" {
		existing, same, err := findIdempotentJob(ctx, tx, *input, scheduledAt)
		if err == nil {
			if !same {
				return Job{}, false, ErrIdempotencyConflict
			}
			return existing, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return Job{}, false, err
		}
	}

	queueID, queueCfg, err := ensureQueue(ctx, tx, input.ProjectID, input.Queue, maxQueues)
	if err != nil {
		return Job{}, false, err
	}
	if input.MaxAttempts <= 0 {
		input.MaxAttempts = DefaultMaxAttempts
		if queueCfg.DefaultMaxAttempts != nil {
			input.MaxAttempts = *queueCfg.DefaultMaxAttempts
		}
	}

	if maxActiveJobs > 0 {
		var active int
		if err := tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM jobs
			WHERE project_id = $1 AND status IN ('pending', 'scheduled', 'processing')
		`, input.ProjectID).Scan(&active); err != nil {
			return Job{}, false, fmt.Errorf("count active jobs: %w", err)
		}
		if active >= maxActiveJobs {
			return Job{}, false, fmt.Errorf("%w: maximum active jobs (%d) reached", ErrQuotaExceeded, maxActiveJobs)
		}
	}

	var scheduledArg pgtype.Timestamptz
	if scheduledAt != nil {
		scheduledArg = pgtype.Timestamptz{Time: *scheduledAt, Valid: true}
	}
	var keyArg pgtype.Text
	if input.IdempotencyKey != "" {
		keyArg = pgtype.Text{String: input.IdempotencyKey, Valid: true}
	}

	correlationID := input.CorrelationID
	if len(correlationID) > MaxCorrelationIDLen {
		correlationID = correlationID[:MaxCorrelationIDLen]
	}

	const insertJobQuery = `
		WITH inserted AS (
			INSERT INTO jobs (project_id, queue_id, task_name, payload, status, priority, attempts, max_attempts, scheduled_at, idempotency_key, correlation_id)
			VALUES ($1, $2, $3, $4, $5, $6, 0, $7, $8, $9, $10)
			RETURNING id, project_id, queue_id, task_name, payload, status, priority, attempts, max_attempts, scheduled_at, idempotency_key, correlation_id, finished_at, canceled_at, created_at, updated_at
		)
		SELECT ` + jobSelectColumns + `
		FROM inserted j
		JOIN queues q ON q.id = j.queue_id
	`

	job, err := scanJob(tx.QueryRow(
		ctx,
		insertJobQuery,
		input.ProjectID,
		queueID,
		input.TaskName,
		[]byte(input.Payload),
		string(status),
		input.Priority,
		input.MaxAttempts,
		scheduledArg,
		keyArg,
		correlationID,
	))
	if err != nil {
		if input.IdempotencyKey != "" && isIdempotencyViolation(err) {
			return Job{}, false, errIdempotencyInsertRace
		}
		return Job{}, false, fmt.Errorf("insert job: %w", err)
	}

	if status == StatusPending {
		if err := outbox.InsertDispatchEvent(ctx, tx, job.ID); err != nil {
			return Job{}, false, err
		}
	}

	return job, true, nil
}

func findIdempotentJob(ctx context.Context, q rowQuerier, input CreateInput, scheduledAt *time.Time) (Job, bool, error) {
	var scheduledArg pgtype.Timestamptz
	if scheduledAt != nil {
		scheduledArg = pgtype.Timestamptz{Time: *scheduledAt, Valid: true}
	}

	var jobID string
	var sameRequest bool
	err := q.QueryRow(ctx, `
		SELECT j.id,
		       (j.payload = $2::jsonb
		        AND j.task_name = $3
		        AND q.name = $4
		        AND j.priority = $5
		        AND j.max_attempts = $6
		        AND j.scheduled_at IS NOT DISTINCT FROM $7)
		FROM jobs j
		JOIN queues q ON q.id = j.queue_id
		WHERE j.idempotency_key = $1 AND j.project_id::text = $8
	`, input.IdempotencyKey, string(input.Payload), input.TaskName, input.Queue, input.Priority, input.MaxAttempts, scheduledArg, input.ProjectID).Scan(&jobID, &sameRequest)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Job{}, false, pgx.ErrNoRows
		}
		return Job{}, false, fmt.Errorf("lookup idempotency key: %w", err)
	}

	job, err := scanJob(q.QueryRow(ctx, selectJobByIDQuery, jobID))
	if err != nil {
		return Job{}, false, fmt.Errorf("load idempotent job %s: %w", jobID, err)
	}
	return job, sameRequest, nil
}

func isIdempotencyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "idx_jobs_project_idempotency_key"
}

func (r *Repository) GetByID(ctx context.Context, id string) (Job, error) {
	job, err := scanJob(r.pool.QueryRow(ctx, selectJobByIDQuery, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Job{}, ErrNotFound
		}
		return Job{}, fmt.Errorf("query job %s: %w", id, err)
	}
	return job, nil
}

func (r *Repository) ListJobs(ctx context.Context, filter ListFilter) ([]Job, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT `+jobSelectColumns+`
		FROM jobs j
		JOIN queues q ON q.id = j.queue_id
		WHERE ($1 = '' OR q.name = $1)
		  AND ($2 = '' OR j.status = $2)
		  AND ($5 = '' OR j.project_id::text = $5)
		ORDER BY j.created_at DESC, j.id DESC
		LIMIT $3 OFFSET $4
	`, filter.Queue, string(filter.Status), filter.Limit, filter.Offset, filter.ProjectID)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	listed := make([]Job, 0)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("scan job: %w", err)
		}
		listed = append(listed, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate jobs: %w", err)
	}
	return listed, nil
}

func (r *Repository) ListAttempts(ctx context.Context, jobID string) ([]Attempt, error) {
	var exists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1)`, jobID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check job %s: %w", jobID, err)
	}
	if !exists {
		return nil, ErrNotFound
	}

	rows, err := r.pool.Query(ctx, `
		SELECT attempt_number, status, error_message, started_at, finished_at, created_at
		FROM job_attempts
		WHERE job_id = $1
		ORDER BY attempt_number ASC
	`, jobID)
	if err != nil {
		return nil, fmt.Errorf("list attempts for job %s: %w", jobID, err)
	}
	defer rows.Close()

	attempts := make([]Attempt, 0)
	for rows.Next() {
		var attempt Attempt
		var errorMessage pgtype.Text
		var finishedAt pgtype.Timestamptz
		if err := rows.Scan(
			&attempt.AttemptNumber,
			&attempt.Status,
			&errorMessage,
			&attempt.StartedAt,
			&finishedAt,
			&attempt.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan attempt for job %s: %w", jobID, err)
		}
		if errorMessage.Valid {
			message := errorMessage.String
			attempt.ErrorMessage = &message
		}
		if finishedAt.Valid {
			t := finishedAt.Time.UTC()
			attempt.FinishedAt = &t
		}
		attempt.StartedAt = attempt.StartedAt.UTC()
		attempt.CreatedAt = attempt.CreatedAt.UTC()
		attempts = append(attempts, attempt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate attempts for job %s: %w", jobID, err)
	}
	return attempts, nil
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

	job, err := scanJob(tx.QueryRow(ctx, selectJobForUpdateQuery, jobID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Claim{}, ErrNotFound
		}
		return Claim{}, fmt.Errorf("claim job %s: %w", jobID, err)
	}

	switch job.Status {
	case StatusPending:
	case StatusProcessing:
		var leaseExpired bool
		err := tx.QueryRow(ctx, `
			SELECT COALESCE(
				(SELECT started_at FROM job_attempts WHERE job_id = $1 ORDER BY attempt_number DESC LIMIT 1),
				to_timestamp(0)
			) <= NOW() - ($2::bigint * INTERVAL '1 millisecond')
		`, jobID, lease.Milliseconds()).Scan(&leaseExpired)
		if err != nil {
			return Claim{}, fmt.Errorf("check lease for job %s: %w", jobID, err)
		}
		if !leaseExpired {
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

	// Enforce queue-level concurrency across all workers. Locking the queue
	// row serializes claims for this queue; slots are held by processing jobs
	// whose lease has not expired.
	var queueID string
	var maxConc pgtype.Int4
	if err := tx.QueryRow(ctx, `
		SELECT q.id, q.max_concurrency FROM queues q
		JOIN jobs j ON j.queue_id = q.id WHERE j.id = $1
		FOR UPDATE OF q
	`, jobID).Scan(&queueID, &maxConc); err != nil {
		return Claim{}, fmt.Errorf("lock queue for job %s: %w", jobID, err)
	}
	if maxConc.Valid && maxConc.Int32 > 0 {
		var active int
		if err := tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM jobs
			WHERE queue_id = $1 AND status = 'processing' AND id <> $2
			  AND updated_at > NOW() - ($3::bigint * INTERVAL '1 millisecond')
		`, queueID, jobID, lease.Milliseconds()).Scan(&active); err != nil {
			return Claim{}, fmt.Errorf("count active jobs for queue: %w", err)
		}
		if active >= int(maxConc.Int32) {
			return Claim{}, ErrQueueFull
		}
	}

	if job.Attempts >= job.MaxAttempts {
		if _, err := tx.Exec(ctx, `
			UPDATE jobs SET status = 'dead', scheduled_at = NULL, finished_at = NOW(), updated_at = NOW() WHERE id = $1
		`, jobID); err != nil {
			return Claim{}, fmt.Errorf("mark job %s dead: %w", jobID, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return Claim{}, fmt.Errorf("commit transaction: %w", err)
		}
		return Claim{}, ErrNotRunnable
	}

	attemptNumber := job.Attempts + 1
	err = tx.QueryRow(ctx, `
		UPDATE jobs
		SET status = 'processing', attempts = $2, scheduled_at = NULL, finished_at = NULL, dispatched_at = NULL, updated_at = NOW()
		WHERE id = $1
		RETURNING updated_at
	`, jobID, attemptNumber).Scan(&job.UpdatedAt)
	if err != nil {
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
	job.ScheduledAt = nil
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

	// Lock the job row first so completion races with cancellation/failure
	// resolve to a single consistent terminal state.
	var status string
	var attempts int
	if err := tx.QueryRow(ctx, `
		SELECT status, attempts FROM jobs WHERE id = $1 FOR UPDATE
	`, jobID).Scan(&status, &attempts); err != nil {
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
		SET status = 'completed', finished_at = NOW()
		WHERE job_id = $1 AND attempt_number = $2 AND status = 'processing'
	`, jobID, attemptNumber)
	if err != nil {
		return fmt.Errorf("complete attempt for job %s: %w", jobID, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrAttemptNotActive
	}

	if _, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'completed', scheduled_at = NULL, finished_at = NOW(), updated_at = NOW()
		WHERE id = $1 AND status = 'processing' AND attempts = $2
	`, jobID, attemptNumber); err != nil {
		return fmt.Errorf("complete job %s: %w", jobID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

func (r *Repository) FailAttempt(ctx context.Context, jobID string, attemptNumber int, errorMessage string, permanent bool, retry RetryPolicy) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var status string
	var attempts, maxAttempts int
	var qBaseMs, qMaxMs pgtype.Int8
	err = tx.QueryRow(ctx, `
		SELECT j.status, j.attempts, j.max_attempts, q.retry_base_delay_ms, q.retry_max_delay_ms
		FROM jobs j JOIN queues q ON q.id = j.queue_id
		WHERE j.id = $1
		FOR UPDATE OF j
	`, jobID).Scan(&status, &attempts, &maxAttempts, &qBaseMs, &qMaxMs)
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

	retry = retry.WithQueueOverrides(int8Ptr(qBaseMs), int8Ptr(qMaxMs))
	if permanent || attempts >= maxAttempts {
		if _, err := tx.Exec(ctx, `
			UPDATE jobs SET status = 'dead', scheduled_at = NULL, finished_at = NOW(), updated_at = NOW() WHERE id = $1
		`, jobID); err != nil {
			return fmt.Errorf("mark job %s dead: %w", jobID, err)
		}
	} else {
		delay := retry.Delay(attempts)
		if delay <= 0 {
			if _, err := tx.Exec(ctx, `
				UPDATE jobs SET status = 'pending', scheduled_at = NULL, finished_at = NULL, dispatched_at = NULL, updated_at = NOW() WHERE id = $1
			`, jobID); err != nil {
				return fmt.Errorf("requeue job %s: %w", jobID, err)
			}
			if err := outbox.InsertDispatchEvent(ctx, tx, jobID); err != nil {
				return err
			}
		} else {
			if _, err := tx.Exec(ctx, `
				UPDATE jobs
				SET status = 'scheduled', finished_at = NULL,
				    scheduled_at = NOW() + ($2::bigint * INTERVAL '1 millisecond'),
				    updated_at = NOW()
				WHERE id = $1
			`, jobID, delay.Milliseconds()); err != nil {
				return fmt.Errorf("schedule retry for job %s: %w", jobID, err)
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

// RecoverStaleJobs finds processing jobs whose execution lease has expired and
// records the lost attempt as failed. Jobs with remaining attempts are
// rescheduled with backoff; exhausted jobs become dead.
func (r *Repository) RecoverStaleJobs(ctx context.Context, lease time.Duration, retry RetryPolicy, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin recovery transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	rows, err := tx.Query(ctx, `
		SELECT j.id, j.attempts, j.max_attempts, q.retry_base_delay_ms, q.retry_max_delay_ms
		FROM jobs j JOIN queues q ON q.id = j.queue_id
		WHERE j.status = 'processing'
		  AND j.updated_at <= NOW() - ($1::bigint * INTERVAL '1 millisecond')
		ORDER BY j.updated_at
		LIMIT $2
		FOR UPDATE OF j SKIP LOCKED
	`, lease.Milliseconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("select stale processing jobs: %w", err)
	}

	type staleJob struct {
		id          string
		attempts    int
		maxAttempts int
		qBaseMs     pgtype.Int8
		qMaxMs      pgtype.Int8
	}
	var stale []staleJob
	for rows.Next() {
		var job staleJob
		if err := rows.Scan(&job.id, &job.attempts, &job.maxAttempts, &job.qBaseMs, &job.qMaxMs); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan stale job: %w", err)
		}
		stale = append(stale, job)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate stale jobs: %w", err)
	}
	rows.Close()

	for _, job := range stale {
		if _, err := tx.Exec(ctx, `
			UPDATE job_attempts
			SET status = 'failed', error_message = 'execution lease expired', finished_at = NOW()
			WHERE job_id = $1 AND status = 'processing'
		`, job.id); err != nil {
			return 0, fmt.Errorf("expire stale attempt for job %s: %w", job.id, err)
		}

		jobRetry := retry.WithQueueOverrides(int8Ptr(job.qBaseMs), int8Ptr(job.qMaxMs))
		if job.attempts >= job.maxAttempts {
			if _, err := tx.Exec(ctx, `
				UPDATE jobs SET status = 'dead', scheduled_at = NULL, finished_at = NOW(), updated_at = NOW() WHERE id = $1
			`, job.id); err != nil {
				return 0, fmt.Errorf("mark stale job %s dead: %w", job.id, err)
			}
			continue
		}

		delay := jobRetry.Delay(job.attempts)
		if delay <= 0 {
			if _, err := tx.Exec(ctx, `
				UPDATE jobs SET status = 'pending', scheduled_at = NULL, finished_at = NULL, dispatched_at = NULL, updated_at = NOW() WHERE id = $1
			`, job.id); err != nil {
				return 0, fmt.Errorf("requeue stale job %s: %w", job.id, err)
			}
			if err := outbox.InsertDispatchEvent(ctx, tx, job.id); err != nil {
				return 0, err
			}
		} else {
			if _, err := tx.Exec(ctx, `
				UPDATE jobs
				SET status = 'scheduled', finished_at = NULL,
				    scheduled_at = NOW() + ($2::bigint * INTERVAL '1 millisecond'),
				    updated_at = NOW()
				WHERE id = $1
			`, job.id, delay.Milliseconds()); err != nil {
				return 0, fmt.Errorf("schedule stale job %s: %w", job.id, err)
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit recovery transaction: %w", err)
	}
	return len(stale), nil
}

// ensureQueue inserts the queue if missing and fetches its ID and settings
// without triggering row-level update contention on existing hot queues.
func ensureQueue(ctx context.Context, tx pgx.Tx, projectID, name string, maxQueues int) (string, QueueConfig, error) {
	if maxQueues > 0 {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM queues WHERE project_id = $1 AND name = $2)`, projectID, name).Scan(&exists); err != nil {
			return "", QueueConfig{}, fmt.Errorf("check queue %q: %w", name, err)
		}
		if !exists {
			var count int
			if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM queues WHERE project_id = $1`, projectID).Scan(&count); err != nil {
				return "", QueueConfig{}, fmt.Errorf("count queues: %w", err)
			}
			if count >= maxQueues {
				return "", QueueConfig{}, fmt.Errorf("%w: maximum queues (%d) reached", ErrQuotaExceeded, maxQueues)
			}
		}
	}
	const insertQueueQuery = `
		INSERT INTO queues (project_id, name)
		VALUES ($1, $2)
		ON CONFLICT (project_id, name) DO NOTHING
		RETURNING id
	`

	var queueID string
	err := tx.QueryRow(ctx, insertQueueQuery, projectID, name).Scan(&queueID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", QueueConfig{}, fmt.Errorf("insert queue %q: %w", name, err)
	}
	if err != nil {
		const selectQueueQuery = `SELECT id FROM queues WHERE project_id = $1 AND name = $2`
		if err := tx.QueryRow(ctx, selectQueueQuery, projectID, name).Scan(&queueID); err != nil {
			return "", QueueConfig{}, fmt.Errorf("select queue %q: %w", name, err)
		}
	}
	cfg, err := scanQueueConfig(tx.QueryRow(ctx, `SELECT `+queueConfigColumns+` FROM queues WHERE id = $1`, queueID))
	if err != nil {
		return "", QueueConfig{}, fmt.Errorf("load queue config %q: %w", name, err)
	}
	return queueID, cfg, nil
}

// QueueConfig holds optional per-queue settings. Nil fields mean unset and
// fall back to global defaults.
type QueueConfig struct {
	Name               string         `json:"name"`
	MaxConcurrency     *int           `json:"max_concurrency,omitempty"`
	DefaultMaxAttempts *int           `json:"default_max_attempts,omitempty"`
	RetryBaseDelay     *time.Duration `json:"retry_base_delay,omitempty"`
	RetryMaxDelay      *time.Duration `json:"retry_max_delay,omitempty"`
}

type QueueConfigUpdate struct {
	MaxConcurrency     *int
	DefaultMaxAttempts *int
	RetryBaseDelayMs   *int64
	RetryMaxDelayMs    *int64
}

func scanQueueConfig(row pgx.Row) (QueueConfig, error) {
	var cfg QueueConfig
	var maxConc, defAttempts pgtype.Int4
	var baseMs, maxMs pgtype.Int8
	err := row.Scan(&cfg.Name, &maxConc, &defAttempts, &baseMs, &maxMs)
	if err != nil {
		return QueueConfig{}, err
	}
	if maxConc.Valid {
		v := int(maxConc.Int32)
		cfg.MaxConcurrency = &v
	}
	if defAttempts.Valid {
		v := int(defAttempts.Int32)
		cfg.DefaultMaxAttempts = &v
	}
	if baseMs.Valid {
		v := time.Duration(baseMs.Int64) * time.Millisecond
		cfg.RetryBaseDelay = &v
	}
	if maxMs.Valid {
		v := time.Duration(maxMs.Int64) * time.Millisecond
		cfg.RetryMaxDelay = &v
	}
	return cfg, nil
}

const queueConfigColumns = `name, max_concurrency, default_max_attempts, retry_base_delay_ms, retry_max_delay_ms`

func (r *Repository) resolveDefaultProjectID(ctx context.Context) (string, error) {
	var pid string
	if err := r.pool.QueryRow(ctx, `SELECT id FROM projects WHERE name = 'default'`).Scan(&pid); err != nil {
		return "", fmt.Errorf("resolve default project: %w", err)
	}
	return pid, nil
}

// GetByIDForProject is the API-facing scoped read; other projects' jobs look
// exactly like missing jobs.
func (r *Repository) GetByIDForProject(ctx context.Context, projectID, id string) (Job, error) {
	job, err := scanJob(r.pool.QueryRow(ctx, selectJobByIDQuery+` AND j.project_id::text = $2`, id, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Job{}, ErrNotFound
		}
		return Job{}, fmt.Errorf("query job %s: %w", id, err)
	}
	return job, nil
}

// ListAttemptsForProject is the API-facing scoped attempt history read.
func (r *Repository) ListAttemptsForProject(ctx context.Context, projectID, jobID string) ([]Attempt, error) {
	var exists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1 AND project_id::text = $2)`, jobID, projectID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check job %s: %w", jobID, err)
	}
	if !exists {
		return nil, ErrNotFound
	}
	return r.ListAttempts(ctx, jobID)
}

// CancelForProject is the API-facing scoped cancellation.
func (r *Repository) CancelForProject(ctx context.Context, projectID, jobID string) (Job, error) {
	return r.cancel(ctx, projectID, jobID)
}

func (r *Repository) GetQueueConfigForProject(ctx context.Context, projectID, name string) (QueueConfig, error) {
	cfg, err := scanQueueConfig(r.pool.QueryRow(ctx, `SELECT `+queueConfigColumns+` FROM queues WHERE project_id::text = $1 AND name = $2`, projectID, name))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return QueueConfig{}, ErrNotFound
		}
		return QueueConfig{}, fmt.Errorf("query queue %q: %w", name, err)
	}
	return cfg, nil
}

// UpdateQueueConfigForProject replaces queue settings wholesale within one
// project (nil fields clear a setting) and creates the queue if needed.
func (r *Repository) UpdateQueueConfigForProject(ctx context.Context, projectID, name string, update QueueConfigUpdate) (QueueConfig, error) {
	var maxConc, defAttempts pgtype.Int4
	if update.MaxConcurrency != nil {
		maxConc = pgtype.Int4{Int32: int32(*update.MaxConcurrency), Valid: true}
	}
	if update.DefaultMaxAttempts != nil {
		defAttempts = pgtype.Int4{Int32: int32(*update.DefaultMaxAttempts), Valid: true}
	}
	var baseMs, maxMs pgtype.Int8
	if update.RetryBaseDelayMs != nil {
		baseMs = pgtype.Int8{Int64: *update.RetryBaseDelayMs, Valid: true}
	}
	if update.RetryMaxDelayMs != nil {
		maxMs = pgtype.Int8{Int64: *update.RetryMaxDelayMs, Valid: true}
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return QueueConfig{}, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, maxQueues, err := r.lockProjectQuotas(ctx, tx, projectID)
	if err != nil {
		return QueueConfig{}, err
	}
	if maxQueues > 0 {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM queues WHERE project_id = $1 AND name = $2)`, projectID, name).Scan(&exists); err != nil {
			return QueueConfig{}, fmt.Errorf("check queue %q: %w", name, err)
		}
		if !exists {
			var count int
			if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM queues WHERE project_id = $1`, projectID).Scan(&count); err != nil {
				return QueueConfig{}, fmt.Errorf("count queues: %w", err)
			}
			if count >= maxQueues {
				return QueueConfig{}, fmt.Errorf("%w: maximum queues (%d) reached", ErrQuotaExceeded, maxQueues)
			}
		}
	}

	cfg, err := scanQueueConfig(tx.QueryRow(ctx, `
		INSERT INTO queues (project_id, name, max_concurrency, default_max_attempts, retry_base_delay_ms, retry_max_delay_ms)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (project_id, name) DO UPDATE SET
			max_concurrency = EXCLUDED.max_concurrency,
			default_max_attempts = EXCLUDED.default_max_attempts,
			retry_base_delay_ms = EXCLUDED.retry_base_delay_ms,
			retry_max_delay_ms = EXCLUDED.retry_max_delay_ms
		RETURNING `+queueConfigColumns, projectID, name, maxConc, defAttempts, baseMs, maxMs))
	if err != nil {
		return QueueConfig{}, fmt.Errorf("update queue %q: %w", name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return QueueConfig{}, fmt.Errorf("commit transaction: %w", err)
	}
	return cfg, nil
}

// UpdateQueueConfig is the internal (default-project) update used by tests
// and pre-auth callers; HTTP handlers must use the project-scoped variant.
func (r *Repository) UpdateQueueConfig(ctx context.Context, name string, update QueueConfigUpdate) (QueueConfig, error) {
	pid, err := r.resolveDefaultProjectID(ctx)
	if err != nil {
		return QueueConfig{}, err
	}
	return r.UpdateQueueConfigForProject(ctx, pid, name, update)
}

// Cancel transitions a job to canceled. Pending/scheduled jobs are canceled
// immediately; processing jobs have their active attempt canceled so a
// running handler is cooperatively signaled via context. Completed, failed
// and dead jobs return ErrNotCancelable. Canceling an already canceled job
// is idempotent. Cancellation cannot reverse external side effects already
// performed by a handler.
func (r *Repository) Cancel(ctx context.Context, jobID string) (Job, error) {
	return r.cancel(ctx, "", jobID)
}

func (r *Repository) cancel(ctx context.Context, projectID, jobID string) (Job, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Job{}, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	job, err := scanJob(tx.QueryRow(ctx, selectJobForUpdateQuery, jobID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Job{}, ErrNotFound
		}
		return Job{}, fmt.Errorf("lock job %s: %w", jobID, err)
	}
	if projectID != "" && job.ProjectID != projectID {
		return Job{}, ErrNotFound
	}
	switch job.Status {
	case StatusCanceled:
		return job, nil
	case StatusPending, StatusScheduled, StatusProcessing:
	default:
		return Job{}, ErrNotCancelable
	}

	if job.Status == StatusProcessing {
		if _, err := tx.Exec(ctx, `
			UPDATE job_attempts
			SET status = 'canceled', finished_at = NOW()
			WHERE job_id = $1 AND status = 'processing'
		`, jobID); err != nil {
			return Job{}, fmt.Errorf("cancel active attempt for job %s: %w", jobID, err)
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'canceled', scheduled_at = NULL,
		    canceled_at = NOW(), finished_at = NOW(), updated_at = NOW()
		WHERE id = $1
	`, jobID); err != nil {
		return Job{}, fmt.Errorf("cancel job %s: %w", jobID, err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM outbox_events WHERE job_id = $1 AND published_at IS NULL`, jobID); err != nil {
		return Job{}, fmt.Errorf("remove unpublished dispatch events for job %s: %w", jobID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Job{}, fmt.Errorf("commit transaction: %w", err)
	}
	return r.GetByID(ctx, jobID)
}

func (r *Repository) IsCanceled(ctx context.Context, jobID string) (bool, error) {
	var canceled bool
	if err := r.pool.QueryRow(ctx, `SELECT status = 'canceled' FROM jobs WHERE id = $1`, jobID).Scan(&canceled); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, ErrNotFound
		}
		return false, fmt.Errorf("check cancellation for job %s: %w", jobID, err)
	}
	return canceled, nil
}

// RetentionPolicy holds per-status retention durations. Zero disables
// cleanup for that status.
type RetentionPolicy struct {
	Completed time.Duration
	Failed    time.Duration
	Dead      time.Duration
	Canceled  time.Duration
}

func (p RetentionPolicy) Enabled() bool {
	return p.Completed > 0 || p.Failed > 0 || p.Dead > 0 || p.Canceled > 0
}

// CleanupExpiredJobs deletes terminal jobs older than their retention
// period, together with any scheduled_occurrences rows linked to those jobs.
// Never deletes pending, scheduled or processing jobs, and skips rows locked
// by concurrent transactions. Occurrence cleanup is atomic with job cleanup so
// history does not grow forever after jobs are purged.
func (r *Repository) CleanupExpiredJobs(ctx context.Context, policy RetentionPolicy, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin cleanup expired jobs transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT j.id
		FROM jobs j
		WHERE j.finished_at IS NOT NULL
		  AND (
			(j.status = 'completed' AND $1 > 0 AND j.finished_at <= NOW() - ($1::bigint * INTERVAL '1 millisecond')) OR
			(j.status = 'failed' AND $2 > 0 AND j.finished_at <= NOW() - ($2::bigint * INTERVAL '1 millisecond')) OR
			(j.status = 'dead' AND $3 > 0 AND j.finished_at <= NOW() - ($3::bigint * INTERVAL '1 millisecond')) OR
			(j.status = 'canceled' AND $4 > 0 AND j.finished_at <= NOW() - ($4::bigint * INTERVAL '1 millisecond'))
		  )
		  AND NOT EXISTS (
			SELECT 1 FROM job_attempts a WHERE a.job_id = j.id AND a.status = 'processing'
		  )
		ORDER BY j.finished_at
		LIMIT $5
		FOR UPDATE SKIP LOCKED
	`, policy.Completed.Milliseconds(), policy.Failed.Milliseconds(), policy.Dead.Milliseconds(), policy.Canceled.Milliseconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("select expired jobs: %w", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan expired job: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate expired jobs: %w", err)
	}
	rows.Close()
	if len(ids) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return 0, fmt.Errorf("commit cleanup expired jobs transaction: %w", err)
		}
		return 0, nil
	}

	if _, err := tx.Exec(ctx, `
		DELETE FROM scheduled_occurrences
		WHERE job_id = ANY($1::uuid[])
	`, ids); err != nil {
		return 0, fmt.Errorf("delete expired job occurrences: %w", err)
	}
	deleted, err := tx.Exec(ctx, `
		DELETE FROM jobs j
		WHERE j.id = ANY($1::uuid[])
		  AND j.status IN ('completed', 'failed', 'dead', 'canceled')
		  AND NOT EXISTS (
			SELECT 1 FROM job_attempts a WHERE a.job_id = j.id AND a.status = 'processing'
		  )
	`, ids)
	if err != nil {
		return 0, fmt.Errorf("delete expired jobs: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit cleanup expired jobs transaction: %w", err)
	}
	return int(deleted.RowsAffected()), nil
}

func int8Ptr(v pgtype.Int8) *int64 {
	if !v.Valid {
		return nil
	}
	out := v.Int64
	return &out
}
