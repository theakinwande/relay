package jobs

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	pool *pgxpool.Pool
}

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
