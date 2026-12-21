package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultBatchSize = 100
	defaultPollEvery = 500 * time.Millisecond
)

type jobPublisher interface {
	PublishJob(ctx context.Context, jobID, correlationID string) error
}

const defaultReconcileStaleAfter = 5 * time.Minute

type Publisher struct {
	pool                *pgxpool.Pool
	queue               jobPublisher
	logger              *slog.Logger
	batchSize           int
	pollEvery           time.Duration
	reconcileStaleAfter time.Duration
	reconcileBatchSize  int
	reconcileEnabled    bool
	reconcileInterval   time.Duration
	lastReconcile       time.Time
}

func NewPublisher(pool *pgxpool.Pool, q jobPublisher, logger *slog.Logger, pollEvery time.Duration) *Publisher {
	if pollEvery <= 0 {
		pollEvery = defaultPollEvery
	}
	return &Publisher{
		pool:                pool,
		queue:               q,
		logger:              logger,
		batchSize:           defaultBatchSize,
		pollEvery:           pollEvery,
		reconcileStaleAfter: defaultReconcileStaleAfter,
		reconcileBatchSize:  defaultBatchSize,
		reconcileEnabled:    true,
		reconcileInterval:   30 * time.Second,
	}
}

// SetReconciliation configures pending-job redispatch. A pending job whose
// last dispatch is older than staleAfter (or never recorded) and which has
// no unpublished dispatch event is redispatched through a new outbox event.
func (p *Publisher) SetReconciliation(interval, staleAfter time.Duration, batchSize int, enabled bool) {
	if interval > 0 {
		p.reconcileInterval = interval
	}
	if staleAfter > 0 {
		p.reconcileStaleAfter = staleAfter
	}
	if batchSize > 0 {
		p.reconcileBatchSize = batchSize
	}
	p.reconcileEnabled = enabled
}

func (p *Publisher) Run(ctx context.Context) error {
	ticker := time.NewTicker(p.pollEvery)
	defer ticker.Stop()

	for {
		published, err := p.PublishBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			p.logger.Error("outbox publish failed", "error", err)
		} else if published > 0 {
			p.logger.Info("outbox events published", "count", published)
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (p *Publisher) PublishBatch(ctx context.Context) (int, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin outbox transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	if err := p.promoteDueJobs(ctx, tx); err != nil {
		return 0, err
	}
	if p.reconcileEnabled && (p.lastReconcile.IsZero() || time.Since(p.lastReconcile) >= p.reconcileInterval) {
		p.lastReconcile = time.Now()
		if err := p.reconcilePendingJobs(ctx, tx); err != nil {
			return 0, err
		}
	}

	rows, err := tx.Query(ctx, `
		SELECT id, payload
		FROM outbox_events
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, p.batchSize)
	if err != nil {
		return 0, fmt.Errorf("select unpublished outbox events: %w", err)
	}

	type event struct {
		id      int64
		payload []byte
	}
	var events []event
	for rows.Next() {
		var e event
		if err := rows.Scan(&e.id, &e.payload); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan outbox event: %w", err)
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate outbox events: %w", err)
	}
	rows.Close()

	if len(events) == 0 {
		return 0, nil
	}

	ids := make([]int64, 0, len(events))
	jobIDs := make([]string, 0, len(events))
	seenJobs := make(map[string]bool)
	for _, e := range events {
		var payload JobDispatchEvent
		if err := json.Unmarshal(e.payload, &payload); err != nil {
			return 0, fmt.Errorf("decode outbox event %d: %w", e.id, err)
		}
		if payload.JobID == "" {
			return 0, fmt.Errorf("outbox event %d is missing job_id", e.id)
		}
		if err := p.queue.PublishJob(ctx, payload.JobID, payload.CorrelationID); err != nil {
			return 0, err
		}
		ids = append(ids, e.id)
		if !seenJobs[payload.JobID] {
			seenJobs[payload.JobID] = true
			jobIDs = append(jobIDs, payload.JobID)
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE outbox_events
		SET published_at = NOW()
		WHERE id = ANY($1)
	`, ids); err != nil {
		return 0, fmt.Errorf("mark outbox events published: %w", err)
	}
	if len(jobIDs) > 0 {
		// Never wait on jobs locked by a concurrent cancellation or state
		// transition while holding outbox row locks: lock order is otherwise
		// reversed relative to job->outbox transactions such as Cancel.
		if _, err := tx.Exec(ctx, `
			WITH lockable AS (
				SELECT id FROM jobs
				WHERE id = ANY($1) AND status = 'pending'
				FOR UPDATE SKIP LOCKED
			)
			UPDATE jobs j SET dispatched_at = NOW()
			FROM lockable l
			WHERE j.id = l.id
		`, jobIDs); err != nil {
			return 0, fmt.Errorf("record job dispatch: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit outbox transaction: %w", err)
	}
	return len(events), nil
}

// promoteDueJobs moves due scheduled jobs (retries and delayed submissions)
// back to pending and creates their dispatch outbox events in the same
// transaction that publishes the batch.
func (p *Publisher) promoteDueJobs(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `
		WITH due AS (
			SELECT id
			FROM jobs
			WHERE status = 'scheduled'
			  AND scheduled_at IS NOT NULL
			  AND scheduled_at <= NOW()
			ORDER BY scheduled_at, id
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET status = 'pending', scheduled_at = NULL, dispatched_at = NULL, updated_at = NOW()
		FROM due
		WHERE j.id = due.id
		RETURNING j.id
	`, p.batchSize)
	if err != nil {
		return fmt.Errorf("promote due scheduled jobs: %w", err)
	}

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return fmt.Errorf("scan promoted job: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate promoted jobs: %w", err)
	}
	rows.Close()

	for _, id := range ids {
		if err := InsertDispatchEvent(ctx, tx, id); err != nil {
			return fmt.Errorf("dispatch promoted job %s: %w", id, err)
		}
	}
	return nil
}

// reconcilePendingJobs redispatches pending jobs whose queue message may have
// been lost after successful publication. PostgreSQL is authoritative: a job
// is eligible only while pending, stale, and without an unpublished dispatch
// event. Row locks plus the one-unpublished-event index make concurrent
// reconcilers safe; duplicate delivery remains tolerated by workers.
func (p *Publisher) reconcilePendingJobs(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `
		SELECT j.id
		FROM jobs j
		WHERE j.status = 'pending'
		  AND (j.dispatched_at IS NULL
		       OR j.dispatched_at <= NOW() - ($1::bigint * INTERVAL '1 millisecond'))
		  AND NOT EXISTS (
			SELECT 1 FROM outbox_events o
			WHERE o.job_id = j.id AND o.event_type = 'job.dispatch' AND o.published_at IS NULL
		  )
		ORDER BY COALESCE(j.dispatched_at, j.updated_at), j.id
		LIMIT $2
		FOR UPDATE OF j SKIP LOCKED
	`, p.reconcileStaleAfter.Milliseconds(), p.reconcileBatchSize)
	if err != nil {
		return fmt.Errorf("select stranded pending jobs: %w", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return fmt.Errorf("scan stranded job: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate stranded jobs: %w", err)
	}
	rows.Close()

	for _, id := range ids {
		if _, err := tx.Exec(ctx, `
			UPDATE jobs SET dispatched_at = NOW(), updated_at = NOW() WHERE id = $1 AND status = 'pending'
		`, id); err != nil {
			return fmt.Errorf("mark stranded job %s for redispatch: %w", id, err)
		}
		if err := InsertDispatchEvent(ctx, tx, id); err != nil {
			return fmt.Errorf("redispatch stranded job %s: %w", id, err)
		}
	}
	if len(ids) > 0 {
		p.logger.Info("redispatched stranded pending jobs", "count", len(ids))
	}
	return nil
}
