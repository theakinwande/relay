package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultBatchSize = 100
	defaultPollEvery = 500 * time.Millisecond
)

type jobPublisher interface {
	PublishJob(ctx context.Context, jobID string) error
}

type Publisher struct {
	pool      *pgxpool.Pool
	queue     jobPublisher
	logger    *slog.Logger
	batchSize int
	pollEvery time.Duration
}

func NewPublisher(pool *pgxpool.Pool, q jobPublisher, logger *slog.Logger, pollEvery time.Duration) *Publisher {
	if pollEvery <= 0 {
		pollEvery = defaultPollEvery
	}
	return &Publisher{
		pool:      pool,
		queue:     q,
		logger:    logger,
		batchSize: defaultBatchSize,
		pollEvery: pollEvery,
	}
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
	for _, e := range events {
		var payload JobDispatchEvent
		if err := json.Unmarshal(e.payload, &payload); err != nil {
			return 0, fmt.Errorf("decode outbox event %d: %w", e.id, err)
		}
		if payload.JobID == "" {
			return 0, fmt.Errorf("outbox event %d is missing job_id", e.id)
		}
		if err := p.queue.PublishJob(ctx, payload.JobID); err != nil {
			return 0, err
		}
		ids = append(ids, e.id)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE outbox_events
		SET published_at = NOW()
		WHERE id = ANY($1)
	`, ids); err != nil {
		return 0, fmt.Errorf("mark outbox events published: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit outbox transaction: %w", err)
	}
	return len(events), nil
}
