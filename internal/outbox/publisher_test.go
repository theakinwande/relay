package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"relay/internal/database"
	"relay/internal/jobs"
	"relay/internal/outbox"
)

type fakePublisher struct {
	ids []string
	err error
}

func (f *fakePublisher) PublishJob(_ context.Context, jobID string) error {
	if f.err != nil {
		return f.err
	}
	f.ids = append(f.ids, jobID)
	return nil
}

func TestPublisherPublishesOutboxEvents(t *testing.T) {
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping PostgreSQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)

	queueName := fmt.Sprintf("outbox-test-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName); err != nil {
			t.Errorf("cleanup jobs for queue %s: %v", queueName, err)
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM queues WHERE name = $1", queueName); err != nil {
			t.Errorf("cleanup queue %s: %v", queueName, err)
		}
	})

	repo := jobs.NewRepository(pool)
	job, err := repo.Create(ctx, jobs.CreateInput{
		Queue:       queueName,
		TaskName:    "noop",
		Payload:     json.RawMessage(`{"ok":true}`),
		MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	fake := &fakePublisher{err: errors.New("redis unavailable")}
	publisher := outbox.NewPublisher(pool, fake, logger, time.Millisecond)

	if _, err := publisher.PublishBatch(ctx); err == nil {
		t.Fatal("expected publish error when queue is unavailable")
	}
	assertUnpublished(t, ctx, pool, job.ID, 1)

	fake.err = nil
	drainOutbox(t, ctx, publisher)

	assertUnpublished(t, ctx, pool, job.ID, 0)
	if !slices.Contains(fake.ids, job.ID) {
		t.Fatalf("published job IDs %v do not include %s", fake.ids, job.ID)
	}

	published, err := publisher.PublishBatch(ctx)
	if err != nil {
		t.Fatalf("second publish batch: %v", err)
	}
	if published != 0 {
		t.Fatalf("second publish batch count = %d, want 0", published)
	}
}

func drainOutbox(t *testing.T, ctx context.Context, publisher *outbox.Publisher) {
	t.Helper()
	for i := 0; i < 20; i++ {
		published, err := publisher.PublishBatch(ctx)
		if err != nil {
			t.Fatalf("publish batch: %v", err)
		}
		if published == 0 {
			return
		}
	}
	t.Fatal("outbox did not drain within 20 batches")
}

func assertUnpublished(t *testing.T, ctx context.Context, pool *pgxpool.Pool, jobID string, want int) {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM outbox_events WHERE job_id = $1 AND published_at IS NULL
	`, jobID).Scan(&count); err != nil {
		t.Fatalf("count unpublished outbox events: %v", err)
	}
	if count != want {
		t.Fatalf("unpublished outbox events for job %s = %d, want %d", jobID, count, want)
	}
}
