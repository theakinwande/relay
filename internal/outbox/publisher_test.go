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
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/theakinwande/relay/internal/database"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/outbox"
	"github.com/theakinwande/relay/internal/testutil"
)

type fakePublisher struct {
	ids          []string
	correlations map[string]string
	err          error
}

func (f *fakePublisher) PublishJob(_ context.Context, jobID, correlationID string) error {
	if f.err != nil {
		return f.err
	}
	f.ids = append(f.ids, jobID)
	if f.correlations == nil {
		f.correlations = make(map[string]string)
	}
	f.correlations[jobID] = correlationID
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
	testutil.LockOutboxPublishing(t, ctx, pool)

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
	job, created, err := repo.Create(ctx, jobs.CreateInput{
		Queue:         queueName,
		TaskName:      "noop",
		Payload:       json.RawMessage(`{"ok":true}`),
		MaxAttempts:   1,
		CorrelationID: "corr-outbox-test",
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	if !created {
		t.Fatal("create job: expected new job")
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	fake := &fakePublisher{err: errors.New("redis unavailable")}
	publisher := outbox.NewPublisher(pool, fake, logger, time.Millisecond)

	if _, err := publisher.PublishBatch(ctx); err == nil {
		t.Fatal("expected publish error when queue is unavailable")
	}
	assertUnpublished(t, ctx, pool, job.ID, 1)

	fake.err = nil
	testutil.DrainOutbox(t, ctx, publisher)

	assertUnpublished(t, ctx, pool, job.ID, 0)
	if !slices.Contains(fake.ids, job.ID) {
		t.Fatalf("published job IDs %v do not include %s", fake.ids, job.ID)
	}
	if got := fake.correlations[job.ID]; got != "corr-outbox-test" {
		t.Fatalf("published correlation id = %q, want corr-outbox-test", got)
	}

	fake.ids = nil
	if _, err := publisher.PublishBatch(ctx); err != nil {
		t.Fatalf("second publish batch: %v", err)
	}
	if slices.Contains(fake.ids, job.ID) {
		t.Fatalf("already-published job %s was published again", job.ID)
	}
	assertUnpublished(t, ctx, pool, job.ID, 0)
}

func TestPublisherPromotesDueScheduledJobs(t *testing.T) {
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
	testutil.LockOutboxPublishing(t, ctx, pool)

	queueName := fmt.Sprintf("outbox-scheduled-test-%d", time.Now().UnixNano())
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
	future := time.Now().UTC().Add(time.Hour)
	notDue, _, err := repo.Create(ctx, jobs.CreateInput{
		Queue:       queueName,
		TaskName:    "delayed",
		Payload:     json.RawMessage(`{"ok":true}`),
		MaxAttempts: 2,
		ScheduledAt: &future,
	})
	if err != nil {
		t.Fatalf("create not-due job: %v", err)
	}

	dueAt := time.Now().UTC().Add(30 * time.Millisecond)
	due, _, err := repo.Create(ctx, jobs.CreateInput{
		Queue:       queueName,
		TaskName:    "delayed",
		Payload:     json.RawMessage(`{"ok":true}`),
		MaxAttempts: 2,
		ScheduledAt: &dueAt,
	})
	if err != nil {
		t.Fatalf("create due job: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	fake := &fakePublisher{}
	publisher := outbox.NewPublisher(pool, fake, logger, time.Millisecond)

	time.Sleep(50 * time.Millisecond)
	published, err := publisher.PublishBatch(ctx)
	if err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if published < 1 {
		t.Fatalf("published = %d, want at least 1", published)
	}
	if !slices.Contains(fake.ids, due.ID) {
		t.Fatalf("published IDs %v do not include due job %s", fake.ids, due.ID)
	}
	if slices.Contains(fake.ids, notDue.ID) {
		t.Fatalf("not-due job %s was published early", notDue.ID)
	}

	dueJob, err := repo.GetByID(ctx, due.ID)
	if err != nil {
		t.Fatalf("GetByID due job: %v", err)
	}
	if dueJob.Status != jobs.StatusPending || dueJob.ScheduledAt != nil {
		t.Fatalf("due job after promotion = %+v, want pending with no scheduled_at", dueJob)
	}
	notDueJob, err := repo.GetByID(ctx, notDue.ID)
	if err != nil {
		t.Fatalf("GetByID not-due job: %v", err)
	}
	if notDueJob.Status != jobs.StatusScheduled || notDueJob.ScheduledAt == nil {
		t.Fatalf("not-due job = %+v, want still scheduled", notDueJob)
	}
}

func TestPublisherDoesNotBlockOnLockedPendingJob(t *testing.T) {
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
	testutil.LockOutboxPublishing(t, ctx, pool)

	queueName := fmt.Sprintf("outbox-locked-test-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName); err != nil {
			t.Errorf("cleanup jobs: %v", err)
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM queues WHERE name = $1", queueName); err != nil {
			t.Errorf("cleanup queue: %v", err)
		}
	})

	repo := jobs.NewRepository(pool)
	job, _, err := repo.Create(ctx, jobs.CreateInput{
		Queue: queueName, TaskName: "noop", Payload: json.RawMessage(`{"ok":true}`), MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	// Simulate a concurrent transaction (for example cancellation) holding
	// the job row while the publisher holds outbox row locks.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin lock transaction: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE`, job.ID); err != nil {
		t.Fatalf("lock job: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	fake := &fakePublisher{}
	publisher := outbox.NewPublisher(pool, fake, logger, time.Millisecond)
	publishCtx, publishCancel := context.WithTimeout(ctx, 2*time.Second)
	defer publishCancel()
	if _, err := publisher.PublishBatch(publishCtx); err != nil {
		t.Fatalf("PublishBatch blocked or failed on locked job: %v", err)
	}
	if !slices.Contains(fake.ids, job.ID) {
		t.Fatalf("published IDs %v do not include %s", fake.ids, job.ID)
	}
	assertUnpublished(t, ctx, pool, job.ID, 0)
	var dispatchedAt *time.Time
	if err := pool.QueryRow(ctx, `SELECT dispatched_at FROM jobs WHERE id = $1`, job.ID).Scan(&dispatchedAt); err != nil {
		t.Fatalf("load dispatched_at: %v", err)
	}
	if dispatchedAt != nil {
		t.Fatalf("dispatched_at = %v, want unchanged while job row was locked", dispatchedAt)
	}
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

func TestPublisherReconcilesStrandedPendingJobs(t *testing.T) {
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping PostgreSQL integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)
	testutil.LockOutboxPublishing(t, ctx, pool)

	queueName := fmt.Sprintf("outbox-reconcile-test-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName); err != nil {
			t.Errorf("cleanup jobs: %v", err)
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM queues WHERE name = $1", queueName); err != nil {
			t.Errorf("cleanup queue: %v", err)
		}
	})

	repo := jobs.NewRepository(pool)
	job, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "noop", Payload: json.RawMessage(`{"ok":true}`), MaxAttempts: 2})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	fake := &fakePublisher{}
	publisher := outbox.NewPublisher(pool, fake, logger, time.Millisecond)
	publisher.SetReconciliation(time.Millisecond, time.Hour, 100, true)

	countOf := func(ids []string, id string) int {
		n := 0
		for _, got := range ids {
			if got == id {
				n++
			}
		}
		return n
	}

	if _, err := publisher.PublishBatch(ctx); err != nil {
		t.Fatalf("first PublishBatch: %v", err)
	}
	if got := countOf(fake.ids, job.ID); got != 1 {
		t.Fatalf("first publish count = %d, want 1 (ids=%v)", got, fake.ids)
	}
	assertUnpublished(t, ctx, pool, job.ID, 0)

	// Freshly dispatched jobs must not be redispatched.
	fake.ids = nil
	time.Sleep(2 * time.Millisecond)
	if _, err := publisher.PublishBatch(ctx); err != nil {
		t.Fatalf("second PublishBatch: %v", err)
	}
	if got := countOf(fake.ids, job.ID); got != 0 {
		t.Fatalf("fresh job republished %d times, want 0", got)
	}

	// Simulate Redis message loss after successful publication: the outbox
	// event is published but the dispatch record is now stale.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET dispatched_at = NOW() - INTERVAL '2 hours' WHERE id = $1`, job.ID); err != nil {
		t.Fatalf("age dispatched_at: %v", err)
	}
	if _, err := publisher.PublishBatch(ctx); err != nil {
		t.Fatalf("reconcile PublishBatch: %v", err)
	}
	if got := countOf(fake.ids, job.ID); got != 1 {
		t.Fatalf("stranded job redispatch count = %d, want 1 (ids=%v)", got, fake.ids)
	}
	assertUnpublished(t, ctx, pool, job.ID, 0)

	// Concurrent reconcilers must not duplicate the redispatch.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET dispatched_at = NOW() - INTERVAL '2 hours' WHERE id = $1`, job.ID); err != nil {
		t.Fatalf("age dispatched_at again: %v", err)
	}
	fakeA, fakeB := &fakePublisher{}, &fakePublisher{}
	pubA := outbox.NewPublisher(pool, fakeA, logger, time.Millisecond)
	pubA.SetReconciliation(time.Millisecond, time.Hour, 100, true)
	pubB := outbox.NewPublisher(pool, fakeB, logger, time.Millisecond)
	pubB.SetReconciliation(time.Millisecond, time.Hour, 100, true)
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, pub := range []*outbox.Publisher{pubA, pubB} {
		wg.Add(1)
		go func(i int, pub *outbox.Publisher) {
			defer wg.Done()
			_, errs[i] = pub.PublishBatch(ctx)
		}(i, pub)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent PublishBatch %d: %v", i, err)
		}
	}
	if total := countOf(fakeA.ids, job.ID) + countOf(fakeB.ids, job.ID); total != 1 {
		t.Fatalf("concurrent redispatch total = %d, want 1 (A=%v B=%v)", total, fakeA.ids, fakeB.ids)
	}
}
