package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"relay/internal/database"
	"relay/internal/jobs"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping PostgreSQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func testQueueName(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("integration-emails-%d", time.Now().UnixNano())
}

func cleanupQueue(t *testing.T, pool *pgxpool.Pool, queueName string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName); err != nil {
			t.Errorf("cleanup jobs for queue %s: %v", queueName, err)
		}
		if _, err := pool.Exec(ctx, "DELETE FROM queues WHERE name = $1", queueName); err != nil {
			t.Errorf("cleanup queue %s: %v", queueName, err)
		}
	})
}

func TestRepositoryCreateAndGetByID(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Exercise concurrent queue creation for a brand new queue name.
	const workers = 5
	errCh := make(chan error, workers)
	idCh := make(chan string, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			job, createErr := repo.Create(ctx, jobs.CreateInput{
				Queue:       queueName,
				TaskName:    "send_test_email",
				Payload:     json.RawMessage(fmt.Sprintf(`["item-%d"]`, n)),
				Priority:    5,
				MaxAttempts: 3,
			})
			if createErr != nil {
				errCh <- createErr
				return
			}
			idCh <- job.ID
		}(i)
	}
	wg.Wait()
	close(errCh)
	close(idCh)

	for createErr := range errCh {
		t.Fatalf("concurrent Create failed: %v", createErr)
	}

	var firstID string
	for id := range idCh {
		if !jobs.IsValidUUID(id) {
			t.Fatalf("created ID %q is not a valid UUID", id)
		}
		if firstID == "" {
			firstID = id
		}
	}

	fetched, err := repo.GetByID(ctx, firstID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if fetched.Queue != queueName || fetched.Status != jobs.StatusPending {
		t.Fatalf("unexpected fetched job: %+v", fetched)
	}
	if fetched.CreatedAt.Location() != time.UTC || fetched.UpdatedAt.Location() != time.UTC {
		t.Fatalf("expected UTC timestamps, got %v / %v", fetched.CreatedAt, fetched.UpdatedAt)
	}

	_, err = repo.GetByID(ctx, "00000000-0000-4000-8000-000000000099")
	if !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("GetByID missing err = %v, want ErrNotFound", err)
	}
}

func TestRepositoryAttemptLifecycle(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)

	ctx, cancel := context.WithTimeout(context.Background(), 16*time.Second)
	defer cancel()

	outboxCount := func(jobID string) int {
		t.Helper()
		var count int
		if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events WHERE job_id = $1", jobID).Scan(&count); err != nil {
			t.Fatalf("count outbox events: %v", err)
		}
		return count
	}
	createJob := func(maxAttempts int) jobs.Job {
		t.Helper()
		job, err := repo.Create(ctx, jobs.CreateInput{
			Queue:       queueName,
			TaskName:    "test_task",
			Payload:     json.RawMessage(`{"ok":true}`),
			MaxAttempts: maxAttempts,
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		return job
	}

	t.Run("successful execution", func(t *testing.T) {
		job := createJob(2)
		if got := outboxCount(job.ID); got != 1 {
			t.Fatalf("initial outbox events = %d, want 1", got)
		}

		claim, err := repo.BeginAttempt(ctx, job.ID, time.Minute)
		if err != nil {
			t.Fatalf("BeginAttempt: %v", err)
		}
		if claim.AttemptNumber != 1 || claim.Job.Status != jobs.StatusProcessing || claim.Job.Attempts != 1 {
			t.Fatalf("unexpected claim: %+v", claim)
		}
		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); !errors.Is(err, jobs.ErrNotRunnable) {
			t.Fatalf("duplicate BeginAttempt err = %v, want ErrNotRunnable", err)
		}

		if err := repo.CompleteAttempt(ctx, job.ID, 1); err != nil {
			t.Fatalf("CompleteAttempt: %v", err)
		}
		if err := repo.CompleteAttempt(ctx, job.ID, 1); !errors.Is(err, jobs.ErrAttemptNotActive) {
			t.Fatalf("duplicate CompleteAttempt err = %v, want ErrAttemptNotActive", err)
		}

		got, err := repo.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.Status != jobs.StatusCompleted || got.Attempts != 1 {
			t.Fatalf("completed job = %+v", got)
		}
		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); !errors.Is(err, jobs.ErrNotRunnable) {
			t.Fatalf("BeginAttempt after completion err = %v, want ErrNotRunnable", err)
		}
	})

	t.Run("retry then dead", func(t *testing.T) {
		job := createJob(2)

		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
			t.Fatalf("BeginAttempt 1: %v", err)
		}
		if err := repo.FailAttempt(ctx, job.ID, 1, "first failure"); err != nil {
			t.Fatalf("FailAttempt 1: %v", err)
		}
		got, err := repo.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID after first failure: %v", err)
		}
		if got.Status != jobs.StatusPending || got.Attempts != 1 {
			t.Fatalf("job after first failure = %+v", got)
		}
		if got := outboxCount(job.ID); got != 2 {
			t.Fatalf("outbox events after retry = %d, want 2", got)
		}

		claim, err := repo.BeginAttempt(ctx, job.ID, time.Minute)
		if err != nil {
			t.Fatalf("BeginAttempt 2: %v", err)
		}
		if claim.AttemptNumber != 2 {
			t.Fatalf("second attempt number = %d, want 2", claim.AttemptNumber)
		}
		if err := repo.FailAttempt(ctx, job.ID, 2, "second failure"); err != nil {
			t.Fatalf("FailAttempt 2: %v", err)
		}
		got, err = repo.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID after second failure: %v", err)
		}
		if got.Status != jobs.StatusDead || got.Attempts != 2 {
			t.Fatalf("job after exhausting attempts = %+v", got)
		}
		if got := outboxCount(job.ID); got != 2 {
			t.Fatalf("outbox events after dead = %d, want 2", got)
		}
		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); !errors.Is(err, jobs.ErrNotRunnable) {
			t.Fatalf("BeginAttempt on dead job err = %v, want ErrNotRunnable", err)
		}
	})

	t.Run("stale lease takeover", func(t *testing.T) {
		job := createJob(3)

		if _, err := repo.BeginAttempt(ctx, job.ID, 50*time.Millisecond); err != nil {
			t.Fatalf("BeginAttempt 1: %v", err)
		}
		time.Sleep(80 * time.Millisecond)

		claim, err := repo.BeginAttempt(ctx, job.ID, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("BeginAttempt takeover: %v", err)
		}
		if claim.AttemptNumber != 2 {
			t.Fatalf("takeover attempt = %d, want 2", claim.AttemptNumber)
		}

		var attemptStatus, errorMessage string
		if err := pool.QueryRow(ctx, `
			SELECT status, COALESCE(error_message, '')
			FROM job_attempts
			WHERE job_id = $1 AND attempt_number = 1
		`, job.ID).Scan(&attemptStatus, &errorMessage); err != nil {
			t.Fatalf("query expired attempt: %v", err)
		}
		if attemptStatus != "failed" || errorMessage != "execution lease expired" {
			t.Fatalf("expired attempt = status %q error %q", attemptStatus, errorMessage)
		}

		if err := repo.CompleteAttempt(ctx, job.ID, 1); !errors.Is(err, jobs.ErrAttemptNotActive) {
			t.Fatalf("stale CompleteAttempt err = %v, want ErrAttemptNotActive", err)
		}
		if err := repo.CompleteAttempt(ctx, job.ID, 2); err != nil {
			t.Fatalf("CompleteAttempt takeover: %v", err)
		}
	})

	t.Run("missing job", func(t *testing.T) {
		if _, err := repo.BeginAttempt(ctx, "00000000-0000-4000-8000-000000000099", time.Minute); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("BeginAttempt missing job err = %v, want ErrNotFound", err)
		}
	})
}
