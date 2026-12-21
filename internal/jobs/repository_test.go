package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/theakinwande/relay/internal/database"
	"github.com/theakinwande/relay/internal/jobs"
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
			job, created, createErr := repo.Create(ctx, jobs.CreateInput{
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
			if !created {
				errCh <- errors.New("expected newly created job")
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

func TestRepositoryPersistsCorrelationID(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	job, created, err := repo.Create(ctx, jobs.CreateInput{
		Queue:         queueName,
		TaskName:      "noop",
		Payload:       json.RawMessage(`{"ok":true}`),
		CorrelationID: "corr-repo-test",
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if !created {
		t.Fatal("expected new job")
	}
	if job.CorrelationID != "corr-repo-test" {
		t.Fatalf("created correlation_id = %q", job.CorrelationID)
	}
	fetched, err := repo.GetByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if fetched.CorrelationID != "corr-repo-test" {
		t.Fatalf("fetched correlation_id = %q, want corr-repo-test", fetched.CorrelationID)
	}

	// A job without a correlation ID keeps the column default empty and
	// remains readable.
	plain, _, err := repo.Create(ctx, jobs.CreateInput{
		Queue:    queueName,
		TaskName: "noop",
		Payload:  json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create without correlation: %v", err)
	}
	if plain.CorrelationID != "" {
		t.Fatalf("default correlation_id = %q, want empty", plain.CorrelationID)
	}

	// Correlation IDs are capped at 128 bytes before persistence.
	long := strings.Repeat("x", 200)
	truncated, _, err := repo.Create(ctx, jobs.CreateInput{
		Queue:         queueName,
		TaskName:      "noop",
		Payload:       json.RawMessage(`{}`),
		CorrelationID: long,
	})
	if err != nil {
		t.Fatalf("create long correlation: %v", err)
	}
	if len(truncated.CorrelationID) != jobs.MaxCorrelationIDLen {
		t.Fatalf("correlation_id length = %d, want %d", len(truncated.CorrelationID), jobs.MaxCorrelationIDLen)
	}
}

func TestRepositoryIdempotency(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	key := fmt.Sprintf("idem-%d", time.Now().UnixNano())
	input := jobs.CreateInput{
		Queue:          queueName,
		TaskName:       "send_email",
		Payload:        json.RawMessage(`{"email":"dev@example.com","n":1}`),
		Priority:       2,
		MaxAttempts:    4,
		IdempotencyKey: key,
	}

	first, created, err := repo.Create(ctx, input)
	if err != nil {
		t.Fatalf("first Create: %v", err)
	}
	if !created {
		t.Fatal("first Create created = false, want true")
	}

	replay, created, err := repo.Create(ctx, input)
	if err != nil {
		t.Fatalf("replay Create: %v", err)
	}
	if created || replay.ID != first.ID {
		t.Fatalf("replay = created %v id %s, want existing %s", created, replay.ID, first.ID)
	}

	var jobCount, outboxCount int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM jobs WHERE queue_id = (SELECT id FROM queues WHERE name = $1)
	`, queueName).Scan(&jobCount); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE job_id = $1`, first.ID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox events: %v", err)
	}
	if jobCount != 1 || outboxCount != 1 {
		t.Fatalf("jobs = %d outbox = %d, want 1 and 1", jobCount, outboxCount)
	}

	conflicting := input
	conflicting.Payload = json.RawMessage(`{"email":"other@example.com"}`)
	if _, _, err := repo.Create(ctx, conflicting); !errors.Is(err, jobs.ErrIdempotencyConflict) {
		t.Fatalf("conflicting idempotency key err = %v, want ErrIdempotencyConflict", err)
	}

	// Concurrent submissions with the same key must deduplicate to one job.
	concurrentKey := fmt.Sprintf("idem-concurrent-%d", time.Now().UnixNano())
	const workers = 5
	errCh := make(chan error, workers)
	idCh := make(chan string, workers)
	createdCount := make(chan bool, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			job, wasCreated, createErr := repo.Create(ctx, jobs.CreateInput{
				Queue:          queueName,
				TaskName:       "concurrent",
				Payload:        json.RawMessage(`{"ok":true}`),
				MaxAttempts:    2,
				IdempotencyKey: concurrentKey,
			})
			if createErr != nil {
				errCh <- createErr
				return
			}
			idCh <- job.ID
			createdCount <- wasCreated
		}()
	}
	wg.Wait()
	close(errCh)
	close(idCh)
	close(createdCount)

	for createErr := range errCh {
		t.Fatalf("concurrent idempotent Create: %v", createErr)
	}
	var expectedID string
	createdTotal := 0
	for id := range idCh {
		if expectedID == "" {
			expectedID = id
		}
		if id != expectedID {
			t.Fatalf("concurrent idempotent jobs have different IDs %s and %s", expectedID, id)
		}
	}
	for wasCreated := range createdCount {
		if wasCreated {
			createdTotal++
		}
	}
	if createdTotal != 1 {
		t.Fatalf("created total = %d, want 1", createdTotal)
	}
}

func TestRepositoryAttemptLifecycle(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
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
		job, created, err := repo.Create(ctx, jobs.CreateInput{
			Queue:       queueName,
			TaskName:    "test_task",
			Payload:     json.RawMessage(`{"ok":true}`),
			MaxAttempts: maxAttempts,
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if !created {
			t.Fatal("Create: expected new job")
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

	t.Run("transient failure schedules retry with backoff", func(t *testing.T) {
		job := createJob(3)
		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
			t.Fatalf("BeginAttempt: %v", err)
		}
		retry := jobs.RetryPolicy{BaseDelay: 150 * time.Millisecond, MaxDelay: time.Second}
		if err := repo.FailAttempt(ctx, job.ID, 1, "temporary failure", false, retry); err != nil {
			t.Fatalf("FailAttempt: %v", err)
		}

		got, err := repo.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.Status != jobs.StatusScheduled || got.Attempts != 1 || got.ScheduledAt == nil {
			t.Fatalf("job after transient failure = %+v", got)
		}
		var delayMS float64
		if err := pool.QueryRow(ctx, `
			SELECT EXTRACT(EPOCH FROM (scheduled_at - updated_at)) * 1000
			FROM jobs WHERE id = $1
		`, job.ID).Scan(&delayMS); err != nil {
			t.Fatalf("query scheduled delay: %v", err)
		}
		if delayMS < 149 || delayMS > 151 {
			t.Fatalf("retry backoff delay = %.3fms, want 150ms", delayMS)
		}
		if used := outboxCount(job.ID); used != 1 {
			t.Fatalf("outbox events after scheduled retry = %d, want 1", used)
		}
		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); !errors.Is(err, jobs.ErrNotRunnable) {
			t.Fatalf("BeginAttempt on scheduled job err = %v, want ErrNotRunnable", err)
		}

		attempts, err := repo.ListAttempts(ctx, job.ID)
		if err != nil {
			t.Fatalf("ListAttempts: %v", err)
		}
		if len(attempts) != 1 || attempts[0].Status != "failed" || attempts[0].ErrorMessage == nil || *attempts[0].ErrorMessage != "temporary failure" {
			t.Fatalf("attempts after failure = %+v", attempts)
		}
	})

	t.Run("retry then dead", func(t *testing.T) {
		job := createJob(2)
		retry := jobs.RetryPolicy{BaseDelay: 0}

		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
			t.Fatalf("BeginAttempt 1: %v", err)
		}
		if err := repo.FailAttempt(ctx, job.ID, 1, "first failure", false, retry); err != nil {
			t.Fatalf("FailAttempt 1: %v", err)
		}
		got, err := repo.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID after first failure: %v", err)
		}
		if got.Status != jobs.StatusPending || got.Attempts != 1 {
			t.Fatalf("job after first failure = %+v", got)
		}
		// The original dispatch event was never published in this repository
		// test, so the single unpublished event covers the retry dispatch.
		if got := outboxCount(job.ID); got != 1 {
			t.Fatalf("outbox events after retry = %d, want 1", got)
		}

		claim, err := repo.BeginAttempt(ctx, job.ID, time.Minute)
		if err != nil {
			t.Fatalf("BeginAttempt 2: %v", err)
		}
		if claim.AttemptNumber != 2 {
			t.Fatalf("second attempt number = %d, want 2", claim.AttemptNumber)
		}
		if err := repo.FailAttempt(ctx, job.ID, 2, "second failure", false, retry); err != nil {
			t.Fatalf("FailAttempt 2: %v", err)
		}
		got, err = repo.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID after second failure: %v", err)
		}
		if got.Status != jobs.StatusDead || got.Attempts != 2 {
			t.Fatalf("job after exhausting attempts = %+v", got)
		}
		if got := outboxCount(job.ID); got != 1 {
			t.Fatalf("outbox events after dead = %d, want 1", got)
		}
		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); !errors.Is(err, jobs.ErrNotRunnable) {
			t.Fatalf("BeginAttempt on dead job err = %v, want ErrNotRunnable", err)
		}
	})

	t.Run("permanent failure moves directly to dead", func(t *testing.T) {
		job := createJob(5)
		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
			t.Fatalf("BeginAttempt: %v", err)
		}
		if err := repo.FailAttempt(ctx, job.ID, 1, "invalid payload", true, jobs.RetryPolicy{BaseDelay: time.Second}); err != nil {
			t.Fatalf("FailAttempt: %v", err)
		}
		got, err := repo.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.Status != jobs.StatusDead || got.Attempts != 1 {
			t.Fatalf("job after permanent failure = %+v", got)
		}
		if got := outboxCount(job.ID); got != 1 {
			t.Fatalf("outbox events after permanent failure = %d, want 1", got)
		}
	})

	t.Run("stale lease takeover", func(t *testing.T) {
		job := createJob(3)

		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
			t.Fatalf("BeginAttempt 1: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			UPDATE job_attempts SET started_at = NOW() - INTERVAL '10 minutes'
			WHERE job_id = $1 AND attempt_number = 1
		`, job.ID); err != nil {
			t.Fatalf("age attempt: %v", err)
		}

		claim, err := repo.BeginAttempt(ctx, job.ID, time.Minute)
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

func TestRepositoryRecoverStaleJobs(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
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
		job, _, err := repo.Create(ctx, jobs.CreateInput{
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

	retryJob := createJob(2)
	if _, err := repo.BeginAttempt(ctx, retryJob.ID, time.Minute); err != nil {
		t.Fatalf("BeginAttempt retryJob: %v", err)
	}
	deadJob := createJob(1)
	if _, err := repo.BeginAttempt(ctx, deadJob.ID, time.Minute); err != nil {
		t.Fatalf("BeginAttempt deadJob: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE jobs SET updated_at = NOW() - INTERVAL '10 minutes' WHERE id = ANY($1)
	`, []string{retryJob.ID, deadJob.ID}); err != nil {
		t.Fatalf("age processing jobs: %v", err)
	}

	recovered, err := repo.RecoverStaleJobs(ctx, time.Minute, jobs.RetryPolicy{BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second}, 100)
	if err != nil {
		t.Fatalf("RecoverStaleJobs: %v", err)
	}
	if recovered != 2 {
		t.Fatalf("recovered = %d, want 2", recovered)
	}

	gotRetry, err := repo.GetByID(ctx, retryJob.ID)
	if err != nil {
		t.Fatalf("GetByID retryJob: %v", err)
	}
	if gotRetry.Status != jobs.StatusScheduled || gotRetry.Attempts != 1 || gotRetry.ScheduledAt == nil {
		t.Fatalf("recovered retry job = %+v", gotRetry)
	}
	if used := outboxCount(retryJob.ID); used != 1 {
		t.Fatalf("retry job outbox events = %d, want 1 before promotion", used)
	}

	gotDead, err := repo.GetByID(ctx, deadJob.ID)
	if err != nil {
		t.Fatalf("GetByID deadJob: %v", err)
	}
	if gotDead.Status != jobs.StatusDead || gotDead.Attempts != 1 {
		t.Fatalf("recovered dead job = %+v", gotDead)
	}
	deadAttempts, err := repo.ListAttempts(ctx, deadJob.ID)
	if err != nil {
		t.Fatalf("ListAttempts deadJob: %v", err)
	}
	if len(deadAttempts) != 1 || deadAttempts[0].Status != "failed" || deadAttempts[0].ErrorMessage == nil || *deadAttempts[0].ErrorMessage != "execution lease expired" {
		t.Fatalf("dead job attempts = %+v", deadAttempts)
	}

	again, err := repo.RecoverStaleJobs(ctx, time.Minute, jobs.RetryPolicy{BaseDelay: time.Second}, 100)
	if err != nil {
		t.Fatalf("second RecoverStaleJobs: %v", err)
	}
	if again != 0 {
		t.Fatalf("second recovery = %d, want 0", again)
	}
}

func TestRepositoryDelayedJobsListings(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	future := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
	delayed, created, err := repo.Create(ctx, jobs.CreateInput{
		Queue:       queueName,
		TaskName:    "delayed_task",
		Payload:     json.RawMessage(`{"delayed":true}`),
		MaxAttempts: 2,
		ScheduledAt: &future,
	})
	if err != nil {
		t.Fatalf("Create delayed: %v", err)
	}
	if !created || delayed.Status != jobs.StatusScheduled || delayed.ScheduledAt == nil || !delayed.ScheduledAt.Equal(future) {
		t.Fatalf("delayed job = %+v, want scheduled at %v", delayed, future)
	}
	if got := outboxEventsCount(t, ctx, pool, delayed.ID); got != 0 {
		t.Fatalf("delayed job outbox events = %d, want 0", got)
	}

	immediate, _, err := repo.Create(ctx, jobs.CreateInput{
		Queue:       queueName,
		TaskName:    "immediate_task",
		Payload:     json.RawMessage(`{"delayed":false}`),
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("Create immediate: %v", err)
	}

	scheduledList, err := repo.ListJobs(ctx, jobs.ListFilter{Queue: queueName, Status: jobs.StatusScheduled, Limit: 10})
	if err != nil {
		t.Fatalf("ListJobs scheduled: %v", err)
	}
	if len(scheduledList) != 1 || scheduledList[0].ID != delayed.ID {
		t.Fatalf("scheduled jobs = %+v", scheduledList)
	}

	pendingList, err := repo.ListJobs(ctx, jobs.ListFilter{Queue: queueName, Status: jobs.StatusPending, Limit: 10})
	if err != nil {
		t.Fatalf("ListJobs pending: %v", err)
	}
	if len(pendingList) != 1 || pendingList[0].ID != immediate.ID {
		t.Fatalf("pending jobs = %+v", pendingList)
	}

	all, err := repo.ListJobs(ctx, jobs.ListFilter{Queue: queueName, Limit: 10})
	if err != nil {
		t.Fatalf("ListJobs all: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("all jobs = %d, want 2", len(all))
	}

	attempts, err := repo.ListAttempts(ctx, immediate.ID)
	if err != nil {
		t.Fatalf("ListAttempts empty: %v", err)
	}
	if len(attempts) != 0 {
		t.Fatalf("attempts for unclaimed job = %d, want 0", len(attempts))
	}
	if _, err := repo.ListAttempts(ctx, "00000000-0000-4000-8000-000000000099"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("ListAttempts missing job err = %v, want ErrNotFound", err)
	}
}

func outboxEventsCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, jobID string) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events WHERE job_id = $1", jobID).Scan(&count); err != nil {
		t.Fatalf("count outbox events: %v", err)
	}
	return count
}
