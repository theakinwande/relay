package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/theakinwande/relay/internal/jobs"
)

func TestRepositoryCancel(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	create := func(maxAttempts int, scheduled *time.Time) jobs.Job {
		t.Helper()
		job, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "task", Payload: json.RawMessage(`{"ok":true}`), MaxAttempts: maxAttempts, ScheduledAt: scheduled})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		return job
	}

	t.Run("pending and scheduled cancel", func(t *testing.T) {
		pending := create(2, nil)
		canceled, err := repo.Cancel(ctx, pending.ID)
		if err != nil {
			t.Fatalf("Cancel pending: %v", err)
		}
		if canceled.Status != jobs.StatusCanceled || canceled.CanceledAt == nil || canceled.FinishedAt == nil {
			t.Fatalf("canceled job = %+v", canceled)
		}
		// Idempotent second cancel.
		again, err := repo.Cancel(ctx, pending.ID)
		if err != nil || again.Status != jobs.StatusCanceled {
			t.Fatalf("second Cancel = %+v err %v", again, err)
		}
		if _, err := repo.BeginAttempt(ctx, pending.ID, time.Minute); !errors.Is(err, jobs.ErrNotRunnable) {
			t.Fatalf("BeginAttempt canceled err = %v, want ErrNotRunnable", err)
		}

		future := time.Now().UTC().Add(time.Hour)
		scheduled := create(2, &future)
		canceled, err = repo.Cancel(ctx, scheduled.ID)
		if err != nil || canceled.Status != jobs.StatusCanceled || canceled.ScheduledAt != nil {
			t.Fatalf("cancel scheduled = %+v err %v", canceled, err)
		}
	})

	t.Run("processing cancel wins over completion", func(t *testing.T) {
		job := create(3, nil)
		claim, err := repo.BeginAttempt(ctx, job.ID, time.Minute)
		if err != nil {
			t.Fatalf("BeginAttempt: %v", err)
		}
		canceled, err := repo.Cancel(ctx, job.ID)
		if err != nil || canceled.Status != jobs.StatusCanceled {
			t.Fatalf("Cancel processing = %+v err %v", canceled, err)
		}
		if err := repo.CompleteAttempt(ctx, job.ID, claim.AttemptNumber); !errors.Is(err, jobs.ErrAttemptNotActive) {
			t.Fatalf("CompleteAttempt after cancel err = %v, want ErrAttemptNotActive", err)
		}
		if err := repo.FailAttempt(ctx, job.ID, claim.AttemptNumber, "late failure", false, jobs.RetryPolicy{}); !errors.Is(err, jobs.ErrAttemptNotActive) {
			t.Fatalf("FailAttempt after cancel err = %v, want ErrAttemptNotActive", err)
		}
		attempts, err := repo.ListAttempts(ctx, job.ID)
		if err != nil {
			t.Fatalf("ListAttempts: %v", err)
		}
		if len(attempts) != 1 || attempts[0].Status != "canceled" {
			t.Fatalf("attempts = %+v, want one canceled", attempts)
		}
		got, err := repo.GetByID(ctx, job.ID)
		if err != nil || got.Status != jobs.StatusCanceled {
			t.Fatalf("job after races = %+v err %v", got, err)
		}
	})

	t.Run("terminal jobs cannot be canceled and missing job", func(t *testing.T) {
		job := create(1, nil)
		if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
			t.Fatalf("BeginAttempt: %v", err)
		}
		if err := repo.CompleteAttempt(ctx, job.ID, 1); err != nil {
			t.Fatalf("CompleteAttempt: %v", err)
		}
		if _, err := repo.Cancel(ctx, job.ID); !errors.Is(err, jobs.ErrNotCancelable) {
			t.Fatalf("Cancel completed err = %v, want ErrNotCancelable", err)
		}
		if _, err := repo.Cancel(ctx, "00000000-0000-4000-8000-000000000099"); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("Cancel missing err = %v, want ErrNotFound", err)
		}
	})
}

func TestRepositoryQueueConfigLimitsAndDefaults(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	seven := 7
	one := 1
	baseMs := int64(200)
	maxMs := int64(5000)
	cfg, err := repo.UpdateQueueConfig(ctx, queueName, jobs.QueueConfigUpdate{
		MaxConcurrency: &one, DefaultMaxAttempts: &seven,
		RetryBaseDelayMs: &baseMs, RetryMaxDelayMs: &maxMs,
	})
	if err != nil {
		t.Fatalf("UpdateQueueConfig: %v", err)
	}
	if cfg.MaxConcurrency == nil || *cfg.MaxConcurrency != 1 || cfg.DefaultMaxAttempts == nil || *cfg.DefaultMaxAttempts != 7 || cfg.RetryBaseDelay == nil || *cfg.RetryBaseDelay != 200*time.Millisecond {
		t.Fatalf("queue config = %+v", cfg)
	}

	// Omitted max_attempts uses the queue default.
	job1, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "t", Payload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("Create job1: %v", err)
	}
	if job1.MaxAttempts != 7 {
		t.Fatalf("job1 max_attempts = %d, want queue default 7", job1.MaxAttempts)
	}
	job2, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "t", Payload: json.RawMessage(`{}`), MaxAttempts: 2})
	if err != nil {
		t.Fatalf("Create job2: %v", err)
	}
	if job2.MaxAttempts != 2 {
		t.Fatalf("job2 max_attempts = %d, want explicit 2", job2.MaxAttempts)
	}

	if _, err := repo.BeginAttempt(ctx, job1.ID, time.Minute); err != nil {
		t.Fatalf("BeginAttempt job1: %v", err)
	}
	if _, err := repo.BeginAttempt(ctx, job2.ID, time.Minute); !errors.Is(err, jobs.ErrQueueFull) {
		t.Fatalf("BeginAttempt job2 err = %v, want ErrQueueFull", err)
	}
	if err := repo.CompleteAttempt(ctx, job1.ID, 1); err != nil {
		t.Fatalf("CompleteAttempt job1: %v", err)
	}
	if _, err := repo.BeginAttempt(ctx, job2.ID, time.Minute); err != nil {
		t.Fatalf("BeginAttempt job2 after slot freed: %v", err)
	}

	// Queue retry override wins over the global policy passed by the worker.
	if err := repo.FailAttempt(ctx, job2.ID, 1, "boom", false, jobs.RetryPolicy{BaseDelay: 10 * time.Millisecond, MaxDelay: time.Second}); err != nil {
		t.Fatalf("FailAttempt job2: %v", err)
	}
	got, err := repo.GetByID(ctx, job2.ID)
	if err != nil || got.Status != jobs.StatusScheduled || got.ScheduledAt == nil {
		t.Fatalf("job2 after failure = %+v err %v", got, err)
	}
	var delayMS float64
	if err := pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM (scheduled_at - updated_at)) * 1000 FROM jobs WHERE id = $1`, job2.ID).Scan(&delayMS); err != nil {
		t.Fatalf("query retry delay: %v", err)
	}
	if delayMS < 199 || delayMS > 201 {
		t.Fatalf("queue override retry delay = %.1fms, want 200ms", delayMS)
	}
}

func TestRepositoryJitteredRetryDelay(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	job, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "t", Payload: json.RawMessage(`{}`), MaxAttempts: 3})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
		t.Fatalf("BeginAttempt: %v", err)
	}
	// Jitter 0.5 with Rand()=1 scales by 1.5, clamped to MaxDelay (150ms).
	policy := jobs.RetryPolicy{BaseDelay: 100 * time.Millisecond, MaxDelay: 150 * time.Millisecond, Jitter: 0.5, Rand: func() float64 { return 1 }}
	if err := repo.FailAttempt(ctx, job.ID, 1, "boom", false, policy); err != nil {
		t.Fatalf("FailAttempt: %v", err)
	}
	var delayMS float64
	if err := pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM (scheduled_at - updated_at)) * 1000 FROM jobs WHERE id = $1`, job.ID).Scan(&delayMS); err != nil {
		t.Fatalf("query delay: %v", err)
	}
	if delayMS < 149 || delayMS > 151 {
		t.Fatalf("jittered delay = %.1fms, want clamped 150ms", delayMS)
	}
}

func TestRepositoryCleanupExpiredJobs(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	queueName := testQueueName(t)
	cleanupQueue(t, pool, queueName)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	makeTerminal := func(kind string) string {
		job, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "t", Payload: json.RawMessage(`{}`), MaxAttempts: 1})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		switch kind {
		case "completed":
			if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
				t.Fatalf("BeginAttempt: %v", err)
			}
			if err := repo.CompleteAttempt(ctx, job.ID, 1); err != nil {
				t.Fatalf("CompleteAttempt: %v", err)
			}
		case "dead":
			if _, err := repo.BeginAttempt(ctx, job.ID, time.Minute); err != nil {
				t.Fatalf("BeginAttempt: %v", err)
			}
			if err := repo.FailAttempt(ctx, job.ID, 1, "boom", true, jobs.RetryPolicy{}); err != nil {
				t.Fatalf("FailAttempt: %v", err)
			}
		case "canceled":
			if _, err := repo.Cancel(ctx, job.ID); err != nil {
				t.Fatalf("Cancel: %v", err)
			}
		}
		return job.ID
	}

	oldCompleted := makeTerminal("completed")
	freshCompleted := makeTerminal("completed")
	oldDead := makeTerminal("dead")
	oldCanceled := makeTerminal("canceled")
	pendingJob, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "t", Payload: json.RawMessage(`{}`), MaxAttempts: 1})
	if err != nil {
		t.Fatalf("Create pending: %v", err)
	}
	processingJob, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "t", Payload: json.RawMessage(`{}`), MaxAttempts: 1})
	if err != nil {
		t.Fatalf("Create processing: %v", err)
	}
	if _, err := repo.BeginAttempt(ctx, processingJob.ID, time.Minute); err != nil {
		t.Fatalf("BeginAttempt processing: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE jobs SET finished_at = NOW() - INTERVAL '48 hours', updated_at = NOW() - INTERVAL '48 hours'
		WHERE id = ANY($1)
	`, []string{oldCompleted, oldDead, oldCanceled}); err != nil {
		t.Fatalf("age terminal jobs: %v", err)
	}
	// Backdating must not make the processing job eligible: it has no
	// finished_at and is excluded by status.
	policy := jobs.RetentionPolicy{Completed: 24 * time.Hour, Dead: 24 * time.Hour, Canceled: 24 * time.Hour}
	// Other packages share this database and may also have eligible rows, so
	// the global batch can delete more than the three rows created here.
	deleted, err := repo.CleanupExpiredJobs(ctx, policy, 100)
	if err != nil {
		t.Fatalf("CleanupExpiredJobs: %v", err)
	}
	if deleted < 3 {
		t.Fatalf("deleted = %d, want at least 3", deleted)
	}
	for _, id := range []string{oldCompleted, oldDead, oldCanceled} {
		if _, err := repo.GetByID(ctx, id); !errors.Is(err, jobs.ErrNotFound) {
			t.Fatalf("job %s err = %v, want ErrNotFound", id, err)
		}
	}
	for _, id := range []string{freshCompleted, pendingJob.ID, processingJob.ID} {
		if _, err := repo.GetByID(ctx, id); err != nil {
			t.Fatalf("retained job %s: %v", id, err)
		}
	}
	// Zero retention disables cleanup.
	deleted, err = repo.CleanupExpiredJobs(ctx, jobs.RetentionPolicy{}, 100)
	if err != nil || deleted != 0 {
		t.Fatalf("disabled cleanup deleted = %d err = %v, want 0", deleted, err)
	}
}
