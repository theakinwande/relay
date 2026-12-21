package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/jobs"
)

func TestRepositoryQuotas(t *testing.T) {
	pool := testPool(t)
	authRepo := auth.NewRepository(pool)
	repo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{MaxActiveJobs: 2, MaxQueues: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	suffix := time.Now().UnixNano()
	project, err := authRepo.CreateProject(ctx, fmt.Sprintf("quota-%d", suffix))
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM projects WHERE id = $1", project.ID)
	})
	create := func(queue, key string) (jobs.Job, bool, error) {
		return repo.Create(ctx, jobs.CreateInput{
			ProjectID: project.ID, Queue: queue, TaskName: "t",
			Payload: json.RawMessage(`{"ok":true}`), MaxAttempts: 2, IdempotencyKey: key,
		})
	}

	job1, created, err := create("q1", "k1")
	if err != nil || !created {
		t.Fatalf("create 1: %+v created=%v err=%v", job1, created, err)
	}
	job2, _, err := create("q1", "k2")
	if err != nil {
		t.Fatalf("create 2: %v", err)
	}
	// At the active-job quota (2 pending).
	if _, _, err := create("q1", "k3"); !errors.Is(err, jobs.ErrQuotaExceeded) {
		t.Fatalf("create 3 err = %v, want ErrQuotaExceeded", err)
	}
	// Idempotent replay still succeeds at quota.
	replay, created, err := create("q1", "k1")
	if err != nil || created || replay.ID != job1.ID {
		t.Fatalf("replay at quota: %+v created=%v err=%v", replay, created, err)
	}
	// Queue quota: a second queue in this project is refused.
	if _, _, err := create("q2", "k4"); !errors.Is(err, jobs.ErrQuotaExceeded) {
		t.Fatalf("new queue err = %v, want ErrQuotaExceeded", err)
	}
	if _, err := repo.UpdateQueueConfigForProject(ctx, project.ID, "q3", jobs.QueueConfigUpdate{}); !errors.Is(err, jobs.ErrQuotaExceeded) {
		t.Fatalf("update new queue err = %v, want ErrQuotaExceeded", err)
	}
	// Updating the existing queue is always allowed.
	if _, err := repo.UpdateQueueConfigForProject(ctx, project.ID, "q1", jobs.QueueConfigUpdate{}); err != nil {
		t.Fatalf("update existing queue: %v", err)
	}
	// Completing a job frees an active slot (terminal jobs don't count).
	if _, err := repo.BeginAttempt(ctx, job1.ID, time.Minute); err != nil {
		t.Fatalf("BeginAttempt: %v", err)
	}
	if err := repo.CompleteAttempt(ctx, job1.ID, 1); err != nil {
		t.Fatalf("CompleteAttempt: %v", err)
	}
	if _, _, err := create("q1", "k5"); err != nil {
		t.Fatalf("create after completion freed slot: %v", err)
	}
	_ = job2

	// Another project is unaffected by this project's quotas.
	other, err := authRepo.CreateProject(ctx, fmt.Sprintf("quota-other-%d", suffix))
	if err != nil {
		t.Fatalf("CreateProject other: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM projects WHERE id = $1", other.ID)
	})
	if _, _, err := repo.Create(ctx, jobs.CreateInput{ProjectID: other.ID, Queue: "q1", TaskName: "t", Payload: json.RawMessage(`{}`), MaxAttempts: 1}); err != nil {
		t.Fatalf("other project create: %v", err)
	}
}

func TestRepositoryQuotaConcurrency(t *testing.T) {
	pool := testPool(t)
	authRepo := auth.NewRepository(pool)
	repo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{MaxActiveJobs: 5, MaxQueues: 10})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	project, err := authRepo.CreateProject(ctx, fmt.Sprintf("quota-conc-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM projects WHERE id = $1", project.ID)
	})

	const workers = 20
	var createdCount, quotaCount atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_, created, err := repo.Create(ctx, jobs.CreateInput{
				ProjectID: project.ID, Queue: "q", TaskName: "t",
				Payload: json.RawMessage(`{"ok":true}`), MaxAttempts: 1,
				IdempotencyKey: fmt.Sprintf("conc-%d", n),
			})
			switch {
			case err == nil && created:
				createdCount.Add(1)
			case errors.Is(err, jobs.ErrQuotaExceeded):
				quotaCount.Add(1)
			default:
				t.Errorf("concurrent create err = %v created=%v", err, created)
			}
		}(i)
	}
	wg.Wait()
	if createdCount.Load() != 5 || quotaCount.Load() != workers-5 {
		t.Fatalf("created = %d quota = %d, want 5/%d", createdCount.Load(), quotaCount.Load(), workers-5)
	}
}

func TestRepositoryQueueQuotaConcurrency(t *testing.T) {
	pool := testPool(t)
	authRepo := auth.NewRepository(pool)
	repo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{MaxActiveJobs: 100, MaxQueues: 3})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	project, err := authRepo.CreateProject(ctx, fmt.Sprintf("queue-quota-conc-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM projects WHERE id = $1", project.ID)
	})

	const workers = 15
	var createdCount, quotaCount atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_, created, err := repo.Create(ctx, jobs.CreateInput{
				ProjectID:      project.ID,
				Queue:          fmt.Sprintf("q-%d", n),
				TaskName:       "t",
				Payload:        json.RawMessage(`{"ok":true}`),
				MaxAttempts:    1,
				IdempotencyKey: fmt.Sprintf("qconc-%d", n),
			})
			switch {
			case err == nil && created:
				createdCount.Add(1)
			case errors.Is(err, jobs.ErrQuotaExceeded):
				quotaCount.Add(1)
			default:
				t.Errorf("concurrent queue create err = %v created=%v", err, created)
			}
		}(i)
	}
	wg.Wait()
	if createdCount.Load() != 3 || quotaCount.Load() != workers-3 {
		t.Fatalf("queues created = %d quota = %d, want 3/%d", createdCount.Load(), quotaCount.Load(), workers-3)
	}
	var queueCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM queues WHERE project_id = $1`, project.ID).Scan(&queueCount); err != nil {
		t.Fatalf("count queues: %v", err)
	}
	if queueCount != 3 {
		t.Fatalf("queue count = %d, want 3", queueCount)
	}
}

func TestRepositoryPerProjectQuotaColumnsOverride(t *testing.T) {
	pool := testPool(t)
	authRepo := auth.NewRepository(pool)
	// Global default is generous; the project column (1) must win.
	repo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{MaxActiveJobs: 100, MaxQueues: 100})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	project, err := authRepo.CreateProject(ctx, fmt.Sprintf("quota-col-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM projects WHERE id = $1", project.ID)
	})
	if _, err := pool.Exec(ctx, "UPDATE projects SET max_active_jobs = 1 WHERE id = $1", project.ID); err != nil {
		t.Fatalf("set project quota: %v", err)
	}
	if _, _, err := repo.Create(ctx, jobs.CreateInput{ProjectID: project.ID, Queue: "q", TaskName: "t", Payload: json.RawMessage(`{}`), MaxAttempts: 1}); err != nil {
		t.Fatalf("first create: %v", err)
	}
	if _, _, err := repo.Create(ctx, jobs.CreateInput{ProjectID: project.ID, Queue: "q", TaskName: "t", Payload: json.RawMessage(`{}`), MaxAttempts: 1}); !errors.Is(err, jobs.ErrQuotaExceeded) {
		t.Fatalf("second create err = %v, want ErrQuotaExceeded from project column", err)
	}
}
