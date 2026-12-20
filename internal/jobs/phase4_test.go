package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/jobs"
)

func TestRepositoryProjectIsolation(t *testing.T) {
	pool := testPool(t)
	repo := jobs.NewRepository(pool)
	authRepo := auth.NewRepository(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	suffix := time.Now().UnixNano()
	projA, err := authRepo.CreateProject(ctx, fmt.Sprintf("iso-a-%d", suffix))
	if err != nil {
		t.Fatalf("create project A: %v", err)
	}
	projB, err := authRepo.CreateProject(ctx, fmt.Sprintf("iso-b-%d", suffix))
	if err != nil {
		t.Fatalf("create project B: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM projects WHERE id = ANY($1)", []string{projA.ID, projB.ID})
	})

	queueA := 1
	if _, err := repo.UpdateQueueConfigForProject(ctx, projA.ID, "shared", jobs.QueueConfigUpdate{MaxConcurrency: &queueA}); err != nil {
		t.Fatalf("queue config A: %v", err)
	}
	if _, err := repo.GetQueueConfigForProject(ctx, projB.ID, "shared"); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("project B sees project A queue err = %v, want ErrNotFound", err)
	}
	queueB := 9
	if _, err := repo.UpdateQueueConfigForProject(ctx, projB.ID, "shared", jobs.QueueConfigUpdate{MaxConcurrency: &queueB}); err != nil {
		t.Fatalf("queue config B: %v", err)
	}
	cfgA, err := repo.GetQueueConfigForProject(ctx, projA.ID, "shared")
	if err != nil || cfgA.MaxConcurrency == nil || *cfgA.MaxConcurrency != 1 {
		t.Fatalf("queue config A = %+v err=%v", cfgA, err)
	}

	jobA, created, err := repo.Create(ctx, jobs.CreateInput{ProjectID: projA.ID, Queue: "shared", TaskName: "t", Payload: json.RawMessage(`{"n":1}`), MaxAttempts: 2, IdempotencyKey: "same-key"})
	if err != nil || !created {
		t.Fatalf("create job A: %+v created=%v err=%v", jobA, created, err)
	}
	// Same idempotency key in another project is a distinct job.
	jobB, created, err := repo.Create(ctx, jobs.CreateInput{ProjectID: projB.ID, Queue: "shared", TaskName: "t", Payload: json.RawMessage(`{"n":1}`), MaxAttempts: 2, IdempotencyKey: "same-key"})
	if err != nil || !created || jobB.ID == jobA.ID {
		t.Fatalf("create job B: %+v created=%v err=%v", jobB, created, err)
	}
	// Replay within A returns the same job.
	replay, created, err := repo.Create(ctx, jobs.CreateInput{ProjectID: projA.ID, Queue: "shared", TaskName: "t", Payload: json.RawMessage(`{"n":1}`), MaxAttempts: 2, IdempotencyKey: "same-key"})
	if err != nil || created || replay.ID != jobA.ID {
		t.Fatalf("replay A: %+v created=%v err=%v", replay, created, err)
	}

	if _, err := repo.GetByIDForProject(ctx, projB.ID, jobA.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-project GetByID err = %v, want ErrNotFound", err)
	}
	if _, err := repo.ListAttemptsForProject(ctx, projB.ID, jobA.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-project ListAttempts err = %v, want ErrNotFound", err)
	}
	if _, err := repo.CancelForProject(ctx, projB.ID, jobA.ID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-project Cancel err = %v, want ErrNotFound", err)
	}
	gotA, err := repo.GetByIDForProject(ctx, projA.ID, jobA.ID)
	if err != nil || gotA.Status != jobs.StatusPending {
		t.Fatalf("job A after cross-project cancel attempt = %+v err=%v", gotA, err)
	}
	listB, err := repo.ListJobs(ctx, jobs.ListFilter{ProjectID: projB.ID, Queue: "shared", Limit: 10})
	if err != nil {
		t.Fatalf("ListJobs B: %v", err)
	}
	if len(listB) != 1 || listB[0].ID != jobB.ID {
		t.Fatalf("project B jobs = %+v, want only its own", listB)
	}
	// Owner can cancel.
	canceled, err := repo.CancelForProject(ctx, projA.ID, jobA.ID)
	if err != nil || canceled.Status != jobs.StatusCanceled {
		t.Fatalf("owner cancel = %+v err=%v", canceled, err)
	}
}
