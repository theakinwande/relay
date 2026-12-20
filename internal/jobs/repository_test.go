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

	"relay/internal/database"
	"relay/internal/jobs"
)

func TestRepositoryCreateAndGetByID(t *testing.T) {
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
	defer pool.Close()

	repo := jobs.NewRepository(pool)
	queueName := fmt.Sprintf("integration-emails-%d", time.Now().UnixNano())

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName)
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM queues WHERE name = $1", queueName)
	})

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
