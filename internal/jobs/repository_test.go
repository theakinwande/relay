package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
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

	created, err := repo.Create(ctx, jobs.CreateInput{
		Queue:       "integration-emails",
		TaskName:    "send_test_email",
		Payload:     json.RawMessage(`{"email":"test@example.com"}`),
		Priority:    5,
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE id = $1", created.ID)
	})

	if !jobs.IsValidUUID(created.ID) {
		t.Fatalf("created ID %q is not a valid UUID", created.ID)
	}
	if created.Status != jobs.StatusPending {
		t.Fatalf("status = %q, want %q", created.Status, jobs.StatusPending)
	}

	fetched, err := repo.GetByID(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if fetched.ID != created.ID || fetched.Queue != created.Queue || fetched.TaskName != created.TaskName {
		t.Fatalf("fetched = %+v, want matching created %+v", fetched, created)
	}

	_, err = repo.GetByID(ctx, "00000000-0000-4000-8000-000000000099")
	if !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("GetByID missing err = %v, want ErrNotFound", err)
	}
}
