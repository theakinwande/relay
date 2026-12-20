package relayclient_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/database"
	relayhttp "github.com/theakinwande/relay/internal/http"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/sdk"
)

func TestSDKIntegrationAgainstRealAPI(t *testing.T) {
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping SDK integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)

	authRepo := auth.NewRepository(pool)
	jobRepo := jobs.NewRepository(pool)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	handler := relayhttp.NewServer(logger, pool, jobRepo, relayhttp.WithAuth(authRepo, "bootstrap-secret-token"), relayhttp.WithKeyManager(authRepo))
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	suffix := time.Now().UnixNano()
	project, err := authRepo.CreateProject(ctx, fmt.Sprintf("sdk-test-%d", suffix))
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM projects WHERE id = $1", project.ID)
	})
	keyA, err := authRepo.CreateAPIKey(ctx, project.ID, "sdk", nil)
	if err != nil {
		t.Fatalf("CreateAPIKey: %v", err)
	}
	other, err := authRepo.CreateProject(ctx, fmt.Sprintf("sdk-other-%d", suffix))
	if err != nil {
		t.Fatalf("CreateProject other: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM projects WHERE id = $1", other.ID)
	})
	keyB, err := authRepo.CreateAPIKey(ctx, other.ID, "sdk-other", nil)
	if err != nil {
		t.Fatalf("CreateAPIKey other: %v", err)
	}

	newClient := func(apiKey string) *relayclient.Client {
		client, err := relayclient.NewClient(relayclient.Config{BaseURL: srv.URL, APIKey: apiKey})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		return client
	}
	client := newClient(keyA.Plaintext)
	otherClient := newClient(keyB.Plaintext)

	job, created, err := client.SubmitJob(ctx, relayclient.SubmitJobRequest{
		Queue: "emails", TaskName: "send", Payload: json.RawMessage(`{"email":"dev@example.com"}`),
		IdempotencyKey: "sdk-key-1",
	})
	if err != nil || !created || job.ProjectID != project.ID {
		t.Fatalf("SubmitJob = %+v created=%v err=%v", job, created, err)
	}
	replay, created, err := client.SubmitJob(ctx, relayclient.SubmitJobRequest{
		Queue: "emails", TaskName: "send", Payload: json.RawMessage(`{"email":"dev@example.com"}`),
		IdempotencyKey: "sdk-key-1",
	})
	if err != nil || created || replay.ID != job.ID {
		t.Fatalf("replay = %+v created=%v err=%v", replay, created, err)
	}

	got, err := client.GetJob(ctx, job.ID)
	if err != nil || got.ID != job.ID {
		t.Fatalf("GetJob = %+v err=%v", got, err)
	}
	if _, err := otherClient.GetJob(ctx, job.ID); !relayclient.IsNotFound(err) {
		t.Fatalf("cross-project GetJob err = %v, want IsNotFound", err)
	}
	if _, err := otherClient.CancelJob(ctx, job.ID); !relayclient.IsNotFound(err) {
		t.Fatalf("cross-project Cancel err = %v, want IsNotFound", err)
	}

	badClient := newClient("rl_live_invalidkeyinvalidkeyinvalid12")
	if _, err := badClient.GetJob(ctx, job.ID); !relayclient.IsUnauthorized(err) {
		t.Fatalf("invalid key err = %v, want IsUnauthorized", err)
	}

	if err := authRepo.RevokeAPIKey(ctx, project.ID, keyA.APIKey.ID); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if _, err := client.GetJob(ctx, job.ID); !relayclient.IsUnauthorized(err) {
		t.Fatalf("revoked key err = %v, want IsUnauthorized", err)
	}
	// Fresh key via rotation path still cannot be tested after revoke of the
	// only key; create a new key directly for the remaining assertions.
	keyA2, err := authRepo.CreateAPIKey(ctx, project.ID, "sdk2", nil)
	if err != nil {
		t.Fatalf("CreateAPIKey 2: %v", err)
	}
	client = newClient(keyA2.Plaintext)

	cfg, err := client.UpdateQueue(ctx, "emails", relayclient.QueueConfig{MaxConcurrency: relayclient.Int(3)})
	if err != nil || cfg.MaxConcurrency == nil || *cfg.MaxConcurrency != 3 {
		t.Fatalf("UpdateQueue = %+v err=%v", cfg, err)
	}
	if _, err := otherClient.GetQueue(ctx, "emails"); !relayclient.IsNotFound(err) {
		t.Fatalf("cross-project GetQueue err = %v, want IsNotFound", err)
	}

	canceled, err := client.CancelJob(ctx, job.ID)
	if err != nil || canceled.Status != relayclient.StatusCanceled {
		t.Fatalf("CancelJob = %+v err=%v", canceled, err)
	}
	attempts, err := client.ListAttempts(ctx, job.ID)
	if err != nil || len(attempts) != 0 {
		t.Fatalf("ListAttempts = %+v err=%v", attempts, err)
	}
	listed, err := client.ListJobs(ctx, relayclient.ListJobsOptions{Queue: "emails", Limit: 10})
	if err != nil || len(listed.Jobs) != 1 || listed.Jobs[0].ID != job.ID {
		t.Fatalf("ListJobs = %+v err=%v", listed, err)
	}
}
