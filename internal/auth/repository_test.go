package auth_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/database"
)

func testAuthRepo(t *testing.T) (*auth.Repository, context.Context) {
	t.Helper()
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping PostgreSQL integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)
	return auth.NewRepository(pool), ctx
}

func TestAuthRepositoryLifecycle(t *testing.T) {
	repo, ctx := testAuthRepo(t)
	name := fmt.Sprintf("test-project-%d", time.Now().UnixNano())

	project, err := repo.CreateProject(ctx, name)
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		// No pool handle here; project rows are unique per run and harmless.
		_ = cleanupCtx
		_ = cleanupCancel
	})
	if _, err := repo.CreateProject(ctx, name); !errors.Is(err, auth.ErrProjectExists) {
		t.Fatalf("duplicate project err = %v, want ErrProjectExists", err)
	}

	created, err := repo.CreateAPIKey(ctx, project.ID, "primary", nil)
	if err != nil {
		t.Fatalf("CreateAPIKey: %v", err)
	}
	if created.Plaintext == "" || created.APIKey.Prefix == "" {
		t.Fatalf("created key missing plaintext/prefix: %+v", created.APIKey)
	}

	principal, err := repo.Verify(ctx, created.Plaintext)
	if err != nil || principal.ProjectID != project.ID || principal.APIKeyID != created.APIKey.ID {
		t.Fatalf("Verify = %+v err=%v", principal, err)
	}
	if _, err := repo.Verify(ctx, "rl_live_wrong"); !errors.Is(err, auth.ErrInvalidKey) {
		t.Fatalf("Verify wrong err = %v, want ErrInvalidKey", err)
	}
	if _, err := repo.Verify(ctx, ""); !errors.Is(err, auth.ErrInvalidKey) {
		t.Fatalf("Verify empty err = %v, want ErrInvalidKey", err)
	}

	// Expiry is enforced.
	past := time.Now().Add(-time.Hour)
	expired, err := repo.CreateAPIKey(ctx, project.ID, "expired", &past)
	if err != nil {
		t.Fatalf("CreateAPIKey expired: %v", err)
	}
	if _, err := repo.Verify(ctx, expired.Plaintext); !errors.Is(err, auth.ErrInvalidKey) {
		t.Fatalf("Verify expired err = %v, want ErrInvalidKey", err)
	}

	// Rotation atomically replaces the key.
	rotated, err := repo.RotateAPIKey(ctx, project.ID, created.APIKey.ID, nil)
	if err != nil {
		t.Fatalf("RotateAPIKey: %v", err)
	}
	if rotated.Plaintext == created.Plaintext || rotated.APIKey.ID == created.APIKey.ID {
		t.Fatal("rotated key must be a fresh key")
	}
	if _, err := repo.Verify(ctx, created.Plaintext); !errors.Is(err, auth.ErrInvalidKey) {
		t.Fatalf("old key after rotation err = %v, want ErrInvalidKey", err)
	}
	if _, err := repo.Verify(ctx, rotated.Plaintext); err != nil {
		t.Fatalf("rotated key verify: %v", err)
	}
	// Rotating a revoked key fails and leaves state unchanged.
	if _, err := repo.RotateAPIKey(ctx, project.ID, created.APIKey.ID, nil); !errors.Is(err, auth.ErrInvalidKey) {
		t.Fatalf("rotate revoked err = %v, want ErrInvalidKey", err)
	}

	// Revoke is scoped to the owning project.
	other, err := repo.CreateProject(ctx, fmt.Sprintf("other-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("CreateProject other: %v", err)
	}
	if err := repo.RevokeAPIKey(ctx, other.ID, rotated.APIKey.ID); !errors.Is(err, auth.ErrNotFound) {
		t.Fatalf("cross-project revoke err = %v, want ErrNotFound", err)
	}
	if err := repo.RevokeAPIKey(ctx, project.ID, rotated.APIKey.ID); err != nil {
		t.Fatalf("RevokeAPIKey: %v", err)
	}
	if _, err := repo.Verify(ctx, rotated.Plaintext); !errors.Is(err, auth.ErrInvalidKey) {
		t.Fatalf("revoked key verify err = %v, want ErrInvalidKey", err)
	}

	keys, err := repo.ListAPIKeys(ctx, project.ID)
	if err != nil {
		t.Fatalf("ListAPIKeys: %v", err)
	}
	if len(keys) < 3 {
		t.Fatalf("listed keys = %d, want >= 3", len(keys))
	}
	for _, k := range keys {
		if k.ProjectID != project.ID {
			t.Fatalf("key from another project leaked: %+v", k)
		}
	}
}

func TestAPIKeyQuotaAndRotationAtBoundary(t *testing.T) {
	repo, ctx := testAuthRepo(t)
	limited := auth.NewRepositoryWithQuotas(mustPool(t, ctx), 2)
	_ = repo
	project, err := limited.CreateProject(ctx, fmt.Sprintf("keyquota-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	k1, err := limited.CreateAPIKey(ctx, project.ID, "k1", nil)
	if err != nil {
		t.Fatalf("key1: %v", err)
	}
	k2, err := limited.CreateAPIKey(ctx, project.ID, "k2", nil)
	if err != nil {
		t.Fatalf("key2: %v", err)
	}
	_ = k2
	if _, err := limited.CreateAPIKey(ctx, project.ID, "k3", nil); !errors.Is(err, auth.ErrQuotaExceeded) {
		t.Fatalf("key3 err = %v, want ErrQuotaExceeded", err)
	}
	// Rotation remains possible at the boundary (net-zero).
	rotated, err := limited.RotateAPIKey(ctx, project.ID, k1.APIKey.ID, nil)
	if err != nil {
		t.Fatalf("rotate at quota: %v", err)
	}
	if _, err := limited.Verify(ctx, rotated.Plaintext); err != nil {
		t.Fatalf("verify rotated: %v", err)
	}
	// Revoking frees a slot.
	if err := limited.RevokeAPIKey(ctx, project.ID, rotated.APIKey.ID); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if _, err := limited.CreateAPIKey(ctx, project.ID, "k4", nil); err != nil {
		t.Fatalf("create after revoke: %v", err)
	}
}

func mustPool(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}
