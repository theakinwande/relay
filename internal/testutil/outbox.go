// Package testutil holds helpers shared by database-backed test packages.
package testutil

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/theakinwande/relay/internal/outbox"
)

// outboxPublishingLockKey serializes tests that drain the global outbox table
// across test packages sharing one PostgreSQL database.
const outboxPublishingLockKey int64 = 5928464868644656468

// LockOutboxPublishing serializes tests that drain the global outbox table.
// Multiple test packages share one PostgreSQL database and Go runs packages in
// parallel, so without this lock another package's publisher can consume an
// event this test is asserting on.
func LockOutboxPublishing(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire advisory lock connection: %v", err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, outboxPublishingLockKey); err != nil {
		conn.Release()
		t.Fatalf("acquire outbox test lock: %v", err)
	}
	t.Cleanup(func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, outboxPublishingLockKey); err != nil {
			t.Errorf("release outbox test lock: %v", err)
		}
		conn.Release()
	})
}

// DrainOutbox publishes batches until the global outbox has no unpublished
// events left. Callers must hold LockOutboxPublishing.
func DrainOutbox(t *testing.T, ctx context.Context, publisher *outbox.Publisher) {
	t.Helper()
	for i := 0; i < 20; i++ {
		published, err := publisher.PublishBatch(ctx)
		if err != nil {
			t.Fatalf("publish batch: %v", err)
		}
		if published == 0 {
			return
		}
	}
	t.Fatal("outbox did not drain within 20 batches")
}
