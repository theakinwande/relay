package queue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisStreamsClient(t *testing.T) {
	addr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("RELAY_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() {
		_ = rdb.Close()
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	suffix := time.Now().UnixNano()
	stream := fmt.Sprintf("relay:test:%d", suffix)
	group := fmt.Sprintf("relay-test-group-%d", suffix)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if err := rdb.Del(cleanupCtx, stream).Err(); err != nil {
			t.Errorf("cleanup redis stream %s: %v", stream, err)
		}
	})

	client := newClient(rdb, stream, group)
	if err := client.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	if err := client.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup idempotent: %v", err)
	}

	jobIDs := []string{"job-1", "job-2"}
	for _, id := range jobIDs {
		if err := client.PublishJob(ctx, id); err != nil {
			t.Fatalf("PublishJob %s: %v", id, err)
		}
	}

	messages, err := client.Read(ctx, "consumer-1", 10, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(messages) != 2 {
		t.Fatalf("Read messages = %d, want 2", len(messages))
	}
	got := []string{messages[0].JobID, messages[1].JobID}
	if !slices.Equal(got, jobIDs) {
		t.Fatalf("Read job IDs = %v, want %v", got, jobIDs)
	}

	none, err := client.ClaimStale(ctx, "consumer-2", time.Hour, 10)
	if err != nil {
		t.Fatalf("ClaimStale with long idle: %v", err)
	}
	if len(none) != 0 {
		t.Fatalf("ClaimStale with long idle = %d messages, want 0", len(none))
	}

	time.Sleep(20 * time.Millisecond)
	claimed, err := client.ClaimStale(ctx, "consumer-2", time.Millisecond, 10)
	if err != nil {
		t.Fatalf("ClaimStale: %v", err)
	}
	if len(claimed) != 2 {
		t.Fatalf("ClaimStale = %d messages, want 2", len(claimed))
	}

	for _, msg := range claimed {
		if err := client.Ack(ctx, msg.ID); err != nil {
			t.Fatalf("Ack %s: %v", msg.ID, err)
		}
	}
	pending, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("XPending: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending messages = %d, want 0", pending.Count)
	}

	empty, err := client.Read(ctx, "consumer-1", 10, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("Read empty: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("Read empty = %d messages, want 0", len(empty))
	}

	workerID := fmt.Sprintf("test-worker-%d", suffix)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_ = client.ClearHeartbeat(cleanupCtx, workerID)
	})
	if err := client.SetHeartbeat(ctx, workerID, []byte(`{"worker_id":"test"}`), time.Minute); err != nil {
		t.Fatalf("SetHeartbeat: %v", err)
	}
	if got, err := rdb.Get(ctx, heartbeatKey(workerID)).Result(); err != nil || got != `{"worker_id":"test"}` {
		t.Fatalf("heartbeat value = %q, err = %v", got, err)
	}
	if err := client.ClearHeartbeat(ctx, workerID); err != nil {
		t.Fatalf("ClearHeartbeat: %v", err)
	}
	if _, err := rdb.Get(ctx, heartbeatKey(workerID)).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("heartbeat after clear err = %v, want redis.Nil", err)
	}
}
