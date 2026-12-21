package queue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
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
		if err := client.PublishJob(ctx, id, "corr-"+id); err != nil {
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
	for _, msg := range messages {
		if msg.CorrelationID != "corr-"+msg.JobID {
			t.Fatalf("message %s correlation = %q, want corr-%s", msg.ID, msg.CorrelationID, msg.JobID)
		}
	}

	pendingBeforeAck, err := client.PendingCount(ctx)
	if err != nil {
		t.Fatalf("PendingCount: %v", err)
	}
	if pendingBeforeAck != 2 {
		t.Fatalf("PendingCount before ack = %d, want 2", pendingBeforeAck)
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
	pendingAfterAck, err := client.PendingCount(ctx)
	if err != nil {
		t.Fatalf("PendingCount after ack: %v", err)
	}
	if pendingAfterAck != 0 {
		t.Fatalf("PendingCount after ack = %d, want 0", pendingAfterAck)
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
	if count, err := client.HeartbeatCount(ctx); err != nil || count < 1 {
		t.Fatalf("HeartbeatCount = %d err=%v, want >= 1", count, err)
	}
	if err := client.ClearHeartbeat(ctx, workerID); err != nil {
		t.Fatalf("ClearHeartbeat: %v", err)
	}
	if _, err := rdb.Get(ctx, heartbeatKey(workerID)).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("heartbeat after clear err = %v, want redis.Nil", err)
	}
	if count, err := client.HeartbeatCount(ctx); err != nil || count < 0 {
		t.Fatalf("HeartbeatCount after clear = %d err=%v", count, err)
	}
}

func TestRateLimiterFixedWindow(t *testing.T) {
	addr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("RELAY_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
	client := newClient(rdb, "relay:test:rl", "g")
	bucket := fmt.Sprintf("test-bucket-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		pattern := "relay:ratelimit:" + bucket + ":*"
		keys, _ := rdb.Keys(cleanupCtx, pattern).Result()
		if len(keys) > 0 {
			_ = rdb.Del(cleanupCtx, keys...).Err()
		}
	})

	first, err := client.AllowRateLimit(ctx, bucket, 2, time.Hour)
	if err != nil {
		t.Fatalf("AllowRateLimit 1: %v", err)
	}
	if !first.Allowed || first.Remaining != 1 || first.ResetUnix <= time.Now().Unix() {
		t.Fatalf("first = %+v", first)
	}
	second, err := client.AllowRateLimit(ctx, bucket, 2, time.Hour)
	if err != nil {
		t.Fatalf("AllowRateLimit 2: %v", err)
	}
	if !second.Allowed || second.Remaining != 0 {
		t.Fatalf("second = %+v", second)
	}
	third, err := client.AllowRateLimit(ctx, bucket, 2, time.Hour)
	if err != nil {
		t.Fatalf("AllowRateLimit 3: %v", err)
	}
	if third.Allowed || third.RetryAfter <= 0 || third.RetryAfter > time.Hour {
		t.Fatalf("third = %+v, want denied with RetryAfter in (0,1h]", third)
	}
	// Independent bucket is unaffected.
	other, err := client.AllowRateLimit(ctx, bucket+"-other", 2, time.Hour)
	if err != nil || !other.Allowed {
		t.Fatalf("other bucket = %+v err=%v", other, err)
	}

	// Window expiry: a 60ms window admits again after rollover.
	win := fmt.Sprintf("test-win-%d", time.Now().UnixNano())
	if _, err := client.AllowRateLimit(ctx, win, 1, 60*time.Millisecond); err != nil {
		t.Fatalf("window first: %v", err)
	}
	denied, err := client.AllowRateLimit(ctx, win, 1, 60*time.Millisecond)
	if err != nil || denied.Allowed {
		t.Fatalf("window second = %+v err=%v, want denied", denied, err)
	}
	time.Sleep(80 * time.Millisecond)
	again, err := client.AllowRateLimit(ctx, win, 1, 60*time.Millisecond)
	if err != nil || !again.Allowed {
		t.Fatalf("window after expiry = %+v err=%v, want allowed", again, err)
	}
}

func TestRateLimiterConcurrentInstances(t *testing.T) {
	addr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("RELAY_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Two clients simulate two API instances sharing one Redis.
	mk := func() *Client {
		rdb := redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { _ = rdb.Close() })
		return newClient(rdb, "relay:test:rl2", "g")
	}
	a, b := mk(), mk()
	bucket := fmt.Sprintf("conc-%d", time.Now().UnixNano())

	const workers = 20
	const limit = 5
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			client := a
			if n%2 == 1 {
				client = b
			}
			res, err := client.AllowRateLimit(ctx, bucket, limit, time.Hour)
			if err != nil {
				t.Errorf("AllowRateLimit: %v", err)
				return
			}
			if res.Allowed {
				allowed.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if allowed.Load() != limit {
		t.Fatalf("allowed across instances = %d, want exactly %d", allowed.Load(), limit)
	}
}
