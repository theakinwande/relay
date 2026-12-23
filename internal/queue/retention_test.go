package queue

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

var retentionTestCounter atomic.Int64

func retentionTestRedis(t *testing.T) (context.Context, *redis.Client) {
	t.Helper()
	addr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("RELAY_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
	return ctx, rdb
}

func retentionTestStream(t *testing.T, rdb *redis.Client) (string, string) {
	t.Helper()
	suffix := fmt.Sprintf("%s-%d", t.Name(), retentionTestCounter.Add(1))
	stream := fmt.Sprintf("relay:test:retention:%s", suffix)
	group := fmt.Sprintf("relay-test-retention-group-%s", suffix)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := rdb.Del(cleanupCtx, stream, stream+retentionLockSuffix).Err(); err != nil {
			t.Errorf("cleanup redis keys for %s: %v", stream, err)
		}
	})
	return stream, group
}

func publishTestJobs(t *testing.T, ctx context.Context, client *Client, n int) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("job-%d", i)
		if err := client.PublishJob(ctx, id, ""); err != nil {
			t.Fatalf("PublishJob %s: %v", id, err)
		}
		ids = append(ids, id)
	}
	return ids
}

func readTestMessages(t *testing.T, ctx context.Context, client *Client, count int) []Message {
	t.Helper()
	messages, err := client.Read(ctx, "consumer", int64(count), 100*time.Millisecond)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(messages) != count {
		t.Fatalf("Read returned %d messages, want %d", len(messages), count)
	}
	return messages
}

func streamIDs(t *testing.T, ctx context.Context, rdb *redis.Client, stream string) []string {
	t.Helper()
	entries, err := rdb.XRange(ctx, stream, "-", "+").Result()
	if err != nil {
		t.Fatalf("XRANGE: %v", err)
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.ID)
	}
	return ids
}

func containsID(ids []string, want string) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

func TestStreamRetentionBasicAndRepeatable(t *testing.T) {
	ctx, rdb := retentionTestRedis(t)
	stream, group := retentionTestStream(t, rdb)
	client := newClient(rdb, stream, group)
	if err := client.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	publishTestJobs(t, ctx, client, 3)
	messages := readTestMessages(t, ctx, client, 3)
	for _, msg := range messages {
		if err := client.Ack(ctx, msg.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}

	result, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
	if err != nil {
		t.Fatalf("TrimStream: %v", err)
	}
	if result.Skipped || result.Removed != 2 || result.Length != 1 {
		t.Fatalf("retention result = %+v, want 2 removed and length 1", result)
	}
	if length, err := client.StreamLength(ctx); err != nil || length != 1 {
		t.Fatalf("StreamLength = %d err=%v, want 1", length, err)
	}

	// The last delivered entry is intentionally retained, so a repeated pass is
	// a safe no-op rather than deleting the group's delivery cursor.
	again, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
	if err != nil {
		t.Fatalf("second TrimStream: %v", err)
	}
	if !again.Skipped || again.Removed != 0 || again.Length != 1 {
		t.Fatalf("second retention result = %+v, want skipped no-op", again)
	}
}

func TestStreamRetentionProtectsPendingAndUndelivered(t *testing.T) {
	ctx, rdb := retentionTestRedis(t)
	stream, group := retentionTestStream(t, rdb)
	client := newClient(rdb, stream, group)
	if err := client.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	publishTestJobs(t, ctx, client, 5)
	messages := readTestMessages(t, ctx, client, 4)
	// Leave messages 1 and 3 pending; ack 0 and 2.
	for _, i := range []int{0, 2} {
		if err := client.Ack(ctx, messages[i].ID); err != nil {
			t.Fatalf("Ack %d: %v", i, err)
		}
	}

	result, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
	if err != nil {
		t.Fatalf("TrimStream: %v", err)
	}
	if result.Skipped || result.Removed != 1 {
		t.Fatalf("retention result = %+v, want only the acked entry before the oldest pending removed", result)
	}
	ids := streamIDs(t, ctx, rdb, stream)
	if containsID(ids, messages[0].ID) {
		t.Fatalf("acked entry %s was not removed: %v", messages[0].ID, ids)
	}
	for _, i := range []int{1, 2, 3} {
		if !containsID(ids, messages[i].ID) {
			t.Fatalf("delivered entry %s was removed: %v", messages[i].ID, ids)
		}
	}
	if len(ids) != 4 {
		t.Fatalf("stream IDs = %v, want 4 entries including undelivered entry", ids)
	}

	// Once the pending entries are acknowledged, the boundary advances but the
	// last delivered and all undelivered entries remain.
	for _, i := range []int{1, 3} {
		if err := client.Ack(ctx, messages[i].ID); err != nil {
			t.Fatalf("Ack %d: %v", i, err)
		}
	}
	result, err = client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
	if err != nil {
		t.Fatalf("second TrimStream: %v", err)
	}
	if result.Skipped || result.Removed != 2 {
		t.Fatalf("second retention result = %+v, want 2 removed", result)
	}
	ids = streamIDs(t, ctx, rdb, stream)
	if len(ids) != 2 || !containsID(ids, messages[3].ID) {
		t.Fatalf("stream IDs = %v, want last delivered plus undelivered", ids)
	}
}

func TestStreamRetentionConsumerGroupSafety(t *testing.T) {
	ctx, rdb := retentionTestRedis(t)
	stream, group := retentionTestStream(t, rdb)

	t.Run("missing group skips", func(t *testing.T) {
		client := newClient(rdb, stream, group)
		publishTestJobs(t, ctx, client, 3)
		result, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
		if err != nil {
			t.Fatalf("TrimStream: %v", err)
		}
		if !result.Skipped || result.Reason != "no consumer groups" {
			t.Fatalf("result = %+v, want skipped without groups", result)
		}
		if length, _ := client.StreamLength(ctx); length != 3 {
			t.Fatalf("stream length = %d, want 3", length)
		}
	})

	// Re-create the stream for the multi-group case.
	if err := rdb.Del(ctx, stream).Err(); err != nil {
		t.Fatalf("reset stream: %v", err)
	}
	group2 := group + "-second"
	first := newClient(rdb, stream, group)
	second := newClient(rdb, stream, group2)
	if err := first.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup first: %v", err)
	}
	publishTestJobs(t, ctx, first, 4)
	firstMessages := readTestMessages(t, ctx, first, 4)
	for _, msg := range firstMessages {
		if err := first.Ack(ctx, msg.ID); err != nil {
			t.Fatalf("Ack first group: %v", err)
		}
	}
	if err := rdb.XGroupCreate(ctx, stream, group2, "0").Err(); err != nil {
		t.Fatalf("create second group: %v", err)
	}

	result, err := first.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
	if err != nil {
		t.Fatalf("TrimStream with lagging group: %v", err)
	}
	if !result.Skipped {
		t.Fatalf("result = %+v, want skipped while second group has delivered nothing", result)
	}

	secondMessages := readTestMessages(t, ctx, second, 2)
	if err := second.Ack(ctx, secondMessages[0].ID); err != nil {
		t.Fatalf("Ack second group first: %v", err)
	}
	result, err = first.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
	if err != nil {
		t.Fatalf("TrimStream with pending second group: %v", err)
	}
	if result.Skipped || result.Removed != 1 {
		t.Fatalf("result = %+v, want only entry acked by both groups removed", result)
	}
	ids := streamIDs(t, ctx, rdb, stream)
	if containsID(ids, secondMessages[0].ID) {
		t.Fatalf("entry acked by both groups was not removed: %v", ids)
	}
	if !containsID(ids, secondMessages[1].ID) {
		t.Fatalf("entry pending in second group was removed: %v", ids)
	}
}

func TestStreamRetentionMillisecondBoundary(t *testing.T) {
	ctx, rdb := retentionTestRedis(t)

	addEntries := func(t *testing.T, stream string, ids []string) {
		t.Helper()
		for _, id := range ids {
			if err := rdb.XAdd(ctx, &redis.XAddArgs{
				Stream: stream,
				ID:     id,
				Values: map[string]any{"job_id": "job-" + id},
			}).Err(); err != nil {
				t.Fatalf("XAdd %s: %v", id, err)
			}
		}
	}
	runScript := func(t *testing.T, client *Client, nowMs, minAgeMs, limit int64) StreamRetentionResult {
		t.Helper()
		raw, err := retentionScript.Run(ctx, rdb, []string{client.stream}, nowMs, minAgeMs, limit, client.group).Result()
		if err != nil {
			t.Fatalf("retention script: %v", err)
		}
		result, err := parseRetentionResult(raw)
		if err != nil {
			t.Fatalf("parse retention result: %v", err)
		}
		return result
	}
	readAndAck := func(t *testing.T, client *Client, count int) {
		t.Helper()
		for _, msg := range readTestMessages(t, ctx, client, count) {
			if err := client.Ack(ctx, msg.ID); err != nil {
				t.Fatalf("Ack %s: %v", msg.ID, err)
			}
		}
	}

	t.Run("zero min age includes entries in the current millisecond", func(t *testing.T) {
		stream, group := retentionTestStream(t, rdb)
		client := newClient(rdb, stream, group)
		if err := client.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup: %v", err)
		}
		const nowMs int64 = 1798054720257
		ids := []string{
			fmt.Sprintf("%d-0", nowMs),
			fmt.Sprintf("%d-1", nowMs),
			fmt.Sprintf("%d-2", nowMs),
		}
		addEntries(t, stream, ids)
		readAndAck(t, client, len(ids))

		result := runScript(t, client, nowMs, 0, 100)
		if result.Skipped || result.Removed != 2 || result.Length != 1 {
			t.Fatalf("retention result = %+v, want 2 removed and length 1", result)
		}
		if got := streamIDs(t, ctx, rdb, stream); !slices.Equal(got, []string{ids[2]}) {
			t.Fatalf("stream IDs = %v, want last-delivered entry %s preserved", got, ids[2])
		}
	})

	t.Run("min age boundary includes exact cutoff and preserves newer entries", func(t *testing.T) {
		stream, group := retentionTestStream(t, rdb)
		client := newClient(rdb, stream, group)
		if err := client.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup: %v", err)
		}
		const nowMs int64 = 1798054721257
		ids := []string{
			fmt.Sprintf("%d-0", nowMs-1001),
			fmt.Sprintf("%d-1", nowMs-1000),
			fmt.Sprintf("%d-2", nowMs-999),
			fmt.Sprintf("%d-0", nowMs),
		}
		addEntries(t, stream, ids)
		readAndAck(t, client, len(ids))

		result := runScript(t, client, nowMs, 1000, 100)
		if result.Skipped || result.Removed != 2 || result.Length != 2 {
			t.Fatalf("retention result = %+v, want cutoff entries removed and newer entries retained", result)
		}
		if got := streamIDs(t, ctx, rdb, stream); !slices.Equal(got, ids[2:]) {
			t.Fatalf("stream IDs = %v, want %v", got, ids[2:])
		}
	})

	t.Run("min age older than stream clock has no eligible entries", func(t *testing.T) {
		stream, group := retentionTestStream(t, rdb)
		client := newClient(rdb, stream, group)
		if err := client.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup: %v", err)
		}
		const nowMs int64 = 1000
		ids := []string{
			fmt.Sprintf("%d-0", nowMs-2),
			fmt.Sprintf("%d-1", nowMs-1),
		}
		addEntries(t, stream, ids)
		readAndAck(t, client, len(ids))
		before := streamIDs(t, ctx, rdb, stream)

		result := runScript(t, client, nowMs, nowMs+1, 100)
		if !result.Skipped || result.Reason != "no eligible entries" || result.Removed != 0 {
			t.Fatalf("retention result = %+v, want skipped with no eligible entries", result)
		}
		if after := streamIDs(t, ctx, rdb, stream); !slices.Equal(after, before) {
			t.Fatalf("stream changed despite min age cutoff in the past: %v -> %v", before, after)
		}
	})
}

func TestStreamRetentionMinAge(t *testing.T) {
	ctx, rdb := retentionTestRedis(t)
	stream, group := retentionTestStream(t, rdb)
	client := newClient(rdb, stream, group)
	if err := client.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	publishTestJobs(t, ctx, client, 2)
	messages := readTestMessages(t, ctx, client, 2)
	for _, msg := range messages {
		if err := client.Ack(ctx, msg.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}

	result, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: time.Hour, MaxEntries: 100})
	if err != nil {
		t.Fatalf("TrimStream with min age: %v", err)
	}
	if !result.Skipped {
		t.Fatalf("result = %+v, want recent entries retained", result)
	}
	if length, _ := client.StreamLength(ctx); length != 2 {
		t.Fatalf("stream length = %d, want 2", length)
	}

	result, err = client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 1})
	if err != nil {
		t.Fatalf("TrimStream with batch: %v", err)
	}
	if result.Skipped || result.Removed != 1 {
		t.Fatalf("result = %+v, want one entry removed by batch limit", result)
	}
}

func TestStreamRetentionLock(t *testing.T) {
	ctx, rdb := retentionTestRedis(t)
	stream, group := retentionTestStream(t, rdb)
	first := newClient(rdb, stream, group)
	second := newClient(rdb, stream, group)
	if err := first.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	publishTestJobs(t, ctx, first, 2)
	messages := readTestMessages(t, ctx, first, 2)
	for _, msg := range messages {
		if err := first.Ack(ctx, msg.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}

	if _, err := first.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100, LockTTL: time.Minute}); err != nil {
		t.Fatalf("first TrimStream: %v", err)
	}
	secondResult, err := second.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100, LockTTL: time.Minute})
	if err != nil {
		t.Fatalf("second TrimStream: %v", err)
	}
	if !secondResult.Skipped || secondResult.Reason != "retention lock held" {
		t.Fatalf("second result = %+v, want skipped by lock", secondResult)
	}
}

func TestStreamRetentionConcurrentWithPublishAndAck(t *testing.T) {
	ctx, rdb := retentionTestRedis(t)
	stream, group := retentionTestStream(t, rdb)
	client := newClient(rdb, stream, group)
	if err := client.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	publishTestJobs(t, ctx, client, 20)
	pending := readTestMessages(t, ctx, client, 10)

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if _, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 5}); err != nil {
					t.Errorf("concurrent TrimStream: %v", err)
					return
				}
			}
		}()
	}

	// Acknowledge half the pending entries while new undelivered entries are
	// published; the remaining pending entry is the safety boundary.
	for i := 0; i < 5; i++ {
		if err := client.Ack(ctx, pending[i].ID); err != nil {
			t.Errorf("Ack pending %d: %v", i, err)
		}
	}
	publishTestJobs(t, ctx, client, 5)
	wg.Wait()

	ids := streamIDs(t, ctx, rdb, stream)
	for i := 5; i < len(pending); i++ {
		if !containsID(ids, pending[i].ID) {
			t.Fatalf("pending entry %s was trimmed concurrently: %v", pending[i].ID, ids)
		}
	}
	if len(ids) < 5 {
		t.Fatalf("undelivered entries were trimmed: %v", ids)
	}

	for i := 5; i < len(pending); i++ {
		if err := client.Ack(ctx, pending[i].ID); err != nil {
			t.Fatalf("Ack remaining pending %d: %v", i, err)
		}
	}
	// Advance the delivery cursor once so the previously last-delivered entry
	// also falls below the boundary; the cursor entry itself is always kept.
	next := readTestMessages(t, ctx, client, 1)[0]
	if err := client.Ack(ctx, next.ID); err != nil {
		t.Fatalf("Ack next delivered: %v", err)
	}
	if _, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100}); err != nil {
		t.Fatalf("final TrimStream: %v", err)
	}
	ids = streamIDs(t, ctx, rdb, stream)
	for _, msg := range pending {
		if containsID(ids, msg.ID) {
			t.Fatalf("acked entry %s still present: %v", msg.ID, ids)
		}
	}
}

func TestStreamRetentionEmptyStream(t *testing.T) {
	ctx, rdb := retentionTestRedis(t)
	stream, group := retentionTestStream(t, rdb)
	client := newClient(rdb, stream, group)
	result, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: time.Hour, MaxEntries: 100})
	if err != nil {
		t.Fatalf("TrimStream: %v", err)
	}
	if !result.Skipped || result.Length != 0 {
		t.Fatalf("empty stream result = %+v, want skipped length 0", result)
	}
}

func TestStreamRetentionRequiredGroupSafety(t *testing.T) {
	t.Run("required group destroyed while another remains", func(t *testing.T) {
		ctx, rdb := retentionTestRedis(t)
		stream, group := retentionTestStream(t, rdb)
		required := newClient(rdb, stream, group)
		extraGroup := group + "-extra"
		extra := newClient(rdb, stream, extraGroup)
		if err := required.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup required: %v", err)
		}
		if err := rdb.XGroupCreate(ctx, stream, extraGroup, "0").Err(); err != nil {
			t.Fatalf("create extra group: %v", err)
		}
		publishTestJobs(t, ctx, required, 5)
		for _, msg := range readTestMessages(t, ctx, extra, 5) {
			if err := extra.Ack(ctx, msg.ID); err != nil {
				t.Fatalf("Ack extra: %v", err)
			}
		}
		if err := rdb.XGroupDestroy(ctx, stream, group).Err(); err != nil {
			t.Fatalf("destroy required group: %v", err)
		}
		before := streamIDs(t, ctx, rdb, stream)
		result, err := required.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
		if err != nil {
			t.Fatalf("TrimStream: %v", err)
		}
		if !result.Skipped || result.Reason != "required consumer group missing" || result.Removed != 0 {
			t.Fatalf("result = %+v, want skipped for missing required group", result)
		}
		if after := streamIDs(t, ctx, rdb, stream); !slices.Equal(before, after) {
			t.Fatalf("stream changed while required group was missing: %v -> %v", before, after)
		}
	})

	t.Run("required group absent before retention", func(t *testing.T) {
		ctx, rdb := retentionTestRedis(t)
		stream, group := retentionTestStream(t, rdb)
		required := newClient(rdb, stream, group)
		extra := newClient(rdb, stream, group+"-extra")
		if err := extra.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup extra: %v", err)
		}
		publishTestJobs(t, ctx, required, 4)
		for _, msg := range readTestMessages(t, ctx, extra, 4) {
			if err := extra.Ack(ctx, msg.ID); err != nil {
				t.Fatalf("Ack extra: %v", err)
			}
		}
		before := streamIDs(t, ctx, rdb, stream)
		result, err := required.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
		if err != nil {
			t.Fatalf("TrimStream: %v", err)
		}
		if !result.Skipped || result.Reason != "required consumer group missing" {
			t.Fatalf("result = %+v, want skipped for absent required group", result)
		}
		if after := streamIDs(t, ctx, rdb, stream); !slices.Equal(before, after) {
			t.Fatalf("stream changed without required group: %v -> %v", before, after)
		}
	})

	t.Run("required group recreated at zero", func(t *testing.T) {
		ctx, rdb := retentionTestRedis(t)
		stream, group := retentionTestStream(t, rdb)
		required := newClient(rdb, stream, group)
		extraGroup := group + "-extra"
		extra := newClient(rdb, stream, extraGroup)
		if err := required.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup required: %v", err)
		}
		if err := rdb.XGroupCreate(ctx, stream, extraGroup, "0").Err(); err != nil {
			t.Fatalf("create extra group: %v", err)
		}
		publishTestJobs(t, ctx, required, 4)
		for _, msg := range readTestMessages(t, ctx, extra, 4) {
			if err := extra.Ack(ctx, msg.ID); err != nil {
				t.Fatalf("Ack extra: %v", err)
			}
		}
		if err := rdb.XGroupDestroy(ctx, stream, group).Err(); err != nil {
			t.Fatalf("destroy required group: %v", err)
		}
		if result, err := required.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100}); err != nil || !result.Skipped {
			t.Fatalf("trim while missing = %+v err=%v, want skipped", result, err)
		}
		if err := rdb.XGroupCreate(ctx, stream, group, "0").Err(); err != nil {
			t.Fatalf("recreate required group: %v", err)
		}
		before := streamIDs(t, ctx, rdb, stream)
		result, err := required.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
		if err != nil {
			t.Fatalf("TrimStream after recreate: %v", err)
		}
		if !result.Skipped || result.Reason != "no eligible entries" {
			t.Fatalf("result = %+v, want skipped at zero delivery boundary", result)
		}
		if after := streamIDs(t, ctx, rdb, stream); !slices.Equal(before, after) {
			t.Fatalf("stream changed after group recreation: %v -> %v", before, after)
		}
	})

	t.Run("normal retention still works", func(t *testing.T) {
		ctx, rdb := retentionTestRedis(t)
		stream, group := retentionTestStream(t, rdb)
		required := newClient(rdb, stream, group)
		if err := required.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup: %v", err)
		}
		publishTestJobs(t, ctx, required, 3)
		for _, msg := range readTestMessages(t, ctx, required, 3) {
			if err := required.Ack(ctx, msg.ID); err != nil {
				t.Fatalf("Ack: %v", err)
			}
		}
		result, err := required.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
		if err != nil {
			t.Fatalf("TrimStream: %v", err)
		}
		if result.Skipped || result.Removed != 2 || result.Length != 1 {
			t.Fatalf("result = %+v, want 2 removed and length 1", result)
		}
	})

	t.Run("multiple existing groups remain protected", func(t *testing.T) {
		ctx, rdb := retentionTestRedis(t)
		stream, group := retentionTestStream(t, rdb)
		required := newClient(rdb, stream, group)
		extraGroup := group + "-extra"
		extra := newClient(rdb, stream, extraGroup)
		if err := required.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup required: %v", err)
		}
		if err := rdb.XGroupCreate(ctx, stream, extraGroup, "0").Err(); err != nil {
			t.Fatalf("create extra group: %v", err)
		}
		publishTestJobs(t, ctx, required, 4)
		for _, msg := range readTestMessages(t, ctx, required, 4) {
			if err := required.Ack(ctx, msg.ID); err != nil {
				t.Fatalf("Ack required: %v", err)
			}
		}
		extraMessages := readTestMessages(t, ctx, extra, 2)
		if err := extra.Ack(ctx, extraMessages[0].ID); err != nil {
			t.Fatalf("Ack extra first: %v", err)
		}
		result, err := required.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
		if err != nil {
			t.Fatalf("TrimStream: %v", err)
		}
		if result.Skipped || result.Removed != 1 {
			t.Fatalf("result = %+v, want only the entry acked by both groups removed", result)
		}
		ids := streamIDs(t, ctx, rdb, stream)
		if !containsID(ids, extraMessages[1].ID) {
			t.Fatalf("entry pending in extra group was removed: %v", ids)
		}
	})

	t.Run("concurrent group lifecycle with missing required group", func(t *testing.T) {
		ctx, rdb := retentionTestRedis(t)
		stream, group := retentionTestStream(t, rdb)
		required := newClient(rdb, stream, group)
		extraGroup := group + "-extra"
		extra := newClient(rdb, stream, extraGroup)
		if err := required.EnsureGroup(ctx); err != nil {
			t.Fatalf("EnsureGroup required: %v", err)
		}
		if err := rdb.XGroupCreate(ctx, stream, extraGroup, "0").Err(); err != nil {
			t.Fatalf("create extra group: %v", err)
		}
		publishTestJobs(t, ctx, required, 5)
		for _, msg := range readTestMessages(t, ctx, extra, 5) {
			if err := extra.Ack(ctx, msg.ID); err != nil {
				t.Fatalf("Ack extra: %v", err)
			}
		}
		if err := rdb.XGroupDestroy(ctx, stream, group).Err(); err != nil {
			t.Fatalf("destroy required group: %v", err)
		}
		before := streamIDs(t, ctx, rdb, stream)

		results := make(chan StreamRetentionResult, 5)
		var wg sync.WaitGroup
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				result, err := required.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 100})
				if err != nil {
					t.Errorf("concurrent TrimStream: %v", err)
					return
				}
				results <- result
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				name := fmt.Sprintf("%s-race-%d", extraGroup, i)
				if err := rdb.XGroupCreate(ctx, stream, name, "0").Err(); err != nil {
					t.Errorf("create race group: %v", err)
					return
				}
				if err := rdb.XGroupDestroy(ctx, stream, name).Err(); err != nil {
					t.Errorf("destroy race group: %v", err)
					return
				}
			}
		}()
		wg.Wait()
		close(results)
		for result := range results {
			if !result.Skipped || result.Reason != "required consumer group missing" || result.Removed != 0 {
				t.Fatalf("concurrent result = %+v, want skipped for missing required group", result)
			}
		}
		if after := streamIDs(t, ctx, rdb, stream); !slices.Equal(before, after) {
			t.Fatalf("stream changed during concurrent group lifecycle: %v -> %v", before, after)
		}
	})
}

func TestStreamRetentionRedisUnavailable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rdb := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1",
		DialTimeout: 50 * time.Millisecond,
		MaxRetries:  -1,
	})
	t.Cleanup(func() { _ = rdb.Close() })
	client := newClient(rdb, "relay:test:unavailable", "group")
	if _, err := client.TrimStream(ctx, StreamRetentionOptions{MinAge: 0, MaxEntries: 10}); err == nil {
		t.Fatal("TrimStream succeeded without Redis")
	}
}
