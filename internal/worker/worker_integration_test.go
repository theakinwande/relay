package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/theakinwande/relay/internal/database"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/queue"
)

type testRedisSource struct {
	rdb    *redis.Client
	stream string
	group  string
}

func (s *testRedisSource) EnsureGroup(ctx context.Context) error {
	err := s.rdb.XGroupCreateMkStream(ctx, s.stream, s.group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func (s *testRedisSource) PublishJob(ctx context.Context, jobID string, correlationID ...string) error {
	values := map[string]any{"job_id": jobID}
	if len(correlationID) > 0 && correlationID[0] != "" {
		values["correlation_id"] = correlationID[0]
	}
	return s.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: s.stream,
		Values: values,
	}).Err()
}

func (s *testRedisSource) Read(ctx context.Context, consumer string, count int64, block time.Duration) ([]queue.Message, error) {
	streams, err := s.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    s.group,
		Consumer: consumer,
		Streams:  []string{s.stream, ">"},
		Count:    count,
		Block:    block,
	}).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []queue.Message
	for _, stream := range streams {
		for _, msg := range stream.Messages {
			jobID, _ := msg.Values["job_id"].(string)
			correlationID, _ := msg.Values["correlation_id"].(string)
			out = append(out, queue.Message{ID: msg.ID, JobID: jobID, CorrelationID: correlationID})
		}
	}
	return out, nil
}

func (s *testRedisSource) ClaimStale(ctx context.Context, consumer string, minIdle time.Duration, count int64) ([]queue.Message, error) {
	msgs, _, err := s.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   s.stream,
		Group:    s.group,
		Consumer: consumer,
		MinIdle:  minIdle,
		Start:    "0-0",
		Count:    count,
	}).Result()
	if err != nil {
		return nil, err
	}
	var out []queue.Message
	for _, msg := range msgs {
		jobID, _ := msg.Values["job_id"].(string)
		correlationID, _ := msg.Values["correlation_id"].(string)
		out = append(out, queue.Message{ID: msg.ID, JobID: jobID, CorrelationID: correlationID})
	}
	return out, nil
}

func (s *testRedisSource) Ack(ctx context.Context, messageID string) error {
	return s.rdb.XAck(ctx, s.stream, s.group, messageID).Err()
}

func (s *testRedisSource) SetHeartbeat(ctx context.Context, workerID string, payload []byte, ttl time.Duration) error {
	return s.rdb.Set(ctx, "relay:test:worker:"+workerID, payload, ttl).Err()
}

func (s *testRedisSource) ClearHeartbeat(ctx context.Context, workerID string) error {
	return s.rdb.Del(ctx, "relay:test:worker:"+workerID).Err()
}

func TestMultipleWorkersProcessJobsOnce(t *testing.T) {
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	redisAddr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if dbURL == "" || redisAddr == "" {
		t.Skip("RELAY_TEST_DATABASE_URL and RELAY_TEST_REDIS_ADDR must be set; skipping worker integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() {
		_ = rdb.Close()
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	const jobCount = 10
	suffix := time.Now().UnixNano()
	queueName := fmt.Sprintf("worker-test-%d", suffix)
	stream := fmt.Sprintf("relay:test:%d", suffix)
	group := fmt.Sprintf("relay-test-group-%d", suffix)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName); err != nil {
			t.Errorf("cleanup jobs for queue %s: %v", queueName, err)
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM queues WHERE name = $1", queueName); err != nil {
			t.Errorf("cleanup queue %s: %v", queueName, err)
		}
		if err := rdb.Del(cleanupCtx, stream).Err(); err != nil {
			t.Errorf("cleanup redis stream %s: %v", stream, err)
		}
	})

	repo := jobs.NewRepository(pool)
	source := &testRedisSource{rdb: rdb, stream: stream, group: group}
	if err := source.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	for i := 0; i < jobCount; i++ {
		job, created, err := repo.Create(ctx, jobs.CreateInput{
			Queue:       queueName,
			TaskName:    "noop",
			Payload:     json.RawMessage(`{"ok":true}`),
			MaxAttempts: 2,
		})
		if err != nil {
			t.Fatalf("create job %d: %v", i, err)
		}
		if !created {
			t.Fatalf("create job %d: expected new job", i)
		}
		if err := source.PublishJob(ctx, job.ID); err != nil {
			t.Fatalf("publish job %d: %v", i, err)
		}
	}

	var handled atomic.Int32
	registry := NewRegistry()
	if err := registry.Register("noop", func(context.Context, jobs.Job) error {
		handled.Add(1)
		time.Sleep(5 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatalf("register handler: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	workers := make([]*Worker, 0, 2)
	for i := 0; i < 2; i++ {
		w, err := New(repo, source, registry, logger, Config{
			ID:                fmt.Sprintf("worker-%d-%d", i, suffix),
			Concurrency:       2,
			HandlerTimeout:    time.Second,
			VisibilityTimeout: 2 * time.Second,
			HeartbeatInterval: 50 * time.Millisecond,
			RecoveryInterval:  time.Hour,
			RetryBaseDelay:    10 * time.Millisecond,
			RetryMaxDelay:     100 * time.Millisecond,
			ShutdownTimeout:   time.Second,
		})
		if err != nil {
			t.Fatalf("new worker %d: %v", i, err)
		}
		w.readBlock = 50 * time.Millisecond
		w.recoveryEvery = time.Hour
		workers = append(workers, w)
	}

	workerCtx, cancelWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	errCh := make(chan error, len(workers))
	for _, w := range workers {
		wg.Add(1)
		go func(w *Worker) {
			defer wg.Done()
			errCh <- w.Run(workerCtx)
		}(w)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		var completed int
		err := pool.QueryRow(ctx, `
			SELECT COUNT(*)
			FROM jobs j
			JOIN queues q ON q.id = j.queue_id
			WHERE q.name = $1 AND j.status = 'completed'
		`, queueName).Scan(&completed)
		if err != nil {
			t.Fatalf("count completed jobs: %v", err)
		}
		if completed == jobCount {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for completed jobs: %d/%d done", completed, jobCount)
		}
		time.Sleep(25 * time.Millisecond)
	}

	cancelWorkers()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("worker Run: %v", err)
		}
	}

	if handled.Load() != jobCount {
		t.Fatalf("handler executions = %d, want %d", handled.Load(), jobCount)
	}

	var badAttempts int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM jobs j
		JOIN queues q ON q.id = j.queue_id
		WHERE q.name = $1 AND (j.attempts != 1 OR j.status != 'completed')
	`, queueName).Scan(&badAttempts); err != nil {
		t.Fatalf("count bad jobs: %v", err)
	}
	if badAttempts != 0 {
		t.Fatalf("jobs with unexpected attempts/status = %d, want 0", badAttempts)
	}

	var completedAttempts int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM job_attempts a
		JOIN jobs j ON j.id = a.job_id
		JOIN queues q ON q.id = j.queue_id
		WHERE q.name = $1 AND a.status = 'completed'
	`, queueName).Scan(&completedAttempts); err != nil {
		t.Fatalf("count completed attempts: %v", err)
	}
	if completedAttempts != jobCount {
		t.Fatalf("completed attempts = %d, want %d", completedAttempts, jobCount)
	}

	pending, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("XPending: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending messages = %d, want 0", pending.Count)
	}
}

func TestDuplicateDeliveryAndMissingHandlerDeadLetter(t *testing.T) {
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	redisAddr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if dbURL == "" || redisAddr == "" {
		t.Skip("RELAY_TEST_DATABASE_URL and RELAY_TEST_REDIS_ADDR must be set; skipping worker integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	suffix := time.Now().UnixNano()
	queueName := fmt.Sprintf("worker-dup-test-%d", suffix)
	stream := fmt.Sprintf("relay:test:%d", suffix)
	group := fmt.Sprintf("relay-test-group-%d", suffix)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName); err != nil {
			t.Errorf("cleanup jobs for queue %s: %v", queueName, err)
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM queues WHERE name = $1", queueName); err != nil {
			t.Errorf("cleanup queue %s: %v", queueName, err)
		}
		if err := rdb.Del(cleanupCtx, stream).Err(); err != nil {
			t.Errorf("cleanup redis stream %s: %v", stream, err)
		}
	})

	repo := jobs.NewRepository(pool)
	source := &testRedisSource{rdb: rdb, stream: stream, group: group}
	if err := source.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}

	duplicateJob, _, err := repo.Create(ctx, jobs.CreateInput{
		Queue:       queueName,
		TaskName:    "noop",
		Payload:     json.RawMessage(`{"duplicate":true}`),
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("create duplicate job: %v", err)
	}
	deadJob, _, err := repo.Create(ctx, jobs.CreateInput{
		Queue:       queueName,
		TaskName:    "missing_handler",
		Payload:     json.RawMessage(`{"dead":true}`),
		MaxAttempts: 5,
	})
	if err != nil {
		t.Fatalf("create dead job: %v", err)
	}

	// Deliberately deliver each job more than once to exercise at-least-once
	// message handling and duplicate-execution protection.
	for i := 0; i < 2; i++ {
		if err := source.PublishJob(ctx, duplicateJob.ID); err != nil {
			t.Fatalf("publish duplicate job: %v", err)
		}
		if err := source.PublishJob(ctx, deadJob.ID); err != nil {
			t.Fatalf("publish dead job: %v", err)
		}
	}

	var handled atomic.Int32
	registry := NewRegistry()
	if err := registry.Register("noop", func(context.Context, jobs.Job) error {
		handled.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("register handler: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	w, err := New(repo, source, registry, logger, Config{
		ID:                fmt.Sprintf("worker-dup-%d", suffix),
		Concurrency:       2,
		HandlerTimeout:    time.Second,
		VisibilityTimeout: 2 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond,
		RecoveryInterval:  time.Hour,
		RetryBaseDelay:    10 * time.Millisecond,
		RetryMaxDelay:     100 * time.Millisecond,
		ShutdownTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	w.readBlock = 50 * time.Millisecond

	workerCtx, cancelWorker := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(workerCtx) }()

	deadline := time.Now().Add(10 * time.Second)
	for {
		var duplicateStatus, deadStatus string
		if err := pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, duplicateJob.ID).Scan(&duplicateStatus); err != nil {
			t.Fatalf("query duplicate job: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, deadJob.ID).Scan(&deadStatus); err != nil {
			t.Fatalf("query dead job: %v", err)
		}
		var pendingCount int64
		pending, err := rdb.XPending(ctx, stream, group).Result()
		if err != nil {
			t.Fatalf("XPending: %v", err)
		}
		pendingCount = pending.Count
		if duplicateStatus == "completed" && deadStatus == "dead" && pendingCount == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for outcomes: duplicate=%s dead=%s pending=%d", duplicateStatus, deadStatus, pendingCount)
		}
		time.Sleep(25 * time.Millisecond)
	}

	cancelWorker()
	if err := <-errCh; err != nil {
		t.Fatalf("worker Run: %v", err)
	}

	if handled.Load() != 1 {
		t.Fatalf("handler executions = %d, want 1 for duplicate delivery", handled.Load())
	}
	attempts, err := repo.ListAttempts(ctx, deadJob.ID)
	if err != nil {
		t.Fatalf("ListAttempts dead job: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != "failed" || attempts[0].ErrorMessage == nil || !strings.Contains(*attempts[0].ErrorMessage, "no handler registered") {
		t.Fatalf("dead job attempts = %+v", attempts)
	}
}

func TestCancellationWhileProcessing(t *testing.T) {
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	redisAddr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if dbURL == "" || redisAddr == "" {
		t.Skip("RELAY_TEST_DATABASE_URL and RELAY_TEST_REDIS_ADDR must be set; skipping worker integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	suffix := time.Now().UnixNano()
	queueName := fmt.Sprintf("worker-cancel-test-%d", suffix)
	stream := fmt.Sprintf("relay:test:%d", suffix)
	group := fmt.Sprintf("relay-test-group-%d", suffix)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName); err != nil {
			t.Errorf("cleanup jobs: %v", err)
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM queues WHERE name = $1", queueName); err != nil {
			t.Errorf("cleanup queue: %v", err)
		}
		if err := rdb.Del(cleanupCtx, stream).Err(); err != nil {
			t.Errorf("cleanup stream: %v", err)
		}
	})

	repo := jobs.NewRepository(pool)
	source := &testRedisSource{rdb: rdb, stream: stream, group: group}
	if err := source.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	job, _, err := repo.Create(ctx, jobs.CreateInput{Queue: queueName, TaskName: "blocker", Payload: json.RawMessage(`{}`), MaxAttempts: 3})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	// Deliver twice: the duplicate must not execute after cancellation.
	for i := 0; i < 2; i++ {
		if err := source.PublishJob(ctx, job.ID); err != nil {
			t.Fatalf("PublishJob: %v", err)
		}
	}

	started := make(chan struct{}, 1)
	var executions atomic.Int32
	registry := NewRegistry()
	if err := registry.Register("blocker", func(handlerCtx context.Context, _ jobs.Job) error {
		executions.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		<-handlerCtx.Done()
		return handlerCtx.Err()
	}); err != nil {
		t.Fatalf("register handler: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	w, err := New(repo, source, registry, logger, Config{
		ID: fmt.Sprintf("worker-cancel-%d", suffix), Concurrency: 2,
		HandlerTimeout: 10 * time.Second, VisibilityTimeout: 15 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond, RecoveryInterval: time.Hour,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 100 * time.Millisecond,
		CancelPollInterval: 5 * time.Millisecond, ShutdownTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	w.readBlock = 50 * time.Millisecond

	workerCtx, cancelWorker := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(workerCtx) }()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		cancelWorker()
		t.Fatal("handler did not start")
	}
	canceled, err := repo.Cancel(ctx, job.ID)
	if err != nil || canceled.Status != jobs.StatusCanceled {
		t.Fatalf("Cancel = %+v err %v", canceled, err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := repo.GetByID(ctx, job.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		pending, err := rdb.XPending(ctx, stream, group).Result()
		if err != nil {
			t.Fatalf("XPending: %v", err)
		}
		if got.Status == jobs.StatusCanceled && pending.Count == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: status=%s pending=%d executions=%d", got.Status, pending.Count, executions.Load())
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancelWorker()
	if err := <-errCh; err != nil {
		t.Fatalf("worker Run: %v", err)
	}
	if executions.Load() != 1 {
		t.Fatalf("handler executions = %d, want 1", executions.Load())
	}
	attempts, err := repo.ListAttempts(ctx, job.ID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 1 || attempts[0].Status != "canceled" {
		t.Fatalf("attempts = %+v, want one canceled", attempts)
	}
}

func TestCorrelationIDPropagatesThroughRedisMessageAndWorker(t *testing.T) {
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	redisAddr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if dbURL == "" || redisAddr == "" {
		t.Skip("RELAY_TEST_DATABASE_URL and RELAY_TEST_REDIS_ADDR must be set; skipping worker integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	suffix := time.Now().UnixNano()
	queueName := fmt.Sprintf("worker-corr-%d", suffix)
	stream := fmt.Sprintf("relay:test:corr:%d", suffix)
	group := fmt.Sprintf("relay-test-corr-group-%d", suffix)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM jobs WHERE queue_id IN (SELECT id FROM queues WHERE name = $1)", queueName); err != nil {
			t.Errorf("cleanup jobs for queue %s: %v", queueName, err)
		}
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM queues WHERE name = $1", queueName); err != nil {
			t.Errorf("cleanup queue %s: %v", queueName, err)
		}
		if err := rdb.Del(cleanupCtx, stream).Err(); err != nil {
			t.Errorf("cleanup redis stream %s: %v", stream, err)
		}
	})

	const correlationID = "req-e2e-correlation-1"
	repo := jobs.NewRepository(pool)
	job, created, err := repo.Create(ctx, jobs.CreateInput{
		Queue:         queueName,
		TaskName:      "correlated",
		Payload:       json.RawMessage(`{"ok":true}`),
		MaxAttempts:   1,
		CorrelationID: correlationID,
	})
	if err != nil || !created {
		t.Fatalf("create job: created=%v err=%v", created, err)
	}
	source := &testRedisSource{rdb: rdb, stream: stream, group: group}
	if err := source.PublishJob(ctx, job.ID, correlationID); err != nil {
		t.Fatalf("PublishJob: %v", err)
	}

	var handled atomic.Int32
	observed := make(chan string, 1)
	registry := NewRegistry()
	if err := registry.Register("correlated", func(_ context.Context, j jobs.Job) error {
		observed <- j.CorrelationID
		handled.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("register handler: %v", err)
	}

	var logBuf safeBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	w, err := New(repo, source, registry, logger, Config{
		ID:                fmt.Sprintf("worker-corr-%d", suffix),
		Concurrency:       1,
		HandlerTimeout:    time.Second,
		VisibilityTimeout: 2 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond,
		RecoveryInterval:  time.Hour,
		RetryBaseDelay:    10 * time.Millisecond,
		RetryMaxDelay:     100 * time.Millisecond,
		ShutdownTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	w.readBlock = 50 * time.Millisecond
	w.recoveryEvery = time.Hour
	w.cleanupEvery = time.Hour

	workerCtx, cancelWorker := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(workerCtx) }()

	select {
	case got := <-observed:
		if got != correlationID {
			t.Fatalf("handler correlation_id = %q, want %q", got, correlationID)
		}
	case <-time.After(10 * time.Second):
		cancelWorker()
		t.Fatal("timed out waiting for correlated job execution")
	}
	cancelWorker()
	if err := <-errCh; err != nil {
		t.Fatalf("worker Run: %v", err)
	}
	if handled.Load() != 1 {
		t.Fatalf("handler executions = %d, want 1", handled.Load())
	}
	if !strings.Contains(logBuf.String(), `"correlation_id":"`+correlationID+`"`) {
		t.Fatalf("worker logs missing correlation_id %q: %s", correlationID, logBuf.String())
	}
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
