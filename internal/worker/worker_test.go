package worker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/observability"
	"github.com/theakinwande/relay/internal/queue"
)

type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

type fakeStore struct {
	beginFn      func(ctx context.Context, jobID string, lease time.Duration) (jobs.Claim, error)
	completeFn   func(ctx context.Context, jobID string, attemptNumber int) error
	failFn       func(ctx context.Context, jobID string, attemptNumber int, errorMessage string, permanent bool, retry jobs.RetryPolicy) error
	recoverFn    func(ctx context.Context, lease time.Duration, retry jobs.RetryPolicy, limit int) (int, error)
	isCanceledFn func(ctx context.Context, jobID string) (bool, error)
	cleanupFn    func(ctx context.Context, policy jobs.RetentionPolicy, limit int) (int, error)
}

func (f *fakeStore) BeginAttempt(ctx context.Context, jobID string, lease time.Duration) (jobs.Claim, error) {
	if f.beginFn != nil {
		return f.beginFn(ctx, jobID, lease)
	}
	return jobs.Claim{}, jobs.ErrNotRunnable
}

func (f *fakeStore) CompleteAttempt(ctx context.Context, jobID string, attemptNumber int) error {
	if f.completeFn != nil {
		return f.completeFn(ctx, jobID, attemptNumber)
	}
	return nil
}

func (f *fakeStore) FailAttempt(ctx context.Context, jobID string, attemptNumber int, errorMessage string, permanent bool, retry jobs.RetryPolicy) error {
	if f.failFn != nil {
		return f.failFn(ctx, jobID, attemptNumber, errorMessage, permanent, retry)
	}
	return nil
}

func (f *fakeStore) RecoverStaleJobs(ctx context.Context, lease time.Duration, retry jobs.RetryPolicy, limit int) (int, error) {
	if f.recoverFn != nil {
		return f.recoverFn(ctx, lease, retry, limit)
	}
	return 0, nil
}

func (f *fakeStore) IsCanceled(ctx context.Context, jobID string) (bool, error) {
	if f.isCanceledFn != nil {
		return f.isCanceledFn(ctx, jobID)
	}
	return false, nil
}

func (f *fakeStore) CleanupExpiredJobs(ctx context.Context, policy jobs.RetentionPolicy, limit int) (int, error) {
	if f.cleanupFn != nil {
		return f.cleanupFn(ctx, policy, limit)
	}
	return 0, nil
}

type fakeSource struct {
	mu               sync.Mutex
	messages         []queue.Message
	acked            []string
	ackHook          func(messageID string)
	retainFn         func(ctx context.Context, opts queue.StreamRetentionOptions) (queue.StreamRetentionResult, error)
	readErr          error
	readErrRemaining int
	heartbeatSet     bool
	heartbeatCleared bool
}

func (f *fakeSource) EnsureGroup(context.Context) error { return nil }

func (f *fakeSource) Read(ctx context.Context, _ string, count int64, block time.Duration) ([]queue.Message, error) {
	f.mu.Lock()
	if f.readErrRemaining > 0 {
		f.readErrRemaining--
		err := f.readErr
		f.mu.Unlock()
		return nil, err
	}
	if len(f.messages) > 0 {
		n := int(count)
		if n > len(f.messages) {
			n = len(f.messages)
		}
		messages := append([]queue.Message(nil), f.messages[:n]...)
		f.messages = f.messages[n:]
		f.mu.Unlock()
		return messages, nil
	}
	f.mu.Unlock()

	wait := block
	if wait > 5*time.Millisecond || wait <= 0 {
		wait = 5 * time.Millisecond
	}
	select {
	case <-ctx.Done():
		return nil, nil
	case <-time.After(wait):
		return nil, nil
	}
}

func (f *fakeSource) ClaimStale(context.Context, string, time.Duration, int64) ([]queue.Message, error) {
	return nil, nil
}

func (f *fakeSource) TrimStream(ctx context.Context, opts queue.StreamRetentionOptions) (queue.StreamRetentionResult, error) {
	f.mu.Lock()
	fn := f.retainFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, opts)
	}
	return queue.StreamRetentionResult{Skipped: true, Reason: "no retention configured"}, nil
}

func (f *fakeSource) Ack(_ context.Context, messageID string) error {
	f.mu.Lock()
	f.acked = append(f.acked, messageID)
	hook := f.ackHook
	f.mu.Unlock()
	if hook != nil {
		hook(messageID)
	}
	return nil
}

func (f *fakeSource) SetHeartbeat(context.Context, string, []byte, time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeatSet = true
	return nil
}

func (f *fakeSource) ClearHeartbeat(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeatCleared = true
	return nil
}

func (f *fakeSource) ackedIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.acked...)
}

const testJobID = "00000000-0000-4000-8000-000000000001"

func testWorker(t *testing.T, store jobStore, source messageSource, registry *Registry, concurrency int) *Worker {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	w, err := New(store, source, registry, logger, Config{
		ID:                "test-worker",
		Concurrency:       concurrency,
		HandlerTimeout:    time.Second,
		VisibilityTimeout: 2 * time.Second,
		HeartbeatInterval: 10 * time.Millisecond,
		RecoveryInterval:  time.Hour,
		RetryBaseDelay:    10 * time.Millisecond,
		RetryMaxDelay:     100 * time.Millisecond,
		ShutdownTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("New worker: %v", err)
	}
	w.readBlock = time.Millisecond
	w.readErrorBackoff = time.Millisecond
	w.recoveryEvery = time.Hour
	w.cancelPollEvery = 5 * time.Millisecond
	return w
}

func TestRegistry(t *testing.T) {
	registry := NewRegistry()
	handler := func(context.Context, jobs.Job) error { return nil }
	if err := registry.Register("", handler); err == nil {
		t.Fatal("expected empty task name error")
	}
	if err := registry.Register("task", nil); err == nil {
		t.Fatal("expected nil handler error")
	}
	if err := registry.Register("task", handler); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := registry.Register("task", handler); err == nil {
		t.Fatal("expected duplicate registration error")
	}
	if _, ok := registry.Get("missing"); ok {
		t.Fatal("expected missing task not found")
	}
}

func TestHandleMessageSuccessRecordsOutcomeBeforeAck(t *testing.T) {
	events := &eventLog{}
	store := &fakeStore{
		beginFn: func(context.Context, string, time.Duration) (jobs.Claim, error) {
			return jobs.Claim{
				Job:           jobs.Job{ID: testJobID, TaskName: "ok"},
				AttemptNumber: 1,
			}, nil
		},
		completeFn: func(_ context.Context, jobID string, attemptNumber int) error {
			if jobID != testJobID || attemptNumber != 1 {
				t.Fatalf("CompleteAttempt(%s, %d)", jobID, attemptNumber)
			}
			events.add("complete")
			return nil
		},
	}
	source := &fakeSource{}
	source.ackHook = func(string) { events.add("ack") }
	registry := NewRegistry()
	if err := registry.Register("ok", func(context.Context, jobs.Job) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}

	w := testWorker(t, store, source, registry, 1)
	w.handleMessage(context.Background(), queue.Message{ID: "1-0", JobID: testJobID})

	got := events.snapshot()
	if len(got) != 2 || got[0] != "complete" || got[1] != "ack" {
		t.Fatalf("events = %v, want [complete ack]", got)
	}
}

func TestHandleMessageFailureAndMissingHandler(t *testing.T) {
	tests := []struct {
		name          string
		register      bool
		handler       Handler
		wantErrSub    string
		wantPermanent bool
	}{
		{
			name:       "handler error",
			register:   true,
			handler:    func(context.Context, jobs.Job) error { return errors.New("boom") },
			wantErrSub: "boom",
		},
		{
			name:       "permanent handler error",
			register:   true,
			handler:    func(context.Context, jobs.Job) error { return Permanent(errors.New("bad input")) },
			wantErrSub: "bad input", wantPermanent: true,
		},
		{
			name:          "missing handler",
			register:      false,
			wantErrSub:    "no handler registered",
			wantPermanent: true,
		},
		{
			name:          "panic converted to permanent failure",
			register:      true,
			handler:       func(context.Context, jobs.Job) error { panic("bad handler") },
			wantErrSub:    "handler panic",
			wantPermanent: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var failedMessage string
			var gotPermanent bool
			var gotRetry jobs.RetryPolicy
			store := &fakeStore{
				beginFn: func(context.Context, string, time.Duration) (jobs.Claim, error) {
					return jobs.Claim{Job: jobs.Job{ID: testJobID, TaskName: "task"}, AttemptNumber: 1}, nil
				},
				failFn: func(_ context.Context, _ string, _ int, errorMessage string, permanent bool, retry jobs.RetryPolicy) error {
					failedMessage = errorMessage
					gotPermanent = permanent
					gotRetry = retry
					return nil
				},
			}
			source := &fakeSource{}
			registry := NewRegistry()
			if tc.register {
				if err := registry.Register("task", tc.handler); err != nil {
					t.Fatalf("Register: %v", err)
				}
			}
			w := testWorker(t, store, source, registry, 1)
			w.handleMessage(context.Background(), queue.Message{ID: "1-0", JobID: testJobID})

			if !strings.Contains(failedMessage, tc.wantErrSub) {
				t.Fatalf("failure message = %q, want substring %q", failedMessage, tc.wantErrSub)
			}
			if gotPermanent != tc.wantPermanent {
				t.Fatalf("permanent = %v, want %v", gotPermanent, tc.wantPermanent)
			}
			if gotRetry.BaseDelay != 10*time.Millisecond || gotRetry.MaxDelay != 100*time.Millisecond {
				t.Fatalf("retry policy = %+v, want 10ms/100ms", gotRetry)
			}
			if acked := source.ackedIDs(); len(acked) != 1 || acked[0] != "1-0" {
				t.Fatalf("acked = %v, want [1-0]", acked)
			}
		})
	}
}

func TestHandleMessageSkipsAckOnRecordError(t *testing.T) {
	store := &fakeStore{
		beginFn: func(context.Context, string, time.Duration) (jobs.Claim, error) {
			return jobs.Claim{Job: jobs.Job{ID: testJobID, TaskName: "task"}, AttemptNumber: 1}, nil
		},
		completeFn: func(context.Context, string, int) error {
			return errors.New("database unavailable")
		},
	}
	source := &fakeSource{}
	registry := NewRegistry()
	if err := registry.Register("task", func(context.Context, jobs.Job) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}

	w := testWorker(t, store, source, registry, 1)
	w.handleMessage(context.Background(), queue.Message{ID: "1-0", JobID: testJobID})

	if acked := source.ackedIDs(); len(acked) != 0 {
		t.Fatalf("acked = %v, want none when outcome recording fails", acked)
	}
}

func TestHandleMessageMalformedAndNotRunnableAckWithoutWork(t *testing.T) {
	source := &fakeSource{}
	registry := NewRegistry()
	store := &fakeStore{
		beginFn: func(context.Context, string, time.Duration) (jobs.Claim, error) {
			return jobs.Claim{}, jobs.ErrNotRunnable
		},
	}
	w := testWorker(t, store, source, registry, 1)

	w.handleMessage(context.Background(), queue.Message{ID: "bad-0", JobID: "not-a-uuid"})
	w.handleMessage(context.Background(), queue.Message{ID: "skip-0", JobID: testJobID})

	acked := source.ackedIDs()
	if len(acked) != 2 || acked[0] != "bad-0" || acked[1] != "skip-0" {
		t.Fatalf("acked = %v, want [bad-0 skip-0]", acked)
	}
}

func TestWorkerRunProcessesWithBoundedConcurrencyAndStops(t *testing.T) {
	const total = 6
	var active, maxActive, completed atomic.Int32

	store := &fakeStore{
		beginFn: func(_ context.Context, jobID string, _ time.Duration) (jobs.Claim, error) {
			return jobs.Claim{Job: jobs.Job{ID: jobID, TaskName: "task"}, AttemptNumber: 1}, nil
		},
		completeFn: func(context.Context, string, int) error {
			completed.Add(1)
			return nil
		},
	}
	messages := make([]queue.Message, 0, total)
	jobIDs := []string{
		"00000000-0000-4000-8000-000000000001",
		"00000000-0000-4000-8000-000000000002",
		"00000000-0000-4000-8000-000000000003",
		"00000000-0000-4000-8000-000000000004",
		"00000000-0000-4000-8000-000000000005",
		"00000000-0000-4000-8000-000000000006",
	}
	for _, id := range jobIDs {
		messages = append(messages, queue.Message{ID: id, JobID: id})
	}
	source := &fakeSource{messages: messages}
	registry := NewRegistry()
	if err := registry.Register("task", func(context.Context, jobs.Job) error {
		current := active.Add(1)
		for {
			previous := maxActive.Load()
			if current <= previous || maxActive.CompareAndSwap(previous, current) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		active.Add(-1)
		return nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	w := testWorker(t, store, source, registry, 2)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Run(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for completed.Load() < total && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Run: %v", err)
	}

	if completed.Load() != total {
		t.Fatalf("completed = %d, want %d", completed.Load(), total)
	}
	if maxActive.Load() > 2 {
		t.Fatalf("max concurrent handlers = %d, want <= 2", maxActive.Load())
	}
	if acked := source.ackedIDs(); len(acked) != total {
		t.Fatalf("acked = %d messages, want %d", len(acked), total)
	}
	source.mu.Lock()
	cleared := source.heartbeatCleared
	set := source.heartbeatSet
	source.mu.Unlock()
	if !set || !cleared {
		t.Fatalf("heartbeat set = %v, cleared = %v, want both true", set, cleared)
	}
}

func TestWorkerRunSurvivesRedisReadErrors(t *testing.T) {
	var completed atomic.Int32
	store := &fakeStore{
		beginFn: func(_ context.Context, jobID string, _ time.Duration) (jobs.Claim, error) {
			return jobs.Claim{Job: jobs.Job{ID: jobID, TaskName: "task"}, AttemptNumber: 1}, nil
		},
		completeFn: func(context.Context, string, int) error {
			completed.Add(1)
			return nil
		},
	}
	source := &fakeSource{
		messages:         []queue.Message{{ID: "1-0", JobID: testJobID}},
		readErr:          errors.New("redis unavailable"),
		readErrRemaining: 2,
	}
	registry := NewRegistry()
	if err := registry.Register("task", func(context.Context, jobs.Job) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}

	w := testWorker(t, store, source, registry, 1)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for completed.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if completed.Load() != 1 {
		t.Fatalf("completed = %d, want 1", completed.Load())
	}
}

func TestWorkerRunRecoversStaleJobs(t *testing.T) {
	recovered := make(chan struct{}, 1)
	store := &fakeStore{
		recoverFn: func(context.Context, time.Duration, jobs.RetryPolicy, int) (int, error) {
			select {
			case recovered <- struct{}{}:
			default:
			}
			return 1, nil
		},
	}
	source := &fakeSource{}
	registry := NewRegistry()
	w := testWorker(t, store, source, registry, 1)
	w.recoveryEvery = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()

	select {
	case <-recovered:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for stale job recovery")
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestHandleMessageQueueFullLeavesMessagePending(t *testing.T) {
	store := &fakeStore{
		beginFn: func(context.Context, string, time.Duration) (jobs.Claim, error) {
			return jobs.Claim{}, jobs.ErrQueueFull
		},
	}
	source := &fakeSource{}
	registry := NewRegistry()
	_ = registry.Register("task", func(context.Context, jobs.Job) error { return nil })
	w := testWorker(t, store, source, registry, 1)
	w.handleMessage(context.Background(), queue.Message{ID: "1-0", JobID: testJobID})
	if acked := source.ackedIDs(); len(acked) != 0 {
		t.Fatalf("acked = %v, want none when queue is full", acked)
	}
}

func TestHandleMessageCancellationPollerCancelsHandler(t *testing.T) {
	var sawCancel atomic.Bool
	store := &fakeStore{
		beginFn: func(context.Context, string, time.Duration) (jobs.Claim, error) {
			return jobs.Claim{Job: jobs.Job{ID: testJobID, TaskName: "task"}, AttemptNumber: 1}, nil
		},
		isCanceledFn: func(context.Context, string) (bool, error) { return true, nil },
		failFn: func(context.Context, string, int, string, bool, jobs.RetryPolicy) error {
			return jobs.ErrAttemptNotActive
		},
	}
	source := &fakeSource{}
	registry := NewRegistry()
	if err := registry.Register("task", func(ctx context.Context, _ jobs.Job) error {
		<-ctx.Done()
		sawCancel.Store(true)
		return ctx.Err()
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	w := testWorker(t, store, source, registry, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.handleMessage(context.Background(), queue.Message{ID: "1-0", JobID: testJobID})
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not canceled by poller")
	}
	if !sawCancel.Load() {
		t.Fatal("handler did not observe cancellation")
	}
	if acked := source.ackedIDs(); len(acked) != 1 {
		t.Fatalf("acked = %v, want [1-0] after superseded outcome", acked)
	}
}

func TestWorkerRunCleansUpExpiredJobs(t *testing.T) {
	cleaned := make(chan struct{}, 1)
	store := &fakeStore{
		cleanupFn: func(context.Context, jobs.RetentionPolicy, int) (int, error) {
			select {
			case cleaned <- struct{}{}:
			default:
			}
			return 3, nil
		},
	}
	source := &fakeSource{}
	registry := NewRegistry()
	w := testWorker(t, store, source, registry, 1)
	w.cfg.Retention = jobs.RetentionPolicy{Completed: time.Hour}
	w.cleanupEvery = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()
	select {
	case <-cleaned:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for cleanup tick")
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestWorkerRejectsInvalidJitter(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	_, err := New(&fakeStore{}, &fakeSource{}, NewRegistry(), logger, Config{
		ID: "w", Concurrency: 1, HandlerTimeout: time.Second, VisibilityTimeout: 2 * time.Second,
		HeartbeatInterval: time.Second, RetryBaseDelay: time.Second, RetryMaxDelay: time.Second,
		RetryJitter: 1.5, ShutdownTimeout: time.Second,
	})
	if err == nil {
		t.Fatal("expected jitter validation error")
	}
}

func TestWorkerRunStreamRetentionLifecycle(t *testing.T) {
	source := &fakeSource{}
	var calls atomic.Int32
	source.retainFn = func(context.Context, queue.StreamRetentionOptions) (queue.StreamRetentionResult, error) {
		if calls.Add(1) == 1 {
			return queue.StreamRetentionResult{}, errors.New("temporary redis failure")
		}
		return queue.StreamRetentionResult{Removed: 1, Boundary: "1-0", Length: 1}, nil
	}
	w := testWorker(t, &fakeStore{}, source, NewRegistry(), 1)
	w.cfg.StreamRetentionEnabled = true
	w.cfg.StreamRetentionInterval = 5 * time.Millisecond
	w.cfg.StreamRetentionMinAge = time.Second
	w.cfg.StreamRetentionMaxEntries = 10

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("worker Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not stop after retention interval cancellation")
	}
	if calls.Load() < 3 {
		t.Fatalf("retention calls = %d, want at least 3 (errors must not stop the loop)", calls.Load())
	}
}

func TestWorkerLogsCorrelationID(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	const correlationID = "corr-worker-log-1"
	store := &fakeStore{
		beginFn: func(context.Context, string, time.Duration) (jobs.Claim, error) {
			return jobs.Claim{
				Job:           jobs.Job{ID: testJobID, TaskName: "ok", CorrelationID: correlationID},
				AttemptNumber: 1,
			}, nil
		},
		completeFn: func(context.Context, string, int) error { return nil },
	}
	source := &fakeSource{}
	registry := NewRegistry()
	if err := registry.Register("ok", func(context.Context, jobs.Job) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	w, err := New(store, source, registry, logger, Config{
		ID:                "test-worker",
		Concurrency:       1,
		HandlerTimeout:    time.Second,
		VisibilityTimeout: 2 * time.Second,
		HeartbeatInterval: 10 * time.Millisecond,
		RetryBaseDelay:    10 * time.Millisecond,
		RetryMaxDelay:     100 * time.Millisecond,
		ShutdownTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("New worker: %v", err)
	}
	w.handleMessage(context.Background(), queue.Message{ID: "1-0", JobID: testJobID, CorrelationID: correlationID})
	if !strings.Contains(logBuf.String(), `"correlation_id":"`+correlationID+`"`) {
		t.Fatalf("worker logs missing correlation_id: %s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), `"msg":"job completed"`) {
		t.Fatalf("worker logs missing completion entry: %s", logBuf.String())
	}
}

func TestWorkerOutcomeMetrics(t *testing.T) {
	const (
		okJobID   = "00000000-0000-4000-8000-000000000001"
		failJobID = "00000000-0000-4000-8000-000000000002"
		permJobID = "00000000-0000-4000-8000-000000000003"
	)
	store := &fakeStore{
		beginFn: func(_ context.Context, jobID string, _ time.Duration) (jobs.Claim, error) {
			switch jobID {
			case okJobID:
				return jobs.Claim{Job: jobs.Job{ID: jobID, TaskName: "ok", MaxAttempts: 1}, AttemptNumber: 1}, nil
			case failJobID:
				return jobs.Claim{Job: jobs.Job{ID: jobID, TaskName: "fail", MaxAttempts: 2}, AttemptNumber: 1}, nil
			case permJobID:
				return jobs.Claim{Job: jobs.Job{ID: jobID, TaskName: "perm", MaxAttempts: 2}, AttemptNumber: 1}, nil
			default:
				return jobs.Claim{}, jobs.ErrNotRunnable
			}
		},
		completeFn: func(context.Context, string, int) error { return nil },
		failFn:     func(context.Context, string, int, string, bool, jobs.RetryPolicy) error { return nil },
	}
	source := &fakeSource{}
	registry := NewRegistry()
	if err := registry.Register("ok", func(context.Context, jobs.Job) error { return nil }); err != nil {
		t.Fatalf("Register ok: %v", err)
	}
	if err := registry.Register("fail", func(context.Context, jobs.Job) error { return errors.New("transient") }); err != nil {
		t.Fatalf("Register fail: %v", err)
	}
	if err := registry.Register("perm", func(context.Context, jobs.Job) error { return Permanent(errors.New("bad")) }); err != nil {
		t.Fatalf("Register perm: %v", err)
	}
	metrics := observability.New(observability.Sources{})
	w := testWorker(t, store, source, registry, 1)
	w.cfg.Metrics = metrics

	w.handleMessage(context.Background(), queue.Message{ID: "1-0", JobID: okJobID})
	w.handleMessage(context.Background(), queue.Message{ID: "2-0", JobID: failJobID})
	w.handleMessage(context.Background(), queue.Message{ID: "3-0", JobID: permJobID})

	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"relay_jobs_completed_total 1",
		"relay_jobs_retried_total 1",
		"relay_jobs_failed_total 1",
		"relay_attempts_failed_total 2",
		"relay_execution_duration_seconds_count 3",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("worker metrics missing %q", want)
		}
	}
	for _, banned := range []string{"job_id=", "task_name=", "correlation_id="} {
		if strings.Contains(body, banned) {
			t.Errorf("worker metrics contain unbounded label %q", banned)
		}
	}
}
