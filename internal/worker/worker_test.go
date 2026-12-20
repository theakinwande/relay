package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/jobs"
	"relay/internal/queue"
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
	beginFn    func(ctx context.Context, jobID string, lease time.Duration) (jobs.Claim, error)
	completeFn func(ctx context.Context, jobID string, attemptNumber int) error
	failFn     func(ctx context.Context, jobID string, attemptNumber int, errorMessage string) error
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

func (f *fakeStore) FailAttempt(ctx context.Context, jobID string, attemptNumber int, errorMessage string) error {
	if f.failFn != nil {
		return f.failFn(ctx, jobID, attemptNumber, errorMessage)
	}
	return nil
}

type fakeSource struct {
	mu               sync.Mutex
	messages         []queue.Message
	acked            []string
	ackHook          func(messageID string)
	heartbeatSet     bool
	heartbeatCleared bool
}

func (f *fakeSource) EnsureGroup(context.Context) error { return nil }

func (f *fakeSource) Read(ctx context.Context, _ string, count int64, block time.Duration) ([]queue.Message, error) {
	f.mu.Lock()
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
		ShutdownTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("New worker: %v", err)
	}
	w.readBlock = time.Millisecond
	w.recoveryEvery = time.Hour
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
		name       string
		register   bool
		handler    Handler
		wantErrSub string
	}{
		{
			name:       "handler error",
			register:   true,
			handler:    func(context.Context, jobs.Job) error { return errors.New("boom") },
			wantErrSub: "boom",
		},
		{
			name:       "missing handler",
			register:   false,
			wantErrSub: "no handler registered",
		},
		{
			name:       "panic converted to failure",
			register:   true,
			handler:    func(context.Context, jobs.Job) error { panic("bad handler") },
			wantErrSub: "handler panic",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var failedMessage string
			store := &fakeStore{
				beginFn: func(context.Context, string, time.Duration) (jobs.Claim, error) {
					return jobs.Claim{Job: jobs.Job{ID: testJobID, TaskName: "task"}, AttemptNumber: 1}, nil
				},
				failFn: func(_ context.Context, _ string, _ int, errorMessage string) error {
					failedMessage = errorMessage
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
