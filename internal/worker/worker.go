package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/observability"
	"github.com/theakinwande/relay/internal/queue"
)

const (
	defaultReadBlock        = time.Second
	defaultRecoveryInterval = 5 * time.Second
	persistTimeout          = 5 * time.Second
	maxErrorMessageLength   = 4000
)

type jobStore interface {
	BeginAttempt(ctx context.Context, jobID string, lease time.Duration) (jobs.Claim, error)
	CompleteAttempt(ctx context.Context, jobID string, attemptNumber int) error
	FailAttempt(ctx context.Context, jobID string, attemptNumber int, errorMessage string, permanent bool, retry jobs.RetryPolicy) error
	RecoverStaleJobs(ctx context.Context, lease time.Duration, retry jobs.RetryPolicy, limit int) (int, error)
	IsCanceled(ctx context.Context, jobID string) (bool, error)
	CleanupExpiredJobs(ctx context.Context, policy jobs.RetentionPolicy, limit int) (int, error)
}

type messageSource interface {
	EnsureGroup(ctx context.Context) error
	Read(ctx context.Context, consumer string, count int64, block time.Duration) ([]queue.Message, error)
	ClaimStale(ctx context.Context, consumer string, minIdle time.Duration, count int64) ([]queue.Message, error)
	Ack(ctx context.Context, messageID string) error
	SetHeartbeat(ctx context.Context, workerID string, payload []byte, ttl time.Duration) error
	ClearHeartbeat(ctx context.Context, workerID string) error
}

// streamRetainer is implemented by queue sources that can safely trim
// acknowledged stream history. It is optional so existing sources and tests do
// not need to provide retention.
type streamRetainer interface {
	TrimStream(ctx context.Context, opts queue.StreamRetentionOptions) (queue.StreamRetentionResult, error)
}

type Config struct {
	ID                 string
	Concurrency        int
	HandlerTimeout     time.Duration
	VisibilityTimeout  time.Duration
	HeartbeatInterval  time.Duration
	RecoveryInterval   time.Duration
	RetryBaseDelay     time.Duration
	RetryMaxDelay      time.Duration
	RetryJitter        float64
	CancelPollInterval time.Duration
	Retention          jobs.RetentionPolicy
	CleanupInterval    time.Duration
	CleanupBatchSize   int
	Metrics            *observability.Metrics
	ShutdownTimeout    time.Duration

	StreamRetentionEnabled    bool
	StreamRetentionInterval   time.Duration
	StreamRetentionMinAge     time.Duration
	StreamRetentionMaxEntries int64
}

type Worker struct {
	store            jobStore
	source           messageSource
	retainer         streamRetainer
	registry         *Registry
	logger           *slog.Logger
	cfg              Config
	retryPolicy      jobs.RetryPolicy
	startedAt        time.Time
	readBlock        time.Duration
	readErrorBackoff time.Duration
	recoveryEvery    time.Duration
	cancelPollEvery  time.Duration
	cleanupEvery     time.Duration
}

func New(store jobStore, source messageSource, registry *Registry, logger *slog.Logger, cfg Config) (*Worker, error) {
	if cfg.ID == "" {
		return nil, errors.New("worker ID is required")
	}
	if cfg.Concurrency < 1 {
		return nil, errors.New("worker concurrency must be at least 1")
	}
	if cfg.HandlerTimeout <= 0 {
		return nil, errors.New("handler timeout must be positive")
	}
	if cfg.VisibilityTimeout <= cfg.HandlerTimeout {
		return nil, errors.New("visibility timeout must be greater than handler timeout")
	}
	if cfg.HeartbeatInterval <= 0 {
		return nil, errors.New("heartbeat interval must be positive")
	}
	if cfg.RetryBaseDelay <= 0 {
		return nil, errors.New("retry base delay must be positive")
	}
	if cfg.RetryMaxDelay < cfg.RetryBaseDelay {
		return nil, errors.New("retry max delay must be greater than or equal to retry base delay")
	}
	if cfg.RetryJitter < 0 || cfg.RetryJitter > 1 {
		return nil, errors.New("retry jitter must be between 0 and 1")
	}
	if cfg.ShutdownTimeout <= 0 {
		return nil, errors.New("shutdown timeout must be positive")
	}
	retainer, _ := source.(streamRetainer)
	if cfg.StreamRetentionEnabled {
		if cfg.StreamRetentionInterval <= 0 {
			return nil, errors.New("stream retention interval must be positive when retention is enabled")
		}
		if cfg.StreamRetentionMinAge < 0 {
			return nil, errors.New("stream retention minimum age must not be negative")
		}
		if cfg.StreamRetentionMaxEntries <= 0 {
			return nil, errors.New("stream retention max entries must be positive when retention is enabled")
		}
		if retainer == nil {
			return nil, errors.New("message source does not support stream retention")
		}
	}
	recoveryEvery := cfg.RecoveryInterval
	if recoveryEvery <= 0 {
		recoveryEvery = defaultRecoveryInterval
	}
	cancelPollEvery := cfg.CancelPollInterval
	if cancelPollEvery <= 0 {
		cancelPollEvery = 250 * time.Millisecond
	}
	cleanupEvery := cfg.CleanupInterval
	if cleanupEvery <= 0 {
		cleanupEvery = time.Hour
	}
	return &Worker{
		store:            store,
		source:           source,
		retainer:         retainer,
		registry:         registry,
		logger:           logger,
		cfg:              cfg,
		retryPolicy:      jobs.RetryPolicy{BaseDelay: cfg.RetryBaseDelay, MaxDelay: cfg.RetryMaxDelay, Jitter: cfg.RetryJitter},
		startedAt:        time.Now().UTC(),
		readBlock:        defaultReadBlock,
		readErrorBackoff: time.Second,
		recoveryEvery:    recoveryEvery,
		cancelPollEvery:  cancelPollEvery,
		cleanupEvery:     cleanupEvery,
	}, nil
}

func (w *Worker) Run(ctx context.Context) error {
	if err := w.source.EnsureGroup(ctx); err != nil {
		return err
	}

	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	msgCh := make(chan queue.Message, w.cfg.Concurrency)
	var workers sync.WaitGroup
	for i := 0; i < w.cfg.Concurrency; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for msg := range msgCh {
				w.handleMessage(workCtx, msg)
			}
		}()
	}

	heartbeatCtx, cancelHeartbeat := context.WithCancel(context.Background())
	var heartbeatWG sync.WaitGroup
	heartbeatWG.Add(1)
	go func() {
		defer heartbeatWG.Done()
		w.heartbeatLoop(heartbeatCtx)
	}()

	recoveryTicker := time.NewTicker(w.recoveryEvery)
	defer recoveryTicker.Stop()

	var cleanupTicker *time.Ticker
	if w.cfg.Retention.Enabled() {
		cleanupTicker = time.NewTicker(w.cleanupEvery)
		defer cleanupTicker.Stop()
	}

	var retentionC <-chan time.Time
	if w.cfg.StreamRetentionEnabled {
		retentionTicker := time.NewTicker(w.cfg.StreamRetentionInterval)
		defer retentionTicker.Stop()
		retentionC = retentionTicker.C
	}

	w.logger.Info("worker started",
		"worker_id", w.cfg.ID,
		"concurrency", w.cfg.Concurrency,
		"handler_timeout", w.cfg.HandlerTimeout.String(),
		"visibility_timeout", w.cfg.VisibilityTimeout.String(),
	)

readLoop:
	for {
		select {
		case <-ctx.Done():
			break readLoop
		case <-recoveryTicker.C:
			w.recoverStale(ctx, msgCh)
			w.recoverStaleJobs(ctx)
		case <-cleanupChan(cleanupTicker):
			w.cleanupExpired(ctx)
		case <-retentionC:
			w.retainStream(ctx)
		default:
		}

		messages, err := w.source.Read(ctx, w.cfg.ID, int64(w.cfg.Concurrency), w.readBlock)
		if err != nil {
			if ctx.Err() != nil {
				break readLoop
			}
			w.logger.Error("failed to read queue messages", "worker_id", w.cfg.ID, "error", err)
			if !sleepContext(ctx, w.readErrorBackoff) {
				break readLoop
			}
			continue
		}

		for _, msg := range messages {
			select {
			case msgCh <- msg:
			case <-ctx.Done():
				break readLoop
			}
		}
	}

	close(msgCh)
	cancelHeartbeat()
	heartbeatWG.Wait()

	drained := make(chan struct{})
	go func() {
		workers.Wait()
		close(drained)
	}()

	select {
	case <-drained:
	case <-time.After(w.cfg.ShutdownTimeout):
		w.logger.Warn("worker shutdown timed out; canceling in-flight handlers", "worker_id", w.cfg.ID)
		cancelWork()
		select {
		case <-drained:
		case <-time.After(persistTimeout):
			w.logger.Warn("in-flight handlers did not stop after cancellation", "worker_id", w.cfg.ID)
		}
	}

	clearCtx, cancelClear := context.WithTimeout(context.Background(), persistTimeout)
	defer cancelClear()
	if err := w.source.ClearHeartbeat(clearCtx, w.cfg.ID); err != nil {
		w.logger.Warn("failed to clear worker heartbeat", "worker_id", w.cfg.ID, "error", err)
	}

	w.logger.Info("worker stopped", "worker_id", w.cfg.ID)
	return nil
}

func (w *Worker) handleMessage(baseCtx context.Context, msg queue.Message) {
	if !jobs.IsValidUUID(msg.JobID) {
		w.logger.Warn("discarding malformed queue message", "worker_id", w.cfg.ID, "message_id", msg.ID, "correlation_id", msg.CorrelationID)
		w.ack(msg.ID)
		return
	}

	claimCtx, cancelClaim := context.WithTimeout(baseCtx, persistTimeout)
	claim, err := w.store.BeginAttempt(claimCtx, msg.JobID, w.cfg.VisibilityTimeout)
	cancelClaim()
	if err != nil {
		if errors.Is(err, jobs.ErrQueueFull) {
			// Leave the message pending: pending-entry recovery will
			// redeliver it after the visibility timeout once a slot frees.
			w.logger.Info("queue concurrency limit reached; leaving message pending",
				"worker_id", w.cfg.ID, "job_id", msg.JobID, "message_id", msg.ID, "correlation_id", msg.CorrelationID)
			return
		}
		if errors.Is(err, jobs.ErrNotRunnable) || errors.Is(err, jobs.ErrNotFound) {
			w.ack(msg.ID)
			return
		}
		w.logger.Error("failed to claim job",
			"worker_id", w.cfg.ID,
			"job_id", msg.JobID,
			"message_id", msg.ID,
			"correlation_id", msg.CorrelationID,
			"error", err,
		)
		return
	}

	handler, ok := w.registry.Get(claim.Job.TaskName)
	var handlerErr error
	permanent := false
	if !ok {
		handlerErr = fmt.Errorf("no handler registered for task %q", claim.Job.TaskName)
		permanent = true
	} else {
		handlerCtx, cancelHandler := context.WithTimeout(baseCtx, w.cfg.HandlerTimeout)
		stopPolling := w.startCancellationPoller(handlerCtx, cancelHandler, claim.Job.ID)
		execStart := time.Now()
		handlerErr = executeHandler(handlerCtx, handler, claim.Job)
		w.cfg.Metrics.ObserveExecution(time.Since(execStart))
		stopPolling()
		cancelHandler()
		permanent = IsPermanent(handlerErr)
	}

	if err := w.recordOutcome(claim, handlerErr, permanent); err != nil {
		w.logger.Error("failed to record job outcome; leaving message pending",
			"worker_id", w.cfg.ID,
			"job_id", claim.Job.ID,
			"correlation_id", claim.Job.CorrelationID,
			"attempt", claim.AttemptNumber,
			"message_id", msg.ID,
			"error", err,
		)
		return
	}
	w.ack(msg.ID)
}

func (w *Worker) recordOutcome(claim jobs.Claim, handlerErr error, permanent bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), persistTimeout)
	defer cancel()

	if handlerErr != nil {
		if err := w.store.FailAttempt(ctx, claim.Job.ID, claim.AttemptNumber, truncateError(handlerErr), permanent, w.retryPolicy); err != nil {
			if errors.Is(err, jobs.ErrAttemptNotActive) {
				w.logger.Warn("ignoring outcome for superseded attempt",
					"worker_id", w.cfg.ID,
					"job_id", claim.Job.ID,
					"correlation_id", claim.Job.CorrelationID,
					"attempt", claim.AttemptNumber,
				)
				return nil
			}
			return err
		}
		w.cfg.Metrics.IncAttemptFailed()
		if permanent || claim.AttemptNumber >= claim.Job.MaxAttempts {
			w.cfg.Metrics.IncJobFailed()
		} else {
			w.cfg.Metrics.IncJobRetried()
		}
		w.logger.Warn("job attempt failed",
			"worker_id", w.cfg.ID,
			"job_id", claim.Job.ID,
			"correlation_id", claim.Job.CorrelationID,
			"queue", claim.Job.Queue,
			"task_name", claim.Job.TaskName,
			"attempt", claim.AttemptNumber,
			"max_attempts", claim.Job.MaxAttempts,
			"permanent", permanent,
			"error", handlerErr,
		)
		return nil
	}

	if err := w.store.CompleteAttempt(ctx, claim.Job.ID, claim.AttemptNumber); err != nil {
		if errors.Is(err, jobs.ErrAttemptNotActive) {
			w.logger.Warn("ignoring outcome for superseded attempt",
				"worker_id", w.cfg.ID,
				"job_id", claim.Job.ID,
				"correlation_id", claim.Job.CorrelationID,
				"attempt", claim.AttemptNumber,
			)
			return nil
		}
		return err
	}
	w.cfg.Metrics.IncJobCompleted()
	w.logger.Info("job completed",
		"worker_id", w.cfg.ID,
		"job_id", claim.Job.ID,
		"correlation_id", claim.Job.CorrelationID,
		"queue", claim.Job.Queue,
		"task_name", claim.Job.TaskName,
		"attempt", claim.AttemptNumber,
	)
	return nil
}

func (w *Worker) ack(messageID string) {
	ctx, cancel := context.WithTimeout(context.Background(), persistTimeout)
	defer cancel()
	if err := w.source.Ack(ctx, messageID); err != nil {
		w.logger.Warn("failed to acknowledge queue message",
			"worker_id", w.cfg.ID,
			"message_id", messageID,
			"error", err,
		)
	}
}

func (w *Worker) recoverStale(ctx context.Context, msgCh chan<- queue.Message) {
	messages, err := w.source.ClaimStale(ctx, w.cfg.ID, w.cfg.VisibilityTimeout, int64(w.cfg.Concurrency))
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Error("failed to recover pending queue messages", "worker_id", w.cfg.ID, "error", err)
		}
		return
	}
	if len(messages) > 0 {
		w.logger.Info("recovered pending queue messages", "worker_id", w.cfg.ID, "count", len(messages))
	}
	for _, msg := range messages {
		select {
		case msgCh <- msg:
		case <-ctx.Done():
			return
		}
	}
}

func (w *Worker) recoverStaleJobs(ctx context.Context) {
	recovered, err := w.store.RecoverStaleJobs(ctx, w.cfg.VisibilityTimeout, w.retryPolicy, 100)
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Error("failed to recover stale jobs", "worker_id", w.cfg.ID, "error", err)
		}
		return
	}
	if recovered > 0 {
		w.logger.Info("recovered stale jobs", "worker_id", w.cfg.ID, "count", recovered)
	}
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	interval := w.cfg.HeartbeatInterval
	ttl := interval * 3
	if ttl < time.Second {
		ttl = time.Second
	}

	lastSuccess := time.Now()
	w.cfg.Metrics.SetWorkerConcurrency(w.cfg.Concurrency)
	w.cfg.Metrics.SetHeartbeatAge(0)

	setHeartbeat := func() {
		payload, err := json.Marshal(struct {
			WorkerID    string    `json:"worker_id"`
			Concurrency int       `json:"concurrency"`
			StartedAt   time.Time `json:"started_at"`
		}{
			WorkerID:    w.cfg.ID,
			Concurrency: w.cfg.Concurrency,
			StartedAt:   w.startedAt,
		})
		if err != nil {
			return
		}
		if err := w.source.SetHeartbeat(ctx, w.cfg.ID, payload, ttl); err != nil {
			if ctx.Err() == nil {
				w.logger.Warn("failed to set worker heartbeat", "worker_id", w.cfg.ID, "error", err)
			}
			w.cfg.Metrics.SetHeartbeatAge(time.Since(lastSuccess))
			return
		}
		lastSuccess = time.Now()
		w.cfg.Metrics.SetHeartbeatAge(0)
	}

	setHeartbeat()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			setHeartbeat()
			w.cfg.Metrics.SetHeartbeatAge(time.Since(lastSuccess))
		}
	}
}

func executeHandler(ctx context.Context, handler Handler, job jobs.Job) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = Permanent(fmt.Errorf("handler panic: %v", recovered))
		}
	}()
	return handler(ctx, job)
}

func truncateError(err error) string {
	msg := err.Error()
	runes := []rune(msg)
	if len(runes) <= maxErrorMessageLength {
		return msg
	}
	return string(runes[:maxErrorMessageLength])
}

func sleepContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func cleanupChan(t *time.Ticker) <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.C
}

// retainStream trims only acknowledged Redis Stream history. Failures are
// logged and retried on the next interval; they never stop the worker.
func (w *Worker) retainStream(ctx context.Context) {
	if w.retainer == nil {
		return
	}
	start := time.Now()
	result, err := w.retainer.TrimStream(ctx, queue.StreamRetentionOptions{
		MinAge:     w.cfg.StreamRetentionMinAge,
		MaxEntries: w.cfg.StreamRetentionMaxEntries,
		LockTTL:    w.cfg.StreamRetentionInterval,
	})
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Error("failed to trim redis stream", "worker_id", w.cfg.ID, "error", err)
			w.cfg.Metrics.ObserveStreamRetention("error", 0, time.Since(start))
		}
		return
	}
	outcome := "success"
	if result.Skipped {
		outcome = "skipped"
	}
	w.cfg.Metrics.ObserveStreamRetention(outcome, result.Removed, time.Since(start))
	if result.Removed > 0 {
		w.logger.Info("trimmed acknowledged redis stream history",
			"worker_id", w.cfg.ID,
			"removed", result.Removed,
			"boundary", result.Boundary,
			"stream_length", result.Length,
		)
	}
}

func (w *Worker) cleanupExpired(ctx context.Context) {
	limit := w.cfg.CleanupBatchSize
	if limit <= 0 {
		limit = 100
	}
	deleted, err := w.store.CleanupExpiredJobs(ctx, w.cfg.Retention, limit)
	if err != nil {
		if ctx.Err() == nil {
			w.logger.Error("failed to clean up expired jobs", "worker_id", w.cfg.ID, "error", err)
		}
		return
	}
	if deleted > 0 {
		w.logger.Info("cleaned up expired jobs", "worker_id", w.cfg.ID, "count", deleted)
	}
}

// startCancellationPoller polls durable cancellation state and cancels the
// handler context when the job is canceled. It returns a stop function that
// must be called when the handler returns.
func (w *Worker) startCancellationPoller(handlerCtx context.Context, cancelHandler context.CancelFunc, jobID string) func() {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(w.cancelPollEvery)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-handlerCtx.Done():
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), persistTimeout)
				canceled, err := w.store.IsCanceled(ctx, jobID)
				cancel()
				if err != nil {
					continue
				}
				if canceled {
					cancelHandler()
					return
				}
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(done) }) }
}
