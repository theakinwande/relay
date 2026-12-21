package schedule

import (
	"context"
	"log/slog"
	"time"

	"github.com/theakinwande/relay/internal/observability"
)

const defaultBatchSize = 100

// Scheduler polls PostgreSQL for due schedules and materializes occurrences.
// Multiple scheduler instances can run concurrently; row locks with SKIP
// LOCKED and unique constraints prevent duplicate occurrences.
type Scheduler struct {
	repo      *Repository
	logger    *slog.Logger
	pollEvery time.Duration
	batchSize int
	now       func() time.Time
	metrics   *observability.Metrics
}

func NewScheduler(repo *Repository, logger *slog.Logger, pollEvery time.Duration) *Scheduler {
	if pollEvery <= 0 {
		pollEvery = 5 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{
		repo:      repo,
		logger:    logger,
		pollEvery: pollEvery,
		batchSize: defaultBatchSize,
		now:       func() time.Time { return time.Now().UTC() },
	}
}

// SetBatchSize configures the maximum due schedules claimed per tick.
func (s *Scheduler) SetBatchSize(n int) {
	if n > 0 {
		s.batchSize = n
	}
}

// SetMetrics attaches scheduler metrics; nil disables instrumentation.
func (s *Scheduler) SetMetrics(m *observability.Metrics) {
	s.metrics = m
}

// Tick processes one batch of due schedules.
func (s *Scheduler) Tick(ctx context.Context) (ProcessResult, error) {
	start := time.Now()
	result, err := s.repo.ProcessDue(ctx, s.now(), s.batchSize)
	s.metrics.ObserveSchedulerTick(err == nil, time.Since(start), result.Created, result.Skipped, len(result.Failures))
	if err != nil {
		return result, err
	}
	for _, failure := range result.Failures {
		s.logger.Warn("scheduled occurrence failed; will retry",
			"schedule_id", failure.ScheduleID,
			"error", failure.Err,
		)
	}
	if result.Created > 0 || result.Skipped > 0 || len(result.Failures) > 0 {
		s.logger.Info("scheduler tick complete",
			"created", result.Created,
			"skipped", result.Skipped,
			"failed", len(result.Failures),
		)
	}
	return result, nil
}

// Run ticks immediately and then on the configured poll interval until the
// context is canceled.
func (s *Scheduler) Run(ctx context.Context) error {
	s.logger.Info("scheduler starting", "poll_interval", s.pollEvery.String(), "batch_size", s.batchSize)
	if _, err := s.Tick(ctx); err != nil && ctx.Err() == nil {
		s.logger.Error("scheduler tick failed", "error", err)
	}
	ticker := time.NewTicker(s.pollEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.logger.Info("scheduler stopping")
			return nil
		case <-ticker.C:
			if _, err := s.Tick(ctx); err != nil && ctx.Err() == nil {
				s.logger.Error("scheduler tick failed", "error", err)
			}
		}
	}
}
