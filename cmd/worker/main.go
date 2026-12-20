package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/theakinwande/relay/internal/config"
	"github.com/theakinwande/relay/internal/database"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/outbox"
	"github.com/theakinwande/relay/internal/queue"
	"github.com/theakinwande/relay/internal/worker"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if err := run(logger); err != nil {
		logger.Error("worker exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	startupCtx, cancelStartup := context.WithTimeout(ctx, 5*time.Second)
	defer cancelStartup()

	pool, err := database.Open(startupCtx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	q := queue.NewClient(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	defer func() {
		_ = q.Close()
	}()
	if err := q.Ping(startupCtx); err != nil {
		return fmt.Errorf("ping redis: %w", err)
	}

	registry := worker.NewRegistry()
	if err := registry.Register("noop", func(context.Context, jobs.Job) error {
		return nil
	}); err != nil {
		return err
	}

	repo := jobs.NewRepository(pool)
	w, err := worker.New(repo, q, registry, logger, worker.Config{
		ID:                workerID(),
		Concurrency:       cfg.WorkerConcurrency,
		HandlerTimeout:    cfg.WorkerHandlerTimeout,
		VisibilityTimeout: cfg.WorkerVisibilityTimeout,
		HeartbeatInterval: cfg.WorkerHeartbeatInterval,
		RecoveryInterval:  cfg.WorkerRecoveryInterval,
		RetryBaseDelay:    cfg.WorkerRetryBaseDelay,
		RetryMaxDelay:     cfg.WorkerRetryMaxDelay,
		RetryJitter:       cfg.WorkerRetryJitter,
		Retention: jobs.RetentionPolicy{
			Completed: cfg.RetentionCompleted,
			Failed:    cfg.RetentionFailed,
			Dead:      cfg.RetentionDead,
			Canceled:  cfg.RetentionCanceled,
		},
		CleanupInterval:  cfg.CleanupInterval,
		CleanupBatchSize: cfg.CleanupBatchSize,
		ShutdownTimeout:  cfg.ShutdownTimeout,
	})
	if err != nil {
		return err
	}

	publisher := outbox.NewPublisher(pool, q, logger, cfg.OutboxPollInterval)
	publisher.SetReconciliation(cfg.ReconcileInterval, cfg.ReconcileStaleAfter, cfg.ReconcileBatchSize, true)
	publisherErrCh := make(chan error, 1)
	go func() {
		publisherErrCh <- publisher.Run(runCtx)
	}()

	workerErr := w.Run(runCtx)
	cancelRun()
	publisherErr := <-publisherErrCh
	if workerErr != nil {
		return workerErr
	}
	return publisherErr
}

func workerID() string {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "worker"
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", hostname, os.Getpid(), hex.EncodeToString(b[:]))
}
