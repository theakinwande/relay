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
	"github.com/theakinwande/relay/internal/observability"
	"github.com/theakinwande/relay/internal/outbox"
	"github.com/theakinwande/relay/internal/queue"
	"github.com/theakinwande/relay/internal/version"
	"github.com/theakinwande/relay/internal/worker"
)

func main() {
	if version.PrintIfRequested(os.Stdout, "relay-worker", os.Args[1:]) {
		return
	}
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

	q, err := queue.NewClient(queue.ClientOptions{
		Addr:     cfg.RedisAddr,
		Username: cfg.RedisUsername,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
		TLS: queue.TLSConfig{
			Enabled:    cfg.RedisTLSEnabled,
			CAFile:     cfg.RedisTLSCAFile,
			CertFile:   cfg.RedisTLSCertFile,
			KeyFile:    cfg.RedisTLSKeyFile,
			ServerName: cfg.RedisTLSServerName,
		},
	})
	if err != nil {
		return fmt.Errorf("create redis client: %w", err)
	}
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

	sources := observability.DBSources(pool)
	sources.Logger = logger
	sources.RedisPending = q.PendingCount
	sources.WorkerHeartbeats = q.HeartbeatCount
	sources.StreamLength = q.StreamLength
	metrics := observability.New(sources)
	if cfg.WorkerMetricsAddr != "" {
		metricsSrv, err := observability.StartServer(cfg.WorkerMetricsAddr, metrics, logger)
		if err != nil {
			return fmt.Errorf("start metrics server: %w", err)
		}
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = metricsSrv.Shutdown(shutdownCtx)
		}()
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
		Metrics:          metrics,
		ShutdownTimeout:  cfg.ShutdownTimeout,

		StreamRetentionEnabled:    cfg.StreamRetentionEnabled,
		StreamRetentionInterval:   cfg.StreamRetentionInterval,
		StreamRetentionMinAge:     cfg.StreamRetentionMinAge,
		StreamRetentionMaxEntries: int64(cfg.StreamRetentionMaxBatch),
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
