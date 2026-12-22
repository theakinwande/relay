package main

import (
	"context"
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
	"github.com/theakinwande/relay/internal/schedule"
	"github.com/theakinwande/relay/internal/version"
)

func main() {
	if version.PrintIfRequested(os.Stdout, "relay-scheduler", os.Args[1:]) {
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("scheduler exited with error", "error", err)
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

	startupCtx, cancelStartup := context.WithTimeout(ctx, 5*time.Second)
	defer cancelStartup()

	pool, err := database.Open(startupCtx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	sources := observability.SchedulerDBSources(pool)
	sources.Logger = logger
	metrics := observability.New(sources)
	if cfg.SchedulerMetricsAddr != "" {
		metricsSrv, err := observability.StartServer(cfg.SchedulerMetricsAddr, metrics, logger)
		if err != nil {
			return fmt.Errorf("start metrics server: %w", err)
		}
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = metricsSrv.Shutdown(shutdownCtx)
		}()
	}

	jobRepo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{
		MaxActiveJobs: cfg.QuotaMaxActiveJobs,
		MaxQueues:     cfg.QuotaMaxQueues,
	})
	repo := schedule.NewRepositoryWithQuotas(pool, jobRepo, schedule.Quotas{MaxSchedules: cfg.QuotaMaxSchedules})
	scheduler := schedule.NewScheduler(repo, logger, cfg.SchedulerPollInterval)
	scheduler.SetMetrics(metrics)
	return scheduler.Run(ctx)
}
