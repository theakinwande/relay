package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/config"
	"github.com/theakinwande/relay/internal/database"
	relayhttp "github.com/theakinwande/relay/internal/http"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/observability"
	"github.com/theakinwande/relay/internal/queue"
	"github.com/theakinwande/relay/internal/schedule"
	"github.com/theakinwande/relay/internal/version"
)

func main() {
	if version.PrintIfRequested(os.Stdout, "relay-api", os.Args[1:]) {
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if err := run(logger); err != nil {
		logger.Error("api exited with error", "error", err)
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

	dbCtx, dbCancel := context.WithTimeout(ctx, 5*time.Second)
	defer dbCancel()

	pool, err := database.Open(dbCtx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	repo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{MaxActiveJobs: cfg.QuotaMaxActiveJobs, MaxQueues: cfg.QuotaMaxQueues})
	authRepo := auth.NewRepositoryWithQuotas(pool, cfg.QuotaMaxAPIKeys)
	scheduleRepo := schedule.NewRepositoryWithQuotas(pool, repo, schedule.Quotas{MaxSchedules: cfg.QuotaMaxSchedules})
	limiter, err := queue.NewClient(queue.ClientOptions{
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
	defer func() { _ = limiter.Close() }()

	sources := observability.DBSources(pool)
	sources.Logger = logger
	sources.RedisPending = limiter.PendingCount
	sources.WorkerHeartbeats = limiter.HeartbeatCount
	metrics := observability.New(sources)
	if cfg.MetricsAddr != "" {
		metricsSrv, err := observability.StartServer(cfg.MetricsAddr, metrics, logger)
		if err != nil {
			return fmt.Errorf("start metrics server: %w", err)
		}
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = metricsSrv.Shutdown(shutdownCtx)
		}()
	}

	handler := relayhttp.NewServer(logger, pool, repo,
		relayhttp.WithAuth(authRepo, cfg.BootstrapToken),
		relayhttp.WithKeyManager(authRepo),
		relayhttp.WithSchedules(scheduleRepo),
		relayhttp.WithRateLimiter(limiter, cfg.RateLimitRequests, cfg.RateLimitWindow),
		relayhttp.WithTrustedProxies(cfg.TrustedProxies),
		relayhttp.WithMetrics(metrics),
	)

	srv := &http.Server{
		Addr:              cfg.Addr(),
		Handler:           handler,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		ReadTimeout:       cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
		MaxHeaderBytes:    cfg.HTTPMaxHeaderBytes,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("api server starting", "env", cfg.AppEnv, "addr", cfg.Addr())
		err := srv.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		logger.Info("api server shutting down", "timeout", cfg.ShutdownTimeout.String())
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			return err
		}
		return <-errCh
	}
}
