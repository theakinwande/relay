package main

import (
	"context"
	"errors"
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
	"github.com/theakinwande/relay/internal/queue"
)

func main() {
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
	limiter := queue.NewClient(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	defer func() { _ = limiter.Close() }()
	handler := relayhttp.NewServer(logger, pool, repo,
		relayhttp.WithAuth(authRepo, cfg.BootstrapToken),
		relayhttp.WithKeyManager(authRepo),
		relayhttp.WithRateLimiter(limiter, cfg.RateLimitRequests, cfg.RateLimitWindow),
	)

	srv := &http.Server{
		Addr:              cfg.Addr(),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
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
