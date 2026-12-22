package config

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AppEnv                  string
	AppPort                 int
	DatabaseURL             string
	RedisAddr               string
	RedisPassword           string
	RedisDB                 int
	BootstrapToken          string
	RateLimitRequests       int
	RateLimitWindow         time.Duration
	QuotaMaxActiveJobs      int
	QuotaMaxQueues          int
	QuotaMaxAPIKeys         int
	QuotaMaxSchedules       int
	MetricsAddr             string
	WorkerMetricsAddr       string
	SchedulerMetricsAddr    string
	SchedulerPollInterval   time.Duration
	StreamRetentionEnabled  bool
	StreamRetentionInterval time.Duration
	StreamRetentionMinAge   time.Duration
	StreamRetentionMaxBatch int
	ShutdownTimeout         time.Duration
	WorkerConcurrency       int
	WorkerHandlerTimeout    time.Duration
	WorkerVisibilityTimeout time.Duration
	WorkerHeartbeatInterval time.Duration
	WorkerRecoveryInterval  time.Duration
	WorkerRetryBaseDelay    time.Duration
	WorkerRetryMaxDelay     time.Duration
	WorkerRetryJitter       float64
	ReconcileInterval       time.Duration
	ReconcileStaleAfter     time.Duration
	ReconcileBatchSize      int
	RetentionCompleted      time.Duration
	RetentionFailed         time.Duration
	RetentionDead           time.Duration
	RetentionCanceled       time.Duration
	CleanupInterval         time.Duration
	CleanupBatchSize        int
	OutboxPollInterval      time.Duration
}

func (c Config) Addr() string {
	return ":" + strconv.Itoa(c.AppPort)
}

func Load() (Config, error) {
	return loadFrom(".env")
}

func loadFrom(dotEnvPath string) (Config, error) {
	var fileEnv map[string]string
	if env := os.Getenv("APP_ENV"); env == "" || env == "development" {
		var err error
		fileEnv, err = parseDotEnv(dotEnvPath)
		if err != nil {
			return Config{}, err
		}
	}

	lookup := func(key string) (string, bool) {
		if val, ok := os.LookupEnv(key); ok {
			return val, true
		}
		val, ok := fileEnv[key]
		return val, ok
	}

	var errs []error
	cfg := Config{
		AppEnv:                  lookupOrDefault(lookup, "APP_ENV", "development"),
		AppPort:                 8080,
		RateLimitRequests:       600,
		RateLimitWindow:         time.Minute,
		MetricsAddr:             "127.0.0.1:9090",
		WorkerMetricsAddr:       "127.0.0.1:9091",
		SchedulerMetricsAddr:    "127.0.0.1:9092",
		SchedulerPollInterval:   5 * time.Second,
		StreamRetentionEnabled:  true,
		StreamRetentionInterval: 5 * time.Minute,
		StreamRetentionMinAge:   time.Hour,
		StreamRetentionMaxBatch: 1000,
		RedisAddr:               lookupOrDefault(lookup, "REDIS_ADDR", "localhost:6379"),
		RedisDB:                 0,
		ShutdownTimeout:         10 * time.Second,
		WorkerConcurrency:       4,
		WorkerHandlerTimeout:    30 * time.Second,
		WorkerVisibilityTimeout: 60 * time.Second,
		WorkerHeartbeatInterval: 10 * time.Second,
		WorkerRecoveryInterval:  5 * time.Second,
		WorkerRetryBaseDelay:    1 * time.Second,
		WorkerRetryMaxDelay:     5 * time.Minute,
		WorkerRetryJitter:       0.2,
		ReconcileInterval:       30 * time.Second,
		ReconcileStaleAfter:     5 * time.Minute,
		ReconcileBatchSize:      100,
		RetentionCompleted:      168 * time.Hour,
		RetentionFailed:         720 * time.Hour,
		RetentionDead:           720 * time.Hour,
		RetentionCanceled:       168 * time.Hour,
		CleanupInterval:         time.Hour,
		CleanupBatchSize:        100,
		OutboxPollInterval:      500 * time.Millisecond,
	}

	if val, ok := lookup("DATABASE_URL"); ok {
		cfg.DatabaseURL = strings.TrimSpace(val)
	}
	if val, ok := lookup("REDIS_PASSWORD"); ok {
		cfg.RedisPassword = val
	}
	if val, ok := lookup("RELAY_BOOTSTRAP_TOKEN"); ok {
		cfg.BootstrapToken = strings.TrimSpace(val)
		if cfg.BootstrapToken != "" && len(cfg.BootstrapToken) < 16 {
			errs = append(errs, errors.New("RELAY_BOOTSTRAP_TOKEN must be at least 16 characters"))
		}
	}

	switch cfg.AppEnv {
	case "development", "test", "staging", "production":
	default:
		errs = append(errs, fmt.Errorf("invalid APP_ENV %q: must be one of development, test, staging, production", cfg.AppEnv))
	}

	if raw, ok := lookup("APP_PORT"); ok && strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimSpace(raw)
		port, err := strconv.Atoi(trimmed)
		if err != nil || port < 1 || port > 65535 {
			errs = append(errs, fmt.Errorf("invalid APP_PORT %q: must be an integer between 1 and 65535", trimmed))
		} else {
			cfg.AppPort = port
		}
	}

	if cfg.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	} else {
		parsed, err := url.Parse(cfg.DatabaseURL)
		if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") || parsed.Host == "" {
			errs = append(errs, errors.New("invalid DATABASE_URL: must be a postgres:// or postgresql:// URL with a host"))
		}
	}

	if raw, ok := lookup("REDIS_DB"); ok && strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimSpace(raw)
		db, err := strconv.Atoi(trimmed)
		if err != nil || db < 0 {
			errs = append(errs, fmt.Errorf("invalid REDIS_DB %q: must be a non-negative integer", trimmed))
		} else {
			cfg.RedisDB = db
		}
	}

	if raw, ok := lookup("SHUTDOWN_TIMEOUT"); ok && strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimSpace(raw)
		timeout, err := time.ParseDuration(trimmed)
		if err != nil || timeout <= 0 {
			errs = append(errs, fmt.Errorf("invalid SHUTDOWN_TIMEOUT %q: must be a positive duration", trimmed))
		} else {
			cfg.ShutdownTimeout = timeout
		}
	}

	if raw, ok := lookup("WORKER_CONCURRENCY"); ok && strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimSpace(raw)
		concurrency, err := strconv.Atoi(trimmed)
		if err != nil || concurrency < 1 || concurrency > 256 {
			errs = append(errs, fmt.Errorf("invalid WORKER_CONCURRENCY %q: must be an integer between 1 and 256", trimmed))
		} else {
			cfg.WorkerConcurrency = concurrency
		}
	}

	durationSetting := func(key string, target *time.Duration) {
		raw, ok := lookup(key)
		if !ok || strings.TrimSpace(raw) == "" {
			return
		}
		trimmed := strings.TrimSpace(raw)
		value, err := time.ParseDuration(trimmed)
		if err != nil || value <= 0 {
			errs = append(errs, fmt.Errorf("invalid %s %q: must be a positive duration", key, trimmed))
			return
		}
		*target = value
	}
	durationSetting("WORKER_HANDLER_TIMEOUT", &cfg.WorkerHandlerTimeout)
	durationSetting("WORKER_VISIBILITY_TIMEOUT", &cfg.WorkerVisibilityTimeout)
	durationSetting("WORKER_HEARTBEAT_INTERVAL", &cfg.WorkerHeartbeatInterval)
	durationSetting("WORKER_RECOVERY_INTERVAL", &cfg.WorkerRecoveryInterval)
	durationSetting("WORKER_RETRY_BASE_DELAY", &cfg.WorkerRetryBaseDelay)
	durationSetting("WORKER_RETRY_MAX_DELAY", &cfg.WorkerRetryMaxDelay)
	durationSetting("OUTBOX_POLL_INTERVAL", &cfg.OutboxPollInterval)

	if cfg.WorkerVisibilityTimeout <= cfg.WorkerHandlerTimeout {
		errs = append(errs, errors.New("WORKER_VISIBILITY_TIMEOUT must be greater than WORKER_HANDLER_TIMEOUT"))
	}
	if cfg.WorkerRetryMaxDelay < cfg.WorkerRetryBaseDelay {
		errs = append(errs, errors.New("WORKER_RETRY_MAX_DELAY must be greater than or equal to WORKER_RETRY_BASE_DELAY"))
	}

	if raw, ok := lookup("WORKER_RETRY_JITTER"); ok && strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimSpace(raw)
		v, err := strconv.ParseFloat(trimmed, 64)
		if err != nil || v < 0 || v > 1 {
			errs = append(errs, fmt.Errorf("invalid WORKER_RETRY_JITTER %q: must be a number between 0 and 1", trimmed))
		} else {
			cfg.WorkerRetryJitter = v
		}
	}

	// Retention durations may be zero to disable cleanup for a status.
	retentionSetting := func(key string, target *time.Duration) {
		raw, ok := lookup(key)
		if !ok || strings.TrimSpace(raw) == "" {
			return
		}
		trimmed := strings.TrimSpace(raw)
		value, err := time.ParseDuration(trimmed)
		if err != nil || value < 0 {
			errs = append(errs, fmt.Errorf("invalid %s %q: must be a non-negative duration", key, trimmed))
			return
		}
		*target = value
	}
	retentionSetting("RETENTION_COMPLETED", &cfg.RetentionCompleted)
	retentionSetting("RETENTION_FAILED", &cfg.RetentionFailed)
	retentionSetting("RETENTION_DEAD", &cfg.RetentionDead)
	retentionSetting("RETENTION_CANCELED", &cfg.RetentionCanceled)

	intSetting := func(key string, target *int, min, max int) {
		raw, ok := lookup(key)
		if !ok || strings.TrimSpace(raw) == "" {
			return
		}
		trimmed := strings.TrimSpace(raw)
		v, err := strconv.Atoi(trimmed)
		if err != nil || v < min || v > max {
			errs = append(errs, fmt.Errorf("invalid %s %q: must be an integer between %d and %d", key, trimmed, min, max))
			return
		}
		*target = v
	}
	intSetting("RECONCILE_BATCH_SIZE", &cfg.ReconcileBatchSize, 1, 10000)
	intSetting("CLEANUP_BATCH_SIZE", &cfg.CleanupBatchSize, 1, 10000)
	intSetting("RATE_LIMIT_REQUESTS_PER_WINDOW", &cfg.RateLimitRequests, 0, 10000000)
	intSetting("QUOTA_MAX_ACTIVE_JOBS", &cfg.QuotaMaxActiveJobs, 0, 100000000)
	intSetting("QUOTA_MAX_QUEUES", &cfg.QuotaMaxQueues, 0, 1000000)
	intSetting("QUOTA_MAX_API_KEYS", &cfg.QuotaMaxAPIKeys, 0, 1000000)
	intSetting("QUOTA_MAX_SCHEDULES", &cfg.QuotaMaxSchedules, 0, 1000000)

	durationSetting("RATE_LIMIT_WINDOW", &cfg.RateLimitWindow)
	durationSetting("SCHEDULER_POLL_INTERVAL", &cfg.SchedulerPollInterval)
	durationSetting("REDIS_STREAM_RETENTION_INTERVAL", &cfg.StreamRetentionInterval)
	// Minimum age may be zero (trim all acknowledged history), but not negative.
	if raw, ok := lookup("REDIS_STREAM_RETENTION_MIN_AGE"); ok && strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimSpace(raw)
		value, err := time.ParseDuration(trimmed)
		if err != nil || value < 0 {
			errs = append(errs, fmt.Errorf("invalid REDIS_STREAM_RETENTION_MIN_AGE %q: must be a non-negative duration", trimmed))
		} else {
			cfg.StreamRetentionMinAge = value
		}
	}
	if raw, ok := lookup("REDIS_STREAM_RETENTION_ENABLED"); ok && strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimSpace(raw)
		enabled, err := strconv.ParseBool(trimmed)
		if err != nil {
			errs = append(errs, fmt.Errorf("invalid REDIS_STREAM_RETENTION_ENABLED %q: must be a boolean", trimmed))
		} else {
			cfg.StreamRetentionEnabled = enabled
		}
	}
	intSetting("REDIS_STREAM_RETENTION_MAX_BATCH_SIZE", &cfg.StreamRetentionMaxBatch, 1, 1000000)
	if val, ok := lookup("METRICS_ADDR"); ok {
		cfg.MetricsAddr = strings.TrimSpace(val)
	}
	if val, ok := lookup("WORKER_METRICS_ADDR"); ok {
		cfg.WorkerMetricsAddr = strings.TrimSpace(val)
	}
	if val, ok := lookup("SCHEDULER_METRICS_ADDR"); ok {
		cfg.SchedulerMetricsAddr = strings.TrimSpace(val)
	}
	for _, item := range []struct {
		key   string
		value string
	}{
		{"METRICS_ADDR", cfg.MetricsAddr},
		{"WORKER_METRICS_ADDR", cfg.WorkerMetricsAddr},
		{"SCHEDULER_METRICS_ADDR", cfg.SchedulerMetricsAddr},
	} {
		if err := validateListenAddr(item.key, item.value); err != nil {
			errs = append(errs, err)
		}
	}

	durationSetting("RECONCILE_INTERVAL", &cfg.ReconcileInterval)
	durationSetting("RECONCILE_STALE_AFTER", &cfg.ReconcileStaleAfter)
	if cfg.ReconcileStaleAfter <= cfg.WorkerVisibilityTimeout {
		errs = append(errs, errors.New("RECONCILE_STALE_AFTER must be greater than WORKER_VISIBILITY_TIMEOUT"))
	}
	durationSetting("CLEANUP_INTERVAL", &cfg.CleanupInterval)

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}

	return cfg, nil
}

// validateListenAddr validates an optional listener address. An empty value
// disables the listener; otherwise the address must be a host:port pair with a
// numeric port. A host may be empty (all interfaces), but the defaults bind to
// loopback so metrics are not exposed publicly by default.
func validateListenAddr(key, raw string) error {
	if raw == "" {
		return nil
	}
	_, portText, err := net.SplitHostPort(raw)
	if err != nil {
		return fmt.Errorf("invalid %s %q: must be host:port", key, raw)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid %s %q: port must be between 1 and 65535", key, raw)
	}
	return nil
}

func lookupOrDefault(lookup func(string) (string, bool), key, fallback string) string {
	if val, ok := lookup(key); ok {
		if trimmed := strings.TrimSpace(val); trimmed != "" {
			return trimmed
		}
	}
	return fallback
}

// parseDotEnv reads KEY=VALUE pairs from path without mutating process environment state.
func parseDotEnv(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	values := make(map[string]string)
	scanner := bufio.NewScanner(f)
	for lineNum := 1; scanner.Scan(); lineNum++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		if strings.HasPrefix(line, "export") && len(line) > len("export") && (line[len("export")] == ' ' || line[len("export")] == '\t') {
			line = strings.TrimSpace(line[len("export"):])
		}

		key, rawVal, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("%s line %d: expected KEY=VALUE", path, lineNum)
		}

		key = strings.TrimSpace(key)
		if key == "" {
			return nil, fmt.Errorf("%s line %d: empty key", path, lineNum)
		}

		val, err := parseDotEnvValue(strings.TrimSpace(rawVal))
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, lineNum, err)
		}

		values[key] = val
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}

	return values, nil
}

func parseDotEnvValue(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if raw[0] == '"' || raw[0] == '\'' {
		quote := raw[0]
		if len(raw) < 2 || raw[len(raw)-1] != quote {
			return "", errors.New("unclosed quote")
		}
		return raw[1 : len(raw)-1], nil
	}
	if idx := strings.Index(raw, " #"); idx != -1 {
		return strings.TrimSpace(raw[:idx]), nil
	}
	return raw, nil
}
