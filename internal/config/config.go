package config

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"net/netip"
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
	RedisUsername           string
	RedisPassword           string
	RedisDB                 int
	RedisTLSEnabled         bool
	RedisTLSCAFile          string
	RedisTLSCertFile        string
	RedisTLSKeyFile         string
	RedisTLSServerName      string
	TrustedProxies          []netip.Prefix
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

	HTTPReadHeaderTimeout time.Duration
	HTTPReadTimeout       time.Duration
	HTTPWriteTimeout      time.Duration
	HTTPIdleTimeout       time.Duration
	HTTPMaxHeaderBytes    int
}

func (c Config) Addr() string {
	return ":" + strconv.Itoa(c.AppPort)
}

func (c Config) isStrictEnv() bool {
	return c.AppEnv == "production" || c.AppEnv == "staging"
}

func lookupString(lookup func(string) (string, bool), key string) string {
	if val, ok := lookup(key); ok {
		return val
	}
	return ""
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
		HTTPReadHeaderTimeout:   5 * time.Second,
		HTTPReadTimeout:         15 * time.Second,
		HTTPWriteTimeout:        15 * time.Second,
		HTTPIdleTimeout:         60 * time.Second,
		HTTPMaxHeaderBytes:      1 << 20,
	}

	if val, ok := lookup("DATABASE_URL"); ok {
		cfg.DatabaseURL = strings.TrimSpace(val)
	}
	if val, ok := lookup("REDIS_USERNAME"); ok {
		cfg.RedisUsername = strings.TrimSpace(val)
	}
	if val, ok := lookup("REDIS_PASSWORD"); ok {
		cfg.RedisPassword = val
	}
	cfg.RedisTLSCAFile = strings.TrimSpace(lookupString(lookup, "REDIS_TLS_CA_FILE"))
	cfg.RedisTLSCertFile = strings.TrimSpace(lookupString(lookup, "REDIS_TLS_CERT_FILE"))
	cfg.RedisTLSKeyFile = strings.TrimSpace(lookupString(lookup, "REDIS_TLS_KEY_FILE"))
	cfg.RedisTLSServerName = strings.TrimSpace(lookupString(lookup, "REDIS_TLS_SERVER_NAME"))
	if raw, ok := lookup("REDIS_TLS_ENABLED"); ok && strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimSpace(raw)
		enabled, err := strconv.ParseBool(trimmed)
		if err != nil {
			errs = append(errs, fmt.Errorf("invalid REDIS_TLS_ENABLED %q: must be a boolean", trimmed))
		} else {
			cfg.RedisTLSEnabled = enabled
		}
	}
	if raw, ok := lookup("TRUSTED_PROXIES"); ok {
		proxies, err := parseTrustedProxies(raw)
		if err != nil {
			errs = append(errs, err)
		} else {
			cfg.TrustedProxies = proxies
		}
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
	} else if err := validateDatabaseURL(cfg.DatabaseURL, cfg.isStrictEnv()); err != nil {
		errs = append(errs, err)
	}

	if err := validateRedisAddr(cfg.RedisAddr); err != nil {
		errs = append(errs, err)
	}
	if err := validateNoControlChars("REDIS_USERNAME", cfg.RedisUsername); err != nil {
		errs = append(errs, err)
	}
	if err := validateNoControlChars("REDIS_PASSWORD", cfg.RedisPassword); err != nil {
		errs = append(errs, err)
	}
	if err := validateNoControlChars("REDIS_TLS_CA_FILE", cfg.RedisTLSCAFile); err != nil {
		errs = append(errs, err)
	}
	if err := validateNoControlChars("REDIS_TLS_CERT_FILE", cfg.RedisTLSCertFile); err != nil {
		errs = append(errs, err)
	}
	if err := validateNoControlChars("REDIS_TLS_KEY_FILE", cfg.RedisTLSKeyFile); err != nil {
		errs = append(errs, err)
	}
	if err := validateNoControlChars("REDIS_TLS_SERVER_NAME", cfg.RedisTLSServerName); err != nil {
		errs = append(errs, err)
	}
	if (cfg.RedisTLSCertFile == "") != (cfg.RedisTLSKeyFile == "") {
		errs = append(errs, errors.New("REDIS_TLS_CERT_FILE and REDIS_TLS_KEY_FILE must be set together"))
	}
	if !cfg.RedisTLSEnabled && (cfg.RedisTLSCAFile != "" || cfg.RedisTLSCertFile != "" || cfg.RedisTLSKeyFile != "" || cfg.RedisTLSServerName != "") {
		errs = append(errs, errors.New("REDIS_TLS_* settings require REDIS_TLS_ENABLED=true"))
	}
	if cfg.isStrictEnv() {
		if !cfg.RedisTLSEnabled {
			errs = append(errs, errors.New("REDIS_TLS_ENABLED must be true in production and staging"))
		}
		if cfg.RedisPassword == "" {
			errs = append(errs, errors.New("REDIS_PASSWORD is required in production and staging"))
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
	durationSetting("HTTP_READ_HEADER_TIMEOUT", &cfg.HTTPReadHeaderTimeout)
	durationSetting("HTTP_READ_TIMEOUT", &cfg.HTTPReadTimeout)
	durationSetting("HTTP_WRITE_TIMEOUT", &cfg.HTTPWriteTimeout)
	durationSetting("HTTP_IDLE_TIMEOUT", &cfg.HTTPIdleTimeout)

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
	intSetting("HTTP_MAX_HEADER_BYTES", &cfg.HTTPMaxHeaderBytes, 4096, 1<<20)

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
		if err := validateListenAddr(item.key, item.value, cfg.isStrictEnv()); err != nil {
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
// loopback so metrics are not exposed publicly by default. In production and
// staging, wildcard listeners are rejected so metrics stay private.
func validateListenAddr(key, raw string, requireBoundHost bool) error {
	if raw == "" {
		return nil
	}
	host, portText, err := net.SplitHostPort(raw)
	if err != nil {
		return fmt.Errorf("invalid %s %q: must be host:port", key, raw)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid %s %q: port must be between 1 and 65535", key, raw)
	}
	if requireBoundHost {
		if strings.TrimSpace(host) == "" {
			return fmt.Errorf("invalid %s %q: wildcard bind address is not allowed in production and staging", key, raw)
		}
		if ip, err := netip.ParseAddr(host); err == nil && ip.IsUnspecified() {
			return fmt.Errorf("invalid %s %q: wildcard bind address is not allowed in production and staging", key, raw)
		}
	}
	return nil
}

func validateDatabaseURL(raw string, requireTLS bool) error {
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") || parsed.Host == "" {
		return errors.New("invalid DATABASE_URL: must be a postgres:// or postgresql:// URL with a host")
	}
	query := parsed.Query()
	modes := query["sslmode"]
	if len(modes) > 1 {
		return errors.New("invalid DATABASE_URL: sslmode must be specified at most once")
	}
	mode := ""
	if len(modes) == 1 {
		mode = strings.TrimSpace(modes[0])
		switch mode {
		case "disable", "allow", "prefer", "require", "verify-ca", "verify-full":
		default:
			return errors.New("invalid DATABASE_URL: sslmode must be one of disable, allow, prefer, require, verify-ca, verify-full")
		}
	}
	if query.Get("sslcert") != "" && query.Get("sslkey") == "" || query.Get("sslcert") == "" && query.Get("sslkey") != "" {
		return errors.New("invalid DATABASE_URL: sslcert and sslkey must be set together")
	}
	for _, name := range []string{"sslmode", "sslrootcert", "sslcert", "sslkey", "sslpassword"} {
		for _, value := range query[name] {
			if strings.ContainsAny(value, "\x00\r\n") {
				return errors.New("invalid DATABASE_URL: TLS parameters must not contain control characters")
			}
		}
	}
	if requireTLS && mode != "verify-ca" && mode != "verify-full" {
		return errors.New("invalid DATABASE_URL: production and staging require sslmode=verify-ca or sslmode=verify-full")
	}
	return nil
}

func validateRedisAddr(raw string) error {
	host, portText, err := net.SplitHostPort(raw)
	if err != nil || strings.TrimSpace(host) == "" || strings.ContainsAny(host, " \t\r\n\x00") {
		return errors.New("invalid REDIS_ADDR: must be host:port with a non-empty host")
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return errors.New("invalid REDIS_ADDR: port must be between 1 and 65535")
	}
	return nil
}

func validateNoControlChars(name, value string) error {
	if strings.ContainsAny(value, "\x00\r\n") {
		return fmt.Errorf("invalid %s: must not contain control characters", name)
	}
	return nil
}

func parseTrustedProxies(raw string) ([]netip.Prefix, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	prefixes := make([]netip.Prefix, 0, len(parts))
	for _, part := range parts {
		token := strings.TrimSpace(part)
		if token == "" {
			return nil, errors.New("invalid TRUSTED_PROXIES: empty entry")
		}
		if strings.Contains(token, "/") {
			prefix, err := netip.ParsePrefix(token)
			if err != nil || prefix.Addr().Zone() != "" {
				return nil, fmt.Errorf("invalid TRUSTED_PROXIES entry %q: must be an IP address or CIDR", token)
			}
			if prefix.Addr().Is4In6() {
				if prefix.Bits() < 96 {
					return nil, fmt.Errorf("invalid TRUSTED_PROXIES entry %q: IPv4-mapped prefix is broader than /96", token)
				}
				prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96)
			}
			prefixes = append(prefixes, prefix.Masked())
			continue
		}
		addr, err := netip.ParseAddr(token)
		if err != nil || addr.Zone() != "" {
			return nil, fmt.Errorf("invalid TRUSTED_PROXIES entry %q: must be an IP address or CIDR", token)
		}
		addr = addr.Unmap()
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return prefixes, nil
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
