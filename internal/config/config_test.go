package config

import (
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func clearEnv(t *testing.T) {
	t.Helper()
	keys := []string{
		"APP_ENV",
		"APP_PORT",
		"DATABASE_URL",
		"REDIS_ADDR",
		"REDIS_USERNAME",
		"REDIS_PASSWORD",
		"REDIS_DB",
		"REDIS_TLS_ENABLED",
		"REDIS_TLS_CA_FILE",
		"REDIS_TLS_CERT_FILE",
		"REDIS_TLS_KEY_FILE",
		"REDIS_TLS_SERVER_NAME",
		"TRUSTED_PROXIES",
		"HTTP_READ_HEADER_TIMEOUT",
		"HTTP_READ_TIMEOUT",
		"HTTP_WRITE_TIMEOUT",
		"HTTP_IDLE_TIMEOUT",
		"HTTP_MAX_HEADER_BYTES",
		"SHUTDOWN_TIMEOUT",
		"WORKER_CONCURRENCY",
		"WORKER_HANDLER_TIMEOUT",
		"WORKER_VISIBILITY_TIMEOUT",
		"WORKER_HEARTBEAT_INTERVAL",
		"WORKER_RECOVERY_INTERVAL",
		"WORKER_RETRY_BASE_DELAY",
		"WORKER_RETRY_MAX_DELAY",
		"OUTBOX_POLL_INTERVAL",
		"WORKER_RETRY_JITTER",
		"RECONCILE_INTERVAL",
		"RECONCILE_STALE_AFTER",
		"RECONCILE_BATCH_SIZE",
		"RETENTION_COMPLETED",
		"RETENTION_FAILED",
		"RETENTION_DEAD",
		"RETENTION_CANCELED",
		"CLEANUP_INTERVAL",
		"CLEANUP_BATCH_SIZE",
		"RELAY_BOOTSTRAP_TOKEN",
		"METRICS_ADDR",
		"WORKER_METRICS_ADDR",
		"SCHEDULER_METRICS_ADDR",
		"SCHEDULER_POLL_INTERVAL",
		"RATE_LIMIT_REQUESTS_PER_WINDOW",
		"RATE_LIMIT_WINDOW",
		"QUOTA_MAX_ACTIVE_JOBS",
		"QUOTA_MAX_QUEUES",
		"QUOTA_MAX_API_KEYS",
		"QUOTA_MAX_SCHEDULES",
		"REDIS_STREAM_RETENTION_ENABLED",
		"REDIS_STREAM_RETENTION_INTERVAL",
		"REDIS_STREAM_RETENTION_MIN_AGE",
		"REDIS_STREAM_RETENTION_MAX_BATCH_SIZE",
	}
	for _, k := range keys {
		if val, ok := os.LookupEnv(k); ok {
			t.Cleanup(func() { _ = os.Setenv(k, val) })
		} else {
			t.Cleanup(func() { _ = os.Unsetenv(k) })
		}
		_ = os.Unsetenv(k)
	}
}

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgresql://relay:secret@localhost:5432/relay?sslmode=disable")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.AppEnv != "development" {
		t.Errorf("AppEnv = %q, want %q", cfg.AppEnv, "development")
	}
	if cfg.AppPort != 8080 {
		t.Errorf("AppPort = %d, want 8080", cfg.AppPort)
	}
	if cfg.Addr() != ":8080" {
		t.Errorf("Addr() = %q, want %q", cfg.Addr(), ":8080")
	}
	if cfg.RedisAddr != "localhost:6379" {
		t.Errorf("RedisAddr = %q, want %q", cfg.RedisAddr, "localhost:6379")
	}
	if cfg.RedisDB != 0 {
		t.Errorf("RedisDB = %d, want 0", cfg.RedisDB)
	}
	if cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 10s", cfg.ShutdownTimeout)
	}
	if cfg.WorkerConcurrency != 4 {
		t.Errorf("WorkerConcurrency = %d, want 4", cfg.WorkerConcurrency)
	}
	if cfg.WorkerHandlerTimeout != 30*time.Second {
		t.Errorf("WorkerHandlerTimeout = %v, want 30s", cfg.WorkerHandlerTimeout)
	}
	if cfg.WorkerVisibilityTimeout != 60*time.Second {
		t.Errorf("WorkerVisibilityTimeout = %v, want 60s", cfg.WorkerVisibilityTimeout)
	}
	if cfg.WorkerHeartbeatInterval != 10*time.Second {
		t.Errorf("WorkerHeartbeatInterval = %v, want 10s", cfg.WorkerHeartbeatInterval)
	}
	if cfg.WorkerRecoveryInterval != 5*time.Second {
		t.Errorf("WorkerRecoveryInterval = %v, want 5s", cfg.WorkerRecoveryInterval)
	}
	if cfg.WorkerRetryBaseDelay != time.Second {
		t.Errorf("WorkerRetryBaseDelay = %v, want 1s", cfg.WorkerRetryBaseDelay)
	}
	if cfg.WorkerRetryMaxDelay != 5*time.Minute {
		t.Errorf("WorkerRetryMaxDelay = %v, want 5m", cfg.WorkerRetryMaxDelay)
	}
	if cfg.WorkerRetryJitter != 0.2 {
		t.Errorf("WorkerRetryJitter = %v, want 0.2", cfg.WorkerRetryJitter)
	}
	if cfg.ReconcileStaleAfter != 5*time.Minute || cfg.ReconcileInterval != 30*time.Second || cfg.ReconcileBatchSize != 100 {
		t.Errorf("reconcile defaults = %v/%v/%d", cfg.ReconcileStaleAfter, cfg.ReconcileInterval, cfg.ReconcileBatchSize)
	}
	if cfg.RetentionCompleted != 168*time.Hour || cfg.RetentionDead != 720*time.Hour || cfg.CleanupBatchSize != 100 {
		t.Errorf("retention defaults = %v/%v batch %d", cfg.RetentionCompleted, cfg.RetentionDead, cfg.CleanupBatchSize)
	}
	if cfg.OutboxPollInterval != 500*time.Millisecond {
		t.Errorf("OutboxPollInterval = %v, want 500ms", cfg.OutboxPollInterval)
	}
	if cfg.MetricsAddr != "127.0.0.1:9090" || cfg.WorkerMetricsAddr != "127.0.0.1:9091" || cfg.SchedulerMetricsAddr != "127.0.0.1:9092" {
		t.Errorf("metrics defaults = %q/%q/%q, want distinct loopback defaults", cfg.MetricsAddr, cfg.WorkerMetricsAddr, cfg.SchedulerMetricsAddr)
	}
	if cfg.SchedulerPollInterval != 5*time.Second {
		t.Errorf("SchedulerPollInterval = %v, want 5s", cfg.SchedulerPollInterval)
	}
	if cfg.HTTPReadHeaderTimeout != 5*time.Second || cfg.HTTPReadTimeout != 15*time.Second ||
		cfg.HTTPWriteTimeout != 15*time.Second || cfg.HTTPIdleTimeout != 60*time.Second ||
		cfg.HTTPMaxHeaderBytes != 1<<20 {
		t.Errorf("HTTP defaults = %v/%v/%v/%v/%d", cfg.HTTPReadHeaderTimeout, cfg.HTTPReadTimeout,
			cfg.HTTPWriteTimeout, cfg.HTTPIdleTimeout, cfg.HTTPMaxHeaderBytes)
	}
	if cfg.RedisTLSEnabled || len(cfg.TrustedProxies) != 0 {
		t.Errorf("development defaults enabled TLS=%v or trusted proxies=%v", cfg.RedisTLSEnabled, cfg.TrustedProxies)
	}
	if !cfg.StreamRetentionEnabled || cfg.StreamRetentionInterval != 5*time.Minute ||
		cfg.StreamRetentionMinAge != time.Hour || cfg.StreamRetentionMaxBatch != 1000 {
		t.Errorf("stream retention defaults = enabled=%v interval=%v minAge=%v batch=%d",
			cfg.StreamRetentionEnabled, cfg.StreamRetentionInterval, cfg.StreamRetentionMinAge, cfg.StreamRetentionMaxBatch)
	}
}

func TestLoadSchedulerAndMetricsOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/relay")
	t.Setenv("METRICS_ADDR", "")
	t.Setenv("WORKER_METRICS_ADDR", "127.0.0.1:19091")
	t.Setenv("SCHEDULER_METRICS_ADDR", "127.0.0.1:19092")
	t.Setenv("SCHEDULER_POLL_INTERVAL", "250ms")
	t.Setenv("QUOTA_MAX_SCHEDULES", "5")
	t.Setenv("REDIS_STREAM_RETENTION_ENABLED", "false")
	t.Setenv("REDIS_STREAM_RETENTION_INTERVAL", "30s")
	t.Setenv("REDIS_STREAM_RETENTION_MIN_AGE", "0s")
	t.Setenv("REDIS_STREAM_RETENTION_MAX_BATCH_SIZE", "25")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.QuotaMaxSchedules != 5 {
		t.Errorf("QuotaMaxSchedules = %d, want 5", cfg.QuotaMaxSchedules)
	}
	if cfg.MetricsAddr != "" {
		t.Errorf("MetricsAddr = %q, want disabled", cfg.MetricsAddr)
	}
	if cfg.WorkerMetricsAddr != "127.0.0.1:19091" || cfg.SchedulerMetricsAddr != "127.0.0.1:19092" {
		t.Errorf("metrics overrides = %q/%q", cfg.WorkerMetricsAddr, cfg.SchedulerMetricsAddr)
	}
	if cfg.SchedulerPollInterval != 250*time.Millisecond {
		t.Errorf("SchedulerPollInterval = %v, want 250ms", cfg.SchedulerPollInterval)
	}
	if cfg.StreamRetentionEnabled || cfg.StreamRetentionInterval != 30*time.Second ||
		cfg.StreamRetentionMinAge != 0 || cfg.StreamRetentionMaxBatch != 25 {
		t.Errorf("stream retention overrides = enabled=%v interval=%v minAge=%v batch=%d",
			cfg.StreamRetentionEnabled, cfg.StreamRetentionInterval, cfg.StreamRetentionMinAge, cfg.StreamRetentionMaxBatch)
	}
}

func TestLoadValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantSub string
	}{
		{
			name:    "missing database url",
			env:     map[string]string{},
			wantSub: "DATABASE_URL is required",
		},
		{
			name:    "invalid database scheme",
			env:     map[string]string{"DATABASE_URL": "mysql://localhost/relay"},
			wantSub: "invalid DATABASE_URL",
		},
		{
			name:    "empty database host",
			env:     map[string]string{"DATABASE_URL": "postgres:///relay"},
			wantSub: "invalid DATABASE_URL",
		},
		{
			name: "invalid app env",
			env: map[string]string{
				"APP_ENV":      "unknown",
				"DATABASE_URL": "postgres://localhost:5432/relay",
			},
			wantSub: "invalid APP_ENV",
		},
		{
			name: "port zero",
			env: map[string]string{
				"APP_PORT":     "0",
				"DATABASE_URL": "postgres://localhost:5432/relay",
			},
			wantSub: "invalid APP_PORT",
		},
		{
			name: "port non-numeric",
			env: map[string]string{
				"APP_PORT":     "abc",
				"DATABASE_URL": "postgres://localhost:5432/relay",
			},
			wantSub: "invalid APP_PORT",
		},
		{
			name: "port above max",
			env: map[string]string{
				"APP_PORT":     "70000",
				"DATABASE_URL": "postgres://localhost:5432/relay",
			},
			wantSub: "invalid APP_PORT",
		},
		{
			name: "negative redis db",
			env: map[string]string{
				"REDIS_DB":     "-1",
				"DATABASE_URL": "postgres://localhost:5432/relay",
			},
			wantSub: "invalid REDIS_DB",
		},
		{
			name: "invalid shutdown timeout",
			env: map[string]string{
				"SHUTDOWN_TIMEOUT": "0s",
				"DATABASE_URL":     "postgres://localhost:5432/relay",
			},
			wantSub: "invalid SHUTDOWN_TIMEOUT",
		},
		{
			name: "worker concurrency zero",
			env: map[string]string{
				"WORKER_CONCURRENCY": "0",
				"DATABASE_URL":       "postgres://localhost:5432/relay",
			},
			wantSub: "invalid WORKER_CONCURRENCY",
		},
		{
			name: "worker concurrency above max",
			env: map[string]string{
				"WORKER_CONCURRENCY": "257",
				"DATABASE_URL":       "postgres://localhost:5432/relay",
			},
			wantSub: "invalid WORKER_CONCURRENCY",
		},
		{
			name: "invalid outbox poll interval",
			env: map[string]string{
				"OUTBOX_POLL_INTERVAL": "-1s",
				"DATABASE_URL":         "postgres://localhost:5432/relay",
			},
			wantSub: "invalid OUTBOX_POLL_INTERVAL",
		},
		{
			name: "visibility timeout not greater than handler timeout",
			env: map[string]string{
				"WORKER_HANDLER_TIMEOUT":    "30s",
				"WORKER_VISIBILITY_TIMEOUT": "30s",
				"DATABASE_URL":              "postgres://localhost:5432/relay",
			},
			wantSub: "WORKER_VISIBILITY_TIMEOUT must be greater than WORKER_HANDLER_TIMEOUT",
		},
		{
			name: "invalid recovery interval",
			env: map[string]string{
				"WORKER_RECOVERY_INTERVAL": "0s",
				"DATABASE_URL":             "postgres://localhost:5432/relay",
			},
			wantSub: "invalid WORKER_RECOVERY_INTERVAL",
		},
		{
			name: "invalid retry base delay",
			env: map[string]string{
				"WORKER_RETRY_BASE_DELAY": "0s",
				"DATABASE_URL":            "postgres://localhost:5432/relay",
			},
			wantSub: "invalid WORKER_RETRY_BASE_DELAY",
		},
		{
			name: "jitter above max",
			env: map[string]string{
				"WORKER_RETRY_JITTER": "1.5",
				"DATABASE_URL":        "postgres://localhost:5432/relay",
			},
			wantSub: "invalid WORKER_RETRY_JITTER",
		},
		{
			name: "jitter negative",
			env: map[string]string{
				"WORKER_RETRY_JITTER": "-0.1",
				"DATABASE_URL":        "postgres://localhost:5432/relay",
			},
			wantSub: "invalid WORKER_RETRY_JITTER",
		},
		{
			name: "reconcile stale not greater than visibility",
			env: map[string]string{
				"RECONCILE_STALE_AFTER": "30s",
				"DATABASE_URL":          "postgres://localhost:5432/relay",
			},
			wantSub: "RECONCILE_STALE_AFTER must be greater than WORKER_VISIBILITY_TIMEOUT",
		},
		{
			name: "negative retention",
			env: map[string]string{
				"RETENTION_DEAD": "-1h",
				"DATABASE_URL":   "postgres://localhost:5432/relay",
			},
			wantSub: "invalid RETENTION_DEAD",
		},
		{
			name: "retry max below base",
			env: map[string]string{
				"WORKER_RETRY_BASE_DELAY": "2s",
				"WORKER_RETRY_MAX_DELAY":  "1s",
				"DATABASE_URL":            "postgres://localhost:5432/relay",
			},
			wantSub: "WORKER_RETRY_MAX_DELAY must be greater than or equal to WORKER_RETRY_BASE_DELAY",
		},
		{
			name: "invalid scheduler poll interval",
			env: map[string]string{
				"SCHEDULER_POLL_INTERVAL": "0s",
				"DATABASE_URL":            "postgres://localhost:5432/relay",
			},
			wantSub: "invalid SCHEDULER_POLL_INTERVAL",
		},
		{
			name: "invalid metrics address",
			env: map[string]string{
				"METRICS_ADDR": "not-an-address",
				"DATABASE_URL": "postgres://localhost:5432/relay",
			},
			wantSub: "invalid METRICS_ADDR",
		},
		{
			name: "invalid worker metrics port",
			env: map[string]string{
				"WORKER_METRICS_ADDR": "127.0.0.1:70000",
				"DATABASE_URL":        "postgres://localhost:5432/relay",
			},
			wantSub: "invalid WORKER_METRICS_ADDR",
		},
		{
			name: "negative schedule quota",
			env: map[string]string{
				"QUOTA_MAX_SCHEDULES": "-1",
				"DATABASE_URL":        "postgres://localhost:5432/relay",
			},
			wantSub: "invalid QUOTA_MAX_SCHEDULES",
		},
		{
			name: "invalid stream retention enabled",
			env: map[string]string{
				"REDIS_STREAM_RETENTION_ENABLED": "sometimes",
				"DATABASE_URL":                   "postgres://localhost:5432/relay",
			},
			wantSub: "invalid REDIS_STREAM_RETENTION_ENABLED",
		},
		{
			name: "invalid stream retention interval",
			env: map[string]string{
				"REDIS_STREAM_RETENTION_INTERVAL": "0s",
				"DATABASE_URL":                    "postgres://localhost:5432/relay",
			},
			wantSub: "invalid REDIS_STREAM_RETENTION_INTERVAL",
		},
		{
			name: "negative stream retention min age",
			env: map[string]string{
				"REDIS_STREAM_RETENTION_MIN_AGE": "-1s",
				"DATABASE_URL":                   "postgres://localhost:5432/relay",
			},
			wantSub: "invalid REDIS_STREAM_RETENTION_MIN_AGE",
		},
		{
			name: "invalid stream retention batch",
			env: map[string]string{
				"REDIS_STREAM_RETENTION_MAX_BATCH_SIZE": "0",
				"DATABASE_URL":                          "postgres://localhost:5432/relay",
			},
			wantSub: "invalid REDIS_STREAM_RETENTION_MAX_BATCH_SIZE",
		},
		{
			name: "invalid redis address",
			env: map[string]string{
				"REDIS_ADDR":   "redis-without-port",
				"DATABASE_URL": "postgres://localhost:5432/relay",
			},
			wantSub: "invalid REDIS_ADDR",
		},
		{
			name: "invalid database sslmode",
			env: map[string]string{
				"DATABASE_URL": "postgres://localhost:5432/relay?sslmode=insecure",
			},
			wantSub: "invalid DATABASE_URL",
		},
		{
			name: "database cert without key",
			env: map[string]string{
				"DATABASE_URL": "postgres://localhost:5432/relay?sslcert=/tmp/client.crt",
			},
			wantSub: "sslcert and sslkey must be set together",
		},
		{
			name: "redis TLS settings without enabled",
			env: map[string]string{
				"DATABASE_URL":      "postgres://localhost:5432/relay",
				"REDIS_TLS_CA_FILE": "/tmp/ca.crt",
			},
			wantSub: "REDIS_TLS_* settings require REDIS_TLS_ENABLED=true",
		},
		{
			name: "redis TLS cert without key",
			env: map[string]string{
				"DATABASE_URL":        "postgres://localhost:5432/relay",
				"REDIS_TLS_ENABLED":   "true",
				"REDIS_TLS_CERT_FILE": "/tmp/client.crt",
			},
			wantSub: "REDIS_TLS_CERT_FILE and REDIS_TLS_KEY_FILE must be set together",
		},
		{
			name: "invalid redis TLS enabled",
			env: map[string]string{
				"DATABASE_URL":      "postgres://localhost:5432/relay",
				"REDIS_TLS_ENABLED": "sometimes",
			},
			wantSub: "invalid REDIS_TLS_ENABLED",
		},
		{
			name: "invalid trusted proxies",
			env: map[string]string{
				"DATABASE_URL":    "postgres://localhost:5432/relay",
				"TRUSTED_PROXIES": "10.0.0.1,not-an-ip",
			},
			wantSub: "invalid TRUSTED_PROXIES",
		},
		{
			name: "trusted proxy zone rejected",
			env: map[string]string{
				"DATABASE_URL":    "postgres://localhost:5432/relay",
				"TRUSTED_PROXIES": "fe80::1%eth0",
			},
			wantSub: "invalid TRUSTED_PROXIES",
		},
		{
			name: "trusted proxy empty entry rejected",
			env: map[string]string{
				"DATABASE_URL":    "postgres://localhost:5432/relay",
				"TRUSTED_PROXIES": "10.0.0.1,",
			},
			wantSub: "invalid TRUSTED_PROXIES",
		},
		{
			name: "trusted proxy broad mapped prefix rejected",
			env: map[string]string{
				"DATABASE_URL":    "postgres://localhost:5432/relay",
				"TRUSTED_PROXIES": "::ffff:0.0.0.0/80",
			},
			wantSub: "invalid TRUSTED_PROXIES",
		},
		{
			name: "duplicate sslmode rejected",
			env: map[string]string{
				"DATABASE_URL": "postgres://localhost:5432/relay?sslmode=disable&sslmode=verify-full",
			},
			wantSub: "invalid DATABASE_URL",
		},
		{
			name: "redis address whitespace rejected",
			env: map[string]string{
				"DATABASE_URL": "postgres://localhost:5432/relay",
				"REDIS_ADDR":   "local host:6379",
			},
			wantSub: "invalid REDIS_ADDR",
		},
		{
			name: "invalid HTTP timeout",
			env: map[string]string{
				"DATABASE_URL":             "postgres://localhost:5432/relay",
				"HTTP_READ_HEADER_TIMEOUT": "0s",
			},
			wantSub: "invalid HTTP_READ_HEADER_TIMEOUT",
		},
		{
			name: "HTTP max header bytes too small",
			env: map[string]string{
				"DATABASE_URL":          "postgres://localhost:5432/relay",
				"HTTP_MAX_HEADER_BYTES": "128",
			},
			wantSub: "invalid HTTP_MAX_HEADER_BYTES",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			_, err := Load()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestLoadFromDotEnvAndNoGlobalMutation(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")

	content := strings.Join([]string{
		"# comment",
		"",
		"APP_PORT=9090 # inline comment",
		"export\tDATABASE_URL='postgres://from-file@localhost:5432/relay'",
		`REDIS_PASSWORD="secret"`,
	}, "\n")
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	t.Setenv("APP_PORT", "8081")

	cfg, err := loadFrom(envPath)
	if err != nil {
		t.Fatalf("loadFrom: %v", err)
	}

	if cfg.AppPort != 8081 {
		t.Errorf("AppPort = %d, want existing process value 8081", cfg.AppPort)
	}
	if cfg.DatabaseURL != "postgres://from-file@localhost:5432/relay" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.RedisPassword != "secret" {
		t.Errorf("RedisPassword = %q, want secret", cfg.RedisPassword)
	}
	if _, exists := os.LookupEnv("DATABASE_URL"); exists {
		t.Error("loadFrom mutated global DATABASE_URL")
	}

	// Verify inline comment works when APP_PORT is not set in process env.
	_ = os.Unsetenv("APP_PORT")
	cfg, err = loadFrom(envPath)
	if err != nil {
		t.Fatalf("loadFrom without APP_PORT: %v", err)
	}
	if cfg.AppPort != 9090 {
		t.Errorf("AppPort = %d, want 9090 from inline-commented .env line", cfg.AppPort)
	}
}

func TestLoadFromSkipsDotEnvOutsideDevelopment(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	if err := os.WriteFile(envPath, []byte("DATABASE_URL=postgres://from-file@localhost/relay\n"), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	t.Setenv("APP_ENV", "production")
	if _, err := loadFrom(envPath); err == nil || !strings.Contains(err.Error(), "DATABASE_URL is required") {
		t.Fatalf("expected DATABASE_URL missing error in production, got %v", err)
	}
}

func TestParseDotEnvErrors(t *testing.T) {
	tests := []struct {
		name    string
		content string
		wantSub string
	}{
		{"missing equals", "INVALID_LINE\n", "expected KEY=VALUE"},
		{"empty key", "=value\n", "empty key"},
		{"unclosed double quote", `DATABASE_URL="postgres://localhost/relay`, "unclosed quote"},
		{"unclosed single quote", `DATABASE_URL='postgres://localhost/relay`, "unclosed quote"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			envPath := filepath.Join(dir, ".env")
			if err := os.WriteFile(envPath, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("write .env: %v", err)
			}

			_, err := parseDotEnv(envPath)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantSub)
			}
		})
	}
}

func TestProductionRequiresHardenedConfig(t *testing.T) {
	valid := map[string]string{
		"APP_ENV":           "production",
		"DATABASE_URL":      "postgres://relay:secret@db.internal:5432/relay?sslmode=verify-full&sslrootcert=/etc/ssl/certs/postgres-ca.pem",
		"REDIS_ADDR":        "redis.internal:6380",
		"REDIS_PASSWORD":    "redis-secret",
		"REDIS_TLS_ENABLED": "true",
		"REDIS_TLS_CA_FILE": "/etc/ssl/certs/redis-ca.pem",
		"TRUSTED_PROXIES":   "10.0.0.0/8, 192.168.1.10, 2001:db8::/32",
	}

	clearEnv(t)
	for k, v := range valid {
		t.Setenv(k, v)
	}
	cfg, err := Load()
	if err != nil {
		t.Fatalf("valid production config: %v", err)
	}
	if !cfg.RedisTLSEnabled || cfg.RedisTLSCAFile != "/etc/ssl/certs/redis-ca.pem" {
		t.Fatalf("Redis TLS config = enabled=%v ca=%q", cfg.RedisTLSEnabled, cfg.RedisTLSCAFile)
	}
	if len(cfg.TrustedProxies) != 3 {
		t.Fatalf("TrustedProxies = %v, want 3 prefixes", cfg.TrustedProxies)
	}
	for _, tc := range []struct {
		ip   string
		want bool
	}{
		{"10.1.2.3", true},
		{"192.168.1.10", true},
		{"192.168.1.11", false},
		{"2001:db8::1", true},
		{"2001:db9::1", false},
		{"::ffff:10.1.2.3", true},
	} {
		ip, err := netip.ParseAddr(tc.ip)
		if err != nil {
			t.Fatalf("parse %s: %v", tc.ip, err)
		}
		got := false
		for _, p := range cfg.TrustedProxies {
			if p.Contains(ip.Unmap()) {
				got = true
			}
		}
		if got != tc.want {
			t.Errorf("trusted(%s) = %v, want %v", tc.ip, got, tc.want)
		}
	}

	tests := []struct {
		name     string
		override map[string]string
		wantSub  string
	}{
		{"missing postgres sslmode", map[string]string{"DATABASE_URL": "postgres://relay:secret@db.internal:5432/relay"}, "sslmode=verify-ca or sslmode=verify-full"},
		{"postgres sslmode require", map[string]string{"DATABASE_URL": "postgres://relay:secret@db.internal:5432/relay?sslmode=require"}, "sslmode=verify-ca or sslmode=verify-full"},
		{"postgres sslmode disable", map[string]string{"DATABASE_URL": "postgres://relay:secret@db.internal:5432/relay?sslmode=disable"}, "sslmode=verify-ca or sslmode=verify-full"},
		{"redis tls disabled", map[string]string{"REDIS_TLS_ENABLED": "false", "REDIS_TLS_CA_FILE": ""}, "REDIS_TLS_ENABLED must be true"},
		{"redis password missing", map[string]string{"REDIS_PASSWORD": ""}, "REDIS_PASSWORD is required"},
		{"wildcard metrics", map[string]string{"METRICS_ADDR": ":9090"}, "wildcard bind address"},
		{"zero ipv4 metrics", map[string]string{"WORKER_METRICS_ADDR": "0.0.0.0:9091"}, "wildcard bind address"},
		{"zero ipv6 metrics", map[string]string{"SCHEDULER_METRICS_ADDR": "[::]:9092"}, "wildcard bind address"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			for k, v := range valid {
				t.Setenv(k, v)
			}
			for k, v := range tc.override {
				t.Setenv(k, v)
			}
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantSub)
			}
		})
	}

	t.Run("staging also strict", func(t *testing.T) {
		clearEnv(t)
		for k, v := range valid {
			t.Setenv(k, v)
		}
		t.Setenv("APP_ENV", "staging")
		t.Setenv("DATABASE_URL", "postgres://relay:secret@db.internal:5432/relay?sslmode=disable")
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "sslmode=verify-ca or sslmode=verify-full") {
			t.Fatalf("staging err = %v", err)
		}
	})

	t.Run("error does not leak secrets", func(t *testing.T) {
		clearEnv(t)
		for k, v := range valid {
			t.Setenv(k, v)
		}
		t.Setenv("DATABASE_URL", "postgres://relay:super-secret-password@db.internal:5432/relay?sslmode=require")
		t.Setenv("REDIS_PASSWORD", "super-secret-redis-password")
		t.Setenv("REDIS_TLS_ENABLED", "false")
		t.Setenv("TRUSTED_PROXIES", "not-an-ip")
		_, err := Load()
		if err == nil {
			t.Fatal("expected error")
		}
		for _, secret := range []string{"super-secret-password", "super-secret-redis-password"} {
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("config error leaked secret %q: %v", secret, err)
			}
		}
	})
}

func TestTrustedProxiesParsing(t *testing.T) {
	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/relay")
	t.Setenv("TRUSTED_PROXIES", " 127.0.0.1 , ::1, 10.0.0.0/8 , ::ffff:192.0.2.0/120 ")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.TrustedProxies) != 4 {
		t.Fatalf("TrustedProxies = %v, want 4", cfg.TrustedProxies)
	}
	for _, raw := range []string{"127.0.0.1", "::1", "10.9.8.7", "192.0.2.5"} {
		addr := netip.MustParseAddr(raw)
		found := false
		for _, p := range cfg.TrustedProxies {
			if p.Contains(addr) {
				found = true
			}
		}
		if !found {
			t.Errorf("%s not matched in %v", raw, cfg.TrustedProxies)
		}
	}
}

func TestBootstrapTokenStrength(t *testing.T) {
	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/relay")
	t.Setenv("RELAY_BOOTSTRAP_TOKEN", "short")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "RELAY_BOOTSTRAP_TOKEN must be at least 16 characters") {
		t.Fatalf("short bootstrap token err = %v", err)
	}

	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/relay")
	t.Setenv("RELAY_BOOTSTRAP_TOKEN", "a-sufficiently-long-token")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("valid bootstrap token: %v", err)
	}
	if cfg.BootstrapToken != "a-sufficiently-long-token" {
		t.Fatalf("BootstrapToken = %q", cfg.BootstrapToken)
	}
}

func TestRateLimitAndQuotaDefaultsValidation(t *testing.T) {
	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/relay")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.RateLimitRequests != 600 || cfg.RateLimitWindow != time.Minute {
		t.Fatalf("rate defaults = %d/%v", cfg.RateLimitRequests, cfg.RateLimitWindow)
	}
	if cfg.QuotaMaxActiveJobs != 0 || cfg.QuotaMaxQueues != 0 || cfg.QuotaMaxAPIKeys != 0 {
		t.Fatalf("quota defaults = %d/%d/%d, want unlimited (0)", cfg.QuotaMaxActiveJobs, cfg.QuotaMaxQueues, cfg.QuotaMaxAPIKeys)
	}

	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/relay")
	t.Setenv("QUOTA_MAX_ACTIVE_JOBS", "-1")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "invalid QUOTA_MAX_ACTIVE_JOBS") {
		t.Fatalf("negative quota err = %v", err)
	}

	clearEnv(t)
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/relay")
	t.Setenv("RATE_LIMIT_WINDOW", "0s")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "invalid RATE_LIMIT_WINDOW") {
		t.Fatalf("zero window err = %v", err)
	}
}
