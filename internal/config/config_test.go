package config

import (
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
		"REDIS_PASSWORD",
		"REDIS_DB",
		"SHUTDOWN_TIMEOUT",
		"WORKER_CONCURRENCY",
		"WORKER_HANDLER_TIMEOUT",
		"WORKER_VISIBILITY_TIMEOUT",
		"WORKER_HEARTBEAT_INTERVAL",
		"OUTBOX_POLL_INTERVAL",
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
	if cfg.OutboxPollInterval != 500*time.Millisecond {
		t.Errorf("OutboxPollInterval = %v, want 500ms", cfg.OutboxPollInterval)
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
