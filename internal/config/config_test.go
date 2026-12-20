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
	t.Setenv("DATABASE_URL", "postgres://relay:secret@localhost:5432/relay?sslmode=disable")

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
			name: "invalid app env",
			env: map[string]string{
				"APP_ENV":      "unknown",
				"DATABASE_URL": "postgres://localhost:5432/relay",
			},
			wantSub: "invalid APP_ENV",
		},
		{
			name: "invalid port",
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

func TestLoadDotEnvPrecedence(t *testing.T) {
	clearEnv(t)
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")

	content := strings.Join([]string{
		"# comment",
		"",
		"APP_PORT=9090",
		"export DATABASE_URL='postgres://from-file@localhost:5432/relay'",
		`REDIS_PASSWORD="secret"`,
	}, "\n")
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	t.Setenv("APP_PORT", "8081")

	if err := loadDotEnv(envPath); err != nil {
		t.Fatalf("loadDotEnv: %v", err)
	}

	if got := os.Getenv("APP_PORT"); got != "8081" {
		t.Errorf("APP_PORT = %q, want existing process value %q", got, "8081")
	}
	if got := os.Getenv("DATABASE_URL"); got != "postgres://from-file@localhost:5432/relay" {
		t.Errorf("DATABASE_URL = %q", got)
	}
	if got := os.Getenv("REDIS_PASSWORD"); got != "secret" {
		t.Errorf("REDIS_PASSWORD = %q", got)
	}
}

func TestLoadDotEnvMalformed(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	if err := os.WriteFile(envPath, []byte("INVALID_LINE\n"), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	if err := loadDotEnv(envPath); err == nil {
		t.Fatal("expected error for malformed .env line, got nil")
	}
}
