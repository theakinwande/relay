package config

import (
	"bufio"
	"errors"
	"fmt"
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
	ShutdownTimeout         time.Duration
	WorkerConcurrency       int
	WorkerHandlerTimeout    time.Duration
	WorkerVisibilityTimeout time.Duration
	WorkerHeartbeatInterval time.Duration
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
		RedisAddr:               lookupOrDefault(lookup, "REDIS_ADDR", "localhost:6379"),
		RedisDB:                 0,
		ShutdownTimeout:         10 * time.Second,
		WorkerConcurrency:       4,
		WorkerHandlerTimeout:    30 * time.Second,
		WorkerVisibilityTimeout: 60 * time.Second,
		WorkerHeartbeatInterval: 10 * time.Second,
		OutboxPollInterval:      500 * time.Millisecond,
	}

	if val, ok := lookup("DATABASE_URL"); ok {
		cfg.DatabaseURL = strings.TrimSpace(val)
	}
	if val, ok := lookup("REDIS_PASSWORD"); ok {
		cfg.RedisPassword = val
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
	durationSetting("OUTBOX_POLL_INTERVAL", &cfg.OutboxPollInterval)

	if cfg.WorkerVisibilityTimeout <= cfg.WorkerHandlerTimeout {
		errs = append(errs, errors.New("WORKER_VISIBILITY_TIMEOUT must be greater than WORKER_HANDLER_TIMEOUT"))
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}

	return cfg, nil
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
