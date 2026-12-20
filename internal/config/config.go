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
	AppEnv          string
	AppPort         int
	DatabaseURL     string
	RedisAddr       string
	RedisPassword   string
	RedisDB         int
	ShutdownTimeout time.Duration
}

func (c Config) Addr() string {
	return ":" + strconv.Itoa(c.AppPort)
}

func Load() (Config, error) {
	if env := os.Getenv("APP_ENV"); env == "" || env == "development" {
		if err := loadDotEnv(".env"); err != nil {
			return Config{}, err
		}
	}

	var errs []error
	cfg := Config{
		AppEnv:          envOrDefault("APP_ENV", "development"),
		AppPort:         8080,
		DatabaseURL:     strings.TrimSpace(os.Getenv("DATABASE_URL")),
		RedisAddr:       envOrDefault("REDIS_ADDR", "localhost:6379"),
		RedisPassword:   os.Getenv("REDIS_PASSWORD"),
		RedisDB:         0,
		ShutdownTimeout: 10 * time.Second,
	}

	switch cfg.AppEnv {
	case "development", "test", "staging", "production":
	default:
		errs = append(errs, fmt.Errorf("invalid APP_ENV %q: must be one of development, test, staging, production", cfg.AppEnv))
	}

	if raw := strings.TrimSpace(os.Getenv("APP_PORT")); raw != "" {
		port, err := strconv.Atoi(raw)
		if err != nil || port < 1 || port > 65535 {
			errs = append(errs, fmt.Errorf("invalid APP_PORT %q: must be an integer between 1 and 65535", raw))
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

	if raw := strings.TrimSpace(os.Getenv("REDIS_DB")); raw != "" {
		db, err := strconv.Atoi(raw)
		if err != nil || db < 0 {
			errs = append(errs, fmt.Errorf("invalid REDIS_DB %q: must be a non-negative integer", raw))
		} else {
			cfg.RedisDB = db
		}
	}

	if raw := strings.TrimSpace(os.Getenv("SHUTDOWN_TIMEOUT")); raw != "" {
		timeout, err := time.ParseDuration(raw)
		if err != nil || timeout <= 0 {
			errs = append(errs, fmt.Errorf("invalid SHUTDOWN_TIMEOUT %q: must be a positive duration", raw))
		} else {
			cfg.ShutdownTimeout = timeout
		}
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}

	return cfg, nil
}

func envOrDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

// loadDotEnv reads KEY=VALUE pairs from path without overriding variables already set in the process environment.
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for lineNum := 1; scanner.Scan(); lineNum++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		line = strings.TrimPrefix(line, "export ")
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			return fmt.Errorf("%s line %d: expected KEY=VALUE", path, lineNum)
		}

		key = strings.TrimSpace(key)
		if key == "" {
			return fmt.Errorf("%s line %d: empty key", path, lineNum)
		}

		val = strings.TrimSpace(val)
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}

		if _, exists := os.LookupEnv(key); !exists {
			if err := os.Setenv(key, val); err != nil {
				return fmt.Errorf("%s line %d: set %s: %w", path, lineNum, key, err)
			}
		}
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}

	return nil
}
