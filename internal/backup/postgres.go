package backup

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

// pgConn holds the connection fields needed to pass configuration to
// PostgreSQL client tools through environment variables. Passwords are never
// placed in command arguments or error messages.
type pgConn struct {
	raw      string
	safeURL  string
	database string
	host     string
	port     string
	user     string
	password string
	params   map[string]string
}

var queryParamEnv = map[string]string{
	"sslmode":              "PGSSLMODE",
	"sslcert":              "PGSSLCERT",
	"sslkey":               "PGSSLKEY",
	"sslrootcert":          "PGSSLROOTCERT",
	"sslcrl":               "PGSSLCRL",
	"connect_timeout":      "PGCONNECT_TIMEOUT",
	"application_name":     "PGAPPNAME",
	"options":              "PGOPTIONS",
	"target_session_attrs": "PGTARGETSESSIONATTRS",
	"hostaddr":             "PGHOSTADDR",
	"gssencmode":           "PGGSSENCMODE",
	"channel_binding":      "PGCHANNELBINDING",
}

func parseDatabaseURL(raw string) (pgConn, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return pgConn{}, errors.New("database URL is required")
	}
	u, err := url.Parse(raw)
	if err != nil {
		// Do not echo the raw URL or parser error; either may include a
		// password from a malformed connection URL.
		return pgConn{}, errors.New("database URL is malformed")
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return pgConn{}, errors.New("database URL must use the postgres or postgresql scheme")
	}
	if u.Fragment != "" {
		return pgConn{}, errors.New("database URL must not contain a fragment")
	}

	dbName := strings.TrimPrefix(u.Path, "/")
	if dbName == "" || strings.Contains(dbName, "/") {
		return pgConn{}, errors.New("database URL must name a database")
	}
	if err := validateEnvValue("database name", dbName); err != nil {
		return pgConn{}, err
	}

	conn := pgConn{
		raw:      raw,
		database: dbName,
		host:     u.Hostname(),
		port:     u.Port(),
		params:   make(map[string]string),
	}
	if u.User != nil {
		conn.user = u.User.Username()
		if password, ok := u.User.Password(); ok {
			conn.password = password
		}
	}
	if err := validateEnvValue("database user", conn.user); err != nil {
		return pgConn{}, err
	}
	if err := validateEnvValue("database password", conn.password); err != nil {
		return pgConn{}, err
	}
	if err := validateEnvValue("database host", conn.host); err != nil {
		return pgConn{}, err
	}
	if err := validateEnvValue("database port", conn.port); err != nil {
		return pgConn{}, err
	}

	for key, values := range u.Query() {
		envKey, ok := queryParamEnv[key]
		if !ok {
			return pgConn{}, fmt.Errorf("unsupported database URL parameter %q", key)
		}
		if len(values) != 1 {
			return pgConn{}, fmt.Errorf("database URL parameter %q must be specified once", key)
		}
		if err := validateEnvValue(key, values[0]); err != nil {
			return pgConn{}, err
		}
		conn.params[envKey] = values[0]
	}

	hostPort := conn.host
	if conn.port != "" {
		hostPort += ":" + conn.port
	}
	userInfo := ""
	if conn.user != "" {
		userInfo = conn.user
		if conn.password != "" {
			userInfo += ":<redacted>"
		}
		userInfo += "@"
	}
	conn.safeURL = u.Scheme + "://" + userInfo + hostPort + "/" + conn.database
	if len(conn.params) > 0 {
		keys := make([]string, 0, len(conn.params))
		for k := range conn.params {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, k+"="+conn.params[k])
		}
		conn.safeURL += "?" + strings.Join(parts, "&")
	}
	return conn, nil
}

func validateEnvValue(name, value string) error {
	if strings.ContainsAny(value, "\x00\r\n") {
		return fmt.Errorf("database %s contains invalid control characters", name)
	}
	return nil
}

// childEnv returns an environment for PostgreSQL client tools with all
// inherited PostgreSQL variables removed and explicit values supplied from the
// parsed URL. This prevents ambient PG* variables from redirecting tools to a
// different database and keeps passwords out of argv.
func (c pgConn) childEnv() []string {
	env := isolatedEnv()
	if c.host != "" {
		env = append(env, "PGHOST="+c.host)
	}
	if c.port != "" {
		env = append(env, "PGPORT="+c.port)
	}
	if c.user != "" {
		env = append(env, "PGUSER="+c.user)
	}
	if c.password != "" {
		env = append(env, "PGPASSWORD="+c.password)
	}
	env = append(env, "PGDATABASE="+c.database)
	keys := make([]string, 0, len(c.params))
	for k := range c.params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		env = append(env, k+"="+c.params[k])
	}
	return env
}

func isolatedPGEnv() []string {
	return isolatedEnv()
}

func isolatedEnv() []string {
	env := os.Environ()
	filtered := make([]string, 0, len(env)+1)
	for _, entry := range env {
		key := entry
		if idx := strings.IndexByte(entry, '='); idx >= 0 {
			key = entry[:idx]
		}
		if strings.HasPrefix(key, "PG") || key == "DATABASE_URL" {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered
}

func connectPostgres(ctx context.Context, databaseURL string, conn pgConn) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, errors.New(conn.redact(fmt.Sprintf("parse database configuration: %v", err)))
	}
	pgxConn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New(conn.redact(fmt.Sprintf("connect to PostgreSQL: %v", err)))
	}
	return pgxConn, nil
}

// redact removes credential material from strings before they are logged or
// returned to callers.
func (c pgConn) redact(s string) string {
	if c.raw != "" {
		s = strings.ReplaceAll(s, c.raw, c.safeURL)
	}
	if c.password != "" {
		s = strings.ReplaceAll(s, c.password, "<redacted>")
		s = strings.ReplaceAll(s, url.QueryEscape(c.password), "<redacted>")
		s = strings.ReplaceAll(s, url.PathEscape(c.password), "<redacted>")
	}
	return s
}

func (c pgConn) redactError(err error) error {
	if err == nil {
		return nil
	}
	return errors.New(c.redact(err.Error()))
}
