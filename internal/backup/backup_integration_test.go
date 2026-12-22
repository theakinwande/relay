package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/database"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/outbox"
	"github.com/theakinwande/relay/internal/queue"
	"github.com/theakinwande/relay/internal/schedule"
	"github.com/theakinwande/relay/internal/worker"
)

type testDatabase struct {
	Name string
	URL  string
	Pool *pgxpool.Pool
}

func testDatabaseURL(t *testing.T) string {
	t.Helper()
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping PostgreSQL backup integration test")
	}
	return dbURL
}

var tempDatabaseCounter atomic.Uint64

func replaceDatabaseName(baseURL, name string) string {
	u, err := url.Parse(baseURL)
	if err != nil {
		panic(err)
	}
	u.Path = "/" + name
	u.RawPath = ""
	return u.String()
}

func createTempDatabase(t *testing.T, baseURL, prefix string) (string, string) {
	t.Helper()
	name := fmt.Sprintf("relay_%s_%d_%d", prefix, os.Getpid(), tempDatabaseCounter.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, baseURL)
	if err != nil {
		t.Fatalf("connect admin database: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create temp database %s: %v", name, err)
	}
	if err := admin.Close(ctx); err != nil {
		t.Fatalf("close admin connection: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		conn, err := pgx.Connect(cleanupCtx, baseURL)
		if err != nil {
			t.Logf("cleanup connect admin database: %v", err)
			return
		}
		defer func() { _ = conn.Close(cleanupCtx) }()
		if _, err := conn.Exec(cleanupCtx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Logf("drop temp database %s: %v", name, err)
		}
	})
	return replaceDatabaseName(baseURL, name), name
}

func openTempDatabase(t *testing.T, baseURL, prefix string) testDatabase {
	t.Helper()
	dbURL, name := createTempDatabase(t, baseURL, prefix)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open temp database %s: %v", name, err)
	}
	t.Cleanup(pool.Close)
	return testDatabase{Name: name, URL: dbURL, Pool: pool}
}

func applyAllMigrations(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		t.Fatal("no migration files found")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read migration %s: %v", file, err)
		}
		content := string(data)
		upStart := strings.Index(content, "-- +goose Up")
		downStart := strings.Index(content, "-- +goose Down")
		if upStart < 0 || downStart < 0 || downStart <= upStart {
			t.Fatalf("migration %s does not have Up/Down markers", filepath.Base(file))
		}
		section := content[upStart+len("-- +goose Up") : downStart]
		var cleaned strings.Builder
		for _, line := range strings.Split(section, "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "--") {
				continue
			}
			cleaned.WriteString(line)
			cleaned.WriteByte('\n')
		}
		for _, rawStmt := range strings.Split(cleaned.String(), ";") {
			stmt := strings.TrimSpace(rawStmt)
			if stmt == "" {
				continue
			}
			if _, err := pool.Exec(ctx, stmt); err != nil {
				t.Fatalf("apply migration %s: %v", filepath.Base(file), err)
			}
		}
	}
}

type restoreFixture struct {
	projA, projB string
	projAName    string
	projBName    string

	keyAValid   string
	keyARevoked string
	keyBValid   string

	queueA1ID, queueA2ID, queueB1ID string
	queueA1Name, queueA2Name        string
	queueB1Name                     string

	jobStranded     string
	jobWithOutbox   string
	jobPublished    string
	jobScheduled    string
	jobProcessing   string
	jobCompleted    string
	jobFailed       string
	jobDead         string
	jobCanceled     string
	jobB            string
	scheduleA1      string
	scheduleA2      string
	scheduleB       string
	scheduleA1Cron  string
	scheduleA1Next  time.Time
	scheduleB1Cron  string
	completedJobKey string
}

func insertFixture(t *testing.T, pool *pgxpool.Pool) restoreFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	base := time.Date(2025, 2, 3, 4, 5, 6, 123456000, time.UTC)
	f := restoreFixture{
		projA:           "11111111-1111-4111-8111-111111111111",
		projB:           "22222222-2222-4222-8222-222222222222",
		projAName:       "restore-alpha",
		projBName:       "restore-beta",
		keyAValid:       "rl_live_alpha_valid_secret",
		keyARevoked:     "rl_live_alpha_revoked_secret",
		keyBValid:       "rl_live_beta_valid_secret",
		queueA1ID:       "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1",
		queueA2ID:       "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2",
		queueB1ID:       "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb3",
		queueA1Name:     "alpha-primary",
		queueA2Name:     "alpha-secondary",
		queueB1Name:     "beta-primary",
		jobStranded:     "cccccccc-cccc-4ccc-8ccc-ccccccccccc1",
		jobWithOutbox:   "cccccccc-cccc-4ccc-8ccc-ccccccccccc2",
		jobPublished:    "cccccccc-cccc-4ccc-8ccc-ccccccccccc3",
		jobScheduled:    "cccccccc-cccc-4ccc-8ccc-ccccccccccc4",
		jobProcessing:   "cccccccc-cccc-4ccc-8ccc-ccccccccccc5",
		jobCompleted:    "cccccccc-cccc-4ccc-8ccc-ccccccccccc6",
		jobFailed:       "cccccccc-cccc-4ccc-8ccc-ccccccccccc7",
		jobDead:         "cccccccc-cccc-4ccc-8ccc-ccccccccccc8",
		jobCanceled:     "cccccccc-cccc-4ccc-8ccc-ccccccccccc9",
		jobB:            "dddddddd-dddd-4ddd-8ddd-ddddddddddd1",
		scheduleA1:      "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee1",
		scheduleA2:      "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee2",
		scheduleB:       "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee3",
		scheduleA1Cron:  "*/5 * * * *",
		scheduleA1Next:  time.Date(2099, 1, 1, 0, 5, 0, 0, time.UTC),
		scheduleB1Cron:  "@daily",
		completedJobKey: "alpha-completed-key",
	}

	mustExec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatalf("exec fixture query: %v\nquery: %s", err, query)
		}
	}

	mustExec(`
		INSERT INTO projects (id, name, max_active_jobs, max_queues, max_api_keys, max_schedules, created_at)
		VALUES ($1, $2, 25, 7, 4, 6, $3)
	`, f.projA, f.projAName, base)
	mustExec(`
		INSERT INTO projects (id, name, created_at)
		VALUES ($1, $2, $3)
	`, f.projB, f.projBName, base.Add(time.Second))

	insertKey := func(id, projectID, name, plaintext string, revokedAt, expiresAt *time.Time) {
		t.Helper()
		prefix := plaintext
		if len(prefix) > 16 {
			prefix = prefix[:16]
		}
		mustExec(`
			INSERT INTO api_keys (id, project_id, name, prefix, key_hash, revoked_at, expires_at, last_used_at, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`, id, projectID, name, prefix, auth.HashKey(plaintext), revokedAt, expiresAt, base, base)
	}
	expires := time.Date(2035, 1, 1, 0, 0, 0, 0, time.UTC)
	revokedAt := base.Add(2 * time.Hour)
	insertKey("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1", f.projA, "alpha-active", f.keyAValid, nil, &expires)
	insertKey("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2", f.projA, "alpha-revoked", f.keyARevoked, &revokedAt, nil)
	insertKey("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3", f.projB, "beta-active", f.keyBValid, nil, nil)

	mustExec(`
		INSERT INTO queues (id, project_id, name, max_concurrency, default_max_attempts, retry_base_delay_ms, retry_max_delay_ms, created_at)
		VALUES
			($1, $2, $3, 5, 4, 1000, 60000, $4),
			($5, $2, $6, NULL, NULL, NULL, NULL, $4),
			($7, $8, $9, 2, 3, 500, 30000, $4)
	`, f.queueA1ID, f.projA, f.queueA1Name, base,
		f.queueA2ID, f.queueA2Name,
		f.queueB1ID, f.projB, f.queueB1Name)

	insertJob := func(id, projectID, queueID, task, payload, status string, priority, attempts, maxAttempts int,
		scheduledAt *time.Time, idempotencyKey, correlationID string,
		dispatchedAt, finishedAt, canceledAt *time.Time, createdAt, updatedAt time.Time,
	) {
		t.Helper()
		mustExec(`
			INSERT INTO jobs (
				id, project_id, queue_id, task_name, payload, status, priority, attempts, max_attempts,
				scheduled_at, idempotency_key, correlation_id, dispatched_at, finished_at, canceled_at,
				created_at, updated_at
			)
			VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10, NULLIF($11, ''), $12, $13, $14, $15, $16, $17)
		`, id, projectID, queueID, task, payload, status, priority, attempts, maxAttempts,
			scheduledAt, idempotencyKey, correlationID, dispatchedAt, finishedAt, canceledAt, createdAt, updatedAt)
	}
	add := func(t time.Time, d time.Duration) *time.Time {
		v := t.Add(d)
		return &v
	}

	insertJob(f.jobStranded, f.projA, f.queueA1ID, "send-email", `{"to":"a@example.com","n":1}`, "pending", 3, 0, 4,
		nil, "order-alpha-1", "corr-alpha-pending", nil, nil, nil, base.Add(time.Minute), base.Add(2*time.Minute))
	insertJob(f.jobWithOutbox, f.projA, f.queueA2ID, "sync-report", `{"report":42}`, "pending", 5, 0, 2,
		nil, "report-alpha-2", "corr-alpha-outbox", nil, nil, nil, base.Add(3*time.Minute), base.Add(4*time.Minute))
	insertJob(f.jobPublished, f.projA, f.queueA1ID, "send-email", `{"to":"b@example.com","n":2}`, "pending", 1, 0, 3,
		nil, "order-alpha-3", "corr-alpha-published", add(base, 5*time.Minute), nil, nil, base.Add(4*time.Minute), base.Add(5*time.Minute))
	scheduledAt := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	insertJob(f.jobScheduled, f.projA, f.queueA1ID, "send-email", `{"to":"c@example.com"}`, "scheduled", 1, 1, 4,
		&scheduledAt, "retry-alpha-1", "corr-alpha-retry", nil, nil, nil, base.Add(7*time.Minute), base.Add(8*time.Minute))
	insertJob(f.jobProcessing, f.projA, f.queueA1ID, "send-email", `{"to":"d@example.com"}`, "processing", 2, 1, 4,
		nil, "processing-alpha-1", "corr-alpha-processing", add(base, 9*time.Minute), nil, nil, base.Add(9*time.Minute), base.Add(10*time.Minute))
	insertJob(f.jobCompleted, f.projA, f.queueA1ID, "send-email", `{"to":"e@example.com"}`, "completed", 0, 2, 4,
		nil, f.completedJobKey, "corr-alpha-completed", add(base, 11*time.Minute), add(base, 15*time.Minute), nil, base.Add(11*time.Minute), base.Add(15*time.Minute))
	insertJob(f.jobFailed, f.projA, f.queueA1ID, "send-email", `{"to":"f@example.com"}`, "failed", 0, 1, 1,
		nil, "fail-alpha-1", "corr-alpha-failed", add(base, 16*time.Minute), add(base, 17*time.Minute), nil, base.Add(16*time.Minute), base.Add(17*time.Minute))
	insertJob(f.jobDead, f.projA, f.queueA1ID, "send-email", `{"to":"g@example.com"}`, "dead", 4, 3, 3,
		nil, "dead-alpha-1", "corr-alpha-dead", add(base, 18*time.Minute), add(base, 21*time.Minute), nil, base.Add(18*time.Minute), base.Add(21*time.Minute))
	insertJob(f.jobCanceled, f.projA, f.queueA2ID, "sync-report", `{"report":7}`, "canceled", 0, 1, 2,
		nil, "cancel-alpha-1", "corr-alpha-canceled", nil, add(base, 23*time.Minute), add(base, 22*time.Minute), base.Add(21*time.Minute), base.Add(23*time.Minute))
	insertJob(f.jobB, f.projB, f.queueB1ID, "send-email", `{"to":"z@example.com"}`, "pending", 2, 0, 3,
		nil, "order-beta-1", "corr-beta-pending", nil, nil, nil, base.Add(2*time.Minute), base.Add(2*time.Minute))

	insertAttempt := func(jobID string, number int, status string, errMsg *string, startedAt time.Time, finishedAt *time.Time) {
		t.Helper()
		mustExec(`
			INSERT INTO job_attempts (job_id, attempt_number, status, error_message, started_at, finished_at, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
		`, jobID, number, status, errMsg, startedAt, finishedAt, startedAt)
	}
	msg := func(s string) *string { return &s }
	insertAttempt(f.jobProcessing, 1, "processing", nil, base.Add(9*time.Minute), nil)
	insertAttempt(f.jobCompleted, 1, "failed", msg("transient timeout"), base.Add(11*time.Minute), add(base, 12*time.Minute))
	insertAttempt(f.jobCompleted, 2, "completed", nil, base.Add(13*time.Minute), add(base, 15*time.Minute))
	insertAttempt(f.jobFailed, 1, "failed", msg("permanent: invalid recipient"), base.Add(16*time.Minute), add(base, 17*time.Minute))
	for i := 1; i <= 3; i++ {
		start := base.Add(time.Duration(18+i-1) * time.Minute)
		finish := start.Add(time.Minute)
		insertAttempt(f.jobDead, i, "failed", msg(fmt.Sprintf("attempt %d failed", i)), start, &finish)
	}
	insertAttempt(f.jobCanceled, 1, "canceled", nil, base.Add(21*time.Minute), add(base, 22*time.Minute))

	// One published dispatch event and one still-unpublished dispatch event.
	mustExec(`
		INSERT INTO outbox_events (job_id, event_type, payload, created_at, published_at)
		VALUES ($1, 'job.dispatch', $2::jsonb, $3, $4)
	`, f.jobPublished, fmt.Sprintf(`{"job_id":%q,"correlation_id":"corr-alpha-published"}`, f.jobPublished),
		base.Add(5*time.Minute), add(base, 6*time.Minute))
	mustExec(`
		INSERT INTO outbox_events (job_id, event_type, payload, created_at, published_at)
		VALUES ($1, 'job.dispatch', $2::jsonb, $3, NULL)
	`, f.jobWithOutbox, fmt.Sprintf(`{"job_id":%q,"correlation_id":"corr-alpha-outbox"}`, f.jobWithOutbox),
		base.Add(4*time.Minute))

	mustExec(`
		INSERT INTO schedules (
			id, project_id, cron, queue, task_name, payload, priority, max_attempts,
			enabled, next_run_at, last_run_at, last_attempt_at, created_at, updated_at
		)
		VALUES
			($1, $2, $3, $4, 'send-email', '{"schedule":"alpha"}'::jsonb, 2, 3, TRUE, $5, $6, $7, $8, $8),
			($9, $2, '@hourly', $10, 'sync-report', '{"schedule":"paused"}'::jsonb, 0, 2, FALSE, NULL, NULL, NULL, $8, $8),
			($11, $12, $13, $14, 'send-email', '{"schedule":"beta"}'::jsonb, 1, 2, TRUE, $15, $16, NULL, $8, $8)
	`, f.scheduleA1, f.projA, f.scheduleA1Cron, f.queueA1Name, f.scheduleA1Next, base, add(base, 4*time.Minute), base,
		f.scheduleA2, f.queueA2Name,
		f.scheduleB, f.projB, f.scheduleB1Cron, f.queueB1Name, time.Date(2099, 1, 2, 0, 0, 0, 0, time.UTC), base.Add(-time.Hour))

	mustExec(`
		INSERT INTO scheduled_occurrences (id, schedule_id, project_id, scheduled_for, job_id, created_at)
		VALUES
			('ffffffff-ffff-4fff-8fff-fffffffffff1', $1, $2, $3, $4, $5),
			('ffffffff-ffff-4fff-8fff-fffffffffff2', $1, $2, $6, NULL, $7),
			('ffffffff-ffff-4fff-8fff-fffffffffff3', $8, $9, $3, $10, $11)
	`, f.scheduleA1, f.projA, base, f.jobCompleted, base.Add(14*time.Minute),
		base.Add(5*time.Minute), base.Add(4*time.Minute),
		f.scheduleB, f.projB, f.jobB, base.Add(2*time.Minute))
	return f
}

func queryLines(t *testing.T, pool *pgxpool.Pool, query string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rows, err := pool.Query(ctx, query)
	if err != nil {
		t.Fatalf("query fingerprint: %v", err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan fingerprint: %v", err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate fingerprint: %v", err)
	}
	return lines
}

// databaseFingerprint captures schema, sequence state, and every row in every
// user table. Comparing it before and after backup/restore detects accidental
// source mutation and incomplete restore content.
func databaseFingerprint(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var b strings.Builder
	queries := []string{
		`SELECT c.relname || ':' || a.attname || ':' || format_type(a.atttypid, a.atttypmod) || ':' || a.attnotnull || ':' || COALESCE(pg_get_expr(d.adbin, d.adrelid), '')
		 FROM pg_class c
		 JOIN pg_namespace n ON n.oid = c.relnamespace
		 JOIN pg_attribute a ON a.attrelid = c.oid
		 LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
		 WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
		 ORDER BY c.relname, a.attnum`,
		`SELECT c.relname || ':' || con.conname || ':' || con.contype::text || ':' || con.convalidated::text || ':' ||
		        COALESCE(array_to_string(con.conkey, ','), '') || ':' ||
		        CASE WHEN con.confrelid <> 0 THEN con.confrelid::regclass::text ELSE '' END || ':' ||
		        COALESCE(array_to_string(con.confkey, ','), '') || ':' ||
		        con.condeferrable::text || ':' || con.condeferred::text
		 FROM pg_constraint con
		 JOIN pg_class c ON c.oid = con.conrelid
		 JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public'
		 ORDER BY 1`,
		`SELECT c.relname || ':' || ic.relname || ':' || i.indisunique::text || ':' || i.indisprimary::text || ':' ||
		        i.indisvalid::text || ':' || i.indisready::text || ':' || i.indnkeyatts::text || ':' ||
		        i.indkey::text || ':' || (i.indpred IS NOT NULL)::text
		 FROM pg_index i
		 JOIN pg_class c ON c.oid = i.indrelid
		 JOIN pg_class ic ON ic.oid = i.indexrelid
		 JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public'
		 ORDER BY 1`,
		`SELECT sequencename || ':' || data_type::text || ':' || start_value || ':' || increment_by || ':' || COALESCE(last_value::text, '')
		 FROM pg_sequences WHERE schemaname = 'public' ORDER BY 1`,
	}
	for i, query := range queries {
		b.WriteString("Q")
		b.WriteString(fmt.Sprint(i))
		b.WriteByte('\n')
		for _, line := range queryLines(t, pool, query) {
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}
	tables := queryLines(t, pool, `SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename`)
	for _, table := range tables {
		query := fmt.Sprintf(`SELECT COALESCE(md5(string_agg(t::text, '|' ORDER BY t::text)), '') FROM %s t`,
			pgx.Identifier{"public", table}.Sanitize())
		var digest string
		if err := pool.QueryRow(ctx, query).Scan(&digest); err != nil {
			t.Fatalf("fingerprint table %s: %v", table, err)
		}
		b.WriteString(table)
		b.WriteByte(':')
		b.WriteString(digest)
		b.WriteByte('\n')
	}
	return b.String()
}

func probeConstraint(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin constraint probe: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, query, args...)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("constraint probe error = %v, want PostgreSQL constraint violation", err)
	}
	return pgErr.Code
}

func fingerprintDiff(want, got string) string {
	// Fingerprints are line-oriented, but estimate line counts with a map so
	// duplicate lines are compared by multiplicity.
	counts := make(map[string]int)
	for _, line := range strings.Split(want, "\n") {
		counts[line]++
	}
	for _, line := range strings.Split(got, "\n") {
		counts[line]--
	}
	var diffs []string
	for line, delta := range counts {
		if delta != 0 {
			diffs = append(diffs, fmt.Sprintf("%+d %q", delta, line))
		}
	}
	sort.Strings(diffs)
	if len(diffs) > 20 {
		diffs = append(diffs[:20], fmt.Sprintf("... and %d more differing lines", len(diffs)-20))
	}
	return strings.Join(diffs, "\n")
}

func TestBackupVerifyRestoreRoundTrip(t *testing.T) {
	baseURL := testDatabaseURL(t)
	source := openTempDatabase(t, baseURL, "src")
	applyAllMigrations(t, source.Pool)
	fixture := insertFixture(t, source.Pool)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	before := databaseFingerprint(t, source.Pool)

	backupDir := filepath.Join(t.TempDir(), "backups")
	result, err := CreateBackup(ctx, BackupOptions{DatabaseURL: source.URL, BackupDir: backupDir})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if result.Manifest.DatabaseName != source.Name {
		t.Fatalf("manifest database_name = %q, want %q", result.Manifest.DatabaseName, source.Name)
	}
	if result.Manifest.BackupFormat != BackupFormatCustom {
		t.Fatalf("manifest backup_format = %q, want %q", result.Manifest.BackupFormat, BackupFormatCustom)
	}
	if result.Manifest.PostgreSQLVersion == "" || !strings.HasPrefix(result.Manifest.PgDumpVersion, "pg_dump") {
		t.Fatalf("manifest tool versions missing: %+v", result.Manifest)
	}
	if result.Manifest.BackupTimestamp.Location() != time.UTC {
		t.Fatalf("backup timestamp location = %v, want UTC", result.Manifest.BackupTimestamp.Location())
	}
	if len(result.Manifest.BackupSHA256) != 64 {
		t.Fatalf("checksum length = %d, want 64", len(result.Manifest.BackupSHA256))
	}
	if filepath.Base(result.BackupPath) != result.Manifest.BackupFile {
		t.Fatalf("backup path %q does not match manifest file %q", result.BackupPath, result.Manifest.BackupFile)
	}
	for _, path := range []string{result.BackupPath, result.ManifestPath} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("%s permission = %04o, want 0600", path, info.Mode().Perm())
		}
	}
	dirInfo, err := os.Stat(backupDir)
	if err != nil {
		t.Fatalf("stat backup dir: %v", err)
	}
	if dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("backup dir permission = %04o, want 0700", dirInfo.Mode().Perm())
	}
	header := make([]byte, 5)
	backupFile, err := os.Open(result.BackupPath)
	if err != nil {
		t.Fatalf("open backup: %v", err)
	}
	if _, err := io.ReadFull(backupFile, header); err != nil {
		_ = backupFile.Close()
		t.Fatalf("read backup header: %v", err)
	}
	_ = backupFile.Close()
	if string(header) != "PGDMP" {
		t.Fatalf("backup header = %q, want PGDMP custom archive", header)
	}

	manifestBytes, err := os.ReadFile(result.ManifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if strings.Contains(string(manifestBytes), "password") {
		t.Fatalf("manifest contains unexpected password field: %s", manifestBytes)
	}
	if u, err := url.Parse(source.URL); err == nil && u.User != nil {
		if password, ok := u.User.Password(); ok && password != "" && strings.Contains(string(manifestBytes), password) {
			t.Fatal("manifest leaked database password")
		}
	}

	verified, err := VerifyBackup(ctx, result.ManifestPath)
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if verified.BackupPath != result.BackupPath || verified.ManifestPath != result.ManifestPath {
		t.Fatalf("verified paths changed: %+v", verified)
	}
	if verified.Manifest != result.Manifest {
		t.Fatalf("verified manifest differs: %+v vs %+v", verified.Manifest, result.Manifest)
	}
	if afterBackup := databaseFingerprint(t, source.Pool); afterBackup != before {
		t.Fatal("source database changed during backup verification")
	}

	targetURL, targetName := createTempDatabase(t, baseURL, "dst")
	restored, err := RestoreBackup(ctx, RestoreOptions{
		ManifestPath:       result.ManifestPath,
		TargetDatabaseURL:  targetURL,
		TargetDatabaseName: targetName,
	})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if restored.Manifest != result.Manifest {
		t.Fatalf("restore returned different manifest")
	}
	if afterRestore := databaseFingerprint(t, source.Pool); afterRestore != before {
		t.Fatal("source database changed during restore")
	}

	targetPool, err := database.Open(ctx, targetURL)
	if err != nil {
		t.Fatalf("open restored database: %v", err)
	}
	defer targetPool.Close()
	if restoredFingerprint := databaseFingerprint(t, targetPool); restoredFingerprint != before {
		t.Fatalf("restored database fingerprint differs from source:\n%s", fingerprintDiff(before, restoredFingerprint))
	}

	// Read-only application queries must work against the restored database.
	jobRepo := jobs.NewRepository(targetPool)
	projAJobs, err := jobRepo.ListJobs(ctx, jobs.ListFilter{ProjectID: fixture.projA, Limit: 100})
	if err != nil {
		t.Fatalf("ListJobs project A: %v", err)
	}
	if len(projAJobs) != 9 {
		t.Fatalf("project A job count = %d, want 9", len(projAJobs))
	}
	for _, job := range projAJobs {
		// ListJobs returns jobs joined to project-scoped queues; every project
		// A queue name starts with alpha- in this fixture.
		if !strings.HasPrefix(job.Queue, "alpha-") {
			t.Fatalf("project A listing leaked queue %q", job.Queue)
		}
	}
	projBJobs, err := jobRepo.ListJobs(ctx, jobs.ListFilter{ProjectID: fixture.projB, Limit: 100})
	if err != nil {
		t.Fatalf("ListJobs project B: %v", err)
	}
	if len(projBJobs) != 1 || projBJobs[0].ID != fixture.jobB || projBJobs[0].Queue != fixture.queueB1Name {
		t.Fatalf("project B jobs = %+v, want only %s", projBJobs, fixture.jobB)
	}
	completed, err := jobRepo.GetByIDForProject(ctx, fixture.projA, fixture.jobCompleted)
	if err != nil {
		t.Fatalf("GetByIDForProject completed: %v", err)
	}
	if completed.Status != jobs.StatusCompleted || completed.Attempts != 2 || completed.MaxAttempts != 4 || completed.CorrelationID != "corr-alpha-completed" {
		t.Fatalf("completed job fields = %+v", completed)
	}
	if _, err := jobRepo.GetByIDForProject(ctx, fixture.projA, fixture.jobB); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("cross-project GetByIDForProject error = %v, want ErrNotFound", err)
	}
	attempts, err := jobRepo.ListAttemptsForProject(ctx, fixture.projA, fixture.jobCompleted)
	if err != nil {
		t.Fatalf("ListAttemptsForProject: %v", err)
	}
	if len(attempts) != 2 || attempts[0].Status != "failed" || attempts[0].ErrorMessage == nil ||
		*attempts[0].ErrorMessage != "transient timeout" || attempts[1].Status != "completed" {
		t.Fatalf("completed job attempts = %+v", attempts)
	}

	authRepo := auth.NewRepository(targetPool)
	project, err := authRepo.GetProject(ctx, fixture.projA)
	if err != nil {
		t.Fatalf("GetProject: %v", err)
	}
	if project.Name != fixture.projAName {
		t.Fatalf("project name = %q, want %q", project.Name, fixture.projAName)
	}
	keysA, err := authRepo.ListAPIKeys(ctx, fixture.projA)
	if err != nil {
		t.Fatalf("ListAPIKeys: %v", err)
	}
	if len(keysA) != 2 {
		t.Fatalf("project A API keys = %d, want 2", len(keysA))
	}
	var sawRevoked bool
	for _, key := range keysA {
		if key.ProjectID != fixture.projA {
			t.Fatalf("API key leaked project %q", key.ProjectID)
		}
		if key.RevokedAt != nil {
			sawRevoked = true
		}
	}
	if !sawRevoked {
		t.Fatal("revoked API key metadata was not restored")
	}
	var verifiedProject string
	if err := targetPool.QueryRow(ctx, `
		SELECT project_id FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL
	`, auth.HashKey(fixture.keyAValid)).Scan(&verifiedProject); err != nil {
		t.Fatalf("query restored API key hash: %v", err)
	}
	if verifiedProject != fixture.projA {
		t.Fatalf("restored API key project = %q, want %q", verifiedProject, fixture.projA)
	}
	if _, err := authRepo.GetProject(ctx, "00000000-0000-4000-8000-000000000001"); err != nil {
		t.Fatalf("migration-created default project missing from restore: %v", err)
	}

	scheduleRepo := schedule.NewRepository(targetPool, jobRepo)
	schedulesA, err := scheduleRepo.ListForProject(ctx, fixture.projA, 10, 0)
	if err != nil {
		t.Fatalf("ListForProject schedules: %v", err)
	}
	if len(schedulesA) != 2 {
		t.Fatalf("project A schedules = %d, want 2", len(schedulesA))
	}
	if _, err := scheduleRepo.GetForProject(ctx, fixture.projA, fixture.scheduleB); !errors.Is(err, schedule.ErrNotFound) {
		t.Fatalf("cross-project schedule lookup error = %v, want ErrNotFound", err)
	}

	var published, unpublished int
	if err := targetPool.QueryRow(ctx, `SELECT COUNT(*) FILTER (WHERE published_at IS NOT NULL), COUNT(*) FILTER (WHERE published_at IS NULL) FROM outbox_events`).Scan(&published, &unpublished); err != nil {
		t.Fatalf("count restored outbox events: %v", err)
	}
	if published != 1 || unpublished != 1 {
		t.Fatalf("restored outbox published/unpublished = %d/%d, want 1/1", published, unpublished)
	}
	var occurrences int
	if err := targetPool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences`).Scan(&occurrences); err != nil {
		t.Fatalf("count restored occurrences: %v", err)
	}
	if occurrences != 3 {
		t.Fatalf("restored occurrences = %d, want 3", occurrences)
	}

	// Foreign keys and uniqueness constraints must still be enforced in the
	// restored database. Every mutating probe runs inside its own rolled-back
	// transaction so one violation cannot poison the next probe.
	if code := probeConstraint(t, ctx, targetPool, `
		INSERT INTO jobs (project_id, queue_id, task_name, payload)
		VALUES ($1, '99999999-9999-4999-8999-999999999999', 'probe', '{}'::jsonb)
	`, fixture.projA); code != "23503" {
		t.Fatalf("foreign-key probe error code = %s, want 23503", code)
	}
	if code := probeConstraint(t, ctx, targetPool, `
		INSERT INTO jobs (project_id, queue_id, task_name, payload, idempotency_key)
		VALUES ($1, $2, 'probe', '{}'::jsonb, $3)
	`, fixture.projA, fixture.queueA1ID, fixture.completedJobKey); code != "23505" {
		t.Fatalf("project idempotency uniqueness probe error code = %s, want 23505", code)
	}
	if code := probeConstraint(t, ctx, targetPool, `
		INSERT INTO jobs (project_id, queue_id, task_name, payload, status)
		VALUES ($1, $2, 'probe', '{}'::jsonb, 'not-a-valid-status')
	`, fixture.projA, fixture.queueA1ID); code != "23514" {
		t.Fatalf("job status check probe error code = %s, want 23514", code)
	}
	if final := databaseFingerprint(t, targetPool); final != before {
		t.Fatal("read-only restore verification unexpectedly changed restored data")
	}
}

func privateDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "private")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("mkdir private dir: %v", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("chmod private dir: %v", err)
	}
	return dir
}

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatalf("open %s: %v", src, err)
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create %s: %v", dst, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		t.Fatalf("copy %s: %v", src, err)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("close %s: %v", dst, err)
	}
}

func cloneBackup(t *testing.T, result BackupResult) (string, string) {
	t.Helper()
	dir := privateDir(t)
	backupPath := filepath.Join(dir, result.Manifest.BackupFile)
	manifestPath := filepath.Join(dir, filepath.Base(result.ManifestPath))
	copyFile(t, result.BackupPath, backupPath)
	copyFile(t, result.ManifestPath, manifestPath)
	return backupPath, manifestPath
}

func rewriteManifest(t *testing.T, manifestPath string, mutate func(*Manifest)) {
	t.Helper()
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	mutate(&manifest)
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	encoded = append(encoded, '\n')
	if err := os.WriteFile(manifestPath, encoded, 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}

func urlWithCredentials(t *testing.T, rawURL, username, password string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse URL: %v", err)
	}
	u.User = url.UserPassword(username, password)
	return u.String()
}

func userObjectCount(t *testing.T, dbURL string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect for object count: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var count int
	if err := conn.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
		  AND n.nspname NOT LIKE 'pg_toast%'
		  AND n.nspname NOT LIKE 'pg_temp_%'
		  AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
	`).Scan(&count); err != nil {
		t.Fatalf("count user objects: %v", err)
	}
	return count
}

func TestBackupAndRestoreFailureModes(t *testing.T) {
	baseURL := testDatabaseURL(t)
	source := openTempDatabase(t, baseURL, "fail")
	applyAllMigrations(t, source.Pool)
	insertFixture(t, source.Pool)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	backupDir := filepath.Join(t.TempDir(), "backups")
	result, err := CreateBackup(ctx, BackupOptions{DatabaseURL: source.URL, BackupDir: backupDir})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	sourceFingerprint := databaseFingerprint(t, source.Pool)

	t.Run("existing backup is not overwritten", func(t *testing.T) {
		_, err := createBackupAt(ctx, BackupOptions{DatabaseURL: source.URL, BackupDir: backupDir}, result.Manifest.BackupTimestamp)
		if !errors.Is(err, ErrBackupExists) {
			t.Fatalf("error = %v, want ErrBackupExists", err)
		}
		if _, statErr := os.Stat(result.BackupPath); statErr != nil {
			t.Fatalf("existing backup disappeared: %v", statErr)
		}
	})

	t.Run("invalid credentials do not leak password or leave artifacts", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "backup")
		wrongPassword := "wrong-password-for-test"
		badURL := urlWithCredentials(t, source.URL, "relay", wrongPassword)
		_, err := CreateBackup(ctx, BackupOptions{DatabaseURL: badURL, BackupDir: dir})
		if err == nil {
			t.Fatal("CreateBackup succeeded with invalid credentials")
		}
		if strings.Contains(err.Error(), wrongPassword) {
			t.Fatalf("error leaked password: %v", err)
		}
		entries, readErr := os.ReadDir(dir)
		if readErr != nil {
			t.Fatalf("read backup dir after failure: %v", readErr)
		}
		if len(entries) != 0 {
			t.Fatalf("failed backup left artifacts: %v", entries)
		}
	})

	t.Run("unavailable PostgreSQL fails cleanly", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "backup")
		secret := "unavailable-secret"
		_, err := CreateBackup(ctx, BackupOptions{
			DatabaseURL: "postgres://relay:" + secret + "@127.0.0.1:1/relay?sslmode=disable&connect_timeout=1",
			BackupDir:   dir,
		})
		if err == nil {
			t.Fatal("CreateBackup succeeded with unavailable PostgreSQL")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked password: %v", err)
		}
		entries, readErr := os.ReadDir(dir)
		if readErr != nil {
			t.Fatalf("read backup dir after failure: %v", readErr)
		}
		if len(entries) != 0 {
			t.Fatalf("failed backup left artifacts: %v", entries)
		}
	})

	t.Run("insecure backup directory is rejected", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "loose")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		_, err := CreateBackup(ctx, BackupOptions{DatabaseURL: source.URL, BackupDir: dir})
		if err == nil || !strings.Contains(err.Error(), "permissions") {
			t.Fatalf("error = %v, want permissions failure", err)
		}
	})

	t.Run("missing manifest path", func(t *testing.T) {
		_, err := VerifyBackup(ctx, filepath.Join(t.TempDir(), "missing.json"))
		if !errors.Is(err, ErrInvalidManifest) {
			t.Fatalf("error = %v, want ErrInvalidManifest", err)
		}
	})

	t.Run("malformed and invalid manifests", func(t *testing.T) {
		dir := privateDir(t)
		malformed := filepath.Join(dir, "bad.json")
		if err := os.WriteFile(malformed, []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyBackup(ctx, malformed); !errors.Is(err, ErrInvalidManifest) {
			t.Fatalf("malformed manifest error = %v, want ErrInvalidManifest", err)
		}

		unknown := filepath.Join(dir, "unknown-field.json")
		data, err := json.Marshal(result.Manifest)
		if err != nil {
			t.Fatal(err)
		}
		var raw map[string]any
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatal(err)
		}
		raw["unexpected"] = true
		encoded, _ := json.Marshal(raw)
		if err := os.WriteFile(unknown, encoded, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyBackup(ctx, unknown); !errors.Is(err, ErrInvalidManifest) {
			t.Fatalf("unknown field error = %v, want ErrInvalidManifest", err)
		}

		_, traversalManifest := cloneBackup(t, result)
		rewriteManifest(t, traversalManifest, func(m *Manifest) { m.BackupFile = "../escape.dump" })
		if _, err := VerifyBackup(ctx, traversalManifest); !errors.Is(err, ErrInvalidManifest) {
			t.Fatalf("path traversal error = %v, want ErrInvalidManifest", err)
		}

		_, formatManifest := cloneBackup(t, result)
		rewriteManifest(t, formatManifest, func(m *Manifest) { m.BackupFormat = "plain" })
		if _, err := VerifyBackup(ctx, formatManifest); !errors.Is(err, ErrUnsupportedFormat) {
			t.Fatalf("unsupported format error = %v, want ErrUnsupportedFormat", err)
		}
	})

	t.Run("missing backup file", func(t *testing.T) {
		backupPath, manifestPath := cloneBackup(t, result)
		if err := os.Remove(backupPath); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyBackup(ctx, manifestPath); !errors.Is(err, ErrInvalidBackup) {
			t.Fatalf("error = %v, want ErrInvalidBackup", err)
		}
	})

	t.Run("checksum mismatch identifies corruption", func(t *testing.T) {
		backupPath, manifestPath := cloneBackup(t, result)
		f, err := os.OpenFile(backupPath, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 1)
		offset := info.Size() / 2
		if _, err := f.ReadAt(buf, offset); err != nil {
			t.Fatal(err)
		}
		buf[0] ^= 0xff
		if _, err := f.WriteAt(buf, offset); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyBackup(ctx, manifestPath); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("error = %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("truncated backup is detected by size check", func(t *testing.T) {
		backupPath, manifestPath := cloneBackup(t, result)
		if err := os.Truncate(backupPath, 10); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyBackup(ctx, manifestPath); !errors.Is(err, ErrInvalidBackup) {
			t.Fatalf("error = %v, want ErrInvalidBackup", err)
		}
	})

	t.Run("corrupted archive with matching checksum fails archive verification", func(t *testing.T) {
		dir := privateDir(t)
		badFile := "corrupt.dump"
		badBytes := []byte("this is not a PostgreSQL custom archive")
		badPath := filepath.Join(dir, badFile)
		if err := os.WriteFile(badPath, badBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(badBytes)
		manifest := result.Manifest
		manifest.BackupFile = badFile
		manifest.BackupSizeBytes = int64(len(badBytes))
		manifest.BackupSHA256 = hex.EncodeToString(sum[:])
		encoded, err := json.MarshalIndent(manifest, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		manifestPath := filepath.Join(dir, badFile+".manifest.json")
		if err := os.WriteFile(manifestPath, append(encoded, '\n'), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyBackup(ctx, manifestPath); !errors.Is(err, ErrInvalidBackup) {
			t.Fatalf("error = %v, want ErrInvalidBackup", err)
		}
	})

	t.Run("restore rejects invalid destination name", func(t *testing.T) {
		_, err := RestoreBackup(ctx, RestoreOptions{
			ManifestPath:       result.ManifestPath,
			TargetDatabaseURL:  source.URL,
			TargetDatabaseName: "does-not-match-url",
		})
		if !errors.Is(err, ErrInvalidTarget) {
			t.Fatalf("error = %v, want ErrInvalidTarget", err)
		}
	})

	t.Run("restore refuses non-empty source and target databases", func(t *testing.T) {
		_, err := RestoreBackup(ctx, RestoreOptions{
			ManifestPath:       result.ManifestPath,
			TargetDatabaseURL:  source.URL,
			TargetDatabaseName: source.Name,
		})
		if !errors.Is(err, ErrTargetNotEmpty) {
			t.Fatalf("restore into source error = %v, want ErrTargetNotEmpty", err)
		}
		if after := databaseFingerprint(t, source.Pool); after != sourceFingerprint {
			t.Fatal("failed restore into source modified source database")
		}

		target := openTempDatabase(t, baseURL, "nonempty")
		if _, err := target.Pool.Exec(ctx, `CREATE TABLE sentinel (id INTEGER PRIMARY KEY); INSERT INTO sentinel VALUES (7)`); err != nil {
			t.Fatalf("seed non-empty target: %v", err)
		}
		targetFingerprint := databaseFingerprint(t, target.Pool)
		_, err = RestoreBackup(ctx, RestoreOptions{
			ManifestPath:       result.ManifestPath,
			TargetDatabaseURL:  target.URL,
			TargetDatabaseName: target.Name,
		})
		if !errors.Is(err, ErrTargetNotEmpty) {
			t.Fatalf("restore into non-empty target error = %v, want ErrTargetNotEmpty", err)
		}
		if after := databaseFingerprint(t, target.Pool); after != targetFingerprint {
			t.Fatal("failed restore modified non-empty target")
		}
	})

	t.Run("restore rejects missing target database and invalid credentials", func(t *testing.T) {
		missingName := fmt.Sprintf("relay_missing_%d_%d", os.Getpid(), tempDatabaseCounter.Add(1))
		_, err := RestoreBackup(ctx, RestoreOptions{
			ManifestPath:       result.ManifestPath,
			TargetDatabaseURL:  replaceDatabaseName(baseURL, missingName),
			TargetDatabaseName: missingName,
		})
		if !errors.Is(err, ErrInvalidTarget) {
			t.Fatalf("missing target error = %v, want ErrInvalidTarget", err)
		}

		targetURL, targetName := createTempDatabase(t, baseURL, "badcred")
		badPassword := "bad-target-password"
		_, err = RestoreBackup(ctx, RestoreOptions{
			ManifestPath:       result.ManifestPath,
			TargetDatabaseURL:  urlWithCredentials(t, targetURL, "relay", badPassword),
			TargetDatabaseName: targetName,
		})
		if !errors.Is(err, ErrInvalidTarget) {
			t.Fatalf("bad target credentials error = %v, want ErrInvalidTarget", err)
		}
		if strings.Contains(err.Error(), badPassword) {
			t.Fatalf("error leaked target password: %v", err)
		}
		if count := userObjectCount(t, targetURL); count != 0 {
			t.Fatalf("target has %d objects after rejected credentials, want 0", count)
		}
	})

	t.Run("restore verifies archive before touching empty target", func(t *testing.T) {
		backupPath, manifestPath := cloneBackup(t, result)
		f, err := os.OpenFile(backupPath, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 1)
		if _, err := f.ReadAt(buf, 0); err != nil {
			t.Fatal(err)
		}
		buf[0] ^= 0xff
		if _, err := f.WriteAt(buf, 0); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
		targetURL, targetName := createTempDatabase(t, baseURL, "corrupt")
		_, err = RestoreBackup(ctx, RestoreOptions{
			ManifestPath:       manifestPath,
			TargetDatabaseURL:  targetURL,
			TargetDatabaseName: targetName,
		})
		if !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("error = %v, want ErrChecksumMismatch", err)
		}
		if count := userObjectCount(t, targetURL); count != 0 {
			t.Fatalf("target has %d objects after rejected restore, want 0", count)
		}
	})

	t.Run("insufficient target privileges fail atomically", func(t *testing.T) {
		admin, err := pgx.Connect(ctx, baseURL)
		if err != nil {
			t.Fatalf("connect admin: %v", err)
		}
		defer func() { _ = admin.Close(context.Background()) }()
		role := fmt.Sprintf("relay_limited_%d_%d", os.Getpid(), tempDatabaseCounter.Add(1))
		if _, err := admin.Exec(ctx, "CREATE ROLE "+pgx.Identifier{role}.Sanitize()+" LOGIN PASSWORD 'ephemeral-test-password'"); err != nil {
			t.Fatalf("create limited role: %v", err)
		}
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanupCancel()
			conn, err := pgx.Connect(cleanupCtx, baseURL)
			if err != nil {
				t.Logf("cleanup connect for role drop: %v", err)
				return
			}
			defer func() { _ = conn.Close(cleanupCtx) }()
			if _, err := conn.Exec(cleanupCtx, "DROP ROLE IF EXISTS "+pgx.Identifier{role}.Sanitize()); err != nil {
				t.Logf("drop limited role: %v", err)
			}
		})

		target := openTempDatabase(t, baseURL, "limited")
		if _, err := admin.Exec(ctx, "GRANT CONNECT ON DATABASE "+pgx.Identifier{target.Name}.Sanitize()+" TO "+pgx.Identifier{role}.Sanitize()); err != nil {
			t.Fatalf("grant connect: %v", err)
		}
		if _, err := target.Pool.Exec(ctx, `REVOKE CREATE ON SCHEMA public FROM PUBLIC`); err != nil {
			t.Fatalf("revoke create on target schema: %v", err)
		}
		limitedURL := urlWithCredentials(t, target.URL, role, "ephemeral-test-password")
		_, err = RestoreBackup(ctx, RestoreOptions{
			ManifestPath:       result.ManifestPath,
			TargetDatabaseURL:  limitedURL,
			TargetDatabaseName: target.Name,
		})
		if err == nil {
			t.Fatal("restore succeeded with insufficient target privileges")
		}
		if strings.Contains(err.Error(), "ephemeral-test-password") {
			t.Fatalf("error leaked password: %v", err)
		}
		if count := userObjectCount(t, target.URL); count != 0 {
			t.Fatalf("failed privileged restore left %d objects; expected atomic rollback", count)
		}
	})
}

type testRedisSource struct {
	rdb    *redis.Client
	stream string
	group  string
}

func (s *testRedisSource) EnsureGroup(ctx context.Context) error {
	err := s.rdb.XGroupCreateMkStream(ctx, s.stream, s.group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func (s *testRedisSource) PublishJob(ctx context.Context, jobID, correlationID string) error {
	values := map[string]any{"job_id": jobID}
	if correlationID != "" {
		values["correlation_id"] = correlationID
	}
	return s.rdb.XAdd(ctx, &redis.XAddArgs{Stream: s.stream, Values: values}).Err()
}

func (s *testRedisSource) Read(ctx context.Context, consumer string, count int64, block time.Duration) ([]queue.Message, error) {
	streams, err := s.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    s.group,
		Consumer: consumer,
		Streams:  []string{s.stream, ">"},
		Count:    count,
		Block:    block,
	}).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []queue.Message
	for _, stream := range streams {
		for _, msg := range stream.Messages {
			jobID, _ := msg.Values["job_id"].(string)
			correlationID, _ := msg.Values["correlation_id"].(string)
			out = append(out, queue.Message{ID: msg.ID, JobID: jobID, CorrelationID: correlationID})
		}
	}
	return out, nil
}

func (s *testRedisSource) ClaimStale(ctx context.Context, consumer string, minIdle time.Duration, count int64) ([]queue.Message, error) {
	msgs, _, err := s.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   s.stream,
		Group:    s.group,
		Consumer: consumer,
		MinIdle:  minIdle,
		Start:    "0-0",
		Count:    count,
	}).Result()
	if err != nil {
		return nil, err
	}
	var out []queue.Message
	for _, msg := range msgs {
		jobID, _ := msg.Values["job_id"].(string)
		correlationID, _ := msg.Values["correlation_id"].(string)
		out = append(out, queue.Message{ID: msg.ID, JobID: jobID, CorrelationID: correlationID})
	}
	return out, nil
}

func (s *testRedisSource) Ack(ctx context.Context, messageID string) error {
	return s.rdb.XAck(ctx, s.stream, s.group, messageID).Err()
}

func (s *testRedisSource) SetHeartbeat(ctx context.Context, workerID string, payload []byte, ttl time.Duration) error {
	return s.rdb.Set(ctx, "relay:test:backup:worker:"+workerID, payload, ttl).Err()
}

func (s *testRedisSource) ClearHeartbeat(ctx context.Context, workerID string) error {
	return s.rdb.Del(ctx, "relay:test:backup:worker:"+workerID).Err()
}

func TestRestoredPendingJobsFlowThroughOutboxAndWorker(t *testing.T) {
	baseURL := testDatabaseURL(t)
	redisAddr := os.Getenv("RELAY_TEST_REDIS_ADDR")
	if redisAddr == "" {
		t.Skip("RELAY_TEST_REDIS_ADDR not set; skipping backup Redis recovery integration test")
	}
	source := openTempDatabase(t, baseURL, "flowsrc")
	applyAllMigrations(t, source.Pool)
	fixture := insertFixture(t, source.Pool)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	result, err := CreateBackup(ctx, BackupOptions{
		DatabaseURL: source.URL,
		BackupDir:   filepath.Join(t.TempDir(), "backups"),
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	targetURL, targetName := createTempDatabase(t, baseURL, "flowdst")
	if _, err := RestoreBackup(ctx, RestoreOptions{
		ManifestPath:       result.ManifestPath,
		TargetDatabaseURL:  targetURL,
		TargetDatabaseName: targetName,
	}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	restoredPool, err := database.Open(ctx, targetURL)
	if err != nil {
		t.Fatalf("open restored database: %v", err)
	}
	t.Cleanup(restoredPool.Close)

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
	suffix := time.Now().UnixNano()
	stream := fmt.Sprintf("relay:test:backup:%d", suffix)
	group := fmt.Sprintf("relay-backup-test-%d", suffix)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if err := rdb.Del(cleanupCtx, stream).Err(); err != nil {
			t.Errorf("cleanup redis stream: %v", err)
		}
	})
	queueSource := &testRedisSource{rdb: rdb, stream: stream, group: group}
	if err := queueSource.EnsureGroup(ctx); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	// Consumer-group initialization is idempotent after a fresh Redis start.
	if err := queueSource.EnsureGroup(ctx); err != nil {
		t.Fatalf("second EnsureGroup: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	publisher := outbox.NewPublisher(restoredPool, queueSource, logger, 25*time.Millisecond)
	publisher.SetReconciliation(50*time.Millisecond, time.Minute, 100, true)
	published, err := publisher.PublishBatch(ctx)
	if err != nil {
		t.Fatalf("PublishBatch after restore: %v", err)
	}
	// One unpublished event existed in the backup. Three pending jobs had no
	// unpublished dispatch event (two in project A, one in project B) and were
	// reconciled into new outbox events.
	if published != 4 {
		t.Fatalf("published events after restore = %d, want 4", published)
	}
	var unpublished int
	if err := restoredPool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&unpublished); err != nil {
		t.Fatalf("count unpublished after publish: %v", err)
	}
	if unpublished != 0 {
		t.Fatalf("unpublished outbox events = %d, want 0", unpublished)
	}

	registry := worker.NewRegistry()
	var handled atomic.Int32
	handler := func(context.Context, jobs.Job) error {
		handled.Add(1)
		return nil
	}
	if err := registry.Register("send-email", handler); err != nil {
		t.Fatalf("register send-email: %v", err)
	}
	if err := registry.Register("sync-report", handler); err != nil {
		t.Fatalf("register sync-report: %v", err)
	}
	jobRepo := jobs.NewRepository(restoredPool)
	w, err := worker.New(jobRepo, queueSource, registry, logger, worker.Config{
		ID:                fmt.Sprintf("backup-worker-%d", suffix),
		Concurrency:       2,
		HandlerTimeout:    time.Second,
		VisibilityTimeout: 3 * time.Second,
		HeartbeatInterval: 100 * time.Millisecond,
		RecoveryInterval:  time.Hour,
		RetryBaseDelay:    10 * time.Millisecond,
		RetryMaxDelay:     100 * time.Millisecond,
		ShutdownTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("worker.New: %v", err)
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(workerCtx) }()

	expectedJobs := []string{fixture.jobStranded, fixture.jobPublished, fixture.jobWithOutbox, fixture.jobB}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var completed int
		if err := restoredPool.QueryRow(ctx, `
			SELECT COUNT(*)
			FROM jobs
			WHERE id = ANY($1) AND status = 'completed' AND attempts = 1
		`, expectedJobs).Scan(&completed); err != nil {
			t.Fatalf("count completed restored jobs: %v", err)
		}
		if completed == len(expectedJobs) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for restored pending jobs: %d/%d completed", completed, len(expectedJobs))
		}
		time.Sleep(25 * time.Millisecond)
	}
	stopWorker()
	if err := <-workerDone; err != nil {
		t.Fatalf("worker Run: %v", err)
	}
	if handled.Load() != int32(len(expectedJobs)) {
		t.Fatalf("handler executions = %d, want %d", handled.Load(), len(expectedJobs))
	}
	var completedAttempts int
	if err := restoredPool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM job_attempts
		WHERE job_id = ANY($1) AND status = 'completed'
	`, expectedJobs).Scan(&completedAttempts); err != nil {
		t.Fatalf("count completed attempts: %v", err)
	}
	if completedAttempts != len(expectedJobs) {
		t.Fatalf("completed attempts = %d, want %d", completedAttempts, len(expectedJobs))
	}
}
