package schedule

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/theakinwande/relay/internal/jobs"
)

const scheduleColumns = `
	id, project_id, cron, queue, task_name, payload, priority, max_attempts,
	enabled, next_run_at, last_run_at, created_at, updated_at`

// Quotas holds global default project quotas for schedules. Zero means
// unlimited; a positive per-project max_schedules column overrides the
// default. The projects.max_schedules CHECK constraint keeps overrides
// positive, so zero-as-unlimited is only meaningful for the global default.
type Quotas struct {
	MaxSchedules int
}

// resolveMaxSchedules returns the effective schedule quota. A NULL or
// non-positive project override falls back to the global default; only a
// positive override caps the project. A resolved value of zero means
// unlimited.
func resolveMaxSchedules(globalDefault int, projectOverride pgtype.Int4) int {
	if projectOverride.Valid && projectOverride.Int32 > 0 {
		return int(projectOverride.Int32)
	}
	return globalDefault
}

type Repository struct {
	pool   *pgxpool.Pool
	jobs   *jobs.Repository
	quotas Quotas
}

func NewRepository(pool *pgxpool.Pool, jobRepo *jobs.Repository) *Repository {
	return &Repository{pool: pool, jobs: jobRepo}
}

func NewRepositoryWithQuotas(pool *pgxpool.Pool, jobRepo *jobs.Repository, quotas Quotas) *Repository {
	return &Repository{pool: pool, jobs: jobRepo, quotas: quotas}
}

func scanSchedule(row pgx.Row) (Schedule, error) {
	var s Schedule
	var payload []byte
	var nextRunAt, lastRunAt *time.Time
	if err := row.Scan(
		&s.ID, &s.ProjectID, &s.Cron, &s.Queue, &s.TaskName, &payload,
		&s.Priority, &s.MaxAttempts, &s.Enabled, &nextRunAt, &lastRunAt,
		&s.CreatedAt, &s.UpdatedAt,
	); err != nil {
		return Schedule{}, err
	}
	s.Payload = payload
	s.NextRunAt = nextRunAt
	s.LastRunAt = lastRunAt
	s.CreatedAt = s.CreatedAt.UTC()
	s.UpdatedAt = s.UpdatedAt.UTC()
	if s.NextRunAt != nil {
		t := s.NextRunAt.UTC()
		s.NextRunAt = &t
	}
	if s.LastRunAt != nil {
		t := s.LastRunAt.UTC()
		s.LastRunAt = &t
	}
	return s, nil
}

func (r *Repository) Create(ctx context.Context, input CreateInput) (Schedule, error) {
	cronExpr, err := NormalizeCron(input.Cron)
	if err != nil {
		return Schedule{}, err
	}
	validated, err := validateJobFields(input.Queue, input.TaskName, input.Payload, input.Priority, input.MaxAttempts)
	if err != nil {
		return Schedule{}, err
	}
	enabled := true
	if input.Enabled != nil {
		enabled = *input.Enabled
	}
	var nextRunAt *time.Time
	if enabled {
		next, err := NextRun(cronExpr, time.Now().UTC())
		if err != nil {
			return Schedule{}, err
		}
		nextRunAt = &next
	}
	s, err := r.createLocked(ctx, input, cronExpr, validated, enabled, nextRunAt)
	if err != nil {
		return Schedule{}, err
	}
	return s, nil
}

// createLocked enforces the project schedule quota under the project row lock
// and inserts the schedule in one transaction, mirroring the active-job and
// queue quota behavior in the jobs repository.
func (r *Repository) createLocked(ctx context.Context, input CreateInput, cronExpr string, validated jobs.CreateInput, enabled bool, nextRunAt *time.Time) (Schedule, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Schedule{}, fmt.Errorf("begin create schedule transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var projectMax pgtype.Int4
	if err := tx.QueryRow(ctx, `SELECT max_schedules FROM projects WHERE id = $1 FOR UPDATE`, input.ProjectID).Scan(&projectMax); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Schedule{}, ErrNotFound
		}
		return Schedule{}, fmt.Errorf("lock project for schedule quota: %w", err)
	}
	maxSchedules := resolveMaxSchedules(r.quotas.MaxSchedules, projectMax)
	if maxSchedules > 0 {
		var count int
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM schedules WHERE project_id = $1`, input.ProjectID).Scan(&count); err != nil {
			return Schedule{}, fmt.Errorf("count schedules: %w", err)
		}
		if count >= maxSchedules {
			return Schedule{}, fmt.Errorf("%w: maximum schedules (%d) reached", ErrQuotaExceeded, maxSchedules)
		}
	}

	var nextArg pgtype.Timestamptz
	if nextRunAt != nil {
		nextArg = pgtype.Timestamptz{Time: *nextRunAt, Valid: true}
	}
	s, err := scanSchedule(tx.QueryRow(ctx, `
		INSERT INTO schedules (project_id, cron, queue, task_name, payload, priority, max_attempts, enabled, next_run_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING `+scheduleColumns,
		input.ProjectID, cronExpr, validated.Queue, validated.TaskName, []byte(validated.Payload),
		validated.Priority, validated.MaxAttempts, enabled, nextArg))
	if err != nil {
		return Schedule{}, fmt.Errorf("create schedule: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Schedule{}, fmt.Errorf("commit create schedule: %w", err)
	}
	return s, nil
}

func (r *Repository) GetForProject(ctx context.Context, projectID, id string) (Schedule, error) {
	s, err := scanSchedule(r.pool.QueryRow(ctx, `
		SELECT `+scheduleColumns+` FROM schedules WHERE id = $1 AND project_id = $2
	`, id, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Schedule{}, ErrNotFound
		}
		return Schedule{}, fmt.Errorf("get schedule: %w", err)
	}
	return s, nil
}

func (r *Repository) ListForProject(ctx context.Context, projectID string, limit, offset int) ([]Schedule, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT `+scheduleColumns+`
		FROM schedules
		WHERE project_id = $1
		ORDER BY created_at DESC, id DESC
		LIMIT $2 OFFSET $3
	`, projectID, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	defer rows.Close()
	out := make([]Schedule, 0)
	for rows.Next() {
		s, err := scanSchedule(rows)
		if err != nil {
			return nil, fmt.Errorf("scan schedule: %w", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate schedules: %w", err)
	}
	return out, nil
}

func (r *Repository) UpdateForProject(ctx context.Context, projectID, id string, update UpdateInput) (Schedule, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Schedule{}, fmt.Errorf("begin update schedule transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	cur, err := scanSchedule(tx.QueryRow(ctx, `
		SELECT `+scheduleColumns+` FROM schedules
		WHERE id = $1 AND project_id = $2
		FOR UPDATE
	`, id, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Schedule{}, ErrNotFound
		}
		return Schedule{}, fmt.Errorf("lock schedule: %w", err)
	}

	cronExpr := cur.Cron
	cronChanged := false
	if update.Cron != nil {
		normalized, err := NormalizeCron(*update.Cron)
		if err != nil {
			return Schedule{}, err
		}
		cronChanged = normalized != cur.Cron
		cronExpr = normalized
	}
	queue := cur.Queue
	if update.Queue != nil {
		queue = *update.Queue
	}
	taskName := cur.TaskName
	if update.TaskName != nil {
		taskName = *update.TaskName
	}
	payload := cur.Payload
	if update.Payload != nil {
		payload = *update.Payload
	}
	priority := cur.Priority
	if update.Priority != nil {
		priority = *update.Priority
	}
	maxAttempts := cur.MaxAttempts
	if update.MaxAttempts != nil {
		maxAttempts = *update.MaxAttempts
	}
	validated, err := validateJobFields(queue, taskName, payload, &priority, &maxAttempts)
	if err != nil {
		return Schedule{}, err
	}

	nextRunAt := cur.NextRunAt
	if cur.Enabled {
		if cronChanged || nextRunAt == nil {
			next, err := NextRun(cronExpr, time.Now().UTC())
			if err != nil {
				return Schedule{}, err
			}
			nextRunAt = &next
		}
	} else {
		nextRunAt = nil
	}
	var nextArg pgtype.Timestamptz
	if nextRunAt != nil {
		nextArg = pgtype.Timestamptz{Time: *nextRunAt, Valid: true}
	}

	updated, err := scanSchedule(tx.QueryRow(ctx, `
		UPDATE schedules
		SET cron = $3, queue = $4, task_name = $5, payload = $6,
		    priority = $7, max_attempts = $8, next_run_at = $9, updated_at = NOW()
		WHERE id = $1 AND project_id = $2
		RETURNING `+scheduleColumns,
		id, projectID, cronExpr, validated.Queue, validated.TaskName, []byte(validated.Payload),
		validated.Priority, validated.MaxAttempts, nextArg))
	if err != nil {
		return Schedule{}, fmt.Errorf("update schedule: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Schedule{}, fmt.Errorf("commit update schedule: %w", err)
	}
	return updated, nil
}

func (r *Repository) PauseForProject(ctx context.Context, projectID, id string) (Schedule, error) {
	s, err := scanSchedule(r.pool.QueryRow(ctx, `
		UPDATE schedules
		SET enabled = FALSE, next_run_at = NULL, updated_at = NOW()
		WHERE id = $1 AND project_id = $2
		RETURNING `+scheduleColumns, id, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Schedule{}, ErrNotFound
		}
		return Schedule{}, fmt.Errorf("pause schedule: %w", err)
	}
	return s, nil
}

func (r *Repository) ResumeForProject(ctx context.Context, projectID, id string) (Schedule, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Schedule{}, fmt.Errorf("begin resume schedule transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	cur, err := scanSchedule(tx.QueryRow(ctx, `
		SELECT `+scheduleColumns+` FROM schedules
		WHERE id = $1 AND project_id = $2
		FOR UPDATE
	`, id, projectID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Schedule{}, ErrNotFound
		}
		return Schedule{}, fmt.Errorf("lock schedule: %w", err)
	}
	if cur.Enabled {
		if err := tx.Commit(ctx); err != nil {
			return Schedule{}, fmt.Errorf("commit resume schedule: %w", err)
		}
		return cur, nil
	}
	next, err := NextRun(cur.Cron, time.Now().UTC())
	if err != nil {
		return Schedule{}, err
	}
	resumed, err := scanSchedule(tx.QueryRow(ctx, `
		UPDATE schedules
		SET enabled = TRUE, next_run_at = $3, updated_at = NOW()
		WHERE id = $1 AND project_id = $2
		RETURNING `+scheduleColumns, id, projectID, next))
	if err != nil {
		return Schedule{}, fmt.Errorf("resume schedule: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Schedule{}, fmt.Errorf("commit resume schedule: %w", err)
	}
	return resumed, nil
}

func (r *Repository) DeleteForProject(ctx context.Context, projectID, id string) error {
	tag, err := r.pool.Exec(ctx, `DELETE FROM schedules WHERE id = $1 AND project_id = $2`, id, projectID)
	if err != nil {
		return fmt.Errorf("delete schedule: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// Failure describes a due schedule that could not be processed during one
// scheduler tick. The schedule remains due and is retried on a later tick.
type Failure struct {
	ScheduleID string
	Err        error
}

// ProcessResult summarizes one scheduler tick.
type ProcessResult struct {
	Created  int
	Skipped  int
	Failures []Failure
}

// ProcessDue claims due schedules one at a time with FOR UPDATE SKIP LOCKED
// and, for each, atomically creates the occurrence, the normal job, and its
// dispatch outbox event while advancing next_run_at in that schedule's own
// transaction. next_run_at advances to the first occurrence strictly after
// now, so a scheduler outage materializes at most the currently due occurrence
// for each schedule and does not build an unbounded catch-up backlog. A
// failing schedule is rolled back without affecting other schedules; its
// next_run_at stays due but last_attempt_at is recorded, so later ticks rotate
// to other due schedules instead of retrying the same earliest rows forever.
// Processing one schedule per transaction keeps row locks short-lived and
// avoids holding project rows across a whole batch (which could deadlock
// concurrent schedulers). A crash rolls back only the schedule in flight; it
// remains due and is picked up again after restart.
func (r *Repository) ProcessDue(ctx context.Context, now time.Time, limit int) (ProcessResult, error) {
	var result ProcessResult
	if limit <= 0 {
		limit = 100
	}
	now = now.UTC()
	attempted := make([]string, 0, limit)

	for i := 0; i < limit; i++ {
		tx, err := r.pool.Begin(ctx)
		if err != nil {
			return result, fmt.Errorf("begin scheduler transaction: %w", err)
		}
		sched, found, err := claimNextDue(ctx, tx, now, attempted)
		if err != nil {
			_ = tx.Rollback(ctx)
			return result, err
		}
		if !found {
			_ = tx.Rollback(ctx)
			return result, nil
		}
		attempted = append(attempted, sched.ID)
		if err := r.processDueSchedule(ctx, tx, sched, now, &result); err != nil {
			_ = tx.Rollback(ctx)
			return result, err
		}
		if err := tx.Commit(ctx); err != nil {
			return result, fmt.Errorf("commit scheduler transaction: %w", err)
		}
	}
	return result, nil
}

func claimNextDue(ctx context.Context, tx pgx.Tx, now time.Time, excludeIDs []string) (Schedule, bool, error) {
	sched, err := scanSchedule(tx.QueryRow(ctx, `
		SELECT `+scheduleColumns+`
		FROM schedules
		WHERE enabled = TRUE AND next_run_at IS NOT NULL AND next_run_at <= $1
		  AND id <> ALL($2::uuid[])
		ORDER BY last_attempt_at ASC NULLS FIRST, next_run_at, id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, now, excludeIDs))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Schedule{}, false, nil
		}
		return Schedule{}, false, fmt.Errorf("select due schedule: %w", err)
	}
	return sched, true, nil
}

func (r *Repository) processDueSchedule(ctx context.Context, tx pgx.Tx, sched Schedule, now time.Time, result *ProcessResult) error {
	scheduledFor := *sched.NextRunAt
	nextRun, err := NextRun(sched.Cron, now)
	if err != nil {
		result.Failures = append(result.Failures, Failure{ScheduleID: sched.ID, Err: err})
		return recordScheduleAttempt(ctx, tx, sched.ID)
	}
	created, skipped, err := r.processOne(ctx, tx, sched, scheduledFor, nextRun)
	if err != nil {
		result.Failures = append(result.Failures, Failure{ScheduleID: sched.ID, Err: err})
		return recordScheduleAttempt(ctx, tx, sched.ID)
	}
	if created {
		result.Created++
	}
	if skipped {
		result.Skipped++
	}
	return nil
}

func recordScheduleAttempt(ctx context.Context, tx pgx.Tx, scheduleID string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE schedules SET last_attempt_at = clock_timestamp() WHERE id = $1
	`, scheduleID); err != nil {
		return fmt.Errorf("record schedule attempt for %s: %w", scheduleID, err)
	}
	return nil
}

func (r *Repository) processOne(ctx context.Context, tx pgx.Tx, sched Schedule, scheduledFor, nextRun time.Time) (created, skipped bool, err error) {
	sp, err := tx.Begin(ctx)
	if err != nil {
		return false, false, fmt.Errorf("begin schedule savepoint: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = sp.Rollback(ctx)
		}
	}()

	// Lock the project before any insert that takes a foreign-key KEY SHARE
	// lock on it. jobs.CreateInTx later requests FOR UPDATE on the same row
	// for quota enforcement; two concurrent schedulers that each hold KEY
	// SHARE from an occurrence insert would deadlock upgrading to FOR UPDATE
	// (SQLSTATE 40P01). Taking FOR UPDATE first gives every scheduler path
	// the same lock order: project, then occurrence/job/outbox.
	var lockedProjectID string
	if err := sp.QueryRow(ctx, `
		SELECT id FROM projects WHERE id = $1 FOR UPDATE
	`, sched.ProjectID).Scan(&lockedProjectID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, false, fmt.Errorf("project %s not found", sched.ProjectID)
		}
		return false, false, fmt.Errorf("lock project for schedule occurrence: %w", err)
	}

	var occurrenceID string
	err = sp.QueryRow(ctx, `
		INSERT INTO scheduled_occurrences (schedule_id, project_id, scheduled_for)
		VALUES ($1, $2, $3)
		ON CONFLICT (schedule_id, scheduled_for) DO NOTHING
		RETURNING id
	`, sched.ID, sched.ProjectID, scheduledFor).Scan(&occurrenceID)
	if errors.Is(err, pgx.ErrNoRows) {
		// The occurrence already exists (for example a retry after manual
		// repair); advance the schedule without creating another job.
		if _, err := sp.Exec(ctx, `
			UPDATE schedules
			SET last_run_at = $2, next_run_at = $3, last_attempt_at = clock_timestamp(), updated_at = NOW()
			WHERE id = $1
		`, sched.ID, scheduledFor, nextRun); err != nil {
			return false, false, fmt.Errorf("advance schedule %s: %w", sched.ID, err)
		}
		if err := sp.Commit(ctx); err != nil {
			return false, false, fmt.Errorf("commit schedule savepoint: %w", err)
		}
		committed = true
		return false, true, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("insert occurrence: %w", err)
	}

	job, _, err := r.jobs.CreateInTx(ctx, sp, jobs.CreateInput{
		ProjectID:      sched.ProjectID,
		Queue:          sched.Queue,
		TaskName:       sched.TaskName,
		Payload:        sched.Payload,
		Priority:       sched.Priority,
		MaxAttempts:    sched.MaxAttempts,
		IdempotencyKey: DeterministicIdempotencyKey(sched.ID, scheduledFor),
		CorrelationID:  DeterministicCorrelationID(sched.ID, scheduledFor),
	})
	if err != nil {
		return false, false, fmt.Errorf("create occurrence job for schedule %s: %w", sched.ID, err)
	}
	if _, err := sp.Exec(ctx, `
		UPDATE scheduled_occurrences SET job_id = $2 WHERE id = $1
	`, occurrenceID, job.ID); err != nil {
		return false, false, fmt.Errorf("link occurrence job: %w", err)
	}
	if _, err := sp.Exec(ctx, `
		UPDATE schedules
		SET last_run_at = $2, next_run_at = $3, last_attempt_at = clock_timestamp(), updated_at = NOW()
		WHERE id = $1
	`, sched.ID, scheduledFor, nextRun); err != nil {
		return false, false, fmt.Errorf("advance schedule %s: %w", sched.ID, err)
	}
	if err := sp.Commit(ctx); err != nil {
		return false, false, fmt.Errorf("commit schedule savepoint: %w", err)
	}
	committed = true
	return true, false, nil
}
