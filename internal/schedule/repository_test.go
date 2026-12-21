package schedule_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/theakinwande/relay/internal/database"
	"github.com/theakinwande/relay/internal/jobs"
	"github.com/theakinwande/relay/internal/observability"
	"github.com/theakinwande/relay/internal/outbox"
	"github.com/theakinwande/relay/internal/schedule"
	"github.com/theakinwande/relay/internal/testutil"
)

func openTestPool(t *testing.T) (*pgxpool.Pool, context.Context) {
	t.Helper()
	dbURL := os.Getenv("RELAY_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("RELAY_TEST_DATABASE_URL not set; skipping PostgreSQL integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	pool, err := database.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool, ctx
}

func createProject(t *testing.T, ctx context.Context, pool *pgxpool.Pool) string {
	t.Helper()
	name := fmt.Sprintf("schedule-test-%d", time.Now().UnixNano())
	var id string
	if err := pool.QueryRow(ctx, `INSERT INTO projects (name) VALUES ($1) RETURNING id`, name).Scan(&id); err != nil {
		t.Fatalf("create project: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM projects WHERE id = $1`, id); err != nil {
			t.Errorf("cleanup project %s: %v", id, err)
		}
	})
	return id
}

func newTestRepository(pool *pgxpool.Pool) *schedule.Repository {
	jobRepo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{})
	return schedule.NewRepository(pool, jobRepo)
}

func TestProcessDueCreatesOccurrenceJobAndOutbox(t *testing.T) {
	pool, ctx := openTestPool(t)
	testutil.LockOutboxPublishing(t, ctx, pool)
	projectID := createProject(t, ctx, pool)
	queueName := fmt.Sprintf("sched-queue-%d", time.Now().UnixNano())
	repo := newTestRepository(pool)

	created, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID,
		Cron:      "* * * * *",
		Queue:     queueName,
		TaskName:  "noop",
		Payload:   json.RawMessage(`{"source":"schedule"}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	if !created.Enabled || created.NextRunAt == nil {
		t.Fatalf("created schedule = %+v, want enabled with next_run_at", created)
	}
	if created.NextRunAt.Location() != time.UTC {
		t.Fatalf("next_run_at location = %v, want UTC", created.NextRunAt.Location())
	}
	firstRun := *created.NextRunAt
	if firstRun.Before(time.Now().UTC().Add(-time.Second)) {
		t.Fatalf("next_run_at %v is not in the future", firstRun)
	}

	result, err := repo.ProcessDue(ctx, firstRun.Add(time.Second), 100)
	if err != nil {
		t.Fatalf("ProcessDue: %v", err)
	}
	if result.Created != 1 || result.Skipped != 0 || len(result.Failures) != 0 {
		t.Fatalf("ProcessDue result = %+v, want 1 created", result)
	}

	updated, err := repo.GetForProject(ctx, projectID, created.ID)
	if err != nil {
		t.Fatalf("GetForProject: %v", err)
	}
	if updated.LastRunAt == nil || !updated.LastRunAt.Equal(firstRun) {
		t.Fatalf("last_run_at = %v, want %v", updated.LastRunAt, firstRun)
	}
	if updated.NextRunAt == nil || !updated.NextRunAt.After(firstRun) {
		t.Fatalf("next_run_at = %v, want after %v", updated.NextRunAt, firstRun)
	}

	var occurrenceJobID string
	if err := pool.QueryRow(ctx, `
		SELECT job_id FROM scheduled_occurrences WHERE schedule_id = $1 AND scheduled_for = $2
	`, created.ID, firstRun).Scan(&occurrenceJobID); err != nil {
		t.Fatalf("load occurrence: %v", err)
	}
	jobRepo := jobs.NewRepository(pool)
	job, err := jobRepo.GetByID(ctx, occurrenceJobID)
	if err != nil {
		t.Fatalf("load generated job: %v", err)
	}
	if job.ProjectID != projectID || job.Queue != queueName || job.TaskName != "noop" || job.Status != jobs.StatusPending {
		t.Fatalf("generated job = %+v", job)
	}
	if want := schedule.DeterministicIdempotencyKey(created.ID, firstRun); job.IdempotencyKey != want {
		t.Fatalf("job idempotency_key = %q, want %q", job.IdempotencyKey, want)
	}
	if want := schedule.DeterministicCorrelationID(created.ID, firstRun); job.CorrelationID != want {
		t.Fatalf("job correlation_id = %q, want %q", job.CorrelationID, want)
	}

	var outboxCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE job_id = $1 AND published_at IS NULL`, occurrenceJobID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("unpublished outbox events = %d, want 1", outboxCount)
	}

	// Generated work flows through the existing outbox publisher path.
	fake := &recordingPublisher{}
	publisher := outbox.NewPublisher(pool, fake, slog.New(slog.NewJSONHandler(io.Discard, nil)), time.Millisecond)
	testutil.DrainOutbox(t, ctx, publisher)
	found := false
	for _, id := range fake.ids {
		if id == occurrenceJobID {
			found = true
		}
	}
	if !found {
		t.Fatalf("published job IDs %v do not include scheduled job %s", fake.ids, occurrenceJobID)
	}
	if got := fake.correlations[occurrenceJobID]; got != job.CorrelationID {
		t.Fatalf("published correlation id = %q, want %q", got, job.CorrelationID)
	}

	// Same tick time must not create a second occurrence.
	again, err := repo.ProcessDue(ctx, firstRun.Add(time.Second), 100)
	if err != nil {
		t.Fatalf("second ProcessDue: %v", err)
	}
	if again.Created != 0 {
		t.Fatalf("second ProcessDue created = %d, want 0", again.Created)
	}
}

type recordingPublisher struct {
	ids          []string
	correlations map[string]string
}

func (r *recordingPublisher) PublishJob(_ context.Context, jobID, correlationID string) error {
	r.ids = append(r.ids, jobID)
	if r.correlations == nil {
		r.correlations = make(map[string]string)
	}
	r.correlations[jobID] = correlationID
	return nil
}

func TestConcurrentSchedulersCreateExactlyOneOccurrence(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	repo := newTestRepository(pool)

	created, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID,
		Cron:      "*/5 * * * *",
		Queue:     fmt.Sprintf("sched-concurrent-%d", time.Now().UnixNano()),
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	firstRun := *created.NextRunAt
	now := firstRun.Add(time.Second)

	const instances = 6
	var wg sync.WaitGroup
	results := make([]schedule.ProcessResult, instances)
	errs := make([]error, instances)
	for i := 0; i < instances; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = repo.ProcessDue(ctx, now, 100)
		}(i)
	}
	wg.Wait()

	totalCreated := 0
	for i, err := range errs {
		if err != nil {
			t.Fatalf("instance %d ProcessDue: %v", i, err)
		}
		totalCreated += results[i].Created
	}
	if totalCreated != 1 {
		t.Fatalf("concurrent total created = %d, want 1 (results=%+v)", totalCreated, results)
	}
	var occurrences, jobsCount, outboxCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, created.ID).Scan(&occurrences); err != nil {
		t.Fatalf("count occurrences: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE idempotency_key LIKE $1`, "schedule:"+created.ID+":%").Scan(&jobsCount); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM outbox_events o JOIN jobs j ON j.id = o.job_id
		WHERE j.idempotency_key LIKE $1
	`, "schedule:"+created.ID+":%").Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if occurrences != 1 || jobsCount != 1 || outboxCount != 1 {
		t.Fatalf("occurrences=%d jobs=%d outbox=%d, want 1/1/1", occurrences, jobsCount, outboxCount)
	}
}

func TestDuplicateOccurrenceIsSkippedAndAdvanced(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	repo := newTestRepository(pool)
	created, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID,
		Cron:      "* * * * *",
		Queue:     fmt.Sprintf("sched-dup-%d", time.Now().UnixNano()),
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	firstRun := *created.NextRunAt
	if _, err := repo.ProcessDue(ctx, firstRun.Add(time.Second), 100); err != nil {
		t.Fatalf("first ProcessDue: %v", err)
	}

	// Force the schedule back to the same due time, simulating a duplicate
	// claim of an occurrence that was already persisted.
	if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, created.ID, firstRun); err != nil {
		t.Fatalf("reset next_run_at: %v", err)
	}
	result, err := repo.ProcessDue(ctx, firstRun.Add(time.Second), 100)
	if err != nil {
		t.Fatalf("second ProcessDue: %v", err)
	}
	if result.Created != 0 || result.Skipped != 1 {
		t.Fatalf("result = %+v, want skipped=1 created=0", result)
	}
	var occurrences, jobsCount int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, created.ID).Scan(&occurrences)
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE idempotency_key LIKE $1`, "schedule:"+created.ID+":%").Scan(&jobsCount)
	if occurrences != 1 || jobsCount != 1 {
		t.Fatalf("occurrences=%d jobs=%d, want 1/1", occurrences, jobsCount)
	}
}

func TestQuotaFailureRollsBackScheduleAtomicallyAndRecovers(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	if _, err := pool.Exec(ctx, `UPDATE projects SET max_active_jobs = 1 WHERE id = $1`, projectID); err != nil {
		t.Fatalf("set quota: %v", err)
	}
	jobRepo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{})
	repo := schedule.NewRepository(pool, jobRepo)

	occupying, _, err := jobRepo.Create(ctx, jobs.CreateInput{
		ProjectID: projectID, Queue: "occupier", TaskName: "noop", Payload: json.RawMessage(`{}`), MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("create occupying job: %v", err)
	}
	created, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID,
		Cron:      "* * * * *",
		Queue:     "scheduled-quota",
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	firstRun := *created.NextRunAt

	// A second project's due schedule in the same tick must still succeed
	// while the first project's schedule hits its quota (savepoint isolation).
	otherProject := createProject(t, ctx, pool)
	otherSchedule, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: otherProject,
		Cron:      "* * * * *",
		Queue:     "scheduled-other",
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create other schedule: %v", err)
	}
	if otherSchedule.NextRunAt == nil {
		t.Fatal("other schedule has no next_run_at")
	}
	tickNow := firstRun.Add(time.Second)
	if otherSchedule.NextRunAt.After(tickNow) {
		tickNow = otherSchedule.NextRunAt.Add(time.Second)
	}

	result, err := repo.ProcessDue(ctx, tickNow, 100)
	if err != nil {
		t.Fatalf("ProcessDue: %v", err)
	}
	if result.Created != 1 || len(result.Failures) != 1 || !errors.Is(result.Failures[0].Err, jobs.ErrQuotaExceeded) {
		t.Fatalf("result = %+v, want one created and one quota failure", result)
	}
	var otherOccurrences int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, otherSchedule.ID).Scan(&otherOccurrences); err != nil {
		t.Fatalf("count other occurrences: %v", err)
	}
	if otherOccurrences != 1 {
		t.Fatalf("other project occurrences = %d, want 1", otherOccurrences)
	}
	// Atomic rollback for the failing schedule: no occurrence, no new job,
	// schedule unchanged.
	var occurrences int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, created.ID).Scan(&occurrences)
	if occurrences != 0 {
		t.Fatalf("occurrences after failed tick = %d, want 0", occurrences)
	}
	afterFailure, err := repo.GetForProject(ctx, projectID, created.ID)
	if err != nil {
		t.Fatalf("GetForProject: %v", err)
	}
	if afterFailure.NextRunAt == nil || !afterFailure.NextRunAt.Equal(firstRun) || afterFailure.LastRunAt != nil {
		t.Fatalf("schedule changed after failed tick: %+v", afterFailure)
	}

	// Free quota (cancel occupying job) and recover on the next tick.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'canceled', finished_at = NOW() WHERE id = $1`, occupying.ID); err != nil {
		t.Fatalf("cancel occupying job: %v", err)
	}
	result, err = repo.ProcessDue(ctx, tickNow, 100)
	if err != nil {
		t.Fatalf("recovery ProcessDue: %v", err)
	}
	if result.Created != 1 || len(result.Failures) != 0 {
		t.Fatalf("recovery result = %+v, want 1 created", result)
	}
}

func TestFailingSchedulesRotateWithoutStarvingOthers(t *testing.T) {
	pool, ctx := openTestPool(t)
	blockedProject := createProject(t, ctx, pool)
	healthyProject := createProject(t, ctx, pool)
	if _, err := pool.Exec(ctx, `UPDATE projects SET max_active_jobs = 1 WHERE id = $1`, blockedProject); err != nil {
		t.Fatalf("set quota: %v", err)
	}
	jobRepo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{})
	repo := schedule.NewRepository(pool, jobRepo)

	occupying, _, err := jobRepo.Create(ctx, jobs.CreateInput{
		ProjectID: blockedProject, Queue: "occupier", TaskName: "noop",
		Payload: json.RawMessage(`{}`), MaxAttempts: 1,
	})
	if err != nil {
		t.Fatalf("create occupying job: %v", err)
	}

	blockedSchedules := make([]schedule.Schedule, 2)
	for i := range blockedSchedules {
		blockedSchedules[i], err = repo.Create(ctx, schedule.CreateInput{
			ProjectID: blockedProject,
			Cron:      "* * * * *",
			Queue:     fmt.Sprintf("blocked-%d", i),
			TaskName:  "noop",
			Payload:   json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("create blocked schedule %d: %v", i, err)
		}
	}
	healthy, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: healthyProject,
		Cron:      "* * * * *",
		Queue:     "healthy",
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create healthy schedule: %v", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	for i, s := range blockedSchedules {
		due := now.Add(time.Duration(i-3) * time.Minute)
		if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, s.ID, due); err != nil {
			t.Fatalf("backdate blocked schedule %d: %v", i, err)
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, healthy.ID, now.Add(-time.Minute)); err != nil {
		t.Fatalf("backdate healthy schedule: %v", err)
	}

	// With a batch size of one, each tick must move past the exhausted set.
	// Before attempt tracking was ordered, the earliest failing schedule was
	// selected forever and later schedules never ran.
	for i := 0; i < len(blockedSchedules); i++ {
		result, err := repo.ProcessDue(ctx, now, 1)
		if err != nil {
			t.Fatalf("blocked tick %d: %v", i, err)
		}
		if result.Created != 0 || len(result.Failures) != 1 {
			t.Fatalf("blocked tick %d result = %+v, want one failure and no creation", i, result)
		}
	}
	result, err := repo.ProcessDue(ctx, now, 1)
	if err != nil {
		t.Fatalf("healthy tick: %v", err)
	}
	if result.Created != 1 || len(result.Failures) != 0 {
		t.Fatalf("healthy tick result = %+v, want one created", result)
	}
	var healthyOccurrences int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, healthy.ID).Scan(&healthyOccurrences); err != nil {
		t.Fatalf("count healthy occurrences: %v", err)
	}
	if healthyOccurrences != 1 {
		t.Fatalf("healthy occurrences = %d, want 1", healthyOccurrences)
	}

	// Once quota frees up, failed schedules still recover rather than being
	// skipped forever.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'canceled', finished_at = NOW() WHERE id = $1`, occupying.ID); err != nil {
		t.Fatalf("cancel occupying job: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE projects SET max_active_jobs = 2 WHERE id = $1`, blockedProject); err != nil {
		t.Fatalf("raise quota: %v", err)
	}
	recovered := 0
	for i := 0; i < len(blockedSchedules); i++ {
		result, err := repo.ProcessDue(ctx, now, 1)
		if err != nil {
			t.Fatalf("recovery tick %d: %v", i, err)
		}
		recovered += result.Created
		if len(result.Failures) != 0 {
			t.Fatalf("recovery tick %d failures = %+v", i, result.Failures)
		}
	}
	if recovered != len(blockedSchedules) {
		t.Fatalf("recovered = %d, want %d", recovered, len(blockedSchedules))
	}
}

func TestSchedulerCoalescesMissedIntervalsAfterDowntime(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	repo := newTestRepository(pool)
	created, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID,
		Cron:      "* * * * *",
		Queue:     fmt.Sprintf("sched-downtime-%d", time.Now().UnixNano()),
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	missed := now.Add(-10 * time.Minute)
	if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, created.ID, missed); err != nil {
		t.Fatalf("backdate next_run_at: %v", err)
	}

	result, err := repo.ProcessDue(ctx, now, 100)
	if err != nil {
		t.Fatalf("ProcessDue: %v", err)
	}
	if result.Created != 1 || result.Skipped != 0 || len(result.Failures) != 0 {
		t.Fatalf("result = %+v, want 1 created", result)
	}
	updated, err := repo.GetForProject(ctx, projectID, created.ID)
	if err != nil {
		t.Fatalf("GetForProject: %v", err)
	}
	if updated.LastRunAt == nil || !updated.LastRunAt.Equal(missed) {
		t.Fatalf("last_run_at = %v, want overdue %v", updated.LastRunAt, missed)
	}
	if updated.NextRunAt == nil || !updated.NextRunAt.After(now) {
		t.Fatalf("next_run_at = %v, want future after %v (missed intervals coalesced)", updated.NextRunAt, now)
	}
	var occurrences int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, created.ID).Scan(&occurrences); err != nil {
		t.Fatalf("count occurrences: %v", err)
	}
	if occurrences != 1 {
		t.Fatalf("occurrences = %d, want 1", occurrences)
	}
	again, err := repo.ProcessDue(ctx, now, 100)
	if err != nil {
		t.Fatalf("second ProcessDue: %v", err)
	}
	if again.Created != 0 || len(again.Failures) != 0 {
		t.Fatalf("second ProcessDue = %+v, want no new occurrences", again)
	}
}

func TestScheduleCRUDPauseResumeDeleteAndProjectIsolation(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectA := createProject(t, ctx, pool)
	projectB := createProject(t, ctx, pool)
	repo := newTestRepository(pool)

	s, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectA,
		Cron:      "@hourly",
		Queue:     "q",
		TaskName:  "noop",
		Payload:   json.RawMessage(`{"v":1}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	if _, err := repo.GetForProject(ctx, projectB, s.ID); !errors.Is(err, schedule.ErrNotFound) {
		t.Fatalf("cross-project get error = %v, want ErrNotFound", err)
	}
	if err := repo.DeleteForProject(ctx, projectB, s.ID); !errors.Is(err, schedule.ErrNotFound) {
		t.Fatalf("cross-project delete error = %v, want ErrNotFound", err)
	}
	if _, err := repo.PauseForProject(ctx, projectB, s.ID); !errors.Is(err, schedule.ErrNotFound) {
		t.Fatalf("cross-project pause error = %v, want ErrNotFound", err)
	}
	listB, err := repo.ListForProject(ctx, projectB, 10, 0)
	if err != nil || len(listB) != 0 {
		t.Fatalf("project B list = %v, err=%v, want empty", listB, err)
	}

	newCron := "*/15 * * * *"
	newPayload := json.RawMessage(`{"v":2}`)
	priority := 7
	updated, err := repo.UpdateForProject(ctx, projectA, s.ID, schedule.UpdateInput{
		Cron: &newCron, Payload: &newPayload, Priority: &priority,
	})
	if err != nil {
		t.Fatalf("update schedule: %v", err)
	}
	if updated.Cron != newCron || updated.Priority != 7 || string(updated.Payload) != `{"v": 2}` {
		t.Fatalf("updated schedule = %+v", updated)
	}
	if updated.NextRunAt == nil || updated.NextRunAt.Location() != time.UTC {
		t.Fatalf("updated next_run_at = %v", updated.NextRunAt)
	}

	paused, err := repo.PauseForProject(ctx, projectA, s.ID)
	if err != nil {
		t.Fatalf("pause: %v", err)
	}
	if paused.Enabled || paused.NextRunAt != nil {
		t.Fatalf("paused schedule = %+v, want disabled and no next_run_at", paused)
	}
	// Paused schedules are never claimed.
	result, err := repo.ProcessDue(ctx, time.Now().UTC().Add(24*time.Hour), 100)
	if err != nil {
		t.Fatalf("ProcessDue paused: %v", err)
	}
	if result.Created != 0 {
		t.Fatalf("paused schedule created %d occurrences", result.Created)
	}
	resumed, err := repo.ResumeForProject(ctx, projectA, s.ID)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if !resumed.Enabled || resumed.NextRunAt == nil || !resumed.NextRunAt.After(time.Now().UTC()) {
		t.Fatalf("resumed schedule = %+v", resumed)
	}
	listA, err := repo.ListForProject(ctx, projectA, 10, 0)
	if err != nil || len(listA) != 1 {
		t.Fatalf("project A list = %v, err=%v, want 1", listA, err)
	}
	if err := repo.DeleteForProject(ctx, projectA, s.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := repo.GetForProject(ctx, projectA, s.ID); !errors.Is(err, schedule.ErrNotFound) {
		t.Fatalf("get after delete error = %v, want ErrNotFound", err)
	}
}

func TestConcurrentScheduleCRUDKeepsConsistentState(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	repo := newTestRepository(pool)

	s, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID,
		Cron:      "@hourly",
		Queue:     fmt.Sprintf("sched-crud-%d", time.Now().UnixNano()),
		TaskName:  "noop",
		Payload:   json.RawMessage(`{"v":1}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}

	const workers = 10
	priority := 6
	maxAttempts := 7
	errCh := make(chan error, 2*workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := repo.UpdateForProject(ctx, projectID, s.ID, schedule.UpdateInput{Priority: &priority}); err != nil {
				errCh <- err
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := repo.UpdateForProject(ctx, projectID, s.ID, schedule.UpdateInput{MaxAttempts: &maxAttempts}); err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent update: %v", err)
	}
	got, err := repo.GetForProject(ctx, projectID, s.ID)
	if err != nil {
		t.Fatalf("get after concurrent updates: %v", err)
	}
	if got.Priority != priority || got.MaxAttempts != maxAttempts {
		t.Fatalf("schedule after concurrent updates = priority %d max_attempts %d, want %d/%d (lost update)",
			got.Priority, got.MaxAttempts, priority, maxAttempts)
	}

	// Concurrent pause and update must both take effect regardless of order.
	updatedPriority := 9
	wg.Add(2)
	errCh = make(chan error, 2)
	go func() {
		defer wg.Done()
		if _, err := repo.UpdateForProject(ctx, projectID, s.ID, schedule.UpdateInput{Priority: &updatedPriority}); err != nil {
			errCh <- err
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := repo.PauseForProject(ctx, projectID, s.ID); err != nil {
			errCh <- err
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent pause/update: %v", err)
	}
	got, err = repo.GetForProject(ctx, projectID, s.ID)
	if err != nil {
		t.Fatalf("get after pause/update: %v", err)
	}
	if got.Enabled || got.NextRunAt != nil || got.Priority != updatedPriority {
		t.Fatalf("schedule after pause/update = %+v, want paused with priority %d", got, updatedPriority)
	}

	// Concurrent resume and update must both take effect regardless of order.
	resumedPriority := 4
	wg.Add(2)
	errCh = make(chan error, 2)
	go func() {
		defer wg.Done()
		if _, err := repo.UpdateForProject(ctx, projectID, s.ID, schedule.UpdateInput{Priority: &resumedPriority}); err != nil {
			errCh <- err
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := repo.ResumeForProject(ctx, projectID, s.ID); err != nil {
			errCh <- err
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent resume/update: %v", err)
	}
	got, err = repo.GetForProject(ctx, projectID, s.ID)
	if err != nil {
		t.Fatalf("get after resume/update: %v", err)
	}
	if !got.Enabled || got.NextRunAt == nil || got.Priority != resumedPriority {
		t.Fatalf("schedule after resume/update = %+v, want enabled with next_run_at and priority %d", got, resumedPriority)
	}
}

func TestConcurrentSchedulersAcrossProjectsNoDeadlock(t *testing.T) {
	pool, ctx := openTestPool(t)
	repo := newTestRepository(pool)
	now := time.Now().UTC().Truncate(time.Second)

	const projects = 4
	const perProject = 2
	ids := make([]string, 0, projects*perProject)
	for p := 0; p < projects; p++ {
		projectID := createProject(t, ctx, pool)
		for i := 0; i < perProject; i++ {
			s, err := repo.Create(ctx, schedule.CreateInput{
				ProjectID: projectID,
				Cron:      "* * * * *",
				Queue:     fmt.Sprintf("sched-multi-%d-%d-%d", p, i, time.Now().UnixNano()),
				TaskName:  "noop",
				Payload:   json.RawMessage(`{}`),
			})
			if err != nil {
				t.Fatalf("create schedule: %v", err)
			}
			if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, s.ID, now.Add(-time.Minute)); err != nil {
				t.Fatalf("backdate schedule: %v", err)
			}
			ids = append(ids, s.ID)
		}
	}

	const schedulers = 6
	results := make(chan schedule.ProcessResult, schedulers)
	errs := make(chan error, schedulers)
	var wg sync.WaitGroup
	for i := 0; i < schedulers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			total := schedule.ProcessResult{}
			for {
				res, err := repo.ProcessDue(ctx, now, 2)
				if err != nil {
					errs <- err
					return
				}
				total.Created += res.Created
				total.Skipped += res.Skipped
				total.Failures = append(total.Failures, res.Failures...)
				if res.Created == 0 && res.Skipped == 0 && len(res.Failures) == 0 {
					break
				}
			}
			results <- total
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent ProcessDue: %v", err)
	}
	totalCreated := 0
	for res := range results {
		totalCreated += res.Created
		if len(res.Failures) != 0 {
			t.Fatalf("concurrent ProcessDue failures = %+v", res.Failures)
		}
	}
	if totalCreated != len(ids) {
		t.Fatalf("total created = %d, want %d", totalCreated, len(ids))
	}
	for _, id := range ids {
		var occurrences int
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, id).Scan(&occurrences); err != nil {
			t.Fatalf("count occurrences for %s: %v", id, err)
		}
		if occurrences != 1 {
			t.Fatalf("schedule %s occurrences = %d, want 1", id, occurrences)
		}
	}
}

func TestConcurrentSchedulersSameProjectNoDeadlock(t *testing.T) {
	pool, ctx := openTestPool(t)

	const rounds = 10
	for round := 0; round < rounds; round++ {
		projectID := createProject(t, ctx, pool)
		if _, err := pool.Exec(ctx, `UPDATE projects SET max_active_jobs = 2 WHERE id = $1`, projectID); err != nil {
			t.Fatalf("round %d set quota: %v", round, err)
		}
		repo := newTestRepository(pool)
		now := time.Now().UTC().Truncate(time.Second)

		schedules := make([]schedule.Schedule, 2)
		for i := range schedules {
			s, err := repo.Create(ctx, schedule.CreateInput{
				ProjectID: projectID,
				Cron:      "* * * * *",
				Queue:     fmt.Sprintf("sched-same-project-%d-%d-%d", round, i, time.Now().UnixNano()),
				TaskName:  "noop",
				Payload:   json.RawMessage(`{}`),
			})
			if err != nil {
				t.Fatalf("round %d create schedule %d: %v", round, i, err)
			}
			if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, s.ID, now.Add(-time.Minute)); err != nil {
				t.Fatalf("round %d make schedule %d due: %v", round, i, err)
			}
			schedules[i] = s
		}

		// Two scheduler instances race for two different schedules that
		// belong to the same project, so both need the project quota lock.
		start := make(chan struct{})
		var wg sync.WaitGroup
		results := make(chan schedule.ProcessResult, 2)
		errs := make(chan error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				res, err := repo.ProcessDue(ctx, now, 1)
				if err != nil {
					errs <- err
					return
				}
				results <- res
			}()
		}
		close(start)
		wg.Wait()
		close(results)
		close(errs)
		for err := range errs {
			t.Fatalf("round %d concurrent ProcessDue: %v", round, err)
		}
		created := 0
		for res := range results {
			if len(res.Failures) != 0 {
				t.Fatalf("round %d failures = %+v", round, res.Failures)
			}
			created += res.Created
		}
		if created != len(schedules) {
			t.Fatalf("round %d created = %d, want %d", round, created, len(schedules))
		}

		var active int
		if err := pool.QueryRow(ctx, `
			SELECT COUNT(*) FROM jobs
			WHERE project_id = $1 AND status IN ('pending', 'scheduled', 'processing')
		`, projectID).Scan(&active); err != nil {
			t.Fatalf("round %d count active jobs: %v", round, err)
		}
		if active != len(schedules) {
			t.Fatalf("round %d active jobs = %d, want %d (quota 2)", round, active, len(schedules))
		}

		for _, s := range schedules {
			prefix := "schedule:" + s.ID + ":%"
			var occurrences, generatedJobs, dispatchEvents int
			if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, s.ID).Scan(&occurrences); err != nil {
				t.Fatalf("round %d count occurrences: %v", round, err)
			}
			if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE idempotency_key LIKE $1`, prefix).Scan(&generatedJobs); err != nil {
				t.Fatalf("round %d count generated jobs: %v", round, err)
			}
			if err := pool.QueryRow(ctx, `
				SELECT COUNT(*) FROM outbox_events o JOIN jobs j ON j.id = o.job_id
				WHERE j.idempotency_key LIKE $1
			`, prefix).Scan(&dispatchEvents); err != nil {
				t.Fatalf("round %d count dispatch events: %v", round, err)
			}
			if occurrences != 1 || generatedJobs != 1 || dispatchEvents != 1 {
				t.Fatalf("round %d schedule %s occurrences=%d jobs=%d outbox=%d, want 1/1/1",
					round, s.ID, occurrences, generatedJobs, dispatchEvents)
			}
		}
	}
}

func TestSchedulerTickRecordsMetrics(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	repo := newTestRepository(pool)
	metrics := observability.New(observability.Sources{})

	created, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID,
		Cron:      "* * * * *",
		Queue:     fmt.Sprintf("sched-metrics-%d", time.Now().UnixNano()),
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = NOW() - INTERVAL '1 minute' WHERE id = $1`, created.ID); err != nil {
		t.Fatalf("make schedule due: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	scheduler := schedule.NewScheduler(repo, logger, time.Hour)
	scheduler.SetMetrics(metrics)
	result, err := scheduler.Tick(ctx)
	if err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if result.Created != 1 {
		t.Fatalf("Tick result = %+v, want 1 created", result)
	}

	// One failing due schedule must still record its failure without turning
	// the whole tick into an error.
	blockedProject := createProject(t, ctx, pool)
	if _, err := pool.Exec(ctx, `UPDATE projects SET max_active_jobs = 1 WHERE id = $1`, blockedProject); err != nil {
		t.Fatalf("set quota: %v", err)
	}
	jobRepo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{})
	if _, _, err := jobRepo.Create(ctx, jobs.CreateInput{
		ProjectID: blockedProject, Queue: "occupier", TaskName: "noop",
		Payload: json.RawMessage(`{}`), MaxAttempts: 1,
	}); err != nil {
		t.Fatalf("create occupying job: %v", err)
	}
	blocked, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: blockedProject,
		Cron:      "* * * * *",
		Queue:     "blocked-metrics",
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create blocked schedule: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = NOW() - INTERVAL '1 minute' WHERE id = $1`, blocked.ID); err != nil {
		t.Fatalf("make blocked schedule due: %v", err)
	}
	result, err = scheduler.Tick(ctx)
	if err != nil {
		t.Fatalf("failing Tick: %v", err)
	}
	if len(result.Failures) != 1 {
		t.Fatalf("failing Tick result = %+v, want 1 failure", result)
	}

	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`relay_scheduler_ticks_total{outcome="ok"} 2`,
		"relay_scheduler_tick_duration_seconds_count 2",
		"relay_scheduler_occurrences_created_total 1",
		"relay_scheduler_occurrence_failures_total 1",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scheduler metrics missing %q in:\n%s", want, body)
		}
	}
	for _, banned := range []string{created.ID, blocked.ID, projectID, blockedProject} {
		if strings.Contains(body, banned) {
			t.Errorf("scheduler metrics exposed schedule/project identifier %q", banned)
		}
	}
}

func TestProjectScheduleQuotaConcurrentAndOverride(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	repo := schedule.NewRepositoryWithQuotas(
		pool,
		jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{}),
		schedule.Quotas{MaxSchedules: 2},
	)

	const workers = 8
	var (
		wg         sync.WaitGroup
		mu         sync.Mutex
		createdIDs []string
		quotaErrs  int
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			s, err := repo.Create(ctx, schedule.CreateInput{
				ProjectID: projectID,
				Cron:      "*/5 * * * *",
				Queue:     fmt.Sprintf("sched-quota-%d", n),
				TaskName:  "noop",
				Payload:   json.RawMessage(`{}`),
			})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				createdIDs = append(createdIDs, s.ID)
			case errors.Is(err, schedule.ErrQuotaExceeded):
				quotaErrs++
			default:
				t.Errorf("concurrent create %d err = %v", n, err)
			}
		}(i)
	}
	wg.Wait()
	if len(createdIDs) != 2 || quotaErrs != workers-2 {
		t.Fatalf("created=%d quota errors=%d, want 2/%d", len(createdIDs), quotaErrs, workers-2)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM schedules WHERE project_id = $1`, projectID).Scan(&count); err != nil {
		t.Fatalf("count schedules: %v", err)
	}
	if count != 2 {
		t.Fatalf("schedule count = %d, want 2", count)
	}

	// Per-project column overrides the global default.
	if _, err := pool.Exec(ctx, `UPDATE projects SET max_schedules = 3 WHERE id = $1`, projectID); err != nil {
		t.Fatalf("override max_schedules: %v", err)
	}
	if _, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID, Cron: "@hourly", Queue: "sched-quota-override",
		TaskName: "noop", Payload: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("create under overridden quota: %v", err)
	}
	if _, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID, Cron: "@hourly", Queue: "sched-quota-over",
		TaskName: "noop", Payload: json.RawMessage(`{}`),
	}); !errors.Is(err, schedule.ErrQuotaExceeded) {
		t.Fatalf("create over overridden quota err = %v, want ErrQuotaExceeded", err)
	}

	// Deleting a schedule frees quota.
	if err := repo.DeleteForProject(ctx, projectID, createdIDs[0]); err != nil {
		t.Fatalf("delete schedule: %v", err)
	}
	if _, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID, Cron: "@hourly", Queue: "sched-quota-after-delete",
		TaskName: "noop", Payload: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("create after delete: %v", err)
	}
}

func TestSchedulerRunProcessesDueAndStops(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	repo := newTestRepository(pool)
	created, err := repo.Create(ctx, schedule.CreateInput{
		ProjectID: projectID,
		Cron:      "* * * * *",
		Queue:     fmt.Sprintf("sched-run-%d", time.Now().UnixNano()),
		TaskName:  "noop",
		Payload:   json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	dueAt := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, created.ID, dueAt); err != nil {
		t.Fatalf("make schedule due: %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	scheduler := schedule.NewScheduler(repo, logger, 5*time.Millisecond)
	runCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- scheduler.Run(runCtx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		var count int
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, created.ID).Scan(&count); err != nil {
			cancel()
			t.Fatalf("count occurrences: %v", err)
		}
		if count == 1 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("timed out waiting for scheduler occurrence")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Scheduler.Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not stop after context cancellation")
	}
	var occurrences, jobsCount, outboxCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, created.ID).Scan(&occurrences); err != nil {
		t.Fatalf("count occurrences: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE idempotency_key LIKE $1`, "schedule:"+created.ID+":%").Scan(&jobsCount); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM outbox_events o JOIN jobs j ON j.id = o.job_id
		WHERE j.idempotency_key LIKE $1
	`, "schedule:"+created.ID+":%").Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if occurrences != 1 || jobsCount != 1 || outboxCount != 1 {
		t.Fatalf("occurrences=%d jobs=%d outbox=%d, want 1/1/1", occurrences, jobsCount, outboxCount)
	}
}

func TestCleanupExpiredJobsRemovesLinkedOccurrences(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	jobRepo := jobs.NewRepositoryWithQuotas(pool, jobs.Quotas{})
	repo := schedule.NewRepository(pool, jobRepo)
	now := time.Now().UTC().Truncate(time.Second)

	createDue := func(queue string) schedule.Schedule {
		t.Helper()
		s, err := repo.Create(ctx, schedule.CreateInput{
			ProjectID: projectID,
			Cron:      "* * * * *",
			Queue:     queue,
			TaskName:  "noop",
			Payload:   json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("create schedule: %v", err)
		}
		if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, s.ID, now.Add(-time.Minute)); err != nil {
			t.Fatalf("make schedule due: %v", err)
		}
		return s
	}
	oldSchedule := createDue(fmt.Sprintf("sched-cleanup-old-%d", time.Now().UnixNano()))
	freshSchedule := createDue(fmt.Sprintf("sched-cleanup-fresh-%d", time.Now().UnixNano()))
	result, err := repo.ProcessDue(ctx, now, 100)
	if err != nil {
		t.Fatalf("ProcessDue: %v", err)
	}
	if result.Created != 2 {
		t.Fatalf("created = %d, want 2", result.Created)
	}

	occurrenceJob := func(scheduleID string) string {
		t.Helper()
		var jobID string
		if err := pool.QueryRow(ctx, `
			SELECT job_id FROM scheduled_occurrences WHERE schedule_id = $1
		`, scheduleID).Scan(&jobID); err != nil {
			t.Fatalf("load occurrence job for %s: %v", scheduleID, err)
		}
		return jobID
	}
	complete := func(jobID string) {
		t.Helper()
		if _, err := jobRepo.BeginAttempt(ctx, jobID, time.Minute); err != nil {
			t.Fatalf("BeginAttempt %s: %v", jobID, err)
		}
		if err := jobRepo.CompleteAttempt(ctx, jobID, 1); err != nil {
			t.Fatalf("CompleteAttempt %s: %v", jobID, err)
		}
	}
	oldJobID := occurrenceJob(oldSchedule.ID)
	freshJobID := occurrenceJob(freshSchedule.ID)
	complete(oldJobID)
	complete(freshJobID)
	if _, err := pool.Exec(ctx, `
		UPDATE jobs SET finished_at = NOW() - INTERVAL '48 hours'
		WHERE id = $1
	`, oldJobID); err != nil {
		t.Fatalf("age completed job: %v", err)
	}

	deleted, err := jobRepo.CleanupExpiredJobs(ctx, jobs.RetentionPolicy{Completed: 24 * time.Hour}, 100)
	if err != nil {
		t.Fatalf("CleanupExpiredJobs: %v", err)
	}
	if deleted < 1 {
		t.Fatalf("deleted = %d, want at least 1", deleted)
	}
	if _, err := jobRepo.GetByID(ctx, oldJobID); !errors.Is(err, jobs.ErrNotFound) {
		t.Fatalf("expired job %s err = %v, want ErrNotFound", oldJobID, err)
	}
	var oldOccurrences int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, oldSchedule.ID).Scan(&oldOccurrences); err != nil {
		t.Fatalf("count old occurrences: %v", err)
	}
	if oldOccurrences != 0 {
		t.Fatalf("old schedule occurrences = %d, want 0 after job cleanup", oldOccurrences)
	}
	if _, err := jobRepo.GetByID(ctx, freshJobID); err != nil {
		t.Fatalf("fresh job should remain: %v", err)
	}
	var freshOccurrences int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM scheduled_occurrences WHERE schedule_id = $1`, freshSchedule.ID).Scan(&freshOccurrences); err != nil {
		t.Fatalf("count fresh occurrences: %v", err)
	}
	if freshOccurrences != 1 {
		t.Fatalf("fresh schedule occurrences = %d, want 1", freshOccurrences)
	}
	if _, err := repo.GetForProject(ctx, projectID, oldSchedule.ID); err != nil {
		t.Fatalf("schedule should remain after job cleanup: %v", err)
	}
}

func TestProcessDueHighVolumeBoundedBatches(t *testing.T) {
	pool, ctx := openTestPool(t)
	projectID := createProject(t, ctx, pool)
	repo := newTestRepository(pool)
	now := time.Now().UTC().Truncate(time.Second)

	const scheduleCount = 12
	queueName := fmt.Sprintf("sched-volume-%d", time.Now().UnixNano())
	for i := 0; i < scheduleCount; i++ {
		s, err := repo.Create(ctx, schedule.CreateInput{
			ProjectID: projectID,
			Cron:      "* * * * *",
			Queue:     queueName,
			TaskName:  "noop",
			Payload:   json.RawMessage(`{"batch":true}`),
		})
		if err != nil {
			t.Fatalf("create schedule %d: %v", i, err)
		}
		if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, s.ID, now.Add(-time.Minute)); err != nil {
			t.Fatalf("make schedule %d due: %v", i, err)
		}
	}

	const batchLimit = 5
	totalCreated := 0
	ticks := 0
	for {
		result, err := repo.ProcessDue(ctx, now, batchLimit)
		if err != nil {
			t.Fatalf("ProcessDue tick %d: %v", ticks, err)
		}
		if len(result.Failures) != 0 {
			t.Fatalf("tick %d failures = %+v", ticks, result.Failures)
		}
		if result.Created > batchLimit {
			t.Fatalf("tick %d created %d, exceeds limit %d", ticks, result.Created, batchLimit)
		}
		ticks++
		totalCreated += result.Created
		if result.Created == 0 && result.Skipped == 0 {
			break
		}
		if ticks > scheduleCount+2 {
			t.Fatalf("scheduler did not drain due schedules after %d ticks", ticks)
		}
	}
	if totalCreated != scheduleCount {
		t.Fatalf("total created = %d, want %d", totalCreated, scheduleCount)
	}
	if ticks < 3 {
		t.Fatalf("ticks = %d, want at least 3 with batch limit %d", ticks, batchLimit)
	}

	var occurrences, jobCount, outboxCount int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM scheduled_occurrences so
		JOIN schedules s ON s.id = so.schedule_id
		WHERE s.project_id = $1
	`, projectID).Scan(&occurrences); err != nil {
		t.Fatalf("count occurrences: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM jobs WHERE project_id = $1 AND task_name = 'noop'
	`, projectID).Scan(&jobCount); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM outbox_events o JOIN jobs j ON j.id = o.job_id
		WHERE j.project_id = $1
	`, projectID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if occurrences != scheduleCount || jobCount != scheduleCount || outboxCount != scheduleCount {
		t.Fatalf("occurrences=%d jobs=%d outbox=%d, want %d each", occurrences, jobCount, outboxCount, scheduleCount)
	}

	again, err := repo.ProcessDue(ctx, now, batchLimit)
	if err != nil {
		t.Fatalf("second pass ProcessDue: %v", err)
	}
	if again.Created != 0 || again.Skipped != 0 || len(again.Failures) != 0 {
		t.Fatalf("second pass = %+v, want no work", again)
	}
}
