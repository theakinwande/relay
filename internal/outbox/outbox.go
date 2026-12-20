package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const EventJobDispatch = "job.dispatch"

type JobDispatchEvent struct {
	JobID string `json:"job_id"`
}

func InsertDispatchEvent(ctx context.Context, tx pgx.Tx, jobID string) error {
	payload, err := json.Marshal(JobDispatchEvent{JobID: jobID})
	if err != nil {
		return fmt.Errorf("marshal dispatch event: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events (job_id, event_type, payload)
		VALUES ($1, $2, $3)
		ON CONFLICT (job_id) WHERE published_at IS NULL AND event_type = 'job.dispatch' DO NOTHING
	`, jobID, EventJobDispatch, payload); err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}
