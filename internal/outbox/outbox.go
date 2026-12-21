package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const EventJobDispatch = "job.dispatch"

type JobDispatchEvent struct {
	JobID         string `json:"job_id"`
	CorrelationID string `json:"correlation_id,omitempty"`
}

// InsertDispatchEvent records a pending dispatch event derived from the
// authoritative job row, so correlation metadata cannot drift from the job.
func InsertDispatchEvent(ctx context.Context, tx pgx.Tx, jobID string) error {
	var correlationID string
	if err := tx.QueryRow(ctx, `SELECT correlation_id FROM jobs WHERE id = $1`, jobID).Scan(&correlationID); err != nil {
		return fmt.Errorf("load job correlation id: %w", err)
	}
	payload, err := json.Marshal(JobDispatchEvent{JobID: jobID, CorrelationID: correlationID})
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
