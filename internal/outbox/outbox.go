package outbox

const EventJobDispatch = "job.dispatch"

type JobDispatchEvent struct {
	JobID string `json:"job_id"`
}
