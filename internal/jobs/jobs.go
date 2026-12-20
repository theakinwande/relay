package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	MaxQueueLen        = 100
	MaxTaskNameLen     = 255
	MinPriority        = 0
	MaxPriority        = 10
	MinAttempts        = 1
	MaxAttempts        = 20
	DefaultMaxAttempts = 3
)

var (
	ErrNotFound     = errors.New("job not found")
	ErrInvalidInput = errors.New("invalid job input")
)

type Status string

const (
	StatusPending    Status = "pending"
	StatusScheduled  Status = "scheduled"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	StatusDead       Status = "dead"
)

type Job struct {
	ID          string          `json:"id"`
	Queue       string          `json:"queue"`
	TaskName    string          `json:"task_name"`
	Payload     json.RawMessage `json:"payload"`
	Status      Status          `json:"status"`
	Priority    int             `json:"priority"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// CreateRequest represents the raw JSON payload accepted by POST /v1/jobs.
// Priority and MaxAttempts use pointers so omitted fields can be distinguished from explicit zero values.
type CreateRequest struct {
	Queue       string          `json:"queue"`
	TaskName    string          `json:"task_name"`
	Payload     json.RawMessage `json:"payload"`
	Priority    *int            `json:"priority"`
	MaxAttempts *int            `json:"max_attempts"`
}

type CreateInput struct {
	Queue       string
	TaskName    string
	Payload     json.RawMessage
	Priority    int
	MaxAttempts int
}

func (r CreateRequest) Validate() (CreateInput, error) {
	queue := strings.TrimSpace(r.Queue)
	if queue == "" || utf8.RuneCountInString(queue) > MaxQueueLen {
		return CreateInput{}, fmt.Errorf("%w: queue must be between 1 and %d characters", ErrInvalidInput, MaxQueueLen)
	}
	if hasControlChar(queue) {
		return CreateInput{}, fmt.Errorf("%w: queue must not contain control characters", ErrInvalidInput)
	}

	taskName := strings.TrimSpace(r.TaskName)
	if taskName == "" || utf8.RuneCountInString(taskName) > MaxTaskNameLen {
		return CreateInput{}, fmt.Errorf("%w: task_name must be between 1 and %d characters", ErrInvalidInput, MaxTaskNameLen)
	}
	if hasControlChar(taskName) {
		return CreateInput{}, fmt.Errorf("%w: task_name must not contain control characters", ErrInvalidInput)
	}

	payload := bytes.TrimSpace(r.Payload)
	if len(payload) == 0 || bytes.Equal(payload, []byte("null")) {
		return CreateInput{}, fmt.Errorf("%w: payload is required and cannot be null", ErrInvalidInput)
	}
	if !json.Valid(payload) {
		return CreateInput{}, fmt.Errorf("%w: payload must be valid JSON", ErrInvalidInput)
	}
	if containsJSONNullByte(payload) {
		return CreateInput{}, fmt.Errorf("%w: payload must not contain null characters (\\u0000)", ErrInvalidInput)
	}

	priority := 0
	if r.Priority != nil {
		if *r.Priority < MinPriority || *r.Priority > MaxPriority {
			return CreateInput{}, fmt.Errorf("%w: priority must be between %d and %d", ErrInvalidInput, MinPriority, MaxPriority)
		}
		priority = *r.Priority
	}

	maxAttempts := DefaultMaxAttempts
	if r.MaxAttempts != nil {
		if *r.MaxAttempts < MinAttempts || *r.MaxAttempts > MaxAttempts {
			return CreateInput{}, fmt.Errorf("%w: max_attempts must be between %d and %d", ErrInvalidInput, MinAttempts, MaxAttempts)
		}
		maxAttempts = *r.MaxAttempts
	}

	return CreateInput{
		Queue:       queue,
		TaskName:    taskName,
		Payload:     payload,
		Priority:    priority,
		MaxAttempts: maxAttempts,
	}, nil
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

// containsJSONNullByte detects unescaped \x00 or \u0000 escapes rejected by PostgreSQL JSONB.
// Escaped backslashes (\\u0000) are preserved because they represent literal text.
func containsJSONNullByte(payload []byte) bool {
	for i := 0; i < len(payload); i++ {
		if payload[i] == 0 {
			return true
		}
		if payload[i] == '\\' {
			if i+1 < len(payload) && payload[i+1] == '\\' {
				i++
				continue
			}
			if i+6 <= len(payload) && bytes.EqualFold(payload[i:i+6], []byte(`\u0000`)) {
				return true
			}
		}
	}
	return false
}

// IsValidUUID validates standard 8-4-4-4-12 hexadecimal UUID strings.
func IsValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
			if !isHex {
				return false
			}
		}
	}
	return true
}
