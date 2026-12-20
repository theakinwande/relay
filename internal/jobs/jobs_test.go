package jobs

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func intPtr(v int) *int {
	return &v
}

func TestCreateRequestValidate(t *testing.T) {
	tests := []struct {
		name    string
		req     CreateRequest
		want    CreateInput
		wantErr bool
	}{
		{
			name: "valid with defaults",
			req: CreateRequest{
				Queue:    " emails ",
				TaskName: " send_welcome ",
				Payload:  json.RawMessage(`{"email":"dev@example.com"}`),
			},
			want: CreateInput{
				Queue:       "emails",
				TaskName:    "send_welcome",
				Payload:     json.RawMessage(`{"email":"dev@example.com"}`),
				Priority:    0,
				MaxAttempts: DefaultMaxAttempts,
			},
		},
		{
			name: "valid with explicit limits",
			req: CreateRequest{
				Queue:       "default",
				TaskName:    "task",
				Payload:     json.RawMessage(`["item"]`),
				Priority:    intPtr(10),
				MaxAttempts: intPtr(20),
			},
			want: CreateInput{
				Queue:       "default",
				TaskName:    "task",
				Payload:     json.RawMessage(`["item"]`),
				Priority:    10,
				MaxAttempts: 20,
			},
		},
		{
			name: "valid explicit lower bounds and escaped backslash before u0000",
			req: CreateRequest{
				Queue:       strings.Repeat("é", MaxQueueLen),
				TaskName:    "task",
				Payload:     json.RawMessage(`{"text":"\\u0000"}`),
				Priority:    intPtr(0),
				MaxAttempts: intPtr(1),
			},
			want: CreateInput{
				Queue:       strings.Repeat("é", MaxQueueLen),
				TaskName:    "task",
				Payload:     json.RawMessage(`{"text":"\\u0000"}`),
				Priority:    0,
				MaxAttempts: 1,
			},
		},
		{
			name: "empty queue",
			req: CreateRequest{
				Queue:    "   ",
				TaskName: "task",
				Payload:  json.RawMessage(`{}`),
			},
			wantErr: true,
		},
		{
			name: "queue too long in runes",
			req: CreateRequest{
				Queue:    strings.Repeat("é", MaxQueueLen+1),
				TaskName: "task",
				Payload:  json.RawMessage(`{}`),
			},
			wantErr: true,
		},
		{
			name: "queue control character",
			req: CreateRequest{
				Queue:    "emails\nfake",
				TaskName: "task",
				Payload:  json.RawMessage(`{}`),
			},
			wantErr: true,
		},
		{
			name: "task name empty",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: "",
				Payload:  json.RawMessage(`{}`),
			},
			wantErr: true,
		},
		{
			name: "task name too long",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: strings.Repeat("t", MaxTaskNameLen+1),
				Payload:  json.RawMessage(`{}`),
			},
			wantErr: true,
		},
		{
			name: "task name control character",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: "send\temail",
				Payload:  json.RawMessage(`{}`),
			},
			wantErr: true,
		},
		{
			name: "missing payload",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: "send",
			},
			wantErr: true,
		},
		{
			name: "null payload",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: "send",
				Payload:  json.RawMessage(`null`),
			},
			wantErr: true,
		},
		{
			name: "invalid json payload",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: "send",
				Payload:  json.RawMessage(`{bad`),
			},
			wantErr: true,
		},
		{
			name: "payload with json null byte escape",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: "send",
				Payload:  json.RawMessage(`{"text":"bad\u0000value"}`),
			},
			wantErr: true,
		},
		{
			name: "priority below min",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: "send",
				Payload:  json.RawMessage(`{}`),
				Priority: intPtr(-1),
			},
			wantErr: true,
		},
		{
			name: "priority above max",
			req: CreateRequest{
				Queue:    "emails",
				TaskName: "send",
				Payload:  json.RawMessage(`{}`),
				Priority: intPtr(11),
			},
			wantErr: true,
		},
		{
			name: "explicit zero max_attempts",
			req: CreateRequest{
				Queue:       "emails",
				TaskName:    "send",
				Payload:     json.RawMessage(`{}`),
				MaxAttempts: intPtr(0),
			},
			wantErr: true,
		},
		{
			name: "max_attempts above max",
			req: CreateRequest{
				Queue:       "emails",
				TaskName:    "send",
				Payload:     json.RawMessage(`{}`),
				MaxAttempts: intPtr(21),
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.req.Validate()
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidInput) {
					t.Fatalf("err = %v, want ErrInvalidInput", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Queue != tc.want.Queue ||
				got.TaskName != tc.want.TaskName ||
				string(got.Payload) != string(tc.want.Payload) ||
				got.Priority != tc.want.Priority ||
				got.MaxAttempts != tc.want.MaxAttempts {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestIsValidUUID(t *testing.T) {
	tests := []struct {
		id   string
		want bool
	}{
		{"00000000-0000-4000-8000-000000000001", true},
		{"550E8400-E29B-41D4-A716-446655440000", true},
		{"", false},
		{"not-a-uuid", false},
		{"00000000-0000-4000-8000-00000000000", false},
		{"00000000-0000-4000-8000-00000000000g", false},
		{"00000000_0000_4000_8000_000000000001", false},
		{"00000000-0000-4000-8000-0000000000011", false},
	}

	for _, tc := range tests {
		if got := IsValidUUID(tc.id); got != tc.want {
			t.Errorf("IsValidUUID(%q) = %v, want %v", tc.id, got, tc.want)
		}
	}
}
