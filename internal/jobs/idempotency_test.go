package jobs

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsIdempotencyViolationUsesProjectScopedIndex(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "active project-scoped unique index",
			err:  &pgconn.PgError{Code: "23505", ConstraintName: "idx_jobs_project_idempotency_key"},
			want: true,
		},
		{
			name: "wrapped active project-scoped unique index",
			err:  fmt.Errorf("insert job: %w", &pgconn.PgError{Code: "23505", ConstraintName: "idx_jobs_project_idempotency_key"}),
			want: true,
		},
		{
			name: "stale global index name",
			err:  &pgconn.PgError{Code: "23505", ConstraintName: "idx_jobs_idempotency_key"},
			want: false,
		},
		{
			name: "unrelated unique violation",
			err:  &pgconn.PgError{Code: "23505", ConstraintName: "jobs_pkey"},
			want: false,
		},
		{
			name: "foreign key violation",
			err:  &pgconn.PgError{Code: "23503", ConstraintName: "idx_jobs_project_idempotency_key"},
			want: false,
		},
		{
			name: "non-PostgreSQL error",
			err:  errors.New("duplicate key"),
			want: false,
		},
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isIdempotencyViolation(tc.err); got != tc.want {
				t.Fatalf("isIdempotencyViolation(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
