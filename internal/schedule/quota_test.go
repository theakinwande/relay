package schedule

import (
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestResolveMaxSchedules(t *testing.T) {
	override := func(v int32) pgtype.Int4 { return pgtype.Int4{Int32: v, Valid: true} }

	tests := []struct {
		name     string
		global   int
		override pgtype.Int4
		want     int
	}{
		{"no override inherits unlimited default", 0, pgtype.Int4{}, 0},
		{"no override inherits global cap", 5, pgtype.Int4{}, 5},
		{"positive override wins", 5, override(3), 3},
		{"positive override enables cap under unlimited default", 0, override(2), 2},
		{"zero override does not disable global cap", 5, override(0), 5},
		{"zero override stays unlimited under unlimited default", 0, override(0), 0},
		{"negative override is ignored", 5, override(-1), 5},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveMaxSchedules(tc.global, tc.override); got != tc.want {
				t.Fatalf("resolveMaxSchedules(%d, %+v) = %d, want %d", tc.global, tc.override, got, tc.want)
			}
		})
	}
}
