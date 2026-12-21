package schedule

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNormalizeCronAndNextRunUTC(t *testing.T) {
	valid := []string{
		"* * * * *",
		"*/5 0-6 * * 1-5",
		"0 12 * * *",
		"0 0 1 JAN MON",
		"@hourly",
		"@daily",
		"@every 15m",
	}
	for _, expr := range valid {
		got, err := NormalizeCron("  " + expr + "  ")
		if err != nil {
			t.Errorf("NormalizeCron(%q): %v", expr, err)
			continue
		}
		if got != expr {
			t.Errorf("NormalizeCron(%q) = %q, want trimmed expression", expr, got)
		}
	}

	invalid := []string{"", "   ", "* * * *", "61 * * * *", "not a cron", "* * * * * *", "bad\ncron", "@unknown"}
	for _, expr := range invalid {
		if _, err := NormalizeCron(expr); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("NormalizeCron(%q) error = %v, want ErrInvalidInput", expr, err)
		}
	}

	base := time.Date(2026, 12, 20, 11, 59, 30, 123456789, time.FixedZone("X", 3600))
	next, err := NextRun("0 12 * * *", base)
	if err != nil {
		t.Fatalf("NextRun: %v", err)
	}
	want := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	if !next.Equal(want) || next.Location() != time.UTC {
		t.Fatalf("NextRun(0 12 * * *) = %v, want %v UTC (input converted from non-UTC zone)", next, want)
	}
	if next.Nanosecond() != 0 || next.Second() != 0 {
		t.Fatalf("NextRun not truncated to whole seconds: %v", next)
	}

	every, err := NextRun("@every 1m", base)
	if err != nil {
		t.Fatalf("NextRun @every: %v", err)
	}
	if !every.After(base.UTC().Truncate(time.Second)) {
		t.Fatalf("@every next %v is not after base", every)
	}
	if every.Nanosecond() != 0 {
		t.Fatalf("@every next has subsecond precision: %v", every)
	}
}

func TestNormalizeCronRejectsTimezonePrefixes(t *testing.T) {
	invalid := []string{
		"TZ=UTC * * * * *",
		"TZ=America/New_York 0 9 * * *",
		"CRON_TZ=Asia/Tokyo 0 9 * * *",
		"cron_tz=Europe/London 0 9 * * *",
		"TZ=",
		"CRON_TZ=",
		"TZ=UTC",
	}
	for _, expr := range invalid {
		if _, err := NormalizeCron(expr); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("NormalizeCron(%q) error = %v, want ErrInvalidInput", expr, err)
		}
		if _, err := NextRun(expr, time.Now().UTC()); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("NextRun(%q) error = %v, want ErrInvalidInput", expr, err)
		}
	}
}

func TestNextRunIsAlwaysUTC(t *testing.T) {
	original := time.Local
	time.Local = time.FixedZone("NonUTC", 5*3600)
	t.Cleanup(func() { time.Local = original })

	base := time.Date(2026, 12, 20, 11, 59, 59, 0, time.UTC)
	next, err := NextRun("0 12 * * *", base)
	if err != nil {
		t.Fatalf("NextRun: %v", err)
	}
	want := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	if !next.Equal(want) || next.Location() != time.UTC {
		t.Fatalf("NextRun = %v, want %v UTC with non-UTC process timezone", next, want)
	}
}

func TestNormalizeCronLengthBoundary(t *testing.T) {
	if _, err := NormalizeCron(strings.Repeat("*", MaxCronLen+1)); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("overlong cron error = %v, want ErrInvalidInput", err)
	}
	if _, err := NormalizeCron(strings.Repeat(" ", MaxCronLen+1)); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("blank overlong cron error = %v, want ErrInvalidInput", err)
	}
}

func TestDeterministicKeys(t *testing.T) {
	at := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	id := "00000000-0000-4000-8000-000000000001"
	key1 := DeterministicIdempotencyKey(id, at)
	key2 := DeterministicIdempotencyKey(id, at.In(time.FixedZone("Y", 7200)))
	if key1 != key2 {
		t.Fatalf("idempotency key not timezone-stable: %q vs %q", key1, key2)
	}
	if len(key1) > 255 {
		t.Fatalf("idempotency key too long: %d", len(key1))
	}
	if corr := DeterministicCorrelationID(id, at); corr == "" || len(corr) > MaxCorrelationIDLen {
		t.Fatalf("correlation id invalid: %q", corr)
	}
}
