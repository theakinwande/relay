package jobs

import (
	"testing"
	"time"
)

func TestRetryPolicyDelay(t *testing.T) {
	policy := RetryPolicy{BaseDelay: 100 * time.Millisecond, MaxDelay: 500 * time.Millisecond}
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 400 * time.Millisecond},
		{4, 500 * time.Millisecond},
		{5, 500 * time.Millisecond},
		{0, 100 * time.Millisecond},
	}
	for _, tc := range tests {
		if got := policy.Delay(tc.attempt); got != tc.want {
			t.Errorf("Delay(%d) = %v, want %v", tc.attempt, got, tc.want)
		}
	}

	noRetry := RetryPolicy{}
	if got := noRetry.Delay(3); got != 0 {
		t.Errorf("zero policy Delay(3) = %v, want 0", got)
	}

	single := RetryPolicy{BaseDelay: 50 * time.Millisecond}
	if got := single.Delay(4); got != 50*time.Millisecond {
		t.Errorf("single delay policy Delay(4) = %v, want 50ms", got)
	}
}

func TestRetryPolicyJitterDeterministicAndBounded(t *testing.T) {
	mk := func(randVal float64) RetryPolicy {
		return RetryPolicy{
			BaseDelay: 100 * time.Millisecond,
			MaxDelay:  500 * time.Millisecond,
			Jitter:    0.5,
			Rand:      func() float64 { return randVal },
		}
	}
	// Attempt 2 base delay is 200ms. Jitter 0.5 scales by [0.5, 1.5] but the
	// result is clamped to [100ms, 500ms].
	if got := mk(0).Delay(2); got != 100*time.Millisecond {
		t.Errorf("Delay(2) rand=0 = %v, want clamped base 100ms", got)
	}
	if got := mk(0.5).Delay(2); got != 200*time.Millisecond {
		t.Errorf("Delay(2) rand=0.5 = %v, want 200ms", got)
	}
	if got := mk(1).Delay(2); got != 300*time.Millisecond {
		t.Errorf("Delay(2) rand=1 = %v, want 300ms", got)
	}
	// Clamped at max.
	if got := mk(1).Delay(10); got != 500*time.Millisecond {
		t.Errorf("Delay(10) rand=1 = %v, want clamped max 500ms", got)
	}
	// Jitter disabled is deterministic regardless of Rand.
	p := RetryPolicy{BaseDelay: 100 * time.Millisecond, MaxDelay: 500 * time.Millisecond, Rand: func() float64 { return 0.99 }}
	if got := p.Delay(2); got != 200*time.Millisecond {
		t.Errorf("no-jitter Delay(2) = %v, want 200ms", got)
	}
	// Different random values spread retries.
	if mk(0.1).Delay(3) == mk(0.9).Delay(3) {
		t.Error("expected jitter to spread attempt 3 delays")
	}
	// Out-of-range Rand values are clamped, never escaping bounds.
	for _, r := range []float64{-1, 0, 0.25, 0.75, 1, 2} {
		d := mk(r).Delay(3)
		if d < 100*time.Millisecond || d > 500*time.Millisecond {
			t.Errorf("Delay(3) rand=%v = %v, out of [100ms,500ms]", r, d)
		}
	}
}

func TestRetryPolicyWithQueueOverrides(t *testing.T) {
	base := RetryPolicy{BaseDelay: time.Second, MaxDelay: 5 * time.Minute, Jitter: 0.2}
	b, m := int64(200), int64(5000)
	merged := base.WithQueueOverrides(&b, &m)
	if merged.BaseDelay != 200*time.Millisecond || merged.MaxDelay != 5*time.Second || merged.Jitter != 0.2 {
		t.Fatalf("merged = %+v", merged)
	}
	if got := base.WithQueueOverrides(nil, nil); got.BaseDelay != time.Second || got.MaxDelay != 5*time.Minute {
		t.Fatalf("nil overrides changed policy: %+v", got)
	}
	// Max below base collapses to base.
	small := int64(50)
	if got := base.WithQueueOverrides(&b, &small).MaxDelay; got != 200*time.Millisecond {
		t.Fatalf("max<base merged MaxDelay = %v, want 200ms", got)
	}
}
