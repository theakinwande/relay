package jobs

import (
	"math"
	mathrand "math/rand/v2"
	"time"
)

type RetryPolicy struct {
	BaseDelay time.Duration
	MaxDelay  time.Duration
	// Jitter is a fraction in [0,1]. The returned delay is scaled by a
	// factor in [1-Jitter, 1+Jitter] and then clamped to [BaseDelay, MaxDelay].
	Jitter float64
	// Rand returns a value in [0,1). Nil uses a concurrency-safe global source.
	Rand func() float64
}

// Delay returns the exponential backoff delay after the given failed attempt,
// with optional jitter applied and clamped to the configured bounds.
func (p RetryPolicy) Delay(attempt int) time.Duration {
	if p.BaseDelay <= 0 {
		return 0
	}
	maxDelay := p.MaxDelay
	if maxDelay <= 0 || maxDelay < p.BaseDelay {
		maxDelay = p.BaseDelay
	}
	if attempt < 1 {
		attempt = 1
	}

	delay := p.BaseDelay
	for i := 1; i < attempt; i++ {
		if delay >= maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}
	if delay > maxDelay {
		delay = maxDelay
	}

	jitter := p.Jitter
	if jitter <= 0 {
		return delay
	}
	if jitter > 1 {
		jitter = 1
	}
	r := 0.5
	if p.Rand != nil {
		r = p.Rand()
	} else {
		r = mathrand.Float64()
	}
	if math.IsNaN(r) || r < 0 {
		r = 0
	}
	if r > 1 {
		r = 1
	}
	factor := 1 - jitter + 2*jitter*r
	jittered := time.Duration(float64(delay) * factor)
	if jittered < p.BaseDelay {
		return p.BaseDelay
	}
	if jittered > maxDelay {
		return maxDelay
	}
	return jittered
}

// WithQueueOverrides returns the policy merged with optional queue-level
// retry delays. Nil queue values fall back to this policy.
func (p RetryPolicy) WithQueueOverrides(baseDelayMs, maxDelayMs *int64) RetryPolicy {
	merged := p
	if baseDelayMs != nil && *baseDelayMs > 0 {
		merged.BaseDelay = time.Duration(*baseDelayMs) * time.Millisecond
	}
	if maxDelayMs != nil && *maxDelayMs > 0 {
		merged.MaxDelay = time.Duration(*maxDelayMs) * time.Millisecond
	}
	if merged.MaxDelay < merged.BaseDelay {
		merged.MaxDelay = merged.BaseDelay
	}
	return merged
}

type Attempt struct {
	AttemptNumber int        `json:"attempt_number"`
	Status        string     `json:"status"`
	ErrorMessage  *string    `json:"error_message"`
	StartedAt     time.Time  `json:"started_at"`
	FinishedAt    *time.Time `json:"finished_at"`
	CreatedAt     time.Time  `json:"created_at"`
}
