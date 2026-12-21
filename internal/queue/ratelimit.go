package queue

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// RateLimitResult describes one fixed-window rate-limit decision.
type RateLimitResult struct {
	Allowed   bool
	Limit     int
	Remaining int
	ResetUnix int64
	// RetryAfter is the time until the current window resets (>= 0).
	RetryAfter time.Duration
}

var rateLimitScript = `
local count = redis.call('INCR', KEYS[1])
local ttl = redis.call('PTTL', KEYS[1])
if ttl < 0 then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  ttl = tonumber(ARGV[2])
end
return {count, ttl}
`

// AllowRateLimit atomically increments the fixed-window counter for bucket
// and reports whether the request is within limit. One Lua script performs
// INCR + expiry so concurrent API instances cannot over-admit. bucket is a
// logical name (e.g. "project:<id>" or "ip:<addr>"); windowIdx is derived
// from the supplied window length, so buckets roll over aligned to epoch.
func (c *Client) AllowRateLimit(ctx context.Context, bucket string, limit int, window time.Duration) (RateLimitResult, error) {
	if limit <= 0 || window <= 0 {
		return RateLimitResult{Allowed: true, Limit: limit}, nil
	}
	now := time.Now()
	windowStart := now.Truncate(window)
	windowIdx := strconv.FormatInt(windowStart.Unix(), 10)
	key := "relay:ratelimit:" + bucket + ":" + windowIdx

	values, err := c.rdb.Eval(ctx, rateLimitScript, []string{key}, strconv.Itoa(limit), strconv.FormatInt(window.Milliseconds(), 10)).Slice()
	if err != nil {
		return RateLimitResult{}, fmt.Errorf("rate limit check: %w", err)
	}
	if len(values) != 2 {
		return RateLimitResult{}, fmt.Errorf("rate limit check: unexpected script reply")
	}
	count, _ := values[0].(int64)
	ttlMs, _ := values[1].(int64)
	if ttlMs < 0 {
		ttlMs = window.Milliseconds()
	}
	retryAfter := time.Duration(ttlMs) * time.Millisecond
	remaining := limit - int(count)
	if remaining < 0 {
		remaining = 0
	}
	return RateLimitResult{
		Allowed:    count <= int64(limit),
		Limit:      limit,
		Remaining:  remaining,
		ResetUnix:  windowStart.Add(window).Unix(),
		RetryAfter: retryAfter,
	}, nil
}

// PendingCount returns the number of pending entries in the consumer group.
func (c *Client) PendingCount(ctx context.Context) (int64, error) {
	pending, err := c.rdb.XPending(ctx, c.stream, c.group).Result()
	if err != nil {
		if strings.Contains(err.Error(), "NOGROUP") {
			return 0, nil
		}
		return 0, err
	}
	return pending.Count, nil
}

// HeartbeatCount returns the number of live worker heartbeat keys.
func (c *Client) HeartbeatCount(ctx context.Context) (int, error) {
	var count int
	iter := c.rdb.Scan(ctx, 0, "relay:workers:*", 100).Iterator()
	for iter.Next(ctx) {
		count++
	}
	if err := iter.Err(); err != nil {
		return 0, err
	}
	return count, nil
}
