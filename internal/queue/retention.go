package queue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultRetentionMaxEntries = 1000
	retentionLockSuffix        = ":retention:lock"
)

// StreamRetentionOptions controls one safe retention pass. MinAge keeps
// acknowledged history for at least that long. MaxEntries bounds how many
// stream entries one pass can delete. LockTTL, when positive, limits one pass
// per interval across worker replicas; zero disables the coordination lock.
type StreamRetentionOptions struct {
	MinAge     time.Duration
	MaxEntries int64
	LockTTL    time.Duration
}

// StreamRetentionResult reports the outcome of one retention pass. Skipped is
// true when no trim was attempted (lock held, no consumer group, required
// group missing, no eligible entries, or stream state unavailable), and Reason
// describes why. Boundary and Length are reported for both skipped and
// successful passes; Removed is always zero when Skipped is true.
type StreamRetentionResult struct {
	Skipped  bool
	Reason   string
	Boundary string
	Removed  int64
	Length   int64
}

// TrimStream deletes only stream entries that no existing consumer group can
// still need, that are older than MinAge, and that fall below the bounded
// batch size.
//
// Safety boundary: for every group, entries below last-delivered-id have
// already been delivered to it, and entries below the oldest pending ID are
// not awaiting acknowledgement. Such entries are either acknowledged or
// precede the group's starting position (for a group created at "$" or a later
// stream ID). The minimum of those values across all groups is therefore the
// oldest entry any group may still need. Undelivered entries always have IDs
// greater than last-delivered-id, pending entries sit at or above the oldest
// pending ID, and a delivered entry can only become pending by being read
// before this boundary was calculated, so no entry below the boundary can
// become required later.
//
// Boundary calculation and deletion run in one Lua script, so reads,
// acknowledgements, publications, and group changes cannot interleave between
// the check and the trim. The script also requires Relay's managed consumer
// group to exist: without it, trimming is skipped even if other groups remain.
// Additional groups are included when they currently exist, but they are not
// registered as durable required groups. New groups must be created at the
// current stream ID (or later); a group created at 0 after trimming cannot
// replay deleted history.
func (c *Client) TrimStream(ctx context.Context, opts StreamRetentionOptions) (StreamRetentionResult, error) {
	if opts.MaxEntries <= 0 {
		opts.MaxEntries = defaultRetentionMaxEntries
	}
	if opts.MinAge < 0 {
		opts.MinAge = 0
	}
	if opts.LockTTL > 0 {
		var tokenBytes [16]byte
		if _, err := rand.Read(tokenBytes[:]); err != nil {
			return StreamRetentionResult{}, fmt.Errorf("generate retention lock token: %w", err)
		}
		acquired, err := c.rdb.SetNX(ctx, c.stream+retentionLockSuffix, hex.EncodeToString(tokenBytes[:]), opts.LockTTL).Result()
		if err != nil {
			return StreamRetentionResult{}, fmt.Errorf("acquire stream retention lock: %w", err)
		}
		if !acquired {
			return StreamRetentionResult{Skipped: true, Reason: "retention lock held"}, nil
		}
	}

	raw, err := retentionScript.Run(ctx, c.rdb, []string{c.stream},
		time.Now().UnixMilli(), opts.MinAge.Milliseconds(), opts.MaxEntries, c.group).Result()
	if err != nil {
		return StreamRetentionResult{}, fmt.Errorf("trim stream %s: %w", c.stream, err)
	}
	return parseRetentionResult(raw)
}

// StreamLength returns the number of entries currently stored in the stream.
func (c *Client) StreamLength(ctx context.Context) (int64, error) {
	length, err := c.rdb.XLen(ctx, c.stream).Result()
	if err != nil {
		return 0, fmt.Errorf("stream length: %w", err)
	}
	return length, nil
}

func parseRetentionResult(raw any) (StreamRetentionResult, error) {
	values, ok := raw.([]any)
	if !ok || len(values) < 5 {
		return StreamRetentionResult{}, fmt.Errorf("unexpected stream retention reply %T", raw)
	}
	status, _ := values[0].(string)
	reason, _ := values[1].(string)
	boundary, _ := values[2].(string)
	removed, _ := values[3].(int64)
	length, _ := values[4].(int64)
	switch status {
	case "success":
		return StreamRetentionResult{Boundary: boundary, Removed: removed, Length: length}, nil
	case "skipped":
		return StreamRetentionResult{Skipped: true, Reason: reason, Boundary: boundary, Length: length}, nil
	default:
		return StreamRetentionResult{}, fmt.Errorf("unexpected stream retention status %q", status)
	}
}

// retentionScript computes the safe boundary across every consumer group and
// deletes at most ARGV[3] entries below it. XTRIM MINID is not used because an
// exact trim is unbounded and the LIMIT form is only valid for approximate
// trimming; XRANGE + XDEL is exact and bounded while still atomic.
//
// The boundary is exclusive. A group boundary (last-delivered-id or oldest
// pending ID) is kept because XRANGE ends at `(< boundary)`. MinAge is also
// converted to an exclusive boundary: IDs are millisecond-precision, so every
// entry through cutoff_ms (including every sequence at that millisecond) has
// age >= MinAge. Using cutoff_ms."-0" would wrongly exclude entries from that
// millisecond, including all entries when MinAge is zero and now is still in
// the same millisecond as publication. Instead use (cutoff_ms + 1)."-0",
// which is strictly greater than all eligible IDs at cutoff_ms and no
// greater than the first ID of the next millisecond.
var retentionScript = redis.NewScript(`
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local min_age_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local required_group = ARGV[4]

local function parse_id(id)
  local ms, seq = string.match(id, '^(%d+)-(%d+)$')
  return tonumber(ms), tonumber(seq)
end

local function id_less(a, b)
  local ams, aseq = parse_id(a)
  local bms, bseq = parse_id(b)
  if ams ~= bms then return ams < bms end
  return aseq < bseq
end

local groups = redis.pcall('XINFO', 'GROUPS', key)
if type(groups) == 'table' and groups.err then
  return {'skipped', 'stream unavailable', '0-0', 0, 0}
end
if #groups == 0 then
  return {'skipped', 'no consumer groups', '0-0', 0, redis.call('XLEN', key)}
end

local function group_field(group, want)
  for i = 1, #group, 2 do
    if group[i] == want then return group[i + 1] end
  end
  return nil
end

-- Relay's managed group is required even if other groups still exist. A
-- missing required group cannot be inferred from the remaining groups.
local required_present = false
for i = 1, #groups do
  if group_field(groups[i], 'name') == required_group then
    required_present = true
    break
  end
end
if not required_present then
  return {'skipped', 'required consumer group missing', '0-0', 0, redis.call('XLEN', key)}
end

local boundary = nil
for i = 1, #groups do
  local group = groups[i]
  -- XINFO GROUPS replies with alternating field names and values.
  local name = group_field(group, 'name')
  local pending = tonumber(group_field(group, 'pending'))
  local candidate = group_field(group, 'last-delivered-id')
  if not name or not candidate then
    return {'skipped', 'group state unavailable', '0-0', 0, redis.call('XLEN', key)}
  end
  if pending and pending > 0 then
    local summary = redis.pcall('XPENDING', key, name)
    if type(summary) == 'table' and summary.err then
      return {'skipped', 'pending state unavailable', '0-0', 0, redis.call('XLEN', key)}
    end
    local oldest = summary[2]
    if not oldest then
      return {'skipped', 'pending state unavailable', '0-0', 0, redis.call('XLEN', key)}
    end
    if id_less(oldest, candidate) then candidate = oldest end
  end
  if boundary == nil or id_less(candidate, boundary) then boundary = candidate end
end

if boundary == nil then
  return {'skipped', 'no boundary', '0-0', 0, redis.call('XLEN', key)}
end
local cutoff_ms = now_ms - min_age_ms
if cutoff_ms < 0 then
  return {'skipped', 'no eligible entries', '0-0', 0, redis.call('XLEN', key)}
end
-- Exclusive endpoint for IDs whose millisecond is <= cutoff_ms.
local cutoff = string.format('%.0f', cutoff_ms + 1) .. '-0'
if id_less(cutoff, boundary) then boundary = cutoff end
if boundary == '0-0' then
  return {'skipped', 'no eligible entries', boundary, 0, redis.call('XLEN', key)}
end

local entries = redis.call('XRANGE', key, '-', '(' .. boundary, 'COUNT', limit)
if #entries == 0 then
  return {'skipped', 'no eligible entries', boundary, 0, redis.call('XLEN', key)}
end
local removed = 0
for i = 1, #entries do
  removed = removed + redis.call('XDEL', key, entries[i][1])
end
return {'success', '', boundary, removed, redis.call('XLEN', key)}
`)
