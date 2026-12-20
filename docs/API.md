# Relay HTTP API

Base URL for local development: `http://localhost:8080`

Current API version prefix: `/v1`

> Phase 4 status: all `/v1` endpoints require a project API key (Bearer
> authentication) and are scoped to the key's project. The machine-readable
> contract is [OpenAPI 3.1](openapi.yaml). Jobs can be created with delayed
> scheduling and idempotency keys, retrieved, listed, canceled, and
> inspected with attempt history; queue configuration is available via
> `/v1/queues/{name}`; API keys are managed via `/v1/auth/api-keys`.
> Provisioning uses bootstrap-guarded `/v1/admin/*` endpoints. Worker
> control endpoints are not implemented yet.

## Conventions

-   Request and response bodies use JSON.
-   Timestamps are RFC 3339 / ISO 8601 values.
-   Job identifiers are UUIDs.
-   The API currently returns plain text from health endpoints and JSON
    from job endpoints.
-   Maximum request body size for job creation is 1 MiB.
-   Every response includes an `X-Request-ID` header (echoed if a valid
    header is provided, otherwise generated).
-   All `/v1` endpoints (except admin provisioning, which uses the
    bootstrap token) require `Authorization: Bearer <api_key>`. Missing,
    invalid, revoked, or expired keys return `401 {"error":"unauthorized"}`.
    Resources owned by another project return `404`.
-   API keys are `rl_live_...` random secrets; only their SHA-256 hashes
    are stored. The plaintext is returned exactly once at creation or
    rotation. Never log keys.
-   Rate limiting: fixed-window limits per client IP (pre-auth) and per
    project (post-auth), enforced atomically in Redis across API
    instances. Responses carry `X-RateLimit-Limit`,
    `X-RateLimit-Remaining`, and `X-RateLimit-Reset` (unix seconds);
    exceeded limits return `429 {"error":"rate limit exceeded","code":"rate_limited"}`
    with `Retry-After`. A fixed window can admit up to 2x the limit across
    a window boundary. Redis failures fail open (logged).
-   Project quotas (active jobs = pending+scheduled+processing, queues,
    API keys) are enforced atomically in PostgreSQL. Exceeding one returns
    `429 {"error":"project quota exceeded: ...","code":"quota_exceeded"}`.
    Idempotent job replays return the existing job even at quota.
-   Error responses from `/v1/*` endpoints return JSON in the form
    `{"error": "message"}`.

## Health

### `GET /healthz`

Indicates that the HTTP process is running.

Successful response:

``` http
HTTP/1.1 200 OK

OK
```

This endpoint does not prove that PostgreSQL is available.

### `GET /readyz`

Checks PostgreSQL connectivity.

Successful response:

``` http
HTTP/1.1 200 OK

READY
```

If PostgreSQL is unavailable, the endpoint returns
`503 Service Unavailable` with body `NOT READY`.

## Create a job

### `POST /v1/jobs`

Creates a job and its queue record if the queue does not already exist.

Request:

``` json
{
  "queue": "emails",
  "task_name": "send_welcome_email",
  "payload": {
    "email": "developer@example.com",
    "name": "Developer"
  },
  "priority": 5,
  "max_attempts": 3,
  "scheduled_at": "2026-12-20T12:00:00Z",
  "idempotency_key": "send-welcome-123"
}
```

  Field            Type           Required Rules
  ---------------- ------------ ---------- -----------------------------------
  `queue`          string              Yes Non-empty, max 100 chars, no control characters
  `task_name`      string              Yes Non-empty, max 255 chars, no control characters
  `payload`        JSON value          Yes Valid non-null JSON (no `\u0000` characters)
  `priority`       integer              No 0--10; defaults to 0
  `max_attempts`   integer              No 1--20; defaults to 3 when omitted
  `scheduled_at`   RFC 3339 timestamp   No Future time creates a `scheduled` job; past/current times are treated as immediate
  `idempotency_key` string              No Non-empty, max 255 chars, no control characters; unique across jobs

Explicitly passing `"max_attempts": 0` returns `400 Bad Request`. A JSON
object is recommended for `payload`, although the current validation
accepts any non-null valid JSON value without `\u0000` (which PostgreSQL
`JSONB` rejects). Top-level request bodies must be a single JSON object.

Idempotency semantics:

-   The first request with a given `idempotency_key` creates a job and
    returns `201 Created`.
-   Repeating the same request (same queue, task name, payload, priority,
    max attempts, and effective schedule) with the same key returns the
    existing job with `200 OK` and does not create another job or outbox
    event.
-   Reusing the key with different job fields returns `409 Conflict`.
-   Keys are scoped globally in the current single-tenant implementation.

Successful response: `201 Created` for a newly created job, or `200 OK`
when an identical idempotent request replays an existing job.

``` json
{
  "id": "00000000-0000-4000-8000-000000000001",
  "queue": "emails",
  "task_name": "send_welcome_email",
  "payload": {
    "email": "developer@example.com",
    "name": "Developer"
  },
  "status": "pending",
  "priority": 5,
  "attempts": 0,
  "max_attempts": 3,
  "scheduled_at": "2026-12-20T12:00:00Z",
  "idempotency_key": "send-welcome-123",
  "created_at": "2026-12-20T10:00:00Z",
  "updated_at": "2026-12-20T10:00:00Z"
}
```

The ID and timestamps above are illustrative. `scheduled_at` and
`idempotency_key` are omitted when unset.

Possible errors:

  -----------------------------------------------------------------------
  Status                              Meaning
  ----------------------------------- -----------------------------------
  `400 Bad Request`                   Invalid JSON, unknown fields,
                                      invalid values, or oversized body

  `400 Bad Request`                   Invalid `scheduled_at` timestamp or
                                      idempotency key

  `404 Not Found`                   Unknown route

  `405 Method Not Allowed`            Unsupported HTTP method

  `409 Conflict`                      Idempotency key was already used
                                      with a different request

  `500 Internal Server Error`         Job could not be persisted
  -----------------------------------------------------------------------

## Retrieve a job

### `GET /v1/jobs/{id}`

Returns a job by UUID using the same JSON representation as
`POST /v1/jobs`. `status` may be `pending`, `scheduled`, `processing`,
`completed`, `dead`, or `canceled`, and `attempts` reflects the number of execution
attempts started. Jobs that exhaust retries or fail permanently remain in
the dead-letter state as `dead`; failure details are available through
the attempts endpoint.

Example:

``` bash
curl http://localhost:8080/v1/jobs/00000000-0000-4000-8000-000000000001
```

Possible responses:

  Status                        Meaning
  ----------------------------- ----------------------------
  `200 OK`                      Job found
  `400 Bad Request`             ID is not a valid UUID
  `404 Not Found`               No job exists with that ID
  `500 Internal Server Error`   Unexpected database error

## List jobs

### `GET /v1/jobs`

Returns jobs ordered by newest first (`created_at DESC, id DESC`) with
optional queue/status filters and pagination.

Query parameters:

  Parameter   Type     Default   Rules
  ----------- -------- --------- -------------------------------------------
  `queue`     string   none      Optional queue name filter
  `status`    string   none      One of `pending`, `scheduled`, `processing`, `completed`, `dead`, `canceled`
  `limit`     integer  50        1--100
  `offset`    integer  0         Non-negative integer

Successful response: `200 OK`

``` json
{
  "jobs": [
    {
      "id": "00000000-0000-4000-8000-000000000001",
      "queue": "emails",
      "task_name": "send_welcome_email",
      "payload": {"email": "developer@example.com"},
      "status": "dead",
      "priority": 5,
      "attempts": 3,
      "max_attempts": 3,
      "created_at": "2026-12-20T10:00:00Z",
      "updated_at": "2026-12-20T10:05:00Z"
    }
  ],
  "limit": 50,
  "offset": 0
}
```

Possible responses:

  Status                        Meaning
  ----------------------------- --------------------------------------------
  `200 OK`                      Jobs returned (empty array when none match)
  `400 Bad Request`             Invalid queue, status, limit, or offset
  `500 Internal Server Error`   Unexpected database error

## List job attempts

### `GET /v1/jobs/{id}/attempts`

Returns the durable execution attempt history for a job in ascending
attempt order. Failed attempts include `error_message`; expired leases
are recorded as failed attempts with an explanatory message.

Successful response: `200 OK`

``` json
{
  "attempts": [
    {
      "attempt_number": 1,
      "status": "failed",
      "error_message": "temporary dependency outage",
      "started_at": "2026-12-20T10:00:01Z",
      "finished_at": "2026-12-20T10:00:02Z",
      "created_at": "2026-12-20T10:00:01Z"
    }
  ]
}
```

Possible responses:

  Status                        Meaning
  ----------------------------- --------------------------------------------
  `200 OK`                      Attempt history returned
  `400 Bad Request`             ID is not a valid UUID
  `404 Not Found`               No job exists with that ID
  `500 Internal Server Error`   Unexpected database error


## Cancel a job

### `POST /v1/jobs/{id}/cancel`

Cancels a job. Cancellation cannot reverse external side effects a handler
has already performed; handlers receive context cancellation and should
stop cooperatively.

  Current status     Result
  ------------------ ------------------------------------------------------
  `pending`          Canceled immediately; queued messages are harmless
  `scheduled`        Canceled immediately; the job is never promoted
  `processing`       Active attempt marked `canceled`; worker cancels the
                     handler context. A handler that ignores cancellation
                     cannot overwrite the canceled state with its outcome.
  `canceled`         Idempotent `200 OK` with the existing job
  `completed`/`dead`/`failed`  `409 Conflict`

Successful response: `200 OK` with the job (`status: "canceled"`,
`canceled_at` and `finished_at` set).

Possible responses:

  Status                        Meaning
  ----------------------------- --------------------------------------------
  `200 OK`                      Job canceled (or already canceled)
  `400 Bad Request`             ID is not a valid UUID
  `404 Not Found`               No job exists with that ID
  `409 Conflict`                Job is in a terminal state
  `500 Internal Server Error`   Unexpected database error

## Queue configuration

### `GET /v1/queues/{name}`

Returns the configuration for a queue. Unset fields are omitted and fall
back to worker-global defaults.

### `PUT /v1/queues/{name}`

Replaces queue configuration wholesale (absent or `null` fields clear the
setting) and creates the queue when it does not exist yet.

Fields:

  Field                 Type     Rules
  --------------------- -------- -------------------------------------------
  `max_concurrency`     integer  1--10000 across all workers; unset = unlimited
  `default_max_attempts` integer 1--20; used only when a job omits `max_attempts`
  `retry_base_delay`    string   Positive Go duration, e.g. `"200ms"`
  `retry_max_delay`     string   Positive Go duration, >= retry_base_delay

Explicit per-job `max_attempts` always overrides `default_max_attempts`.
Queue concurrency slots are held by actively processing jobs and are
released on completion, failure, cancellation, or lease expiry. When the
limit is reached, workers leave messages pending instead of executing or
acknowledging them.


## API key management

### `POST /v1/auth/api-keys`

Creates a key for the caller's project. Response `201` includes the
plaintext `api_key` **only once**.

### `GET /v1/auth/api-keys`

Lists key metadata (id, name, prefix, timestamps) — never plaintext or hashes.

### `POST /v1/auth/api-keys/{id}/revoke`

Revokes a key in the caller's project (`200 {"id": ..., "revoked": true}`).

### `POST /v1/auth/api-keys/{id}/rotate`

Atomically creates a replacement key and revokes the old one in a single
transaction; failure leaves the old key valid. Returns the replacement
plaintext once (`201`). Rotating an already-revoked key returns `409`.

## Admin provisioning (bootstrap token)

These routes require the server-side bootstrap token
(`Authorization: Bearer <RELAY_BOOTSTRAP_TOKEN>`, constant-time compared)
and return `404` when no bootstrap token is configured. Project API keys
cannot access them.

### `POST /v1/admin/projects`

Creates a project: `{"name": "acme"}` → `201`. Duplicate names return `409`.

### `POST /v1/admin/projects/{id}/api-keys`

Creates a project's first API key; plaintext returned once (`201`).

## Current limitations

-   No idempotency HTTP header handling; the key is submitted in the JSON
    request body.
-   No worker inspection endpoint (queue configuration is available).
-   Task handlers are registered in the worker process, not through the API.
-   No per-key scopes (all keys in a project are equally privileged).
-   The OpenAPI specification is hand-maintained and contract-tested; it
    is not code-generated from handlers.

These are implementation gaps, not implied API guarantees. Update this
document whenever endpoint behaviour changes.
