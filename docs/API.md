# Relay HTTP API

Base URL for local development: `http://localhost:8080`

Current API version prefix: `/v1`

> Phase 2 status: the HTTP contract remains the Phase 1 job submission
> and retrieval API. Submitted jobs are dispatched through the
> transactional outbox to Redis Streams and executed by worker processes.
> Authentication, listing, cancellation, and worker control endpoints are
> not implemented yet.

## Conventions

-   Request and response bodies use JSON.
-   Timestamps are RFC 3339 / ISO 8601 values.
-   Job identifiers are UUIDs.
-   The API currently returns plain text from health endpoints and JSON
    from job endpoints.
-   Maximum request body size for job creation is 1 MiB.
-   Every response includes an `X-Request-ID` header (echoed if a valid
    header is provided, otherwise generated).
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
  "max_attempts": 3
}
```

  Field            Type           Required Rules
  ---------------- ------------ ---------- -----------------------------------
  `queue`          string              Yes Non-empty, max 100 chars, no control characters
  `task_name`      string              Yes Non-empty, max 255 chars, no control characters
  `payload`        JSON value          Yes Valid non-null JSON (no `\u0000` characters)
  `priority`       integer              No 0--10; defaults to 0
  `max_attempts`   integer              No 1--20; defaults to 3 when omitted

Explicitly passing `"max_attempts": 0` returns `400 Bad Request`. A JSON
object is recommended for `payload`, although the current validation
accepts any non-null valid JSON value without `\u0000` (which PostgreSQL
`JSONB` rejects). Top-level request bodies must be a single JSON object.

Successful response: `201 Created`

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
  "created_at": "2026-12-20T10:00:00Z",
  "updated_at": "2026-12-20T10:00:00Z"
}
```

The ID and timestamps above are illustrative.

Possible errors:

  -----------------------------------------------------------------------
  Status                              Meaning
  ----------------------------------- -----------------------------------
  `400 Bad Request`                   Invalid JSON, unknown fields,
                                      invalid values, or oversized body

  `404 Not Found`                   Unknown route

  `405 Method Not Allowed`            Unsupported HTTP method

  `500 Internal Server Error`         Job could not be persisted
  -----------------------------------------------------------------------

## Retrieve a job

### `GET /v1/jobs/{id}`

Returns a job by UUID using the same JSON representation as
`POST /v1/jobs`. While the worker is running, `status` may be `pending`,
`processing`, `completed`, or `dead`, and `attempts` reflects the number
of execution attempts started.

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

## Current limitations

-   No authentication or project isolation.
-   No pagination or job listing endpoint.
-   No idempotency request header handling yet.
-   No queue filtering or queue management endpoints.
-   No cancellation endpoint.
-   No endpoint to inspect workers, attempts, or queues.
-   Task handlers are registered in the worker process, not through the API.
-   No rate limiting.
-   No formal OpenAPI specification yet.

These are implementation gaps, not implied API guarantees. Update this
document whenever endpoint behaviour changes.
