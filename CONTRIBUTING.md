# Contributing to Relay

Thanks for your interest in contributing.

## Getting started

1.  Read the [README](README.md).
2.  Follow the [Development Guide](docs/DEVELOPMENT.md).
3.  Check the [Roadmap](docs/ROADMAP.md) before starting larger changes.
4.  For architectural changes, explain the problem and proposed
    trade-offs in the pull request.

## Development workflow

-   Create a focused branch from the main development branch.
-   Keep changes small and cohesive.
-   Add or update tests.
-   Update documentation when behaviour, configuration, or API contracts
    change.
-   Run formatting, static analysis, and tests before submitting.

Suggested branch names:

``` text
feat/worker-consumer
fix/job-validation
docs/api-reference
test/job-repository
```

## Code quality checks

``` bash
gofmt -l cmd internal sdk
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

CI (`.github/workflows/ci.yml`) additionally runs the PostgreSQL and Redis
integration tests against disposable service containers, verifies migrations
from an empty database, and runs `govulncheck`. See the
[Development Guide](docs/DEVELOPMENT.md#continuous-integration) for how to
reproduce those checks locally.

## Pull request checklist

-   [ ] The change has a clear purpose.
-   [ ] Tests cover new behaviour and relevant failure paths.
-   [ ] No credentials, tokens, or local `.env` files are included.
-   [ ] API or schema changes are documented.
-   [ ] Migrations are reversible where practical.
-   [ ] Logs do not expose secrets or unnecessary payload data.
-   [ ] The change does not introduce unbounded concurrency.

## Design principles

-   Prefer simple, explicit Go code.
-   Keep domain rules independent of transport details.
-   Make failure handling explicit.
-   Treat PostgreSQL as the durable source of truth for job state.
-   Assume message delivery can happen more than once.
-   Avoid adding infrastructure without a concrete requirement.

## Reporting issues

Include the expected behaviour, actual behaviour, reproducible steps,
relevant logs with secrets removed, and the Go/Docker versions where
applicable.
