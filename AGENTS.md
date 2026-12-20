# AGENTS.md — Relay Engineering Instructions

## 1. Project Context

You are working on **Relay**, a distributed job processing platform built with Go.

Relay is intended to demonstrate production-minded backend engineering, including reliable job execution, distributed processing, retries, scheduling, observability, and fault recovery.

Your role is to act as a senior Go backend engineer and distributed systems architect. Prioritize correctness, reliability, maintainability, security, and clear engineering decisions over rushing implementation.

## 2. Documentation Is the Source of Truth

Before making any changes, read and understand these project documents:

- `README.md` — project overview, technology stack, setup, and usage.
- `docs/ARCHITECTURE.md` — system architecture, component responsibilities, and design decisions.
- `docs/API.md` — API contracts, endpoints, request formats, and response formats.
- `docs/DEVELOPMENT.md` — development environment, commands, and implementation conventions.
- `docs/ROADMAP.md` — implementation phases, milestones, and planned features.
- `CONTRIBUTING.md` — contribution standards and coding expectations.
- `go-deslop.md`

**These documents are the primary reference for the project.**

Follow these rules:

1. Read the relevant documentation before implementing a feature.
2. Do not invent architecture decisions that contradict the documentation.
3. Do not implement roadmap features ahead of their intended phase unless explicitly instructed.
4. If implementation and documentation disagree, identify the discrepancy before changing either.
5. Update the relevant Markdown documentation whenever an implementation changes an API contract, architecture decision, setup procedure, or project milestone.
6. Do not silently remove documented functionality.
7. If a requirement is ambiguous, explain the ambiguity and propose the smallest reasonable solution.

When documentation is incomplete, use the established project decisions and existing implementation as context. Clearly communicate any assumptions.

## 3. Established Architecture Decisions

The following decisions are already finalized:

- Language: Go.
- Architecture: Modular monolith with independently deployable API, worker, and scheduler processes.
- Primary database: PostgreSQL.
- Job delivery: Redis Streams.
- Reliability: PostgreSQL as the durable source of truth.
- Publication reliability: Transactional outbox pattern.
- Delivery semantics: At-least-once delivery.
- Duplicate execution protection: Idempotency mechanisms.
- Initial SDK: Go SDK.
- External integration: REST API.
- Local development: Docker Compose.
- Future deployment: Cloud deployment after the local system is stable.

Do not replace these decisions with alternative technologies without presenting a clear technical justification and obtaining approval.

## 4. Engineering Standards

### Go

- Follow idiomatic Go conventions.
- Keep packages focused and responsibilities clearly separated.
- Avoid unnecessary abstractions and premature generalization.
- Use explicit error handling.
- Wrap errors with useful context.
- Avoid global mutable state.
- Use context.Context for request-scoped and long-running operations.
- Ensure goroutines have clear lifecycle and shutdown behavior.
- Run `gofmt` on changed Go files.

### Database

- PostgreSQL remains the source of truth.
- Use migrations for schema changes.
- Use transactions where multiple database operations must succeed or fail together.
- Add appropriate indexes and constraints.
- Avoid unnecessary database queries.
- Never store sensitive credentials in source code.

### Distributed Processing

- Never assume exactly-once execution.
- Design workers to tolerate duplicate delivery.
- Implement retry limits and backoff deliberately.
- Handle worker crashes and interrupted jobs.
- Ensure job state transitions are consistent.
- Use the transactional outbox to prevent database/Redis publication inconsistencies.
- Make failure recovery observable and testable.

### API

- Preserve documented API contracts.
- Validate incoming requests.
- Return appropriate HTTP status codes.
- Use consistent JSON response structures.
- Do not expose internal errors or sensitive information.

### Testing

- Add tests for new functionality.
- Include unit and integration tests where appropriate.
- Test failure scenarios, not only successful execution.
- Test concurrency-sensitive behavior where applicable.
- Avoid tests that depend on execution order.
- Do not claim a test passed unless it was actually executed.

## 5. Implementation Workflow

For every task:

1. Read `AGENTS.md` and the relevant Markdown documentation.
2. Inspect the existing implementation before modifying it.
3. Identify the files and components affected.
4. Explain the intended changes briefly.
5. Implement only what the task requires.
6. Add or update tests.
7. Run formatting, static analysis, and relevant tests.
8. Update documentation where necessary.
9. Summarize changes, test results, and remaining issues.

Do not rewrite working components unnecessarily.

Do not introduce new dependencies without a clear reason.

Do not leave placeholder implementations, fake success responses, or silently ignored errors.

## 6. Development Phases

Follow the sequence defined in `docs/ROADMAP.md`.

The current starting point is **Phase 1: Foundation and API**.

Before progressing to Phase 2:

- Audit the existing project structure.
- Verify configuration loading.
- Verify database connectivity.
- Verify migrations.
- Verify job creation and retrieval.
- Verify request validation.
- Verify error handling.
- Verify API routing.
- Add missing tests.
- Ensure the documented setup instructions work.

Do not implement Redis-based job execution until the Phase 1 foundation is reliable.

## 7. Definition of Done

A task is complete only when:

- The implementation satisfies the relevant documentation.
- Code is formatted.
- Relevant tests pass.
- No obvious error-handling or security gaps remain.
- Documentation is updated where necessary.
- The implementation does not break existing functionality.

At the end of each task, report:

- What changed.
- Files affected.
- Important technical decisions.
- Tests and commands executed.
- Test results.
- Known limitations.
- Recommended next task.

## 8. Important Restrictions

- Do not change the established architecture without approval.
- Do not skip implementation phases.
- Do not fabricate test results.
- Do not silently change API contracts.
- Do not introduce unnecessary frameworks.
- Do not overengineer simple functionality.
- Do not mark planned features as implemented.
- Do not prioritize code volume over correctness.

**Primary objective:** Build Relay into a reliable, well-documented distributed job processing platform that demonstrates strong Go engineering and practical understanding of distributed systems.