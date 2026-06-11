# Job Scheduler

A distributed job scheduling system (Java + Spring Boot). It detects due jobs and
dispatches each due occurrence to a message broker reliably and at-least-once, across
multiple scheduler instances. Job *execution* is performed by separate workers.

## Status

🚧 **Design phase** — no implementation yet. The architecture is documented in
[docs/architecture.md](docs/architecture.md).

## At a glance

- **Due detection:** Postgres polling with `FOR UPDATE SKIP LOCKED` (no leader election).
- **Dispatch reliability:** transactional outbox + relay with RabbitMQ publisher confirms.
- **Delivery:** at-least-once; workers dedupe on `occurrence_id`.
- **Scheduling:** every job is `RETRY` — retry-with-backoff until success, then dead-letter.
- **Architecture style:** Clean Architecture (domain → application → adapters → infra).

## Tech stack (planned)

| Concern | Choice |
|---|---|
| Language / framework | Java 21, Spring Boot 4.0.x |
| Build tool | Maven (wrapper committed) |
| Job store + outbox | PostgreSQL |
| Broker | RabbitMQ (topic exchange, confirms, DLX) |

## Documentation

- [docs/architecture.md](docs/architecture.md) — components, data model, exact queries,
  failure/recovery semantics, state machine.
- [CLAUDE.md](CLAUDE.md) — working guidance and the clean-architecture layering rules.
