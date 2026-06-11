# CLAUDE.md

Guidance for working in this repository. Read [docs/architecture.md](docs/architecture.md)
for the full design — this file is the quick orientation + the rules to follow.

## What this is

A **distributed job scheduling system**: it detects jobs that are due, and dispatches
each due occurrence to a message broker **at-least-once**, reliably, across multiple
scheduler instances. It does **not** execute jobs — workers (separate, out of scope here)
do that and report results back.

- **Stack:** Java 21, Spring Boot 4.0.x, **Maven**, PostgreSQL (job store + outbox),
  RabbitMQ (broker). Base package `com.aghlmand.job_scheduler`.
- **Scaffolded from Spring Initializr.** Currently only `spring-boot-starter-webmvc` is
  present. Still to add when coding begins: `spring-boot-starter-data-jpa`, the
  `postgresql` driver, and `spring-boot-starter-amqp`.
- **One schedule type:** every job is `RETRY` (must succeed; retries with backoff,
  then dead-letters). There is no separate type discriminator on the job.

## Current phase: DESIGN — do not start coding yet

The architecture is being finalized. **Do not scaffold source, build files, or write
implementation code unless explicitly asked.** Work happens in `docs/` until the user
says to begin implementation. When asked to code, follow the layering below exactly.

## Core design facts (the non-negotiables)

These are decided. Don't relitigate them without being asked:

- **Due detection:** Postgres polling with `SELECT … FOR UPDATE SKIP LOCKED`. No leader
  election, no Quartz. Multiple scheduler instances poll concurrently and claim disjoint
  rows.
- **Dispatch reliability:** transactional **outbox** — the job-state change and the
  outbox insert commit in the *same* DB transaction; a separate relay publishes with
  RabbitMQ **publisher confirms**.
- **Delivery guarantee:** at-least-once → workers must be **idempotent on `occurrence_id`**.
- **Two failure domains, two counters** (critical): `publish_attempts` lives on the
  **outbox** row (dispatch failures); `execution_attempts` lives on the **job** row
  (execution failures, fed back by the Result Consumer). Never merge them.
- **`IN_FLIGHT` + lease** is always used: a poll claims a job into `IN_FLIGHT` under a
  lease, then the result-feedback path advances it on success/failure.
- **Ordering:** `ORDER BY scheduled_for` (stable), never `next_run_at` (mutates on retry).

## Clean Architecture — the rule

**Dependencies point inward only.** `domain` knows nothing about Spring, JPA, RabbitMQ,
or HTTP. `application` depends only on `domain`. Adapters depend on `application` through
**ports** (interfaces). Frameworks/infra are the outermost ring and wire everything.

```
domain  ←  application  ←  adapters  ←  config/infra
(pure)     (use cases,     (web, jpa,    (Spring Boot
            ports)          rabbit)        wiring)
```

If you ever find yourself importing `org.springframework.*`, `jakarta.persistence.*`,
or `com.rabbitmq.*` inside `domain` or `application/usecase`, stop — it belongs in an adapter.

### Planned package layout (under `com.aghlmand.job_scheduler`)

```
domain/
  model/        Job, JobStatus, OccurrenceId, RetryPolicy   (pure Java)
  service/      next-run-at + backoff calculation, retry/exhaustion rules (pure logic)
application/
  port/in/      use-case interfaces: ScheduleJob, PollAndDispatch,
                HandleJobResult, RecoverExpiredLeases
  port/out/     gateway interfaces: JobRepository, OutboxRepository,
                JobPublisher, DeadLetterRepository
  usecase/      interactors implementing port/in, depending only on port/out + domain
adapter/
  in/web/       REST controllers (Job API) -> call port/in
  in/messaging/ ResultConsumer (@RabbitListener on jobs.results) -> HandleJobResult
  out/persistence/  JPA entities + repository adapters (native SKIP LOCKED queries)
  out/messaging/    RabbitMQ publisher adapter (the relay's transport)
config/         Spring Boot config: RabbitMQ topology, datasource, @Scheduled drivers
```

### Where the moving parts live

- **Poller / Relay / Recovery Sweep** = scheduled *drivers*. The tick (`@Scheduled`)
  lives in `config`/infra; it invokes an `application` use case. The use case holds the
  logic; the `SKIP LOCKED` SQL lives in the persistence adapter.
- **Result Consumer** = an inbound adapter (`adapter/in/messaging`) that calls the
  `HandleJobResult` use case, feeding execution outcomes back into the retry logic.
- **Domain** owns the answer to "given this job just fired/failed, what's the next
  `next_run_at` and status?" — no I/O, fully unit-testable.

## Conventions (apply when coding begins)

- Keep domain logic free of framework annotations; map to JPA entities in the adapter.
- Native queries for the atomic claim (`UPDATE … WHERE id IN (SELECT … FOR UPDATE
  SKIP LOCKED) RETURNING *`) — JPA/Hibernate won't express this; use a native query in
  the persistence adapter behind the `JobRepository` port.
- Every state transition emits a structured log event (pending → in_flight →
  dispatched / completed / failed) for end-to-end traceability.
- Rate-limit the relay's publish batch per tick.

## Pending decisions (don't assume — ask)

- **`version` / optimistic lock:** keep only if the API edits/pauses *live* jobs across
  HTTP round-trips. `SKIP LOCKED` already covers poller-vs-poller. Unresolved.
- **lease duration** — see docs/architecture.md §9.

## Build / test commands

Maven wrapper is committed; use it (no system Maven needed). On Windows use `mvnw.cmd`.

```
mvnw.cmd test                 # run tests
mvnw.cmd spring-boot:run      # run the app
mvnw.cmd clean package        # build the jar
```
