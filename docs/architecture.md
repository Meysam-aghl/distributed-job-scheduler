# Distributed Job Scheduler — Architecture

> Status: design reference (pre-implementation).
> Stack: Java + Spring Boot, PostgreSQL (job store + outbox), RabbitMQ (broker).
> Scope of this document: the **scheduling + dispatch** path (detect due jobs →
> publish to broker), the **result-feedback** path required by retry-as-schedule,
> and the failure/recovery semantics. Worker (consumer) internals are out of scope.

---

## 1. Design decisions (locked)

| Area | Decision |
|---|---|
| Broker | **RabbitMQ** — topic exchange, publisher confirms, durable queues, DLX |
| Due detection | **Postgres polling** with `FOR UPDATE SKIP LOCKED` (no leader election) |
| Scheduling model | Every job is **`RETRY`** (no cron, no fixed-rate) |
| On execution failure | Reschedule with exponential backoff until `max_attempts`, then `FAILED` → DLQ |
| Dispatch reliability | **Transactional outbox** + relay with publisher confirms |
| Delivery guarantee | **At-least-once** → workers MUST be idempotent on `occurrence_id` |
| Concurrency | `SKIP LOCKED` for poller-vs-poller; optimistic `version` only if the API edits live jobs (see §9) |

---

## 2. The scheduling model, in one paragraph

Every job is a **RETRY** job: it must **succeed**. It fires, then waits for the worker's
result. On success it is `COMPLETED`; on failure it is rescheduled with backoff until
`max_attempts` are exhausted, after which it is `FAILED` and dead-lettered. Every job
uses `IN_FLIGHT`, the lease, and the result-feedback path — there is no fire-and-forget
variant.

---

## 3. Components

```
            ┌──────────────────────── SCHEDULER SERVICE ────────────────────────┐
            │                                                                    │
  Job API ──┼─▶ Job Store (Postgres) ◀── Poller ──▶ Outbox ──▶ Relay ───────────┼─▶ jobs.exchange ─▶ workers
  (REST)    │        ▲   ▲                (tick)     (same TX)  (confirms)       │
            │        │   │                                                       │
            │        │   └──────────── Recovery Sweep (lease expiry) ────────────┤
            │        │                                                           │
            │   Result Consumer ◀──────────────────────────────────────────────┼── jobs.results ◀── workers
            │   (@RabbitListener)                    (SUCCEEDED / FAILED)        │
            └────────────────────────────────────────────────────────────────── ┘
```

1. **Job API** — CRUD over job definitions (create, pause/resume, delete).
2. **Job Store** — Postgres; source of truth. The poll predicate is `(status, next_run_at)`.
3. **Poller** — fixed tick (jittered). Claims due jobs with `SKIP LOCKED` and, in the
   **same transaction**, writes the outbox row.
4. **Outbox** — durable record of "a message must be published"; committed atomically
   with the job-state change. Closes the dual-write gap.
5. **Relay** — separate loop; claims outbox rows (`SKIP LOCKED`), publishes to RabbitMQ,
   deletes on broker confirm. Owns **dispatch** retries.
6. **Recovery Sweep** — re-activates jobs stuck `IN_FLIGHT` past their lease
   (worker died / result lost). Treats them as a synthetic execution failure.
7. **Result Consumer** — `@RabbitListener` on `jobs.results`; drives execution outcomes.
   Owns **execution** retries.

---

## 4. Two failure domains, two counters

This is the key correctness point. Failures come from two unrelated places and must
not share a counter (a job that is flaky to *publish* but executes fine should not
exhaust its *execution* retry budget).

| Domain | Cause | Detected by | Counter | Lives on |
|---|---|---|---|---|
| **Dispatch** | broker nack / publish timeout | Relay | `publish_attempts` | **outbox row** |
| **Execution** | worker ran the job and it failed (or never reported) | Result Consumer / Recovery Sweep | `execution_attempts` | **job row** |

- The outbox guarantees the message is *delivered to the broker*; `publish_attempts`
  governs dispatch retries and never touches the job's execution budget.
- `execution_attempts` governs *how many times we re-run the job* on execution failure,
  independent of how many publish attempts it took to get each occurrence out the door.

---

## 5. Data model

```sql
CREATE TYPE job_status    AS ENUM ('ACTIVE', 'IN_FLIGHT', 'COMPLETED', 'FAILED', 'PAUSED');

CREATE TABLE jobs (
    id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name               text        NOT NULL,
    job_type           text        NOT NULL,          -- RabbitMQ routing key
    payload            jsonb       NOT NULL,           -- opaque to scheduler

    status             job_status  NOT NULL DEFAULT 'ACTIVE',
    next_run_at        timestamptz NOT NULL,           -- MUTATES (poll predicate + retry backoff)
    scheduled_for      timestamptz NOT NULL,           -- STABLE ordering key (FIFO fairness)
    claim_expires_at   timestamptz NULL,               -- lease; set while IN_FLIGHT
    delivery_attempts  int         NOT NULL DEFAULT 0, -- lease-recovery redeliveries (≠ execution failures)

    -- execution retry policy --
    execution_attempts int         NOT NULL DEFAULT 0,
    max_attempts       int         NOT NULL DEFAULT 5,
    backoff_base_ms    bigint      NOT NULL DEFAULT 1000,
    backoff_max_ms     bigint      NULL,
    last_status        text        NULL,               -- SUCCEEDED | FAILED
    last_error         text        NULL,

    version            bigint      NOT NULL DEFAULT 0, -- optimistic lock (optional, see §9)
    created_at         timestamptz NOT NULL DEFAULT now(),  -- audit only
    updated_at         timestamptz NOT NULL DEFAULT now()
);

-- hot poll path
CREATE INDEX idx_jobs_due      ON jobs (status, next_run_at);
-- lease recovery sweep
CREATE INDEX idx_jobs_inflight ON jobs (status, claim_expires_at) WHERE status = 'IN_FLIGHT';

CREATE TABLE outbox (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          uuid        NOT NULL,
    occurrence_id   uuid        NOT NULL,              -- idempotency key for workers
    job_type        text        NOT NULL,
    payload         jsonb       NOT NULL,
    scheduled_time  timestamptz NOT NULL,
    status          text        NOT NULL DEFAULT 'NEW',-- NEW (relay deletes on confirm)
    publish_attempts int        NOT NULL DEFAULT 0,    -- DISPATCH retry counter
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_outbox_unsent ON outbox (status, created_at);

-- operator-facing dead letter (execution retries exhausted)
CREATE TABLE job_dead_letter (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id           uuid        NOT NULL,
    payload          jsonb       NOT NULL,
    error_trace      jsonb       NOT NULL,             -- error of EVERY attempt
    last_attempt_at  timestamptz NOT NULL,
    requeue_allowed  boolean     NOT NULL DEFAULT true,
    created_at       timestamptz NOT NULL DEFAULT now()
);
```

Notes:
- `next_run_at` mutates (retry backoff) → never use it for ordering.
- `scheduled_for` is stable across retries → used as the `ORDER BY` key so a
  heavily-retried job keeps its place in line and doesn't starve others.
- `occurrence_id` = the worker's dedup key, **deterministically derived** (never random)
  from `(job_id, scheduled_for, execution_attempts)` as a name-based UUID — see §6.1. Equal
  inputs map to equal ids across instances and restarts, so any re-dispatch of the *same
  logical attempt* carries the **same** `occurrence_id` and the worker drops the dupe:
  - relay re-publishes the same outbox row after a crash → same id (the row persists it);
  - the **recovery sweep** re-dispatches an attempt whose result was lost → same id, because
    recovery does **not** bump `execution_attempts` (see §7.5);
  - a genuine `FAILED` result bumps `execution_attempts` → a **new** id → the worker re-runs.
- `delivery_attempts` bounds lease-recovery redeliveries so a job that *always* times out
  (never returns a result) is eventually dead-lettered. Kept separate from `execution_attempts`
  so a lost result is never miscounted as an execution failure — the same two-counter
  discipline as `publish_attempts` vs `execution_attempts`.

---

## 6. RabbitMQ topology

```
Relay ──▶ [ jobs.exchange  (topic) ]
                 │  routing key = job_type
                 ├──▶ jobs.<type>        ─▶ workers ──▶ jobs.results ─▶ Result Consumer
                 └──▶ (DLX) jobs.dlx ─▶ jobs.parking
```

- **Topic exchange**, routing key = `job_type`. New job types = new binding, no producer change.
- **Publisher confirms** (`publisher-confirm-type=correlated`): outbox row deleted only on ACK.
- **Persistent** messages (`deliveryMode=2`) + **durable** queues.
- **DLX** for worker-rejected messages.
- `jobs.results` carries execution outcomes back to the scheduler (retry feedback). It is a
  **quorum** queue with `x-delivery-limit`; after that many redeliveries (repeated transient
  consumer failures) — or when the consumer rejects a permanently malformed message
  (`AmqpRejectAndDontRequeueException`) — the broker dead-letters it to **`jobs.results.dlq`**
  (via the default exchange, routing key = the DLQ name) for operator inspection. This is the
  *broker-level* poison-message net, distinct from the *business-level* `job_dead_letter` table
  written when a job's execution retries are exhausted (§4, §7.4).

### Message contracts

Forward (scheduler → worker):
```json
{ "occurrenceId":"uuid", "jobId":"uuid", "jobType":"...", "payload":{...},
  "scheduledTime":"2026-06-09T00:00:00Z" }
```
Result (worker → scheduler, on `jobs.results`):
```json
{ "occurrenceId":"uuid", "jobId":"uuid", "outcome":"SUCCEEDED|FAILED", "error":"..." }
```

### 6.1 Worker contract: deterministic occurrence id + idempotent consumption

The worker is a **separate system** (out of scope for this repo); this section is the
contract it must honor for the at-least-once guarantee to be safe. Delivery is at-least-once,
so the *same* message can arrive more than once (relay re-publish, or a recovery-sweep
redelivery after a lost result). Workers therefore **must be idempotent on `occurrenceId`**.

**How `occurrenceId` is generated (scheduler side).** It is *not* random. The poller derives
it deterministically when it claims a job:

```
occurrenceId = uuidv3( "job-occurrence:" + jobId + ":" + epochMillis(scheduledFor) + ":" + executionAttempts )
```

so `(jobId, scheduledFor, executionAttempts)` always maps to the same id. One `occurrenceId`
== **one logical execution attempt**. A redelivery of that attempt reuses the id; a genuine
retry (real `FAILED`, which bumps `executionAttempts`) gets a new id. The worker does not need
to recompute this — it just treats the received `occurrenceId` as an opaque dedup key.

**Required worker behavior (idempotent consumer).** The worker keeps its own dedup store,
e.g. `processed_occurrences(occurrence_id PK, state, result_payload)`, and on every delivery
looks up `occurrence_id` *before* doing any work:

| Lookup result        | Worker action                                                            |
|----------------------|--------------------------------------------------------------------------|
| **not present**      | Genuinely new → mark `IN_PROGRESS`, execute, store the outcome, emit the result. |
| **`SUCCEEDED`**      | **Do not re-run.** Re-emit the stored `SUCCEEDED` result, then ack.      |
| **`FAILED`**         | **Do not re-run.** Re-emit the stored `FAILED` result.                   |
| **`IN_PROGRESS`**    | A concurrent/previous delivery is still running → drop this duplicate.    |

The key point: on a duplicate the worker **re-emits its previous result; it never re-executes
and never re-publishes the job.** Re-emitting is mandatory — the reason a redelivery happened
is usually that the first result was lost, so the worker must resend it or the job stays stuck
`IN_FLIGHT` until its `delivery_attempts` cap dead-letters it.

**Why the scheduler relies on this.** After a lease expires the scheduler cannot distinguish
"worker died mid-run" from "worker succeeded but the result was lost", so it re-dispatches the
same `occurrenceId` (§7.5). The worker's dedup is what turns that unavoidable redelivery into a
no-op when the work was already done.

> **Recommended (belt-and-suspenders):** for side effects that must never double-fire, also
> guard at the *business* level (e.g. "is invoice #123 already charged?"). The `occurrence_id`
> store covers messaging-layer duplicates; a business key also covers the worker committing its
> side effect but losing its *own* dedup write.

---

## 7. Runtime flows & exact queries

### 7.1 Poll (claim into IN_FLIGHT + lease)

Claim due jobs into `IN_FLIGHT` under a lease and write the outbox row in the **same
transaction**.

```sql
-- TX BEGIN
UPDATE jobs
SET    status           = 'IN_FLIGHT',
       claim_expires_at = now() + interval '5 minutes',   -- = max expected execution time
       updated_at       = now()
WHERE  id IN (
    SELECT id FROM jobs
    WHERE  status = 'ACTIVE' AND next_run_at <= now()
    ORDER  BY scheduled_for ASC
    LIMIT  :batch
    FOR UPDATE SKIP LOCKED
)
RETURNING *;

-- one outbox row per claimed job; occurrence_id is DERIVED IN APP CODE (not gen_random_uuid)
-- as occurrence_id = uuidv3("job-occurrence:" || id || ':' || epoch_ms(scheduled_for) || ':' || execution_attempts)
INSERT INTO outbox (job_id, occurrence_id, job_type, payload, scheduled_time)
VALUES (:jobId, :occurrenceId, :jobType, :payload, :scheduledFor);
-- TX COMMIT
```

The single-statement `UPDATE … WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED) RETURNING *`
both selects and transitions in one atomic round trip. The poller computes each
`occurrence_id` deterministically from the claimed row (see §6.1) before inserting it.

### 7.3 Relay (dispatch reliability)

```sql
SELECT * FROM outbox
WHERE  status = 'NEW'
ORDER  BY created_at ASC
LIMIT  :batch
FOR UPDATE SKIP LOCKED;
```
- Publish each to `jobs.exchange` with `routingKey = job_type` and `correlationId = id`.
- On broker **confirm (ACK)** → `DELETE FROM outbox WHERE id = ANY(:sentIds);`
- On **nack / timeout** → `UPDATE outbox SET publish_attempts = publish_attempts + 1 WHERE id = :id;`
  leave `status='NEW'` to retry next loop; if `publish_attempts > max` → alert / park the outbox row.
- Rate-limit `:batch` per tick to avoid overwhelming the broker after a backlog.

> Known at-least-once seam: relay publishes, broker ACKs, relay crashes before `DELETE`
> → row re-published → worker sees the dupe. Handled by `occurrence_id` dedup on the worker.

### 7.4 Result Consumer (execution outcomes)

All updates are guarded by `status = 'IN_FLIGHT'` so stale/duplicate results are ignored.

```sql
-- SUCCEEDED
UPDATE jobs SET status='COMPLETED', last_status='SUCCEEDED', claim_expires_at=NULL, updated_at=now()
WHERE id=:jobId AND status='IN_FLIGHT';

-- FAILED, retries remain
UPDATE jobs
SET    status='ACTIVE',
       execution_attempts = execution_attempts + 1,
       next_run_at = now() + LEAST(
           backoff_base_ms * power(2, execution_attempts) * (1 + random()*0.1),  -- jitter
           COALESCE(backoff_max_ms, 9223372036854775807)) * interval '1 millisecond',
       last_status='FAILED', last_error=:error, claim_expires_at=NULL, updated_at=now()
WHERE  id=:jobId AND status='IN_FLIGHT' AND execution_attempts + 1 < max_attempts;

-- FAILED, exhausted  → terminal + dead letter
UPDATE jobs SET status='FAILED', last_status='FAILED', last_error=:error,
                claim_expires_at=NULL, updated_at=now()
WHERE id=:jobId AND status='IN_FLIGHT' AND execution_attempts + 1 >= max_attempts;
-- + INSERT INTO job_dead_letter (...) with full error_trace
```

### 7.5 Recovery Sweep (lease expiry — jobs stuck IN_FLIGHT)

A worker died, **or it succeeded but its result was lost**. The scheduler cannot tell these
apart, so it must re-dispatch — but it must **not** count the lease expiry as an execution
failure. Re-activating the job *without* touching `execution_attempts` means the next claim
re-derives the **same** `occurrence_id` (§6.1), so a worker that already ran the attempt
dedupes the redelivery instead of executing twice. Runaway redeliveries (a job that always
times out without ever returning a result) are bounded by the separate `delivery_attempts`
counter, which dead-letters the job once it exceeds its cap.

```sql
SELECT id FROM jobs
WHERE  status = 'IN_FLIGHT' AND claim_expires_at < now()
ORDER  BY claim_expires_at ASC
LIMIT  :batch
FOR UPDATE SKIP LOCKED;

-- redeliver: same occurrence (execution_attempts UNCHANGED), bump only the delivery counter
UPDATE jobs
SET    status = 'ACTIVE',
       delivery_attempts = delivery_attempts + 1,
       next_run_at = now(),
       claim_expires_at = NULL,
       updated_at = now()
WHERE  id = :jobId AND status = 'IN_FLIGHT' AND delivery_attempts + 1 <= :maxDeliveries;

-- delivery cap exhausted → terminal + dead letter (a job that never returns a result)
UPDATE jobs
SET    status = 'FAILED', last_status = 'FAILED', last_error = 'delivery attempts exhausted',
       claim_expires_at = NULL, updated_at = now()
WHERE  id = :jobId AND status = 'IN_FLIGHT' AND delivery_attempts + 1 > :maxDeliveries;
```

> **Why not "treat as a synthetic FAILED"?** That would bump `execution_attempts`, change the
> derived `occurrence_id`, and defeat dedup — a worker that *did* succeed would re-run on the
> lost-result path. Execution failures (real `FAILED` from the worker) and delivery failures
> (lease expiry) are two different domains and get two different counters.

---

## 8. State machine

```
                 poll claim
   ACTIVE ───────────────────────▶ IN_FLIGHT
     ▲                               │  │  │
     │ result FAILED                 │  │  └─ lease expired (worker lost) ─┐
     │ (attempt < max)               │  │                                  │
     └───────────────────────────────┘  │   ──────────────────────────────┘
         next_run_at = now+backoff       │       redeliver: SAME occurrence,
         execution_attempts++            │       delivery_attempts++ (≠ FAILED)
                                         │
        result SUCCEEDED ────────────────┼──▶ COMPLETED  (terminal)
        result FAILED (attempt = max) ───┴──▶ FAILED → DLQ (terminal)

   PAUSED  ←→ ACTIVE   (via API)
```

`PAUSED ←→ ACTIVE` is driven via the API.

---

## 9. Open / deferred decisions

- **`version` (optimistic lock):** required only if the **API can edit/pause a *live*
  job** across HTTP think-time (read-modify-write in separate requests). `SKIP LOCKED`
  already prevents poller-vs-poller races. **Pending:** confirm whether the API edits
  live jobs; if not, `version` can be dropped.
- **Lease duration:** start at a value ≥ the worst-case worker execution time
  (placeholder 5 min); tune per job_type later.
- **`delivery_attempts` cap (`:maxDeliveries`):** how many lease-recovery redeliveries a job
  may accumulate before it is dead-lettered as "never returns a result" (§7.5). Distinct from
  `max_attempts` (execution retries). Placeholder value pending; tune once recovery is built.

---

## 10. Comparison notes (provenance)

This design is the **union** of two analyses:
- Adopted from the reviewed reference design: single-statement atomic claim
  (`UPDATE … FOR UPDATE SKIP LOCKED … RETURNING *`), stable `scheduled_for` ordering
  column distinct from the mutating `next_run_at`, and operator-facing DLQ
  (`error_trace`, `last_attempt_at`, `requeue_allowed`).
- Contributed by this design: the retry-as-schedule model, the
  **execution-result feedback path** (Result Consumer), and the **two-counter split**
  (`publish_attempts` on the outbox vs `execution_attempts` on the job) that keeps
  dispatch failures and execution failures from corrupting each other.
```

---

## 11. Deployment topology & runtime roles

> The **worker** is a separate system (it executes jobs) and is **not** part of this
> image at all. This section is only about how *this* scheduler service is deployed.

### Principle: one image, many roles

This service is a **modular monolith**: a single deployable artifact whose active
components are selected at deploy time. We do **not** build separate images per
component. The same image is started multiple times with a different **role** so each
deployment runs only the drivers it owns.

Why one image instead of several:

- **One build, one artifact, one version** to test and ship — no duplicated
  domain/application code, no version drift between a "scheduler image" and a
  "consumer image".
- **Independent scaling is preserved** — it comes from running more *replicas* of a
  role, not from a separate image. `SKIP LOCKED` makes poller and relay replicas claim
  disjoint rows safely; the consumer scales via listener concurrency / prefetch.
- **Independent resource limits are preserved** — each role is its own Deployment with
  its own CPU/memory requests, liveness probe, and replica count.

A second image would only pay off if a component stopped sharing the domain logic or
the database — which is not the case here.

### Roles → components → flags

Every *driver* (the things that actively do I/O on a tick or expose endpoints) is gated
by a property with `matchIfMissing = true`, so the **default — no profile — runs
everything** (the all-in-one dev process). A role is just a profile that switches the
flags it doesn't own to `false`.

| Component | Kind | Flag | `scheduler` role | `consumer` role |
|---|---|---|---|---|
| Poller (`PollingScheduler`) | `@Scheduled` driver | `scheduler.poller.enabled` | ✅ | ❌ |
| Relay (`RelayScheduler`) + publish topology | `@Scheduled` driver | `scheduler.relay.enabled` | ✅ | ❌ |
| Recovery Sweep *(not yet built)* | `@Scheduled` driver | `scheduler.recovery.enabled` | ✅ | ❌ |
| Job API (`JobController`) | REST adapter | `scheduler.api.enabled` | ✅ | ❌ |
| Result Consumer *(not yet built)* | `@RabbitListener` adapter | `scheduler.consumer.enabled` | ❌ | ✅ |

The **inner rings are always wired** (the use-case beans in `UseCaseConfig`, the
persistence and publisher adapters). Only the *outer driving adapters* are toggled. A
gated-off driver simply means its bean is never created, so its tick/listener never
runs — the use case it would have called still exists, dormant.

```
                         ┌─────────────── same image ───────────────┐
   SPRING_PROFILES_ACTIVE=scheduler   │   SPRING_PROFILES_ACTIVE=consumer
   ┌───────────────────────────────┐  │  ┌────────────────────────────────┐
   │ Poller · Relay · Recovery·API │  │  │ Result Consumer                │
   │   (claims, publishes, serves) │  │  │ (feeds execution outcomes back)│
   └───────────────┬───────────────┘  │  └───────────────┬────────────────┘
        replicas: N (scale on poll/   │       replicas: M (scale on
        publish throughput)           │       jobs.results volume)
                    └──────────── shared Postgres + RabbitMQ ──────────┘
```

### Profiles

- *(no profile)* / `application.properties` — all flags default `true`: a single
  all-in-one process. Used for local dev and tests.
- `application-scheduler.properties` — poller + relay + recovery + api on; consumer off.
- `application-consumer.properties` — consumer on; everything else off.

Select a role at deploy time with `SPRING_PROFILES_ACTIVE=scheduler` (or `consumer`).
See `docker-compose.yml` for the two app services running the one image under each role.

### Structural impact

None on the architecture. The split lives **entirely in the outermost ring** —
`@ConditionalOnProperty` on the driving adapters in `config`/`adapter.in`, plus the
profile property files. `domain`, `application`, and the outbound adapters are
untouched: they don't know or care which role is running them.
