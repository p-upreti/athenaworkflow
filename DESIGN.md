# Design

## Overall Architecture

```mermaid
flowchart TD
Client[REST Client] --> API[Spring Boot API]

    API --> DB[(PostgreSQL)]

    W1[Worker 1] <--> DB
    W2[Worker 2] <--> DB

    W1 --> V1[Virtual Thread Executor]
    W2 --> V2[Virtual Thread Executor]

    V1 --> DB
    V2 --> DB

    API -.-> OTEL[OpenTelemetry Collector]
    W1 -.-> OTEL
    W2 -.-> OTEL

    OTEL --> Loki
    OTEL --> Zipkin
    Loki --> Grafana
```

## Architecture Decisions

### PostgreSQL for Persistence and Coordination

PostgreSQL provides durable workflow storage and coordinates execution
across multiple worker instances. This simplifies deployment by avoiding
a separate message broker, distributed lock service, or scheduler.

Each workflow run persists an immutable snapshot of its DAG, mutable
step execution state, and execution history as JSONB. Keeping this
information together allows related workflow state transitions to be
committed atomically within a single database transaction.

### Persistence and Transaction Management

The engine uses Spring JDBC and PostgreSQL for persistence.
The core scheduling and coordination operations depend on explicit
SQL semantics, including row-level locking, SKIP LOCKED, JSONB
storage, and database-generated timestamps.

Spring JDBC provides parameter binding, connection management,
and exception translation while keeping these operations visible
in the repository implementation.

An ORM such as Hibernate would provide limited benefit for the
current data model, where each workflow run is persisted as a
single aggregate with JSONB state.

Spring transaction management defines short transaction boundaries
around step claims, completion, and recovery. Step handlers execute
outside these transactions to minimize lock contention.

### Workflow Scheduling

Each workflow run maintains an indexed next-check timestamp that
indicates when the run requires further processing.

The timestamp represents the earliest time at which a step becomes
eligible for execution or an active lease expires. Workers use this
index to locate due workflows efficiently without scanning the
execution state of every workflow.

### Distributed Step Execution

Workers claim eligible steps using short-lived PostgreSQL transactions.
A worker selects a due workflow using `FOR UPDATE SKIP LOCKED`,
identifies an eligible step, records an execution lease and a unique
attempt token, and commits the transaction.

The worker executes the step handler after releasing the database lock.
Upon completion, it starts a separate transaction to validate ownership
and persist the result.

Row-level locking serializes state transitions within a workflow run,
including step claims, completion, and failure recovery. Independent
steps within the same workflow can execute concurrently because
handlers run outside these transactions.

### Worker Concurrency Model

Each worker uses a Java 21 virtual thread per attempt, with a semaphore
that defaults to ten in-flight attempts per worker. The poller reserves
a permit and submits the task before it claims a step in PostgreSQL.
This gives each claimed step execution capacity as soon as the claim
commits. Polling dispatches work until it runs out of capacity or eligible
steps. Each accepted task holds its permit through result persistence
and releases it when the task exits.

During graceful shutdown, the worker stops admitting claims and drains
accepted work for up to fifteen seconds by default. Attempts still
running at the deadline are interrupted and can recover through lease
expiry.

### Failure Recovery and Stale Worker Protection

Each execution attempt has a time-limited lease. If a worker crashes or
fails to complete before its lease expires, the engine can recover the
step according to the configured retry policy.

Before accepting a completion result, the engine verifies that:

- The attempt token matches the current execution attempt.
- The execution lease has not expired.

These checks prevent a delayed or previously failed worker from
overwriting the state of a newer execution attempt.

### Consistent Time Source

PostgreSQL serves as the authoritative time source for scheduling,
lease expiration, and execution attempt timestamps. This avoids
inconsistent scheduling and recovery decisions caused by clock
differences across worker instances.

## Execution Assumptions

Manual retry starts a fresh run from the original definition and links it to the failed run. Each step gets one initial attempt plus the configured retries. Once a step exhausts its retries, the workflow becomes `FAILED`, new claims stop, and already-running branches can settle. Blocked steps keep their current status.

Demo actions are bounded at ten seconds and use a fixed fifteen-second lease.

### Execution Guarantees and Idempotency

The engine provides exclusive ownership of the current execution
attempt through database locking, leases, and attempt tokens.

A worker may complete an external operation and fail before recording
its result in PostgreSQL. Subsequent recovery can therefore cause
the same business operation to execute more than once.

Handlers that perform external side effects should be idempotent.
A stable combination of workflow run ID and step ID can serve as an
idempotency key across automatic retries.

Manual workflow retries create a new run ID. Operations requiring
deduplication across manual retries should use an appropriate
business-level idempotency key.

## Failure Modes and Consistency

- Concurrent claimers skip locked rows. Only one can record a given attempt.
- A crash before commit rolls back the claim. A crash after commit leaves a lease that a healthy worker expires. Expiry consumes retry budget.
- A disconnected client may miss a committed result. The database retains the authoritative state. If the commit failed, lease expiry makes the attempt recoverable.

### Network Partitions and CAP Trade-offs

During a network partition, the engine prioritizes consistent
workflow ownership over the availability of state-changing operations.

PostgreSQL acts as the authoritative source of workflow state.
Workers that lose database connectivity cannot acquire new claims
or persist execution results.

An already-running handler may continue executing during a partition.
If its lease expires, another worker may recover the step. The
original worker's completion is rejected when it no longer holds
valid ownership.

This design assumes a single authoritative writable PostgreSQL
primary. A production deployment would require a high-availability
database configuration with appropriate failover and durability
guarantees.

## Design Trade-offs

- PostgreSQL simplifies deployment and provides transactional
  consistency, but database availability and capacity directly affect
  workflow execution.
- Storing execution state in a single workflow row simplifies atomic
  updates, but can introduce contention for workflows with a large
  number of parallel steps.
- Storing execution history as JSONB can increase row size and write
  overhead for long-running workflows.

## Alternatives Considered

### Dedicated Orchestrator with RabbitMQ and Spring Cloud Stream

A dedicated orchestrator could decide which steps are ready, publish
execution commands through RabbitMQ, and consume results from workers.
Spring Cloud Stream would bind worker instances to a shared consumer
group. PostgreSQL would still store workflow state. A transactional
outbox would keep state changes and command publication consistent,
and consumers would need to tolerate redelivery. The current
PostgreSQL-only design keeps the deployment and recovery protocol simpler.

### Normalized Relational Data Model

Separate relational step and attempt tables would reduce write
amplification and give each step an independent locking boundary. They
would also require coordination between workflow failure and concurrent
claims. The single-row model keeps each run's state transitions atomic.

### Existing Workflow Orchestration Platforms

Temporal is an alternative for workflows that need durable timers,
external signals, or state reconstruction through event replay. It
would add a service to operate and a workflow programming model to
adopt. The fixed JSON DAG in this exercise can advance by reading
persisted step state and evaluating dependencies.

## Scaling and Operations

Completion needs a database connection, and the fixed lease includes action execution and result persistence. Worker capacity and replica count can be tuned until database polling, document writes, or contention dominates. The index keeps terminal runs without leases out of polling. Large DAGs amplify JSON rewrites, so submissions are capped at 100 steps. Attempt history records ownership, timestamps, and failure messages. Operations can correlate those records with worker logs.

## Observability

The optional observability profile persists W3C trace context in each run. Workers restore that context after claiming a step and create a child span for each attempt. Automatic step retries stay in the same trace. A manual workflow retry creates a new run with its own trace. An active run created without tracing receives a parent when first claimed with tracing enabled.

The OpenTelemetry Collector forwards workflow spans to Zipkin and application logs to Loki. Zipkin shows step timing, parallel execution, and retries, and supports searching by the `workflow.run.id` tag. Grafana Explore queries Loki by workflow ID, and **Open in Zipkin** opens the trace associated with a log entry.

Zipkin keeps traces in memory, while Loki stores logs in a Docker volume. A hard worker crash can interrupt span export, so PostgreSQL attempt history remains the durable record of lease expiry. The [README](README.md#local-traces-and-logs) documents how to start the stack and query it.

## Prioritized Improvements

1. Reliability and verification
   - Automate worker crash and network partition testing in CI.
   - Extend end-to-end failure recovery coverage.

2. Support for long-running operations
   - Introduce lease renewal and worker heartbeats.
   - Add configurable step execution deadlines.
   - Define an explicit idempotency contract for external handlers.

3. Production readiness
   - Introduce database schema migrations.
   - Add API authentication and authorization.
   - Protect sensitive workflow inputs and telemetry data.
   - Add operational metrics and alerting for queue age, retry rates,
     lease expiration, and execution latency.

4. Scalability
   - Normalize step and attempt storage as workflow sizes increase.
   - Introduce cursor-based pagination.
   - Evaluate adaptive polling and message-driven task distribution
     based on measured workload characteristics.
