# Design

## Architecture decisions

PostgreSQL is both the coordination mechanism and the durable store. Each run stores its immutable DAG, step state, and history as JSONB. The indexed next-check timestamp points to the earliest eligible attempt or lease expiry. A worker locks a due row with `FOR UPDATE SKIP LOCKED`, records a lease, and commits before running the handler. Claims, completion, and recovery serialize briefly per run. Independent branches execute concurrently outside those transactions.

Completion checks both the lease deadline and a per-attempt token. PostgreSQL supplies the clock for all leases, eligibility, and attempt timestamps.

## Assumptions and tradeoffs

Manual retry starts a fresh run from the original definition and links it to the failed run. Every request creates a new run. Each step gets one initial attempt plus the configured retries. Once a step exhausts its retries, the workflow becomes `FAILED`, new claims stop, and already-running branches can settle. Blocked steps keep their current status.

Handlers provide at-least-once execution when retry budget permits. A real side-effecting handler should deduplicate with a stable run and step ID. A manual rerun has a new run ID and may repeat effects. Demo actions are bounded at ten seconds and use a fixed fifteen-second lease.

## Alternatives considered

Separate relational step and attempt tables would reduce write amplification and give each step an independent locking boundary. They would also require coordination between workflow failure and concurrent claims. A dedicated queue such as SQS would decouple worker throughput from polling, with an outbox or equivalent reconciliation needed to keep publications consistent with workflow state.

## Failure modes and consistency

- Concurrent claimers skip locked rows. Only one can record a given attempt.
- A crash before commit rolls back the claim. A crash after commit leaves a lease that a healthy worker expires. Expiry consumes retry budget.
- A partitioned or paused worker loses authority once its lease expires. Its attempt token cannot overwrite a newer result.
- A disconnected client may miss a committed result. The database retains the authoritative state. If the commit failed, lease expiry makes the attempt recoverable.
- During loss of database connectivity, affected clients cannot advance durable state. The engine favors consistent ownership over write availability during partitions. The local database is a single point of failure. Production failover needs a single writable primary and an explicit durability policy.

## Scaling and operations

Each worker dispatches a virtual thread per attempt and limits in-flight attempts with a semaphore. Polling reserves capacity before claiming, so committed leases can start executing without an internal backlog. Completion still needs a database connection, and fixed lease time continues to include action execution and result persistence. Capacity and replica count can be tuned until database polling, document writes, or contention dominates. The index keeps terminal runs without leases out of polling. Large DAGs amplify JSON rewrites, so submissions are capped at 100 steps. Attempt history records ownership, timestamps, and failure messages. Operations can correlate those records with worker logs.

## Observability

The optional observability profile persists W3C trace context in each run. Worker attempts use that remote parent across polling, restarts, and retry. An active run created without tracing receives a parent when first claimed with tracing enabled. A terminal run created before tracing has no retroactive trace. A hard process crash can lose a span before export, so the durable attempt history remains the record of lease expiry.

## Prioritized improvements

1. Automate crash, partition, and stale completion probes in CI.
2. Add lease renewal and execution deadlines for longer actions, plus a documented idempotency contract.
3. Add migrations, API authentication, queue-age metrics, and tracing before exposing the service.
4. Normalize attempt history and add cursor pagination as workload increases.
