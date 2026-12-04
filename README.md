# Distributed workflow engine

The Spring Boot API accepts JSON workflow DAGs. Two worker processes execute steps against shared PostgreSQL state.

## Quick start

Run `docker compose up --build -d` from the project root. The API listens at `http://localhost:8080`. Use `docker compose logs -f api worker-1 worker-2` to follow startup. PostgreSQL initializes the schema on first startup and stores data in the named volume. To build the JAR separately, run `mvn package` with JDK 21. Use `mvn -v` to check which JDK Maven uses.

## Architecture

```mermaid
flowchart LR
  Client --> API[Spring Boot API]
  API --> DB[(PostgreSQL)]
  W1[Worker 1] --> DB
  W2[Worker 2] --> DB
```

A worker reserves an execution slot and starts a Java 21 virtual thread before claiming an eligible step. That thread commits the lease before running the action and records the result in a separate transaction. Independent branches can overlap on the same worker or across workers.

Each worker defaults to 10 concurrent attempts. Set the Spring property `workflow.worker.max-concurrent-executions` or the environment variable `WORKFLOW_WORKER_MAX_CONCURRENT_EXECUTIONS` to a positive integer. Compose passes the environment variable through to both workers. The limit applies per worker and includes attempts waiting to record their result.

## Usage

```sh
curl -i -H "Content-Type: application/json" --data-binary @examples/parallel.json http://localhost:8080/workflows
curl http://localhost:8080/workflows
```

The parallel demo takes about 18 seconds with the default worker settings. In Zipkin, look for the three branches after `fetch`, two `enrich` attempts separated by a 1.5-second backoff, and two publishing prerequisites running after `aggregate`. All actions simulate work, and the run ends successfully.

On Windows PowerShell, use `curl.exe`. Replace `{id}` below with the ID in the submission response.

| Method | Path | Result |
| --- | --- | --- |
| POST | `/workflows` | Create a run and return its ID and Location |
| GET | `/workflows?limit=50&offset=0` | List run summaries, newest first |
| GET | `/workflows/{id}` | Definition, run status, and step histories |
| GET | `/workflows/{id}/steps/{stepId}` | Step status and attempts |
| POST | `/workflows/{id}/retry` | Create a fresh run from a failed run |

Omitting a step's retry policy gives it one attempt. The policy accepts `maxRetries`, `initialDelayMs`, and `strategy` (`FIXED` or `EXPONENTIAL`). The demo actions are `SLEEP`, `FAIL_FIRST`, and `ALWAYS_FAIL`. All accept a duration in `input.durationMs` up to 10000. `FAIL_FIRST` also accepts `input.failures`, which defaults to one. The API returns 400 for invalid definitions, 404 for unknown run or step IDs, and 409 for retrying a run outside `FAILED`.

## Verification

| Command | Requirements | Coverage |
| --- | --- | --- |
| `mvn test` | Java 21 | DAG validation, state and retry rules, HTTP contracts, mocked JDBC adapter, worker capacity and shutdown, trace context |
| `mvn -Ppostgres-integration verify` | Java 21 and a running Docker daemon | Real PostgreSQL 16 claim contention, `SKIP LOCKED`, concurrent JSONB completion and join, expired lease recovery, stale-token rejection, retry exhaustion, bounded worker drain, and context restart |
| `mvn -Pintegration verify` | Running Compose stack | HTTP submission of the parallel demo, branch overlap, dependency ordering, and enrichment retry. Prints the run ID. |
| `powershell -File test/smoke.ps1` | Running Compose stack | Sequential and parallel execution, terminal failure, attempt history, and manual workflow retry |
| `powershell -File test/observability.ps1` | Running observability stack | Zipkin spans, Loki log correlation, and Grafana trace links |
| Worker shutdown and failure procedures below | Running Compose stack | Actual container stop, abrupt kill, network partition, and persistence across Compose restart |

Run the PostgreSQL integration profile separately from the HTTP integration profile. Testcontainers starts its own PostgreSQL 16 container on an ephemeral port and applies the production schema. The suite uses the Spring-managed production store with independent transactions. It advances persisted lease deadlines directly for recovery tests, which avoids waiting for leases in real time. The ordinary Maven test phase runs without contacting Docker. To point the HTTP integration test at another API, set `-Dworkflow.api.url=http://127.0.0.1:8080`.

The HTTP demo verifies overlap and ordering using PostgreSQL wall-clock timestamps. A backward host clock adjustment can make attempt durations or ordering appear incorrect. The PostgreSQL join test also verifies ordering directly by checking that the join cannot be claimed before all branches complete.

### Local traces and logs

Start the optional observability stack with:

```sh
docker compose -f docker-compose.yml -f compose.observability.yml up --build -d
```

Submit a sample workflow and copy the returned run ID. In Zipkin at `http://localhost:9411`, search for the tag `workflow.run.id=<id>`. The `workflow.start` span records submission and is the parent of each attempt span, including retries. Its W3C trace context is stored with the run, so workers can restore it after polling PostgreSQL. The root span measures submission, while the timestamps of its children show execution and parallel overlap. This profile exports workflow spans only, each with the workflow ID tag.

In Grafana at `http://localhost:3000`, open **Explore**, choose **Workflow logs**, and query `{service_name=~"workflow-.+"} |= "workflowId=<id>"`. Expand an attempt log to see its `traceId`, `spanId`, `workflowId`, `stepId`, and `attempt`, then click **Open in Zipkin**. Run `powershell -File test/observability.ps1` to verify correlation with the parallel example. Use `docker compose logs db` for PostgreSQL server logs. Zipkin keeps traces in memory, while Loki stores logs in a named volume.

### Workflow checks

Run `powershell -File test/smoke.ps1` after the API and workers start. It checks sequential dependency ordering, overlapping branches, retry counts, failure propagation, and manual retry lineage. To require the parallel example to span distinct workers, set `WORKFLOW_WORKER_MAX_CONCURRENT_EXECUTIONS=1` before starting both workers and pass `-RequireDistinctWorkers` to the smoke or observability script.

### Worker shutdown and failure

The worker stops admitting claims and drains accepted work for up to 15 seconds. Configure the wait with the Spring property `workflow.worker.shutdown-timeout-seconds` or the environment variable `WORKFLOW_WORKER_SHUTDOWN_TIMEOUT_SECONDS`. Both Compose workers have a 25-second stop grace period. The worker drains before Spring destroys the database pool and closes the optional OpenTelemetry SDK. The SDK gets up to five seconds to flush. If you increase the drain timeout substantially, increase the Compose grace period to leave time for that flush and the rest of Spring shutdown.

1. Submit `examples/recovery.json`. While attempt 1 is `RUNNING`, find its worker using the hostname portion of `workerId` and `docker compose ps` or `docker inspect`.
2. Run `docker compose stop <worker-service>` before the step completes. The run should reach `COMPLETED` with one successful attempt by the stopped worker. Restart it with `docker compose start <worker-service>`.
3. Submit the example again. While its first attempt is running, use `docker compose kill <worker-service>` to stop that worker abruptly. The surviving worker should record `Worker lease expired` for attempt 1 and complete attempt 2. Restart the stopped worker after the check.

For partition recovery, disconnect the executing worker from the Compose network before it finishes using `docker network disconnect <network> <container>`. Reconnect it with `docker network connect <network> <container>` after the other worker recovers the run. Check that the expired attempt has an error and the second attempt completed. For persistence, bring the stack down and up again without removing volumes, then query the same run ID.
