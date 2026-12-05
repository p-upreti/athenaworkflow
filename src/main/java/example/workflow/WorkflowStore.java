package example.workflow;

import static example.workflow.Workflow.*;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

/**
 * Persists workflow runs and coordinates execution across workers.
 *
 * Workers serialize state transitions through PostgreSQL row locks.
 * Claims and completions use separate transactions, allowing step
 * handlers to execute concurrently without holding database locks.
 */
@Repository
class WorkflowStore {
    private static final Logger log = LoggerFactory.getLogger(WorkflowStore.class);
    record Summary(UUID id, UUID retryOf, Instant createdAt, Status status, String name) {}
    record Run(UUID id, UUID retryOf, Instant createdAt, Status status, State state) {}

    private final JdbcClient db;
    private final ObjectMapper json;

    WorkflowStore(JdbcClient db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    @Transactional
    public UUID submit(Definition definition) {
        return insert(definition, null);
    }

    @Transactional
    public UUID retry(UUID id) {
        Run run = get(id);
        if (run.status() != Status.FAILED) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Run must be failed");
        }
        return insert(run.state().definition(), id);
    }

    private UUID insert(Definition definition, UUID retryOf) {
        UUID id = UUID.randomUUID();
        Span span = WorkflowTelemetry.span("workflow.start", id).setNoParent().startSpan();
        try (Scope ignored = span.makeCurrent()) {
            persistNewRun(definition, retryOf, id);
            WorkflowTelemetry.log(log.atInfo(), id, "-", 0, "SUBMITTED");
            return id;
        } catch (RuntimeException ex) {
            span.recordException(ex);
            span.setStatus(StatusCode.ERROR);
            throw ex;
        } finally {
            span.end();
        }
    }

    private void persistNewRun(Definition definition, UUID retryOf, UUID id) {
        Instant now = databaseTime();
        db.sql("""
                INSERT INTO workflow_run(id, retry_of, created_at, status, next_check, document)
                VALUES (:id, :retryOf, :now, 'PENDING', :now, CAST(:document AS jsonb))
                """)
                .param("id", id).param("retryOf", retryOf, Types.OTHER)
                .param("now", now.atOffset(ZoneOffset.UTC))
                .param("document", encode(State.initial(definition, now, WorkflowTelemetry.capture()))).update();
    }

    Run get(UUID id) {
        return db.sql("SELECT * FROM workflow_run WHERE id = :id").param("id", id)
                .query(this::read).optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Run not found"));
    }

    List<Summary> list(int limit, long offset) {
        return db.sql("""
                SELECT id, retry_of, created_at, status, document->'definition'->>'name' AS name
                FROM workflow_run ORDER BY created_at DESC, id DESC LIMIT :limit OFFSET :offset
                """)
                .param("limit", limit).param("offset", offset)
                .query((rs, index) -> new Summary(rs.getObject("id", UUID.class),
                        rs.getObject("retry_of", UUID.class), time(rs, "created_at"),
                        Status.valueOf(rs.getString("status")), rs.getString("name"))).list();
    }
    /**
     * Claims one eligible step from a due workflow.
     *
     * SKIP LOCKED allows competing workers to continue processing other
     * workflows when a run is already being updated. The claim transaction
     * records the lease and ownership token before execution begins.
     *
     * May return empty when the selected workflow only requires
     * lease recovery or has no immediately eligible steps.
     */
    @Transactional
    public Optional<Claim> claim(String workerId) {
        Optional<Run> candidate = db.sql("""
                SELECT * FROM workflow_run
                WHERE next_check <= statement_timestamp()
                ORDER BY next_check, id
                LIMIT 1 FOR UPDATE SKIP LOCKED
                """).query(this::read).optional();
        if (candidate.isEmpty()) return Optional.empty();

        Run run = candidate.get();
        Instant now = databaseTime();
        State state = run.state();
        state.expire(now);
        Claim claim = null;
        if (state.status() != Status.FAILED) {
            for (Node node : state.definition().steps()) {
                Step step = state.steps().get(node.id());
                if (state.ready(node) && !step.availableAt.isAfter(now)) {
                    if (state.traceContext() == null || state.traceContext().isEmpty()) {
                        state = initializeExistingTrace(run.id(), state);
                        run = new Run(run.id(), run.retryOf(), run.createdAt(), run.status(), state);
                    }
                    claim = step.start(run.id(), node, workerId, now).withTraceContext(state.traceContext());
                    break;
                }
            }
        }
        save(run);
        return Optional.ofNullable(claim);
    }

    private State initializeExistingTrace(UUID id, State state) {
        Span span = WorkflowTelemetry.span("workflow.resume", id).setNoParent().startSpan();
        try (Scope ignored = span.makeCurrent()) {
            return new State(state.definition(), state.steps(), WorkflowTelemetry.capture());
        } finally {
            span.end();
        }
    }

    /**
     * Records the attempt outcome and reschedules the run in one transaction.
     * Returns false if the token or lease is no longer valid when checked under the lock.
     */
    @Transactional
    public boolean finish(Claim claim, String error) {
        Run run = db.sql("SELECT * FROM workflow_run WHERE id = :id FOR UPDATE")
                .param("id", claim.runId()).query(this::read).single();
        Instant now = databaseTime();
        Step step = run.state().steps().get(claim.node().id());
        // A delayed worker may return after its lease has expired or
        // another worker has claimed a retry. Reject stale completions
        // to protect the current attempt's state.
        if (step.status != Status.RUNNING || !claim.token().equals(step.token)
                || !step.leaseUntil.isAfter(now)) return false;
        step.finish(claim.node().retry(), now, error);
        save(run);
        return true;
    }

    private void save(Run run) {
        Instant due = run.state().nextCheck();
        db.sql("""
                UPDATE workflow_run
                SET status = :status, next_check = :due, document = CAST(:document AS jsonb)
                WHERE id = :id
                """)
                .param("id", run.id()).param("status", run.state().status().name())
                .param("due", due == null ? null : due.atOffset(ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                .param("document", encode(run.state())).update();
    }
    // Sample after locking so time spent waiting for the row counts against the lease.
    // A shared database clock also avoids differences between worker clocks.
    private Instant databaseTime() {
        return db.sql("SELECT clock_timestamp() AS now").query((rs, index) -> time(rs, "now")).single();
    }

    private Run read(ResultSet rs, int index) throws SQLException {
        try {
            return new Run(rs.getObject("id", UUID.class), rs.getObject("retry_of", UUID.class),
                    time(rs, "created_at"), Status.valueOf(rs.getString("status")),
                    json.readValue(rs.getString("document"), State.class));
        } catch (JsonProcessingException ex) {
            throw new SQLException("Invalid stored workflow", ex);
        }
    }

    private String encode(State state) {
        try {
            return json.writeValueAsString(state);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Cannot serialize workflow", ex);
        }
    }

    private static Instant time(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, OffsetDateTime.class).toInstant();
    }
}
