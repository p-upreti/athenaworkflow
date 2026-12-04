package example.workflow;

import static example.workflow.Workflow.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.server.ResponseStatusException;

class WorkflowStoreTest {
    private static final UUID ID = UUID.fromString("33ea354f-b7f8-4061-9849-650df27d409f");
    private static final Instant NOW = Instant.parse("2025-01-01T00:00:00Z");
    private final JdbcClient db = mock(JdbcClient.class);
    private final ObjectMapper json = JsonMapper.builder().addModule(new JavaTimeModule()).build();
    private final WorkflowStore store = new WorkflowStore(db, json);
    private final Definition definition = validate(new Definition("demo", List.of(
            new Node("root", Action.SLEEP, null, null, new Retry(1, 0, Backoff.FIXED)),
            new Node("child", Action.SLEEP, null, List.of("root"), null))));

    @Test
    void submitsFreshPendingRun() throws Exception {
        clock(NOW);
        JdbcClient.StatementSpec insert = statement("INSERT INTO workflow_run");

        UUID id = store.submit(definition);

        verify(insert).param("id", id);
        verify(insert).param(eq("retryOf"), isNull(), anyInt());
        State saved = captureDocument(insert);
        assertThat(saved.status()).isEqualTo(Status.PENDING);
        assertThat(saved.definition()).isEqualTo(definition);
    }

    @Test
    void failedRunCanBeRetriedWithFreshAttemptsAndLineage() throws Exception {
        State state = State.initial(definition, NOW);
        Step root = state.steps().get("root");
        Node node = definition.steps().getFirst();
        for (int attempt = 0; attempt < 2; attempt++) {
            root.start(ID, node, "worker", NOW);
            root.finish(node.retry(), NOW, "failure");
        }
        row("SELECT * FROM workflow_run WHERE", state);
        clock(NOW);
        JdbcClient.StatementSpec insert = statement("INSERT INTO workflow_run");

        assertThat(store.retry(ID)).isNotEqualTo(ID);
        verify(insert).param("retryOf", ID, java.sql.Types.OTHER);
        State fresh = captureDocument(insert);
        assertThat(fresh.status()).isEqualTo(Status.PENDING);
        assertThat(fresh.steps().get("root").attempts).isEmpty();
    }

    @Test
    void missingRunReturnsNotFoundAndPendingRunCannotBeRetried() throws Exception {
        var query = rows(statement("SELECT * FROM workflow_run WHERE"));
        when(query.optional()).thenReturn(Optional.empty());
        assertThatThrownBy(() -> store.get(ID))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        ex -> assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND));
        row("SELECT * FROM workflow_run WHERE", State.initial(definition, NOW));
        assertThatThrownBy(() -> store.retry(ID))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        ex -> assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.CONFLICT));
        verify(db, never()).sql(contains("INSERT INTO workflow_run"));
    }

    @Test
    void returnsNoClaimWhenNothingIsDue() {
        var query = rows(statement("FOR UPDATE SKIP LOCKED"));
        when(query.optional()).thenReturn(Optional.empty());
        assertThat(store.claim("worker")).isEmpty();
        verify(db, never()).sql(contains("UPDATE workflow_run"));
    }

    @Test
    void recoversExpiredLeaseAndClaimsRetryWithNewToken() throws Exception {
        Map<String, String> traceContext = Map.of(
                "traceparent", "00-00000000000000000000000000000001-0000000000000002-01",
                "tracestate", "vendor=value");
        State state = State.initial(definition, NOW, traceContext);
        Node node = definition.steps().getFirst();
        Claim previous = state.steps().get("root").start(ID, node, "first", NOW);
        row("FOR UPDATE SKIP LOCKED", state);
        clock(NOW.plusSeconds(15));
        JdbcClient.StatementSpec update = statement("UPDATE workflow_run");

        Claim claimed = store.claim("second").orElseThrow();

        assertThat(claimed.attempt()).isEqualTo(2);
        assertThat(claimed.token()).isNotEqualTo(previous.token());
        assertThat(claimed.traceContext()).isEqualTo(traceContext);
        State saved = captureDocument(update);
        assertThat(saved.traceContext()).isEqualTo(traceContext);
        assertThat(saved.steps().get("root").attempts).extracting(Attempt::status)
                .containsExactly(Status.FAILED, Status.RUNNING);
        assertThat(saved.steps().get("child").attempts).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"expired lease", "mismatched token", "completed step"})
    void rejectsStaleCompletionWithoutUpdating(String scenario) throws Exception {
        State state = State.initial(definition, NOW);
        Node node = definition.steps().getFirst();
        Step step = state.steps().get("root");
        Claim claim = step.start(ID, node, "first", NOW);
        if (scenario.equals("mismatched token")) {
            step.finish(node.retry(), NOW, "first failed");
            step.start(ID, node, "second", NOW);
        }
        if (scenario.equals("completed step")) step.finish(node.retry(), NOW, null);
        row("FOR UPDATE", state);
        clock(scenario.equals("expired lease") ? NOW.plusSeconds(15) : NOW);

        assertThat(store.finish(claim, null)).isFalse();
        verify(db, never()).sql(contains("UPDATE workflow_run"));
    }

    @Test
    void validCompletionPersistsAttemptAndMakesDependentEligible() throws Exception {
        State state = State.initial(definition, NOW);
        Node root = definition.steps().getFirst();
        Claim claim = state.steps().get("root").start(ID, root, "worker", NOW);
        row("FOR UPDATE", state);
        clock(NOW.plusSeconds(1));
        JdbcClient.StatementSpec update = statement("UPDATE workflow_run");

        assertThat(store.finish(claim, null)).isTrue();
        State saved = captureDocument(update);
        assertThat(saved.steps().get("root").attempts.getFirst().status()).isEqualTo(Status.COMPLETED);
        assertThat(saved.ready(definition.steps().get(1))).isTrue();
        assertThat(saved.nextCheck()).isEqualTo(NOW);
    }

    private JdbcClient.StatementSpec statement(String sqlFragment) {
        JdbcClient.StatementSpec spec = mock(JdbcClient.StatementSpec.class, RETURNS_SELF);
        doReturn(spec).when(db).sql(contains(sqlFragment));
        return spec;
    }

    private JdbcClient.MappedQuerySpec<Object> rows(JdbcClient.StatementSpec spec) {
        @SuppressWarnings("unchecked")
        JdbcClient.MappedQuerySpec<Object> query = mock(JdbcClient.MappedQuerySpec.class);
        when(spec.query(org.mockito.ArgumentMatchers.<RowMapper<Object>>any())).thenReturn(query);
        return query;
    }

    private void row(String sqlFragment, State state) throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject("id", UUID.class)).thenReturn(ID);
        when(rs.getObject("created_at", OffsetDateTime.class)).thenReturn(NOW.atOffset(ZoneOffset.UTC));
        when(rs.getString("status")).thenReturn(state.status().name());
        when(rs.getString("document")).thenReturn(json.writeValueAsString(state));
        mapRow(statement(sqlFragment), rs);
    }

    private void clock(Instant instant) throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject("now", OffsetDateTime.class)).thenReturn(instant.atOffset(ZoneOffset.UTC));
        mapRow(statement("SELECT clock_timestamp()"), rs);
    }

    private static void mapRow(JdbcClient.StatementSpec spec, ResultSet rs) {
        when(spec.query(org.mockito.ArgumentMatchers.<RowMapper<Object>>any())).thenAnswer(call -> {
            RowMapper<Object> mapper = call.getArgument(0);
            @SuppressWarnings("unchecked")
            JdbcClient.MappedQuerySpec<Object> result = mock(JdbcClient.MappedQuerySpec.class);
            Object mapped = mapper.mapRow(rs, 0);
            when(result.single()).thenReturn(mapped);
            when(result.optional()).thenReturn(Optional.of(mapped));
            return result;
        });
    }

    private State captureDocument(JdbcClient.StatementSpec spec) throws Exception {
        ArgumentCaptor<String> document = ArgumentCaptor.forClass(String.class);
        verify(spec).param(eq("document"), document.capture());
        verify(spec).update();
        return json.readValue(document.getValue(), State.class);
    }
}
