package example.workflow;

import static example.workflow.Workflow.*;
import static org.assertj.core.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

class WorkflowTest {
    private static final Instant NOW = Instant.parse("2025-01-01T00:00:00Z");
    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;
    private static final Retry RETRY = new Retry(2, 500, Backoff.EXPONENTIAL);

    private static Node node(String id, String... parents) {
        return new Node(id, Action.SLEEP, null, List.of(parents), null);
    }

    private static Definition definition(Node... nodes) {
        return new Definition("test", Arrays.asList(nodes));
    }

    @Test
    void validatesUnorderedDagWithMaximumLengthIdentifiersAndPopulatesDefaults() {
        String id = "A".repeat(64);
        Definition validated = validate(new Definition("n".repeat(128), List.of(
                node("join", id), new Node(id, Action.SLEEP, null, null, null))));

        assertThat(validated.steps().get(0).dependsOn()).containsExactly(id);
        Node root = validated.steps().get(1);
        assertThat(root.dependsOn()).isEmpty();
        assertThat(root.input().isObject()).isTrue();
        assertThat(root.retry()).isEqualTo(new Retry(0, 500, Backoff.EXPONENTIAL));
    }

    @Test
    void acceptsMaximumStepCountAndInputAndRetryBoundaries() {
        List<Node> nodes = IntStream.range(0, 100).mapToObj(i -> new Node("step" + i, Action.FAIL_FIRST,
                JSON.objectNode().put("durationMs", 10_000).put("failures", 10),
                List.of(), new Retry(10, 60_000, Backoff.FIXED))).toList();
        assertThat(validate(new Definition("maximum", nodes)).steps()).containsExactlyElementsOf(nodes);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidDefinitions")
    void rejectsInvalidDefinition(String scenario, Definition definition, String message) {
        assertThatThrownBy(() -> validate(definition))
                .isInstanceOfSatisfying(ResponseStatusException.class, ex -> {
                    assertThat(ex.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    assertThat(ex.getReason()).contains(message);
                });
    }

    private static Stream<Arguments> invalidDefinitions() {
        return Stream.of(
                arguments("missing definition", null, "name"),
                arguments("missing name", new Definition(null, List.of(node("a"))), "name"),
                arguments("blank name", new Definition(" ", List.of(node("a"))), "name"),
                arguments("long name", new Definition("x".repeat(129), List.of(node("a"))), "name"),
                arguments("missing steps", new Definition("test", null), "1 to 100"),
                arguments("empty graph", definition(), "1 to 100"),
                arguments("too many steps", new Definition("test",
                        IntStream.range(0, 101).mapToObj(i -> node("s" + i)).toList()), "1 to 100"),
                arguments("null step", definition((Node) null), "Invalid step ID"),
                arguments("missing ID", definition(node(null)), "Invalid step ID"),
                arguments("blank ID", definition(node("")), "Invalid step ID"),
                arguments("invalid ID characters", definition(node("bad/id")), "Invalid step ID"),
                arguments("long ID", definition(node("a".repeat(65))), "Invalid step ID"),
                arguments("duplicate ID", definition(node("a"), node("a")), "Duplicate step ID"),
                arguments("missing action", definition(new Node("a", null, null, null, null)), "Action"),
                arguments("missing dependency target", definition(node("a", "missing")), "Unknown dependency"),
                arguments("duplicate dependencies", definition(node("a"), node("b", "a", "a")), "Invalid dependencies"),
                arguments("null dependency", definition(new Node("a", Action.SLEEP, null,
                        Arrays.asList((String) null), null)), "Invalid dependencies"),
                arguments("self cycle", definition(node("a", "a")), "cycle"),
                arguments("disconnected cycle", definition(node("root"), node("a", "b"), node("b", "a")), "cycle"),
                arguments("array input", input(JSON.arrayNode()), "Invalid step input"),
                arguments("oversize input", input(JSON.objectNode().put("value", "x".repeat(4096))), "Invalid step input"),
                arguments("text duration", input(JSON.objectNode().put("durationMs", "10")), "durationMs"),
                arguments("fractional duration", input(JSON.objectNode().put("durationMs", 1.5)), "durationMs"),
                arguments("negative duration", input(JSON.objectNode().put("durationMs", -1)), "durationMs"),
                arguments("long duration", input(JSON.objectNode().put("durationMs", 10_001)), "durationMs"),
                arguments("integer overflow", input(JSON.objectNode().put("durationMs", 4_294_967_296L)), "durationMs"),
                arguments("negative failures", input(JSON.objectNode().put("failures", -1)), "failures"),
                arguments("too many simulated failures", input(JSON.objectNode().put("failures", 11)), "failures"),
                arguments("explicit null field", input(JSON.objectNode().putNull("failures")), "failures"),
                arguments("negative retries", retry(new Retry(-1, 0, Backoff.FIXED)), "Invalid retry"),
                arguments("too many retries", retry(new Retry(11, 0, Backoff.FIXED)), "Invalid retry"),
                arguments("negative delay", retry(new Retry(1, -1, Backoff.FIXED)), "Invalid retry"),
                arguments("excessive delay", retry(new Retry(1, 60_001, Backoff.FIXED)), "Invalid retry"),
                arguments("missing strategy", retry(new Retry(1, 0, null)), "Invalid retry"));
    }

    private static Definition input(JsonNode input) {
        return definition(new Node("a", Action.SLEEP, input, null, null));
    }

    private static Definition retry(Retry retry) {
        return definition(new Node("a", Action.SLEEP, null, null, retry));
    }

    @Test
    void fanOutAndJoinWaitForAllDependencies() {
        Definition graph = validate(definition(node("fetch"), node("a", "fetch"),
                node("b", "fetch"), node("join", "a", "b")));
        State state = State.initial(graph, NOW);
        Node fetch = graph.steps().get(0);
        Node a = graph.steps().get(1);
        Node b = graph.steps().get(2);
        Node join = graph.steps().get(3);

        assertThat(state.status()).isEqualTo(Status.PENDING);
        assertThat(state.ready(fetch)).isTrue();
        assertThat(state.ready(a)).isFalse();
        assertThat(state.nextCheck()).isEqualTo(NOW);
        Step root = state.steps().get("fetch");
        root.start(UUID.randomUUID(), fetch, "worker", NOW);
        assertThat(state.ready(fetch)).isFalse();
        assertThat(state.status()).isEqualTo(Status.RUNNING);
        assertThat(state.nextCheck()).isEqualTo(NOW.plusSeconds(15));
        root.finish(fetch.retry(), NOW.plusSeconds(1), null);

        assertThat(state.ready(a)).isTrue();
        assertThat(state.ready(b)).isTrue();
        assertThat(state.ready(join)).isFalse();
        complete(state, a);
        assertThat(state.ready(join)).isFalse();
        complete(state, b);
        assertThat(state.ready(join)).isTrue();
        complete(state, join);
        assertThat(state.status()).isEqualTo(Status.COMPLETED);
        assertThat(state.nextCheck()).isNull();
    }

    @Test
    void expiryRecordsFailureAtDeadlineThenSchedulesRetryWithNewToken() {
        Definition graph = validate(retry(RETRY));
        Node node = graph.steps().getFirst();
        State state = State.initial(graph, NOW);
        Step step = state.steps().get("a");
        UUID runId = UUID.randomUUID();
        Claim first = step.start(runId, node, "lost-worker", NOW);
        Instant deadline = NOW.plusSeconds(15);
        state.expire(deadline.minusNanos(1));
        assertThat(step.status).isEqualTo(Status.RUNNING);
        state.expire(deadline);
        assertThat(step.status).isEqualTo(Status.RETRYING);
        assertThat(step.token).isNull();
        assertThat(step.leaseUntil).isNull();
        assertThat(state.nextCheck()).isEqualTo(deadline.plusMillis(500));
        assertThat(step.attempts).containsExactly(new Attempt(1, "lost-worker", NOW, deadline,
                Status.FAILED, "Worker lease expired"));

        Claim second = step.start(runId, node, "healthy-worker", step.availableAt);
        assertThat(second.token()).isNotEqualTo(first.token());
        assertThat(second.attempt()).isEqualTo(2);
        step.finish(RETRY, deadline.plusSeconds(1), null);
        assertThat(state.status()).isEqualTo(Status.COMPLETED);
        assertThat(step.attempts).extracting(Attempt::status).containsExactly(Status.FAILED, Status.COMPLETED);
    }

    @Test
    void exhaustionFailsWorkflowAndStopsNewWorkButKeepsOutstandingLeaseDue() {
        Definition graph = validate(definition(
                new Node("a", Action.ALWAYS_FAIL, null, List.of(), RETRY), node("b"), node("c", "a")));
        State state = State.initial(graph, NOW);
        Node a = graph.steps().getFirst();
        Node b = graph.steps().get(1);
        Step step = state.steps().get("a");
        state.steps().get("b").start(UUID.randomUUID(), b, "worker-b", NOW);
        for (int attempt = 1; attempt <= 3; attempt++) {
            Instant start = step.availableAt;
            step.start(UUID.randomUUID(), a, "worker-a", start);
            step.finish(RETRY, start, "failure");
            assertThat(step.status).isEqualTo(attempt < 3 ? Status.RETRYING : Status.FAILED);
            if (attempt < 3) assertThat(step.availableAt).isEqualTo(start.plusMillis(attempt * 500L));
        }
        assertThat(step.attempts).extracting(Attempt::number).containsExactly(1, 2, 3);
        assertThat(state.status()).isEqualTo(Status.FAILED);
        assertThat(state.ready(graph.steps().get(2))).isFalse();
        assertThat(state.nextCheck()).isEqualTo(NOW.plusSeconds(15));
        state.expire(NOW.plusSeconds(15));
        assertThat(state.nextCheck()).isNull();
    }

    @Test
    void backoffSupportsFixedZeroAndCappedExponentialDelays() {
        assertThat(new Retry(10, 700, Backoff.FIXED).delay(10)).isEqualTo(700);
        assertThat(new Retry(10, 0, Backoff.EXPONENTIAL).delay(10)).isZero();
        assertThat(new Retry(10, 60_000, Backoff.EXPONENTIAL).delay(10)).isEqualTo(300_000);
    }

    private static void complete(State state, Node node) {
        Step step = state.steps().get(node.id());
        step.start(UUID.randomUUID(), node, "worker", NOW.plusSeconds(1));
        step.finish(node.retry(), NOW.plusSeconds(2), null);
    }
}
