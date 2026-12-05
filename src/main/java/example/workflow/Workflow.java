package example.workflow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.time.Instant;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

public final class Workflow {
    public enum Status { PENDING, RUNNING, COMPLETED, FAILED, RETRYING }
    public enum Action { SLEEP, FAIL_FIRST, ALWAYS_FAIL }
    public enum Backoff { FIXED, EXPONENTIAL }
    public record Definition(String name, List<Node> steps) {}
    public record Node(String id, Action action, JsonNode input, List<String> dependsOn, Retry retry) {}
    public record Retry(int maxRetries, long initialDelayMs, Backoff strategy) {
        long delay(int attempt) {
            long multiplier = strategy == Backoff.FIXED ? 1 : 1L << (attempt - 1);
            return Math.min(300_000, initialDelayMs * multiplier);
        }
    }
    /** History for one execution. A failed attempt may leave its step eligible for retry. */
    public record Attempt(int number, String workerId, Instant startedAt, Instant endedAt,
                          Status status, String error) {}
    record Claim(UUID runId, Node node, int attempt, UUID token, Map<String, String> traceContext) {
        Claim withTraceContext(Map<String, String> context) {
            return new Claim(runId, node, attempt, token, context);
        }
    }

    static Definition validate(Definition request) {
        require(request != null && request.name() != null && !request.name().isBlank()
                && request.name().length() <= 128, "Provide a name of up to 128 characters");
        require(request.steps() != null && !request.steps().isEmpty()
                && request.steps().size() <= 100, "Provide 1 to 100 steps");
        Map<String, Integer> degrees = new HashMap<>();
        Map<String, List<String>> children = new HashMap<>();
        List<Node> nodes = new ArrayList<>();
        for (Node node : request.steps()) {
            require(node != null && node.id() != null && node.id().matches("[A-Za-z0-9_-]{1,64}"),
                    "Invalid step ID");
            require(node.action() != null, "Action is required for " + node.id());
            List<String> parents = node.dependsOn() == null ? List.of() : node.dependsOn();
            require(parents.stream().noneMatch(Objects::isNull)
                    && new HashSet<>(parents).size() == parents.size(), "Invalid dependencies");
            require(degrees.putIfAbsent(node.id(), parents.size()) == null, "Duplicate step ID");
            for (String parent : parents) {
                children.computeIfAbsent(parent, key -> new ArrayList<>()).add(node.id());
            }
            JsonNode input = node.input() == null ? JsonNodeFactory.instance.objectNode() : node.input();
            require(input.isObject() && input.toString().length() <= 4096, "Invalid step input");
            checkInteger(input, "durationMs", 10_000);
            checkInteger(input, "failures", 10);
            Retry retry = node.retry() == null ? new Retry(0, 500, Backoff.EXPONENTIAL) : node.retry();
            require(retry.maxRetries() >= 0 && retry.maxRetries() <= 10 && retry.initialDelayMs() >= 0
                    && retry.initialDelayMs() <= 60_000 && retry.strategy() != null, "Invalid retry policy");
            nodes.add(new Node(node.id(), node.action(), input, List.copyOf(parents), retry));
        }
        require(degrees.keySet().containsAll(children.keySet()), "Unknown dependency");
        Queue<String> roots = new ArrayDeque<>();
        degrees.forEach((id, degree) -> {
            if (degree == 0) roots.add(id);
        });
        // Kahn's topological sort removes nodes with no remaining
        // dependencies. Any unvisited nodes indicate a cycle.

        int visited = 0;
        while (!roots.isEmpty()) {
            visited++;
            for (String child : children.getOrDefault(roots.remove(), List.of())) {
                if (degrees.merge(child, -1, Integer::sum) == 0) roots.add(child);
            }
        }
        require(visited == nodes.size(), "Workflow contains a cycle");
        return new Definition(request.name(), List.copyOf(nodes));
    }

    private static void checkInteger(JsonNode input, String key, int max) {
        JsonNode value = input.get(key);
        require(value == null || (value.isIntegralNumber() && value.canConvertToInt()
                && value.intValue() >= 0 && value.intValue() <= max), "Invalid " + key);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
    }

    public record State(Definition definition, Map<String, Step> steps, Map<String, String> traceContext) {
        static State initial(Definition definition, Instant now) {
            return initial(definition, now, Map.of());
        }

        static State initial(Definition definition, Instant now, Map<String, String> traceContext) {
            Map<String, Step> steps = new LinkedHashMap<>();
            for (Node node : definition.steps()) {
                Step step = new Step();
                step.availableAt = now;
                steps.put(node.id(), step);
            }
            return new State(definition, steps, traceContext);
        }

        Status status() {
            if (steps.values().stream().anyMatch(step -> step.status == Status.FAILED)) return Status.FAILED;
            if (steps.values().stream().allMatch(step -> step.status == Status.COMPLETED)) return Status.COMPLETED;
            return steps.values().stream().anyMatch(step -> !step.attempts.isEmpty())
                    ? Status.RUNNING : Status.PENDING;
        }

        boolean ready(Node node) {
            Status status = steps.get(node.id()).status;
            return (status == Status.PENDING || status == Status.RETRYING)
                    && node.dependsOn().stream().allMatch(id -> steps.get(id).status == Status.COMPLETED);
        }
        /**
         * Returns the earliest time at which this workflow needs attention.
         * This may be an eligible step's availability time or an active
         * execution lease's expiration time.
         *
         * Failed workflows still require lease checks for outstanding attempts.
         * Returns null when no further scheduling is required.
         */
        Instant nextCheck() {
            boolean failed = status() == Status.FAILED;
            Instant earliest = null;
            for (Node node : definition.steps()) {
                Step step = steps.get(node.id());
                Instant due = step.status == Status.RUNNING ? step.leaseUntil : null;
                if (!failed && ready(node)) due = step.availableAt;
                if (due != null && (earliest == null || due.isBefore(earliest))) earliest = due;
            }
            return earliest;
        }

        void expire(Instant now) {
            for (Node node : definition.steps()) {
                Step step = steps.get(node.id());
                if (step.status == Status.RUNNING && !step.leaseUntil.isAfter(now)) {
                    // Treat an expired lease as a failed attempt so worker crashes
                    // follow the same retry and backoff policy as handler failures.
                    step.finish(node.retry(), now, "Worker lease expired");
                }
            }
        }
    }
    /**
     * Mutable execution state for a single workflow step.
     * The corresponding Node holds the step's configuration.
     */
    public static final class Step {
        public Status status = Status.PENDING;
        public Instant availableAt;
        public Instant leaseUntil;
        public UUID token;
        public List<Attempt> attempts = new ArrayList<>();

        Claim start(UUID runId, Node node, String worker, Instant now) {
            // A new token fences off any previous worker still holding a claim for this step.
            token = UUID.randomUUID();
            leaseUntil = now.plusSeconds(15);
            status = Status.RUNNING;
            int number = attempts.size() + 1;
            attempts.add(new Attempt(number, worker, now, null, Status.RUNNING, null));
            return new Claim(runId, node, number, token, Map.of());
        }

        void finish(Retry retry, Instant now, String error) {
            Attempt previous = attempts.get(attempts.size() - 1);
            status = error == null ? Status.COMPLETED : Status.FAILED;
            attempts.set(attempts.size() - 1, new Attempt(previous.number(), previous.workerId(),
                    previous.startedAt(), now, status, error));
            // Preserve the failed attempt in execution history even when
            // the step itself transitions to RETRYING.
            if (error != null && previous.number() <= retry.maxRetries()) {
                status = Status.RETRYING;
                availableAt = now.plusMillis(retry.delay(previous.number()));
            }
            token = null;
            leaseUntil = null;
        }
    }

    private Workflow() {}
}
