package example.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ParallelWorkflowIT {
    private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(5);
    private static final URI API = URI.create(System.getProperty("workflow.api.url", "http://127.0.0.1:8080"));
    private static final Set<String> TERMINAL = Set.of("COMPLETED", "FAILED");
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void completesParallelWorkflowAndRecoversTransientFailure() throws Exception {
        try (HttpClient client = HttpClient.newBuilder().connectTimeout(HTTP_TIMEOUT).build()) {
            var submission = client.send(request("/workflows")
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofFile(Path.of("examples", "parallel.json"))).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(submission.statusCode()).as("submit response: %s", submission.body()).isEqualTo(201);
            String id = json.readTree(submission.body()).required("id").asText();
            String runPath = "/workflows/" + id;
            System.out.printf("Parallel workflow %s%nStatus: %s%n", id, API.resolve(runPath));

            JsonNode run = await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(300))
                    .until(() -> getRun(client, runPath), state -> TERMINAL.contains(state.required("status").asText()));
            assertThat(run.required("status").asText()).as("workflow %s: %s", id, run).isEqualTo("COMPLETED");
            JsonNode steps = run.required("steps");
            assertOverlaps(steps, "process", "validate");
            assertOverlaps(steps, "build-report", "prepare-index");
            for (JsonNode step : run.required("definition").required("steps")) {
                String stepId = step.required("id").asText();
                assertThat(steps.required(stepId).required("status").asText()).isEqualTo("COMPLETED");
                Instant started = time(attempts(steps, stepId).required(0), "startedAt");
                for (JsonNode dependency : step.required("dependsOn")) {
                    JsonNode parents = attempts(steps, dependency.asText());
                    assertThat(started).as("%s started after %s", stepId, dependency.asText())
                            .isAfterOrEqualTo(time(parents.required(parents.size() - 1), "endedAt"));
                }
            }
            JsonNode enrich = attempts(steps, "enrich");
            assertThat(enrich.size()).isEqualTo(2);
            assertThat(enrich.required(0).required("status").asText()).isEqualTo("FAILED");
            assertThat(enrich.required(1).required("status").asText()).isEqualTo("COMPLETED");
            assertThat(time(enrich.required(1), "startedAt"))
                    .isAfterOrEqualTo(time(enrich.required(0), "endedAt").plusMillis(1500));
        }
    }

    private JsonNode getRun(HttpClient client, String path) throws Exception {
        var response = client.send(request(path).GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("status response: %s", response.body()).isEqualTo(200);
        return json.readTree(response.body());
    }

    private static HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(API.resolve(path)).timeout(HTTP_TIMEOUT);
    }

    private static JsonNode attempts(JsonNode steps, String stepId) {
        return steps.required(stepId).required("attempts");
    }

    private static void assertOverlaps(JsonNode steps, String first, String second) {
        JsonNode a = attempts(steps, first).required(0);
        JsonNode b = attempts(steps, second).required(0);
        assertThat(time(a, "startedAt")).as("%s overlaps %s", first, second).isBefore(time(b, "endedAt"));
        assertThat(time(b, "startedAt")).as("%s overlaps %s", second, first).isBefore(time(a, "endedAt"));
    }

    private static Instant time(JsonNode attempt, String field) {
        return Instant.parse(attempt.required(field).asText());
    }
}
