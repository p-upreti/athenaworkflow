package example.workflow;

import static example.workflow.Workflow.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;

class WorkflowStorePostgresIT {
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16");
    private static final Retry ONE_RETRY = new Retry(1, 0, Backoff.FIXED);
    private static ConfigurableApplicationContext application;
    private WorkflowStore store;
    private JdbcClient jdbc;

    @BeforeAll
    static void startPostgres() {
        POSTGRES.start();
        application = openContext();
    }

    @AfterAll
    static void stopPostgres() {
        try {
            if (application != null) application.close();
        } finally {
            POSTGRES.stop();
        }
    }

    @BeforeEach
    void resetDatabase() {
        store = application.getBean(WorkflowStore.class);
        jdbc = application.getBean(JdbcClient.class);
        jdbc.sql("TRUNCATE workflow_run").update();
    }

    @Test
    void onlyOneOfTwelveContendersClaimsTheSameStep() throws Exception {
        UUID runId = store.submit(graph(node("only", ONE_RETRY)));
        List<Claim> claims = concurrently(12, index -> store.claim("contender-" + index))
                .stream().flatMap(Optional::stream).toList();

        assertThat(claims).hasSize(1);
        Claim winner = claims.getFirst();
        WorkflowStore.Run persisted = store.get(runId);
        assertThat(winner.runId()).isEqualTo(runId);
        assertThat(persisted.status()).isEqualTo(Status.RUNNING);
        assertThat(persisted.state().steps().values()).filteredOn(step -> step.token != null).hasSize(1);
        Step step = persisted.state().steps().get("only");
        assertThat(step.token).isEqualTo(winner.token());
        assertThat(step.leaseUntil).isAfter(step.attempts.getFirst().startedAt());
        assertThat(step.attempts).singleElement().satisfies(attempt -> {
            assertThat(attempt.number()).isEqualTo(1);
            assertThat(attempt.status()).isEqualTo(Status.RUNNING);
            assertThat(attempt.endedAt()).isNull();
        });
    }

    @Test
    void skipLockedClaimsAnotherRunWhileTheOldestRowIsStillLocked() throws Exception {
        UUID oldest = store.submit(graph(node("first", null)));
        UUID other = store.submit(graph(node("second", null)));
        jdbc.sql("UPDATE workflow_run SET next_check = 'epoch' WHERE id = :id").param("id", oldest).update();
        var transaction = new TransactionTemplate(application.getBean(PlatformTransactionManager.class));
        var locked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var holding = workers.submit(() -> transaction.executeWithoutResult(status -> {
                jdbc.sql("SELECT id FROM workflow_run WHERE id = :id FOR UPDATE")
                        .param("id", oldest).query(UUID.class).single();
                locked.countDown();
                awaitRelease(release);
            }));
            try {
                assertThat(locked.await(5, TimeUnit.SECONDS)).isTrue();
                // Require the other claim to finish before releasing the oldest row.
                var claimant = workers.submit(() -> store.claim("non-blocking-worker").orElseThrow());
                assertThat(claimant.get(5, TimeUnit.SECONDS).runId()).isEqualTo(other);
                assertThat(store.get(oldest).state().steps().get("first").attempts).isEmpty();
                assertThat(store.get(other).state().steps().get("second").attempts).hasSize(1);
            } finally {
                release.countDown();
            }
            holding.get(5, TimeUnit.SECONDS);
        }
        assertThat(store.claim("after-unlock")).get().extracting(Claim::runId).isEqualTo(oldest);
    }

    @Test
    void concurrentCompletionsPreserveAllTwentyBranchesAndUnlockTheJoin() throws Exception {
        List<String> branches = IntStream.range(0, 20).mapToObj(index -> "branch-" + index).toList();
        List<Node> nodes = new ArrayList<>();
        branches.forEach(id -> nodes.add(node(id, null)));
        nodes.add(node("join", null, branches.toArray(String[]::new)));
        UUID runId = store.submit(validate(new Definition("fan-out and join", nodes)));
        List<Claim> claims = branches.stream().map(id -> store.claim("worker-" + id).orElseThrow()).toList();
        assertThat(claims).extracting(claim -> claim.node().id()).containsExactlyInAnyOrderElementsOf(branches);
        assertThat(claims).extracting(Claim::token).doesNotHaveDuplicates();
        assertThat(store.claim("join-probe")).isEmpty();

        assertThat(concurrently(19, index -> store.finish(claims.get(index), null))).containsOnly(true);
        WorkflowStore.Run partial = store.get(runId);
        assertThat(partial.state().steps().get("join").attempts).isEmpty();
        assertThat(partial.state().steps().values()).filteredOn(step -> step.status == Status.COMPLETED).hasSize(19);
        assertThat(store.claim("join-probe")).isEmpty();

        assertThat(store.finish(claims.getLast(), null)).isTrue();
        Claim join = store.claim("aggregator").orElseThrow();
        assertThat(join.node().id()).isEqualTo("join");
        assertThat(store.finish(join, null)).isTrue();
        assertCompletedOnce(runId, 21);
        assertThat(store.claim("extra-worker")).isEmpty();
    }

    @Test
    void reclaimsExpiredLeaseAndRejectsStaleCompletionWithoutChangingHistory() {
        UUID runId = store.submit(graph(node("task", ONE_RETRY)));
        Claim lost = store.claim("lost-worker").orElseThrow();
        Attempt original = store.get(runId).state().steps().get("task").attempts.getFirst();
        expireLease(lost);

        Claim replacement = store.claim("healthy-worker").orElseThrow();
        assertThat(replacement.attempt()).isEqualTo(2);
        assertThat(replacement.token()).isNotEqualTo(lost.token());
        Step recovered = store.get(runId).state().steps().get("task");
        assertThat(recovered.token).isEqualTo(replacement.token());
        assertThat(recovered.attempts).hasSize(2);
        assertThat(recovered.attempts.getFirst()).satisfies(attempt -> {
            assertThat(attempt.number()).isEqualTo(1);
            assertThat(attempt.workerId()).isEqualTo(original.workerId());
            assertThat(attempt.startedAt()).isEqualTo(original.startedAt());
            assertThat(attempt.endedAt()).isAfterOrEqualTo(original.startedAt());
            assertThat(attempt.status()).isEqualTo(Status.FAILED);
            assertThat(attempt.error()).isEqualTo("Worker lease expired");
        });
        assertThat(recovered.attempts.getLast().workerId()).isEqualTo("healthy-worker");
        assertThat(recovered.attempts.getLast().status()).isEqualTo(Status.RUNNING);
        String beforeStaleWrite = persistedDocument(runId);
        assertThat(store.finish(lost, null)).isFalse();
        assertThat(persistedDocument(runId)).isEqualTo(beforeStaleWrite);
        assertThat(store.get(runId).status()).isEqualTo(Status.RUNNING);

        assertThat(store.finish(replacement, null)).isTrue();
        Step completed = store.get(runId).state().steps().get("task");
        assertThat(completed.attempts).extracting(Attempt::status).containsExactly(Status.FAILED, Status.COMPLETED);
        assertThat(completed.attempts.getLast().endedAt()).isNotNull();
        assertThat(completed.token).isNull();
        assertThat(store.get(runId).status()).isEqualTo(Status.COMPLETED);
    }

    @Test
    void expiredFinalAttemptFailsRunAndBlocksDependentStep() {
        UUID runId = store.submit(graph(node("task", ONE_RETRY), node("dependent", null, "task")));
        expireLease(store.claim("first-worker").orElseThrow());
        Claim last = store.claim("second-worker").orElseThrow();
        assertThat(last.attempt()).isEqualTo(2);
        expireLease(last);

        assertThat(store.claim("reaper")).isEmpty();
        WorkflowStore.Run failed = store.get(runId);
        assertThat(failed.status()).isEqualTo(Status.FAILED);
        Step task = failed.state().steps().get("task");
        assertThat(task.status).isEqualTo(Status.FAILED);
        assertThat(task.token).isNull();
        assertThat(task.attempts).extracting(Attempt::error).containsExactly("Worker lease expired", "Worker lease expired");
        Step dependent = failed.state().steps().get("dependent");
        assertThat(dependent.status).isEqualTo(Status.PENDING);
        assertThat(dependent.attempts).isEmpty();
        assertNotDue(runId);
    }

    @Test
    void realWorkerDrainsAllWorkWithinItsConfiguredCapacity() {
        int limit = 2;
        List<Node> nodes = IntStream.range(0, 8).mapToObj(index -> new Node("task-" + index,
                Action.SLEEP, JsonNodeFactory.instance.objectNode().put("durationMs", 350), List.of(), null)).toList();
        UUID runId = store.submit(validate(new Definition("bounded work", nodes)));
        Worker worker = new Worker(store, limit, 5);
        worker.start();
        try {
            await().pollInSameThread().pollInterval(Duration.ofMillis(50)).atMost(Duration.ofSeconds(15))
                    .until(() -> {
                        worker.poll();
                        return store.get(runId).status() == Status.COMPLETED;
                    });
        } finally {
            worker.stop();
        }

        assertCompletedOnce(runId, 8);
        List<Attempt> attempts = store.get(runId).state().steps().values().stream()
                .map(step -> step.attempts.getFirst()).toList();
        for (Attempt attempt : attempts) {
            Instant start = attempt.startedAt();
            long inFlight = attempts.stream().filter(other -> !other.startedAt().isAfter(start)
                    && other.endedAt().isAfter(start)).count();
            assertThat(inFlight).isBetween(1L, (long) limit);
        }
        assertThat(attempts.stream().map(Attempt::workerId).distinct()).hasSize(1);
    }

    @Test
    void freshSpringContextRetainsHistoryAndCanResumeTheSameRun() {
        UUID runId;
        Claim interrupted;
        Attempt completedBeforeRestart;
        try (var original = openContext()) {
            WorkflowStore before = original.getBean(WorkflowStore.class);
            runId = before.submit(graph(node("upstream", null), node("downstream", ONE_RETRY, "upstream")));
            assertThat(before.finish(before.claim("original-worker").orElseThrow(), null)).isTrue();
            State persisted = before.get(runId).state();
            completedBeforeRestart = persisted.steps().get("upstream").attempts.getFirst();
            interrupted = before.claim("original-worker").orElseThrow(() -> new AssertionError(
                    "Expected a downstream claim after upstream completion. " + downstreamSnapshot(runId, persisted)));
            assertThat(interrupted.runId()).isEqualTo(runId);
            assertThat(interrupted.node().id()).isEqualTo("downstream");
        }
        expireLease(interrupted);

        try (var restarted = openContext()) {
            WorkflowStore after = restarted.getBean(WorkflowStore.class);
            WorkflowStore.Run reopened = after.get(runId);
            assertThat(reopened.status()).isEqualTo(Status.RUNNING);
            assertThat(reopened.state().steps().get("upstream").attempts).containsExactly(completedBeforeRestart);
            assertThat(reopened.state().steps().get("downstream").token).isEqualTo(interrupted.token());
            Claim retry = after.claim("restarted-worker").orElseThrow();
            assertThat(retry.node().id()).isEqualTo("downstream");
            assertThat(retry.attempt()).isEqualTo(2);
            assertThat(after.finish(retry, null)).isTrue();
        }
        WorkflowStore.Run completed = store.get(runId);
        assertThat(completed.status()).isEqualTo(Status.COMPLETED);
        assertThat(completed.state().steps().get("upstream").attempts).containsExactly(completedBeforeRestart);
        assertThat(completed.state().steps().get("downstream").attempts).extracting(Attempt::status)
                .containsExactly(Status.FAILED, Status.COMPLETED);
    }

    private static <T> List<T> concurrently(int count, IntFunction<T> operation) throws Exception {
        var ready = new CyclicBarrier(count);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<T>> futures = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                int worker = index;
                futures.add(workers.submit(() -> {
                    // Synchronize before entering the store so each contender opens its own transaction.
                    ready.await(5, TimeUnit.SECONDS);
                    return operation.apply(worker);
                }));
            }
            List<T> results = new ArrayList<>();
            for (Future<T> future : futures) results.add(future.get(15, TimeUnit.SECONDS));
            return results;
        }
    }

    private static void awaitRelease(CountDownLatch release) {
        try {
            if (!release.await(12, TimeUnit.SECONDS)) throw new AssertionError("Lock holder was not released");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Lock holder was interrupted", ex);
        }
    }

    private void expireLease(Claim claim) {
        // Move the persisted deadline and the due index together, then let production claim logic reap it.
        int updated = jdbc.sql("""
                UPDATE workflow_run
                SET next_check = 'epoch',
                    document = jsonb_set(document, ARRAY['steps', CAST(:step AS text), 'leaseUntil'],
                                         to_jsonb('1970-01-01T00:00:00Z'::text), false)
                WHERE id = :id AND document #>> ARRAY['steps', CAST(:step AS text), 'token'] = :token
                """).param("id", claim.runId()).param("step", claim.node().id())
                .param("token", claim.token().toString()).update();
        assertThat(updated).isEqualTo(1);
    }

    private String persistedDocument(UUID id) {
        return jdbc.sql("SELECT document::text FROM workflow_run WHERE id = :id")
                .param("id", id).query(String.class).single();
    }

    private String downstreamSnapshot(UUID id, State state) {
        Node downstream = state.definition().steps().stream()
                .filter(node -> node.id().equals("downstream")).findFirst().orElseThrow();
        return jdbc.sql("""
                SELECT status, next_check, next_check <= statement_timestamp() AS due,
                       statement_timestamp() AS statement_time,
                       clock_timestamp() AS clock_time
                FROM workflow_run WHERE id = :id
                """).param("id", id).query((rs, row) -> """
                run=%s, before claim: upstream=%s, downstream=%s, downstream.availableAt=%s, dependency ready=%s
                after empty claim: status=%s, next_check=%s, statement_timestamp()=%s, clock_timestamp()=%s, due=%s
                """.formatted(id, state.steps().get("upstream").status,
                        state.steps().get(downstream.id()).status, state.steps().get(downstream.id()).availableAt,
                        state.ready(downstream), rs.getString("status"),
                        rs.getString("next_check"), rs.getString("statement_time"), rs.getString("clock_time"),
                        rs.getString("due"))).optional().orElse("Workflow row missing after claim for run " + id);
    }

    private void assertCompletedOnce(UUID id, int count) {
        WorkflowStore.Run run = store.get(id);
        assertThat(run.status()).isEqualTo(Status.COMPLETED);
        assertThat(run.state().steps().values()).hasSize(count).allSatisfy(step -> {
            assertThat(step.status).isEqualTo(Status.COMPLETED);
            assertThat(step.token).isNull();
            assertThat(step.attempts).singleElement().satisfies(attempt -> {
                assertThat(attempt.number()).isEqualTo(1);
                assertThat(attempt.status()).isEqualTo(Status.COMPLETED);
                assertThat(attempt.endedAt()).isNotNull();
            });
        });
        assertNotDue(id);
    }

    private void assertNotDue(UUID id) {
        assertThat(jdbc.sql("SELECT next_check IS NULL FROM workflow_run WHERE id = :id")
                .param("id", id).query(Boolean.class).single()).isTrue();
    }

    private static Definition graph(Node... nodes) {
        return validate(new Definition("integration test", List.of(nodes)));
    }

    private static Node node(String id, Retry retry, String... dependencies) {
        return new Node(id, Action.SLEEP, null, List.of(dependencies), retry);
    }

    private static ConfigurableApplicationContext openContext() {
        String jdbcUrl = POSTGRES.getJdbcUrl();
        String separator = jdbcUrl.contains("?") ? "&" : "?";
        return new SpringApplicationBuilder(StoreConfiguration.class)
                .web(WebApplicationType.NONE)
                .run("--spring.datasource.url=" + jdbcUrl + separator + "connectTimeout=3&socketTimeout=15",
                        "--spring.datasource.username=" + POSTGRES.getUsername(),
                        "--spring.datasource.password=" + POSTGRES.getPassword(),
                        "--spring.datasource.hikari.maximum-pool-size=24",
                        "--spring.datasource.hikari.minimum-idle=1",
                        "--spring.datasource.hikari.connection-timeout=5000",
                        "--spring.datasource.hikari.connection-init-sql=SET statement_timeout TO '10s'",
                        "--spring.sql.init.mode=always", "--spring.sql.init.schema-locations=classpath:schema.sql");
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import(WorkflowStore.class)
    static class StoreConfiguration {}
}
