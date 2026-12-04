package example.workflow;

import static example.workflow.Workflow.*;
import static org.assertj.core.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class WorkerTest {
    private final WorkflowStore store = mock(WorkflowStore.class);
    private final ExecutorService executor = mock(ExecutorService.class);
    private final Worker worker = new Worker(store, 1, Duration.ofSeconds(15), executor);

    @BeforeEach
    void runSubmittedTasksInlineForOutcomeAssertions() {
        worker.start();
        doAnswer(invocation -> {
            invocation.getArgument(0, Runnable.class).run();
            return null;
        }).when(executor).execute(any(Runnable.class));
    }

    @Test
    void idlePollDoesNotAttemptCompletion() {
        when(store.claim(anyString())).thenReturn(Optional.empty());
        worker.poll();
        worker.poll();
        verify(store, times(2)).claim(anyString());
        verifyNoMoreInteractions(store);
        verify(executor, times(2)).execute(any(Runnable.class));
    }

    @ParameterizedTest
    @MethodSource("outcomes")
    void reportsActionOutcome(Action action, int attempt, String error) {
        Claim claim = claim(action, attempt);
        when(store.claim(anyString())).thenReturn(Optional.of(claim)).thenReturn(Optional.empty());
        when(store.finish(claim, error)).thenReturn(true);
        worker.poll();
        verify(store).finish(claim, error);
    }

    private static Stream<Arguments> outcomes() {
        return Stream.of(arguments(Action.SLEEP, 1, null),
                arguments(Action.FAIL_FIRST, 1, "Simulated transient failure"),
                arguments(Action.FAIL_FIRST, 2, "Simulated transient failure"),
                arguments(Action.FAIL_FIRST, 3, null),
                arguments(Action.ALWAYS_FAIL, 1, "Simulated permanent failure"));
    }

    @Test
    void doesNotResubmitACompletionRejectedAfterLeaseLoss() {
        Claim claim = claim(Action.SLEEP, 1);
        when(store.claim(anyString())).thenReturn(Optional.of(claim)).thenReturn(Optional.empty());
        when(store.finish(claim, null)).thenReturn(false);
        worker.poll();
        verify(store).finish(claim, null);
        verify(store, times(2)).claim(anyString());
        verifyNoMoreInteractions(store);
    }

    @Test
    void preservesInterruptAndLeavesLeasedAttemptForRecovery() {
        Claim claim = claim(Action.SLEEP, 1);
        when(store.claim(anyString())).thenReturn(Optional.of(claim)).thenReturn(Optional.empty());
        Thread.currentThread().interrupt();
        try {
            worker.poll();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        verify(store, never()).finish(any(), nullable(String.class));
    }

    @Test
    void completionFailureReleasesCapacityWithoutReexecutingAction() {
        Claim first = claim(Action.SLEEP, 1);
        Claim second = claim(Action.SLEEP, 1);
        when(store.claim(anyString())).thenReturn(Optional.of(first))
                .thenReturn(Optional.of(second)).thenReturn(Optional.empty());
        when(store.finish(first, null)).thenThrow(new IllegalStateException("database unavailable"));
        worker.poll();
        verify(store).finish(first, null);
        verify(store).finish(second, null);
    }

    @Test
    void claimFailureReleasesCapacityForTheNextPoll() {
        Claim next = claim(Action.SLEEP, 1);
        when(store.claim(anyString())).thenThrow(new IllegalStateException("database unavailable"))
                .thenReturn(Optional.of(next)).thenReturn(Optional.empty());
        assertThatThrownBy(worker::poll).hasMessage("database unavailable");
        worker.poll();
        verify(store).finish(next, null);
    }

    @Test
    void rejectedSubmissionReleasesCapacityWithoutClaimingWork() {
        Claim next = claim(Action.SLEEP, 1);
        when(store.claim(anyString())).thenReturn(Optional.of(next)).thenReturn(Optional.empty());
        doThrow(new RejectedExecutionException("executor stopped")).doAnswer(invocation -> {
            invocation.getArgument(0, Runnable.class).run();
            return null;
        }).when(executor).execute(any(Runnable.class));

        assertThatThrownBy(worker::poll).isInstanceOf(RejectedExecutionException.class);
        verifyNoInteractions(store);
        worker.poll();
        verify(store).finish(next, null);
    }

    @Test
    void dispatchesMultipleVirtualThreadsAndStopsClaimingWhenFull() throws InterruptedException {
        Claim first = claim(Action.SLEEP, 1);
        Claim second = claim(Action.SLEEP, 1);
        CountDownLatch bothExecuting = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        var threads = java.util.concurrent.ConcurrentHashMap.<Thread>newKeySet();
        when(store.claim(anyString())).thenReturn(Optional.of(first))
                .thenReturn(Optional.of(second)).thenReturn(Optional.empty());
        when(store.finish(any(), isNull())).thenAnswer(invocation -> {
            threads.add(Thread.currentThread());
            bothExecuting.countDown();
            return release.await(5, TimeUnit.SECONDS);
        });
        Worker concurrent = new Worker(store, 2, 15);
        concurrent.start();
        try {
            concurrent.poll();
            assertThat(bothExecuting.await(5, TimeUnit.SECONDS)).isTrue();
            concurrent.poll();
            verify(store, times(2)).claim(anyString());
            assertThat(threads).hasSize(2).allMatch(Thread::isVirtual);
        } finally {
            release.countDown();
            concurrent.stop();
        }
    }

    @Test
    void refusesNonPositiveCapacityAndSkipsClaimsAfterShutdown() {
        assertThatThrownBy(() -> new Worker(store, 0, 15)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Worker(store, 1, 0)).isInstanceOf(IllegalArgumentException.class);
        worker.stop();
        verify(executor).shutdown();
        worker.poll();
        verifyNoInteractions(store);
    }

    @Test
    void drainsAnInProgressClaimAndFinishesItsAttemptDuringShutdown() throws Exception {
        Claim claim = claim(Action.SLEEP, 1);
        CountDownLatch claimEntered = new CountDownLatch(1);
        CountDownLatch allowClaim = new CountDownLatch(1);
        when(store.claim(anyString())).thenAnswer(invocation -> {
            claimEntered.countDown();
            if (!allowClaim.await(5, TimeUnit.SECONDS)) throw new AssertionError("Claim was not released");
            return Optional.of(claim);
        });
        when(store.finish(claim, null)).thenReturn(true);

        try (var tasks = Executors.newVirtualThreadPerTaskExecutor();
             var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            Worker draining = new Worker(store, 2, Duration.ofSeconds(5), tasks);
            draining.start();
            var poll = callers.submit(draining::poll);
            try {
                assertThat(claimEntered.await(5, TimeUnit.SECONDS)).isTrue();
                var stop = callers.submit((Runnable) draining::stop);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(tasks::isShutdown);
                assertThat(stop.isDone()).isFalse();
                draining.poll();
                verify(store, times(1)).claim(anyString());
                allowClaim.countDown();
                stop.get(5, TimeUnit.SECONDS);
                poll.get(5, TimeUnit.SECONDS);
                verify(store).finish(claim, null);
                verifyNoMoreInteractions(store);
            } finally {
                allowClaim.countDown();
                draining.stop();
            }
        }
    }

    @Test
    void executorRejectionRacingWithShutdownDoesNotClaim() throws Exception {
        CountDownLatch submitting = new CountDownLatch(1);
        CountDownLatch reject = new CountDownLatch(1);
        when(executor.awaitTermination(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(true);
        doAnswer(invocation -> {
            submitting.countDown();
            if (!reject.await(5, TimeUnit.SECONDS)) throw new AssertionError("Submission was not released");
            throw new RejectedExecutionException("stopped");
        }).when(executor).execute(any(Runnable.class));

        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var poll = callers.submit(worker::poll);
            try {
                assertThat(submitting.await(5, TimeUnit.SECONDS)).isTrue();
                worker.stop();
            } finally {
                reject.countDown();
            }
            poll.get(5, TimeUnit.SECONDS);
            verifyNoInteractions(store);
            verify(executor, never()).shutdownNow();
        }
    }

    @Test
    void waitsForAnActiveAttemptToPersistItsResult() throws Exception {
        Claim claim = claim(Action.SLEEP, 1);
        CountDownLatch finishing = new CountDownLatch(1);
        CountDownLatch allowFinish = new CountDownLatch(1);
        when(store.claim(anyString())).thenReturn(Optional.of(claim));
        when(store.finish(claim, null)).thenAnswer(invocation -> {
            finishing.countDown();
            if (!allowFinish.await(5, TimeUnit.SECONDS)) throw new AssertionError("Completion was not released");
            return true;
        });
        try (var tasks = Executors.newVirtualThreadPerTaskExecutor();
             var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            Worker draining = new Worker(store, 1, Duration.ofSeconds(5), tasks);
            draining.start();
            try {
                draining.poll();
                assertThat(finishing.await(5, TimeUnit.SECONDS)).isTrue();
                var stop = callers.submit((Runnable) draining::stop);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(tasks::isShutdown);
                assertThat(stop.isDone()).isFalse();
                allowFinish.countDown();
                stop.get(5, TimeUnit.SECONDS);
                assertThat(tasks.isTerminated()).isTrue();
                verify(store).finish(claim, null);
            } finally {
                allowFinish.countDown();
                draining.stop();
            }
        }
    }

    @Test
    void timeoutInterruptsActiveAttemptAndItsLeaseRemainsRecoverable() throws Exception {
        Instant now = Instant.parse("2025-01-01T00:00:00Z");
        Node node = new Node("step", Action.SLEEP, JsonNodeFactory.instance.objectNode().put("durationMs", 10_000),
                List.of(), new Retry(1, 0, Backoff.FIXED));
        State state = State.initial(new Definition("test", List.of(node)), now);
        Step step = state.steps().get("step");
        Claim claim = step.start(UUID.randomUUID(), node, "stopped-worker", now);
        when(store.claim(anyString())).thenReturn(Optional.of(claim));

        try (var tasks = Executors.newVirtualThreadPerTaskExecutor()) {
            Worker draining = new Worker(store, 1, Duration.ofMillis(100), tasks);
            draining.start();
            draining.poll();
            draining.stop();
            assertThat(tasks.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            verify(store, never()).finish(any(), nullable(String.class));
        }

        assertThat(step.status).isEqualTo(Status.RUNNING);
        state.expire(now.plusSeconds(15));
        assertThat(step.status).isEqualTo(Status.RETRYING);
        assertThat(step.attempts.getFirst().error()).isEqualTo("Worker lease expired");
        Claim recovered = step.start(claim.runId(), node, "healthy-worker", now.plusSeconds(15));
        assertThat(recovered.attempt()).isEqualTo(2);
        assertThat(recovered.token()).isNotEqualTo(claim.token());
    }

    @Test
    void shutdownReturnsEvenWhenAnInProgressClaimDoesNotRespondToInterruption() throws Exception {
        CountDownLatch claimEntered = new CountDownLatch(1);
        Semaphore release = new Semaphore(0);
        when(store.claim(anyString())).thenAnswer(invocation -> {
            claimEntered.countDown();
            release.acquireUninterruptibly();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            return Optional.empty();
        });
        try (var tasks = Executors.newVirtualThreadPerTaskExecutor();
             var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            Worker draining = new Worker(store, 1, Duration.ofMillis(100), tasks);
            draining.start();
            var poll = callers.submit(draining::poll);
            try {
                assertThat(claimEntered.await(5, TimeUnit.SECONDS)).isTrue();
                callers.submit((Runnable) draining::stop).get(3, TimeUnit.SECONDS);
                assertThat(tasks.isTerminated()).isFalse();
            } finally {
                release.release();
            }
            poll.get(5, TimeUnit.SECONDS);
        }
    }

    private static Claim claim(Action action, int attempt) {
        Node node = new Node("step", action, JsonNodeFactory.instance.objectNode().put("failures", 2), null, null);
        return new Claim(UUID.randomUUID(), node, attempt, UUID.randomUUID(), java.util.Map.of());
    }
}
