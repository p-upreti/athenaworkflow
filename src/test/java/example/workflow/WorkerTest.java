package example.workflow;

import static example.workflow.Workflow.*;
import static org.assertj.core.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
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
    private final Worker worker = new Worker(store, 1, executor);

    @BeforeEach
    void runSubmittedTasksInlineForOutcomeAssertions() {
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
        verify(executor, never()).execute(any(Runnable.class));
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
    void rejectedSubmissionReleasesCapacityAndLeavesAttemptForLeaseRecovery() {
        Claim rejected = claim(Action.SLEEP, 1);
        Claim next = claim(Action.SLEEP, 1);
        when(store.claim(anyString())).thenReturn(Optional.of(rejected))
                .thenReturn(Optional.of(next)).thenReturn(Optional.empty());
        doThrow(new RejectedExecutionException("executor stopped")).doAnswer(invocation -> {
            invocation.getArgument(0, Runnable.class).run();
            return null;
        }).when(executor).execute(any(Runnable.class));

        assertThatThrownBy(worker::poll).isInstanceOf(RejectedExecutionException.class);
        worker.poll();
        verify(store, never()).finish(eq(rejected), nullable(String.class));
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
        Worker concurrent = new Worker(store, 2);
        try {
            concurrent.poll();
            assertThat(bothExecuting.await(5, TimeUnit.SECONDS)).isTrue();
            concurrent.poll();
            verify(store, times(2)).claim(anyString());
            assertThat(threads).hasSize(2).allMatch(Thread::isVirtual);
        } finally {
            release.countDown();
            concurrent.shutdown();
        }
    }

    @Test
    void refusesNonPositiveCapacityAndSkipsClaimsAfterShutdown() {
        assertThatThrownBy(() -> new Worker(store, 0, executor)).isInstanceOf(IllegalArgumentException.class);
        worker.shutdown();
        verify(executor).shutdownNow();
        when(executor.isShutdown()).thenReturn(true);
        worker.poll();
        verifyNoInteractions(store);
    }

    private static Claim claim(Action action, int attempt) {
        Node node = new Node("step", action, JsonNodeFactory.instance.objectNode().put("failures", 2), null, null);
        return new Claim(UUID.randomUUID(), node, attempt, UUID.randomUUID(), java.util.Map.of());
    }
}
