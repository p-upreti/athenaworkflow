package example.workflow;

import static example.workflow.Workflow.*;
import static org.assertj.core.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class WorkerTest {
    private final WorkflowStore store = mock(WorkflowStore.class);
    private final Worker worker = new Worker(store);

    @Test
    void idlePollDoesNotAttemptCompletion() {
        when(store.claim(anyString())).thenReturn(Optional.empty());
        worker.poll();
        verify(store).claim(anyString());
        verifyNoMoreInteractions(store);
    }

    @ParameterizedTest
    @MethodSource("outcomes")
    void reportsActionOutcome(Action action, int attempt, String error) {
        Claim claim = claim(action, attempt);
        when(store.claim(anyString())).thenReturn(Optional.of(claim));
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
        when(store.claim(anyString())).thenReturn(Optional.of(claim));
        when(store.finish(claim, null)).thenReturn(false);
        worker.poll();
        verify(store).finish(claim, null);
        verify(store).claim(anyString());
        verifyNoMoreInteractions(store);
    }

    @Test
    void preservesInterruptAndLeavesLeasedAttemptForRecovery() {
        Claim claim = claim(Action.SLEEP, 1);
        when(store.claim(anyString())).thenReturn(Optional.of(claim));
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
    void propagatesPersistenceFailureWithoutReexecutingAction() {
        Claim claim = claim(Action.SLEEP, 1);
        when(store.claim(anyString())).thenReturn(Optional.of(claim));
        when(store.finish(claim, null)).thenThrow(new IllegalStateException("database unavailable"));
        assertThatThrownBy(worker::poll).isInstanceOf(IllegalStateException.class)
                .hasMessage("database unavailable");
        verify(store).finish(claim, null);
    }

    private static Claim claim(Action action, int attempt) {
        Node node = new Node("step", action, JsonNodeFactory.instance.objectNode().put("failures", 2), null, null);
        return new Claim(UUID.randomUUID(), node, attempt, UUID.randomUUID(), java.util.Map.of());
    }
}
