package example.workflow;

import static example.workflow.Workflow.*;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import jakarta.annotation.PreDestroy;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Profile("worker")
@Component
class Worker {
    private static final Logger log = LoggerFactory.getLogger(Worker.class);
    private final WorkflowStore store;
    private final ExecutorService executor;
    private final Semaphore capacity;
    private final String id = System.getenv().getOrDefault("HOSTNAME", "worker") + "/" + UUID.randomUUID();

    @Autowired
    Worker(WorkflowStore store, @Value("${workflow.worker.max-concurrent-executions:10}") int maxConcurrentExecutions) {
        this(store, maxConcurrentExecutions, Executors.newVirtualThreadPerTaskExecutor());
    }

    Worker(WorkflowStore store, int maxConcurrentExecutions, ExecutorService executor) {
        if (maxConcurrentExecutions < 1) {
            throw new IllegalArgumentException("workflow.worker.max-concurrent-executions must be positive");
        }
        this.store = store;
        this.executor = executor;
        this.capacity = new Semaphore(maxConcurrentExecutions);
    }

    @Scheduled(fixedDelay = 200)
    void poll() {
        while (!executor.isShutdown() && capacity.tryAcquire()) {
            boolean dispatched = false;
            try {
                Claim claim = store.claim(id).orElse(null);
                if (claim == null) {
                    return;
                }
                executor.execute(() -> {
                    try {
                        execute(claim);
                    } finally {
                        capacity.release();
                    }
                });
                dispatched = true;
            } finally {
                // After submission, the task owns the permit.
                if (!dispatched) {
                    capacity.release();
                }
            }
        }
    }

    @PreDestroy
    void shutdown() {
        executor.shutdownNow();
    }

    private void execute(Claim claim) {
        Span span = WorkflowTelemetry.span("workflow.step.execute", claim.runId())
                .setParent(WorkflowTelemetry.restore(claim.traceContext()))
                .setAttribute("workflow.step.id", claim.node().id())
                .setAttribute("workflow.step.action", claim.node().action().name())
                .setAttribute("workflow.step.attempt", claim.attempt())
                .startSpan();
        try (Scope ignored = span.makeCurrent()) {
            executeAttempt(claim, span);
        } catch (RuntimeException ex) {
            span.recordException(ex);
            span.setStatus(StatusCode.ERROR);
            try (Scope ignored = span.makeCurrent()) {
                WorkflowTelemetry.log(log.atError().setCause(ex), claim.runId(), claim.node().id(),
                        claim.attempt(), "EXECUTION_ERROR");
            }
        } finally {
            span.end();
        }
    }

    private void executeAttempt(Claim claim, Span span) {
        Node node = claim.node();
        try {
            Thread.sleep(node.input().path("durationMs").asLong(0));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            span.setStatus(StatusCode.ERROR, "Worker interrupted");
            WorkflowTelemetry.log(log.atWarn(), claim.runId(), node.id(), claim.attempt(), "INTERRUPTED");
            return;
        }
        String error = switch (node.action()) {
            case SLEEP -> null;
            case FAIL_FIRST -> claim.attempt() <= node.input().path("failures").asInt(1)
                    ? "Simulated transient failure" : null;
            case ALWAYS_FAIL -> "Simulated permanent failure";
        };
        if (!store.finish(claim, error)) {
            span.setStatus(StatusCode.ERROR, "Lease lost");
            WorkflowTelemetry.log(log.atWarn(), claim.runId(), node.id(), claim.attempt(), "LEASE_LOST");
            return;
        }
        if (error != null) span.setStatus(StatusCode.ERROR, error);
        WorkflowTelemetry.log(log.atInfo(), claim.runId(), node.id(), claim.attempt(),
                error == null ? "COMPLETED" : error);
    }
}
