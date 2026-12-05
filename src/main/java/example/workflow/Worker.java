package example.workflow;

import static example.workflow.Workflow.*;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;


@Profile("worker")
@Component
class Worker implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(Worker.class);
    private final WorkflowStore store;
    private final ExecutorService executor;
    private final Semaphore capacity;
    private final Duration shutdownTimeout;
    private final AtomicBoolean running = new AtomicBoolean();
    private final String id = System.getenv().getOrDefault("HOSTNAME", "worker") + "/" + UUID.randomUUID();

    @Autowired
    Worker(WorkflowStore store,
           @Value("${workflow.worker.max-concurrent-executions}") int maxConcurrentExecutions,
           @Value("${workflow.worker.shutdown-timeout-seconds}") int shutdownTimeoutSeconds) {
        this(store, maxConcurrentExecutions, Duration.ofSeconds(shutdownTimeoutSeconds),
                Executors.newVirtualThreadPerTaskExecutor());
    }

    Worker(WorkflowStore store, int maxConcurrentExecutions, Duration shutdownTimeout, ExecutorService executor) {
        if (maxConcurrentExecutions < 1) {
            throw new IllegalArgumentException("workflow.worker.max-concurrent-executions must be positive");
        }
        if (shutdownTimeout.isNegative() || shutdownTimeout.isZero()) {
            throw new IllegalArgumentException("workflow.worker.shutdown-timeout-seconds must be positive");
        }
        this.store = store;
        this.executor = executor;
        this.capacity = new Semaphore(maxConcurrentExecutions);
        this.shutdownTimeout = shutdownTimeout;
    }
    /**
     * Polls for eligible workflow steps and executes each attempt
     * on a virtual thread.
     *
     * A semaphore bounds concurrent execution and protects shared
     * resources such as database connections and downstream services.
     * Spring lifecycle callbacks coordinate graceful shutdown.
     */
    @Scheduled(fixedDelay = 200)
    void poll() {
        // Reserve execution capacity before acquiring a lease.
        // Otherwise, queued work could consume its lease while waiting
        // for local execution capacity.
        while (running.get() && capacity.tryAcquire()) {
            // Signal whether a claim was acquired so the poller can decide
            // whether to dispatch another task while this attempt executes.
            var claimed = new CompletableFuture<Boolean>();
            boolean dispatched = false;
            try {
                // Submit before touching the database so shutdown can never strand a claim at submission.
                executor.execute(() -> claimAndExecute(claimed));
                dispatched = true;
            } catch (RejectedExecutionException ex) {
                if (running.get()) throw ex;
                return;
            } finally {
                // After submission, the task owns the permit.
                if (!dispatched) {
                    capacity.release();
                }
            }
            if (!awaitClaim(claimed)) return;
        }
    }

    private void claimAndExecute(CompletableFuture<Boolean> claimed) {
        try {
            if (!running.get()) return;
            Claim claim = store.claim(id).orElse(null);
            if (claim != null) {
                // The store transaction has committed, so polling can continue while the handler runs.
                claimed.complete(true);
                execute(claim);
            }
        } catch (RuntimeException | Error ex) {
            if (!claimed.completeExceptionally(ex)) throw ex;
        } finally {
            capacity.release();
            claimed.complete(false);
        }
    }

    private boolean awaitClaim(CompletableFuture<Boolean> claimed) {
        try {
            return claimed.get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof RuntimeException failure) throw failure;
            throw (Error) ex.getCause();
        }
    }

    @Override
    public void start() {
        if (!executor.isShutdown()) running.set(true);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    /** Drains admitted work before Spring destroys the database pool and telemetry SDK. */
    @Override
    public void stop() {
        if (!running.getAndSet(false)) return;
        executor.shutdown();
        long deadline = System.nanoTime() + shutdownTimeout.toNanos();
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    if (!executor.awaitTermination(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                        log.warn("Worker shutdown exceeded {}, interrupting remaining work", shutdownTimeout);
                        executor.shutdownNow();
                    }
                    return;
                } catch (InterruptedException ex) {
                    // Preserve the original drain deadline and restore the caller's interrupt on exit.
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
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
            // Leave the attempt open so another worker can recover it when the lease expires.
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
