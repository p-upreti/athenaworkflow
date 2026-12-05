package example.workflow;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.slf4j.spi.LoggingEventBuilder;
/**
 * Propagates OpenTelemetry trace context across asynchronous
 * workflow execution and independent worker processes.
 *
 * The workflow stores the submission trace context so each
 * execution attempt can create a child span in the same trace.
 */
final class WorkflowTelemetry {
    private static final W3CTraceContextPropagator PROPAGATOR = W3CTraceContextPropagator.getInstance();
    private static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            return carrier.keySet();
        }

        @Override
        public String get(Map<String, String> carrier, String key) {
            return carrier == null ? null : carrier.get(key);
        }
    };

    static SpanBuilder span(String name, UUID runId) {
        return GlobalOpenTelemetry.getTracer("example.workflow").spanBuilder(name)
                .setAttribute("workflow.run.id", runId.toString());
    }

    static Map<String, String> capture() {
        Map<String, String> headers = new HashMap<>();
        PROPAGATOR.inject(Context.current(), headers, Map::put);
        return Map.copyOf(headers);
    }

    /** Restores the persisted remote parent without inheriting the worker thread's ambient context. */
    static Context restore(Map<String, String> headers) {
        return headers == null ? Context.root() : PROPAGATOR.extract(Context.root(), headers, GETTER);
    }

    static void log(LoggingEventBuilder event, UUID runId, String stepId, int attempt, String outcome) {
        var context = Span.current().getSpanContext();
        event.log("traceId={} spanId={} workflowId={} stepId={} attempt={} outcome={}",
                context.getTraceId(), context.getSpanId(), runId, stepId, attempt, outcome);
    }

    private WorkflowTelemetry() {}
}
