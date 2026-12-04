package example.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import java.util.Map;
import org.junit.jupiter.api.Test;

class WorkflowTelemetryTest {
    @Test
    void roundTripsRemoteParentAndTraceState() {
        var headers = Map.of(
                "traceparent", "00-00000000000000000000000000000001-0000000000000002-01",
                "tracestate", "vendor=value");
        var restored = WorkflowTelemetry.restore(headers);
        var parent = Span.fromContext(restored).getSpanContext();
        assertThat(parent.isRemote()).isTrue();
        assertThat(parent.isSampled()).isTrue();
        try (Scope ignored = restored.makeCurrent()) {
            assertThat(WorkflowTelemetry.capture()).isEqualTo(headers);
        }
    }

    @Test
    void missingAndMalformedCarriersHaveNoParent() {
        assertThat(Span.fromContext(WorkflowTelemetry.restore(null)).getSpanContext().isValid()).isFalse();
        assertThat(Span.fromContext(WorkflowTelemetry.restore(Map.of("traceparent", "invalid")))
                .getSpanContext().isValid()).isFalse();
    }
}
