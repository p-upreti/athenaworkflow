package example.workflow;

import ch.qos.logback.classic.Logger;
import io.opentelemetry.instrumentation.logback.appender.v1_0.OpenTelemetryAppender;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.TimeUnit;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("observability")
class TelemetryLifecycle {
    private final Logger rootLogger;
    private final OpenTelemetryAppender appender;
    private final OpenTelemetrySdk sdk;

    TelemetryLifecycle() {
        sdk = AutoConfiguredOpenTelemetrySdk.builder()
                // Keep exporters alive until Spring finishes draining workers.
                .disableShutdownHook()
                .setResultAsGlobal()
                .build()
                .getOpenTelemetrySdk();
        rootLogger = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        appender = new OpenTelemetryAppender();
        appender.setName("WORKFLOW_OTEL");
        appender.setContext(rootLogger.getLoggerContext());
        appender.start();
        rootLogger.addAppender(appender);
        OpenTelemetryAppender.install(sdk);
    }

    @PreDestroy
    void close() {
        rootLogger.detachAppender(appender);
        appender.stop();
        sdk.shutdown().join(5, TimeUnit.SECONDS);
    }
}
