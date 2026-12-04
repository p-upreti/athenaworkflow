FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
COPY src src
RUN mvn -B package
FROM eclipse-temurin:21-jre AS runtime
WORKDIR /app
COPY --from=build /app/target/workflow-engine-1.0.0.jar app.jar
USER 10001
ENTRYPOINT ["java", "-jar", "/app/app.jar"]

FROM build AS agent
RUN mvn -B dependency:copy -Dartifact=io.opentelemetry.javaagent:opentelemetry-javaagent:2.23.0 -DoutputDirectory=/agent

FROM runtime AS monitored
COPY --from=agent /agent/opentelemetry-javaagent-2.23.0.jar /app/otel-agent.jar

FROM runtime AS default
