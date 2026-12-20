# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# Build stage: compile the producer plus the shared common module.
# The build context is the repository root (see docker-compose.yml).
# ---------------------------------------------------------------------------
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace

COPY pom.xml .
COPY common/pom.xml common/pom.xml
COPY producer/pom.xml producer/pom.xml
COPY socket-master/pom.xml socket-master/pom.xml
COPY websocket-service/pom.xml websocket-service/pom.xml

COPY common/src common/src
COPY producer/src producer/src

RUN mvn -B -pl producer -am package -DskipTests

# ---------------------------------------------------------------------------
# Runtime stage
# ---------------------------------------------------------------------------
FROM eclipse-temurin:21-jre

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 1001 appuser

WORKDIR /app
COPY --from=build /workspace/producer/target/producer-*.jar app.jar

ENV JAVA_OPTS="-Xmx256m"
USER appuser
EXPOSE 8080

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
