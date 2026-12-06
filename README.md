[![CI](https://github.com/vinayA5-nothing/Incident-Analyser/actions/workflows/ci.yml/badge.svg)](https://github.com/vinayA5-nothing/Incident-Analyser/actions/workflows/ci.yml)

# Incident Analyzer

A real-time pipeline that watches service logs, computes error rates per minute, raises alerts when a service starts failing, and explains each alert. Built with Java 21, Spring Boot 4, Apache Kafka, Kafka Streams, and PostgreSQL.

**Demo video:** [your-video-link]

## Architecture

```
Simulator -> service-logs (Kafka) -> ErrorRateTopology (Kafka Streams, 1-minute windows)
          -> metrics-1m (Kafka) -> AlertDetector (threshold + duplicate check + explainer)
          -> alerts (Kafka) -> AlertStore -> PostgreSQL -> GET /alerts
                                          -> AlertBroadcaster -> GET /alerts/stream (SSE) -> dashboard
```

## What it demonstrates

- **Stream processing:** Kafka Streams counts events and errors per service in one-minute tumbling windows, then computes the error rate.
- **Alerting:** An alert fires when a service's error rate is at least 10% in a window with at least 20 events. Each service and window alerts only once.
- **Explanations behind an interface:** `IncidentExplainer` has a rule-based implementation. A real LLM implementation can replace it without changing the alerting code.
- **Persistence and APIs:** Alerts are stored in PostgreSQL, served over REST, and pushed live to a browser over Server-Sent Events.

## Running it locally

**Prerequisites:** JDK 21, Docker Desktop, and Maven (or use the included `mvnw` wrapper).

1. Start Kafka and PostgreSQL:
   ```bash
   docker compose up -d
   ```
2. Create the input topic. The app creates `metrics-1m` and `alerts` on startup.
   ```bash
   docker exec broker kafka-topics --bootstrap-server localhost:9092 --create --topic service-logs --partitions 3
   ```
3. Start the app:
   ```bash
   ./mvnw spring-boot:run
   ```
   On Windows PowerShell, use `.\mvnw.cmd spring-boot:run`.
4. Open `http://localhost:8080` to see the dashboard. The status shows **Live** when the stream is connected.
5. Trigger a 60-second error burst for `payments`:
   ```bash
   curl -X POST "http://localhost:8080/simulate/burst?millis=60000"
   ```
   New alerts appear on the dashboard without a page refresh.

To run the unit tests:
```bash
./mvnw test
```

## API

| Method | Path | Description |
|---|---|---|
| GET | `/` | Live dashboard |
| GET | `/alerts` | The 50 most recent stored alerts |
| GET | `/alerts/stream` | Live alerts as Server-Sent Events |
| POST | `/simulate/burst?millis=N` | Force `payments` to fail for N milliseconds |

## Configuration

`src/main/resources/application.yml` controls the alert threshold, the minimum event count, and the simulator rate:

```yaml
alerts:
  error-rate-threshold: 0.10
  min-events: 20
simulator:
  rate-ms: 100
```

## Design decisions

- **Windowed aggregation in Kafka Streams** rather than a database query, so error rates are computed as events arrive.
- **Duplicate protection in the alert step.** Windowed counts emit an update each time they change. The alert step acts on the first crossing of the threshold for each service and window.
- **Idempotent storage.** `AlertStore` skips windows that already exist in the database, so restarts don't create duplicate rows.
- **Interface for the explainer.** The rule-based version keeps the project runnable without an API key and makes the AI step easy to test.

## Known limitations

- The duplicate check in `AlertDetector` is held in memory, so a restart can re-alert on a window it already handled. A production version would store this state durably.
- The explanations come from fixed rules. They don't read the logs, so the "likely cause" is a guess based on the service name.
- Kafka runs as a single broker with replication factor 1, which is fine for development but not for production.
- The schema is created with `ddl-auto: update`. A production project would use a migration tool such as Flyway.
- Only the simulator produces events. A real deployment would ingest logs from services.

## Possible next steps

- Add a real LLM implementation of `IncidentExplainer` that reads recent log lines and validates its output.
- Add `suppress()` to the topology so only final window results are emitted.
- Add Testcontainers integration tests that run the full pipeline against real Kafka and PostgreSQL.
- Replace `ddl-auto` with Flyway migrations.

## Tech stack

Java 21, Spring Boot 4.2, Spring for Apache Kafka, Kafka Streams, Spring Data JPA, PostgreSQL 16, Docker Compose, JUnit 5, Mockito.
