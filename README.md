# FlightPulse

**Distributed flight-event streaming, persistence, webhook notifications, and observability** built with Java 17, Spring Boot, Apache Kafka, MongoDB, Docker Compose, Micrometer, Prometheus, and Grafana.

FlightPulse accepts synthetic flight-status updates through a REST API, publishes them to partitioned Kafka topics keyed by flight ID, and processes them with concurrent consumers. Flight history is stored in MongoDB. Delayed flights trigger HTTP webhook notifications to an **independent Docker-based receiver**. Failed listener processing is retried, then published to a dead-letter topic (DLT) for investigation or manual replay.

> **Demo scope:** This is a learning/portfolio project using synthetic flight records, not real airline data or a production notification service.

## Architecture

```mermaid
flowchart TD
    Client["Swagger / REST client / Batch script"] --> API["FlightController / FlightProducer"]
    API --> Topic["Kafka: flight-updates (3 partitions)"]
    Topic --> Consumers["FlightConsumer — concurrency 3"]
    Consumers --> Mongo["MongoDB — flight_events"]
    Consumers --> Sender["WebhookService — DELAYED only"]
    Sender --> Receiver["Docker HTTP echo receiver — :8081"]
    Consumers -. "Exception propagates to listener container" .-> Handler["Spring Kafka DefaultErrorHandler"]
    Handler -->|"2 retries, 2 s apart"| Consumers
    Handler -->|"Retries exhausted"| DLT["Kafka: flight-updates.DLT"]
    DLT --> Replay["Manual POST /api/admin/dlq/replay"]
    Replay --> Sender
    Consumers -.-> Metrics["Micrometer / Actuator"]
    Sender -.-> Metrics
    Metrics --> Prom["Prometheus :9090"]
    Prom --> Grafana["Grafana :3000"]
```

**Processing flow:** `POST /api/flights` → Kafka producer → `flight-updates` topic → concurrent consumer → MongoDB → conditional HTTP webhook. Failed consumer attempts go through a Spring Kafka error handler. Manual DLT replay resends the **webhook**, not the MongoDB write.

## Features

- **Kafka streaming:** `flight-updates` has three partitions; Kafka messages are keyed by `flightId` to keep updates for the same flight routed consistently under the same partitioning scheme.
- **Concurrent processing:** `@KafkaListener(concurrency = "3")` and consumer group `flight-processors`.
- **MongoDB persistence:** flight events saved to `flight_events`, with history queries ordered by `processedAt`.
- **Conditional webhooks:** Spring `RestClient` sends a POST to a separate Docker HTTP echo server only when `status = DELAYED`.
- **Failure handling:** Spring Kafka `DefaultErrorHandler`, `FixedBackOff(2000, 2)` (initial attempt plus two retries), and `DeadLetterPublishingRecoverer` to `flight-updates.DLT`.
- **Manual DLT recovery:** `POST /api/admin/dlq/replay` consumes and retries **one** failed DLT record per request and commits the consumer offset after a successful webhook call.
- **Custom metrics:** successful event completions, webhook success/failure attempts, and consumer-attempt processing duration; combined with JVM and Kafka client metrics.
- **Dashboards:** Grafana dashboard JSON export included in `grafana/`.

## Tech stack

| Layer | Technology |
|---|---|
| Backend | Java 17, Spring Boot 4.2.0, Spring MVC |
| Event stream | Apache Kafka 3.9.1 broker, Spring Kafka |
| Persistence | MongoDB 8.0, Spring Data MongoDB |
| Notifications | Spring `RestClient`, `ealen/echo-server` Docker image |
| Monitoring | Micrometer, Spring Boot Actuator, Prometheus v3.5.0, Grafana 12.1.0 |
| Infrastructure | Docker Compose, Maven |
| API documentation | springdoc OpenAPI / Swagger UI |

## Run locally

**Prerequisites:** JDK 17+, Docker Desktop with Docker Compose, and an internet connection for initial Maven/Docker dependency downloads. All URLs below assume Spring Boot runs **on the host machine**, as in the tested setup.

1. Start Docker services from this directory:

   ```powershell
   docker compose -f compose.yml up -d
   docker compose -f compose.yml ps
   ```

2. Start Spring Boot in IntelliJ by running `DemoApplication`, or from PowerShell:

   ```powershell
   .\mvnw.cmd spring-boot:run
   ```

   Spring Boot automatically creates Kafka topics using `KafkaTopicConfig`, assuming the broker is ready when the application starts. If the broker is still initializing, wait until it is ready and restart Spring Boot.

3. Open:

   | Component | URL |
   |---|---|
   | Swagger UI | http://localhost:8080/swagger-ui.html |
   | Actuator metrics | http://localhost:8080/actuator/prometheus |
   | Webhook echo receiver | http://localhost:8081 |
   | Prometheus targets | http://localhost:9090/targets |
   | Grafana | http://localhost:3000 |

4. In Grafana, configure a **Prometheus** data source with URL `http://prometheus:9090` (accessible on the Compose network), then import `grafana/flightpulse-dashboard.json`. Select/remap the Prometheus datasource if Grafana asks. The exported JSON includes panel queries/layout, **not historical metric samples**.

   The Prometheus config in `prometheus.yml` scrapes `host.docker.internal:8080` every 5 seconds, intended for Docker Desktop + host-run Spring Boot.

## REST API

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/api/flights` | Publish one flight event to Kafka |
| POST | `/api/flights/batch` | Publish a JSON array of flight events |
| GET | `/api/flights/{flightId}/history` | Retrieve persisted MongoDB flight history |
| POST | `/api/admin/dlq/replay` | Attempt manual replay of **one** DLT message |

Example delayed-flight request:

```http
POST /api/flights
Content-Type: application/json

{
  "flightId": "AA102",
  "airport": "JFK",
  "status": "DELAYED",
  "delayMinutes": 45
}
```

For a non-delayed status, the event is persisted but does not trigger a webhook.

## Failure, DLT, and recovery demonstration

1. Verify Kafka and MongoDB are healthy; stop the webhook receiver:
   ```powershell
   docker compose -f compose.yml stop webhook-receiver
   ```
2. Submit a `DELAYED` flight in Swagger. HTTP delivery fails and the Kafka listener throws; Spring Kafka retries it twice with a 2-second fixed backoff. Once attempts are exhausted, the record is sent to `flight-updates.DLT`.
3. Inspect DLT records:
   ```powershell
   docker compose -f compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic flight-updates.DLT --from-beginning --timeout-ms 10000
   ```
4. Restart receiver:
   ```powershell
   docker compose -f compose.yml start webhook-receiver
   ```
5. Trigger `POST /api/admin/dlq/replay` in Swagger. One pending failed record is sent to the webhook again; the consumer group commits after success. Inspect with:
   ```powershell
   docker compose -f compose.yml logs --tail=30 webhook-receiver
   ```

**Note:** DLT entries remain physically in Kafka until Kafka retention removes them; committing the replay group's offset advances its read position, it does not delete the record.

## Observability

The Grafana dashboard contains five panels:

| Panel | Metric / PromQL |
|---|---|
| CPU usage | `process_cpu_usage{job="flightpulse"}` |
| JVM heap | `sum(jvm_memory_used_bytes{area="heap",job="flightpulse"})` |
| Events processed / sec | `sum(rate(flightpulse_events_processed_total{job="flightpulse"}[1m]))` |
| Webhook successes and failures | `sum(increase(flightpulse_webhooks_success_total{job="flightpulse"}[5m]))` and `sum(increase(flightpulse_webhooks_failed_total{job="flightpulse"}[5m]))` |
| Avg processing latency | `sum(rate(flightpulse_processing_duration_seconds_sum{job="flightpulse"}[5m])) / sum(rate(flightpulse_processing_duration_seconds_count{job="flightpulse"}[5m]))` |

The processing timer records **each listener attempt** (success or failure), including persistence and webhook execution where applicable; it excludes waiting between Kafka retries. The processed-events counter increments only after the listener completes successfully. Failed webhook attempts are counted before exceptions propagate to the error handler.

## Test evidence

- Submitted a synthetic **100-flight** batch using `POST /api/flights/batch`; separately validated 100 `LOAD*` records persisted in MongoDB during the development test.
- Demonstrated 3-partition Kafka consumption and a conditional webhook for delayed flights.
- Verified multiple failed events in `flight-updates.DLT`, including `DL998`, `UA302`, `AA501`, `BA707`, and `EK909`.
- Successfully invoked manual replay and received `Recovered flight: UA302` from Swagger.
- Recorded a five-panel Grafana dashboard around the synthetic load test, with a visible throughput increase and about 25 webhook successes in a rolling five-minute window.

**Dashboard**

![FlightPulse Grafana dashboard](screenshots/06-grafana-dashboard.png)

**Docker Compose services**

![Running Kafka, MongoDB, Prometheus, Grafana and webhook receiver containers](screenshots/01-docker-services.png)

**Dead-letter topic**

![Failed events preserved in Kafka DLT](screenshots/04-kafka-dlt.png)

**Manual replay API**

![Swagger manual DLQ replay success response](screenshots/08-manual-dlt-replay.png)

Further supporting screenshots are in [`screenshots/`](screenshots/).

## Repository layout

```text
src/main/java/com/example/flightStatus/
  config/       Kafka topics and error handler
  controller/   Flight REST API
  consumer/     Kafka consumer and manual DLT replay controller
  producer/     Kafka event publisher
  entity/       Flight records and MongoDB documents
  repository/   MongoDB repository
  webhook/      Webhook sender and local demonstration receiver endpoint
  service/      Flight service
compose.yml     Kafka, MongoDB, Prometheus, Grafana and echo receiver
grafana/        Exported Grafana dashboard configuration
screenshots/    Captured test evidence
prometheus.yml  Metrics scrape configuration
```

## Limitations / future work

- **Not exactly-once:** Kafka listener retries can repeat side effects, and webhook delivery has no end-to-end idempotency key. MongoDB document IDs based on `(topic, partition, offset)` prevent duplicate history entries for the *same Kafka record*, not duplicate business submissions.
- **Manual replay is one record per request**, not a batch job or automatic replay; the endpoint needs authentication, authorization, auditing, replay selection, and concurrency safeguards for real use.
- The replay implementation uses a consumer group and commits its offset after successful delivery; handling partial failures/rebalances safely across all partitions would require additional hardening.
- The example recoverer has a fallback to `other-events.DLT`, but that topic is not defined by the current `KafkaTopicConfig`. This project publishes only `flight-updates` events.
- Service-to-service webhook is configured for a local Docker receiver; there are no real airline feeds, passenger subscriptions, or browser push notifications.
- No production load benchmark or automated integration test suite is claimed. Measurements shown are from a local synthetic test.

## License

No license has been selected for this project. Add one if you plan to authorize reuse under specific terms.
