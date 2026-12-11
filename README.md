# inventory-service

A **consumer** (group `inventory-service`) that reserves stock for new orders and releases it for cancelled ones.

Part of the **Kafka Orders Lab**, a hands-on project for learning Apache Kafka producers and
consumers with Spring Boot 4.2 and Kafka 4.4. The shared Kafka setup, the 14 hands-on labs and the
AWS deployment guide live in the [kafka-producer-order-service](https://github.com/maheesha2000/kafka-producer-order-service) repository (`infra/` and `docs/`).

| Repository | Role |
|---|---|
| [kafka-producer-order-service](https://github.com/maheesha2000/kafka-producer-order-service) | Producer: REST API that publishes order events. Also holds the shared Kafka setup (`infra/`), AWS scripts and the labs (`docs/`) |
| [kafka-consumer-inventory-service](https://github.com/maheesha2000/kafka-consumer-inventory-service) | Consumer: reserves stock (manual commit, blocking retries, DLT) |
| [kafka-consumer-notification-service](https://github.com/maheesha2000/kafka-consumer-notification-service) | Consumer: sends emails (non-blocking retry topics) |

## What this service teaches

- **Consumer groups and concurrency**: 3 listener threads share the 3 partitions; extra instances trigger a rebalance (logged).
- **Manual offset commit**: `ack.acknowledge()` only after the work is done, so delivery is at-least-once.
- **Idempotent consumer**: processed `eventId`s are remembered, so duplicates do not reserve stock twice.
- **Blocking retries + dead-letter topic**: `DefaultErrorHandler` retries 3 times, then publishes to `orders-dlt`. Bad data skips the retries.
- **Poison pills**: `ErrorHandlingDeserializer` sends unreadable messages to the DLT instead of crashing forever.

Failure switches: `sku=FLAKY-SKU` (fails twice, then succeeds), `sku=DOWN-SKU` (always fails), `quantity=0` (invalid).
Environment knobs: `PROCESSING_DELAY_MS`, `MAX_POLL_RECORDS`, `MAX_POLL_INTERVAL_MS`, `CONSUMER_CONCURRENCY`, `IDEMPOTENCY_ENABLED`.

| Endpoint | What it shows |
|---|---|
| `GET /inventory` | stock per SKU, reservations, events processed, duplicates skipped |
| `GET /inventory/dead-letters` | recent records that reached `orders-dlt`, with the reason |

## Run it

```bash
# 1. Start Kafka (from kafka-producer-order-service, cloned next to this repo)
cd ../kafka-producer-order-service/infra && docker compose up -d kafka kafka-ui
# 2. Run this service on your machine (Java 21; Maven or your IDE)
cd ../../kafka-consumer-inventory-service && mvn spring-boot:run
```

It listens on port 8082 and connects to Kafka at `localhost:29092`
(override with `KAFKA_BOOTSTRAP_SERVERS`).

## Test

```bash
mvn verify      # integration tests on an embedded Kafka broker; no Docker needed
```

## Event contract

`src/main/java/.../event/OrderEvent.java` is this service's own copy of the order event.
Each service keeps its own copy (no shared library), so it builds and deploys on its own.
The JSON field names are the contract between the repositories: change them in all of them together.

## Deploy

`Jenkinsfile` runs the tests, builds the Docker image, pushes it to Amazon ECR and restarts only
this service on the EC2 host. Run the **kafka-infra** job (`infra/Jenkinsfile` in kafka-producer-order-service) once first.
See [AWS-DEPLOYMENT.md](https://github.com/maheesha2000/kafka-producer-order-service/blob/main/docs/AWS-DEPLOYMENT.md).
