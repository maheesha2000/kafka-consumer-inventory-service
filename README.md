# kafka-consumer-inventory-service

A Kafka **consumer** in the Kafka Orders Lab. It reads `OrderEvent`s from the `orders` topic in the
consumer group `inventory-service`, reserves stock for new orders and releases it for cancelled ones.
It is the "do it carefully" consumer: manual offset commits, duplicate protection, blocking retries,
and a dead-letter topic.

Shared Kafka setup, labs and AWS guide live in
[kafka-producer-order-service](https://github.com/maheesha2000/kafka-producer-order-service)
(`infra/` and `docs/`).

## Contents

- [System architecture](#system-architecture)
- [How this service works](#how-this-service-works)
- [Error handling](#error-handling)
- [Kafka concepts shown here](#kafka-concepts-shown-here)
- [REST API](#rest-api)
- [Configuration](#configuration)
- [Project structure](#project-structure)
- [Getting started](#getting-started)
- [Testing](#testing)
- [CI/CD and deployment](#cicd-and-deployment)
- [Troubleshooting](#troubleshooting)

## System architecture

The Kafka Orders Lab is a small online-shop backend split into three independently built and
deployed Spring Boot services that talk **only through Kafka**.

| Repository | Role | Port | Consumer group |
|---|---|---|---|
| [kafka-producer-order-service](https://github.com/maheesha2000/kafka-producer-order-service) | **Producer**: REST API, publishes order events. Also holds the shared Kafka setup (`infra/`) and the labs (`docs/`) | 8081 | n/a |
| [kafka-consumer-inventory-service](https://github.com/maheesha2000/kafka-consumer-inventory-service) | **Consumer**: reserves and releases stock | 8082 (8090 in Docker) | `inventory-service` |
| [kafka-consumer-notification-service](https://github.com/maheesha2000/kafka-consumer-notification-service) | **Consumer**: sends customer emails | 8083 | `notification-service` |

```mermaid
flowchart LR
    client(["Client / curl"]) -->|"POST /orders"| OS["order-service<br/>(producer)"]
    OS -->|"key = orderId<br/>acks=all, idempotent"| T[("orders<br/>3 partitions")]

    T -->|"group: inventory-service"| IS["inventory-service<br/>(consumer)"]
    T -->|"group: notification-service"| NS["notification-service<br/>(consumer)"]

    IS -.->|"after 3 blocking retries<br/>or invalid data"| DLT[("orders-dlt")]
    DLT -.-> IS

    NS -.->|"failure"| R1[("orders-notification-retry-2000")]
    R1 -.-> NS
    NS -.-> R2[("...-retry-4000 / -8000")]
    R2 -.-> NS
    NS -.->|"all retries failed"| NDLT[("orders-notification-dlt")]

    UI["Kafka UI :8080"] --- T
```

### Event flow for one order

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant O as order-service
    participant K as Kafka topic "orders"
    participant I as inventory-service
    participant N as notification-service

    C->>O: POST /orders {customerId, sku, quantity, amount}
    O->>K: send(key=orderId, OrderEvent CREATED)
    K-->>O: ack (partition, offset) after all in-sync replicas wrote it
    O-->>C: 201 {orderId, partition, offset}
    par each group gets its own copy
        K->>I: poll() → CREATED
        I->>I: skip if eventId already processed, else reserve stock
        I->>K: commit offset (manual, after success)
    and
        K->>N: poll() → CREATED
        N->>N: send email
        N->>K: commit offset (after the batch)
    end
    C->>O: POST /orders/{orderId}/events/SHIPPED
    O->>K: send(key=orderId, SHIPPED) → same partition, so it stays after CREATED
```

### The event contract

Every message on `orders` is a JSON `OrderEvent`, keyed by `orderId`. No Java type headers are sent,
so the three repositories only depend on the JSON field names. Each repository keeps **its own copy**
of the class in `src/main/java/.../event/` (there is no shared library), so each builds and deploys alone.

```jsonc
{
  "eventId":    "6f1c...",          // unique per event: used for duplicate detection
  "orderId":    "ORD-1a2b3c4d",     // also the Kafka key
  "type":       "CREATED",          // CREATED | PAID | SHIPPED | CANCELLED
  "customerId": "alice",
  "sku":        "SKU-1",
  "quantity":   2,
  "amount":     49.90,
  "occurredAt": "2026-12-11T04:00:00Z"
}
```

### Topics

| Topic | Partitions | Created by | Purpose |
|---|---|---|---|
| `orders` | 3 | every service (`KafkaTopicsConfig`) | main event stream |
| `orders-dlt` | 3 | every service | records inventory-service could not process |
| `orders-notification-retry-2000/-4000/-8000` | 3 | notification-service (`@RetryableTopic`) | delayed retries |
| `orders-notification-dlt` | 3 | notification-service | emails that failed every retry |

The broker runs with `auto.create.topics.enable=false`, so topics only exist when a service declares them.

### Deployment architecture (AWS)

```mermaid
flowchart LR
    subgraph GH["GitHub"]
        R1["kafka-producer-order-service"]
        R2["kafka-consumer-inventory-service"]
        R3["kafka-consumer-notification-service"]
    end
    subgraph J["Jenkins"]
        J0["kafka-infra<br/>(infra/Jenkinsfile)"]
        J1["order-service job"]
        J2["inventory-service job"]
        J3["notification-service job"]
    end
    ECR[("Amazon ECR<br/>kafka-orders-lab/*")]
    subgraph EC2["EC2 t3.medium · docker compose"]
        KF["kafka (KRaft)"]
        KU["kafka-ui :8080"]
        S1["order-service :8081"]
        S2["inventory-service :8090"]
        S3["notification-service :8083"]
    end
    R1 --> J0 & J1
    R2 --> J2
    R3 --> J3
    J1 & J2 & J3 -->|"mvn verify, docker build, push"| ECR
    J0 -->|"ssh: copy compose, start Kafka"| KF
    J1 & J2 & J3 -->|"ssh: pull + restart one service"| EC2
    ECR -->|"pull (instance role)"| EC2
```

### Tech stack

| | |
|---|---|
| Language / build | Java 21, Maven |
| Framework | Spring Boot 4.2.0, Spring Kafka 4.2.0, Jackson 3 |
| Broker | Apache Kafka 4.4.0 in KRaft mode (no ZooKeeper), Kafka UI (kafbat) |
| Tests | JUnit 5, `@EmbeddedKafka`, Awaitility |
| Packaging | multi-stage Docker image on `eclipse-temurin:21-jre`, non-root user |
| CI/CD | Jenkins declarative pipelines → Amazon ECR → EC2 with docker compose |

## How this service works

```mermaid
flowchart TB
    K[("orders<br/>P0 P1 P2")] --> D["ErrorHandlingDeserializer<br/>→ JacksonJsonDeserializer"]
    D -->|"valid JSON"| L["OrderEventsListener<br/>3 threads (concurrency=3)<br/>one partition each"]
    D -->|"bad bytes (poison pill)"| EH
    L --> S["InventoryService.handle()"]
    S -->|"eventId seen before"| SKIP["skip duplicate"]
    S -->|"CREATED"| RES["reserve stock"]
    S -->|"CANCELLED"| REL["release reservation"]
    RES & REL & SKIP --> ACK["ack.acknowledge()<br/>commit offset"]
    S -->|"exception"| EH["DefaultErrorHandler"]
    EH -->|"retry 3x, 1 s apart<br/>(same thread, partition waits)"| L
    EH -->|"retries exhausted<br/>or InvalidOrderException"| DLPR["DeadLetterPublishingRecoverer"]
    DLPR --> DLT[("orders-dlt")]
    DLT --> DL["DeadLetterListener<br/>(group inventory-dlt-inspector)"]
```

1. **Poll and deserialize.** The consumer polls up to `max.poll.records` (50) records. The
   `ErrorHandlingDeserializer` wraps the JSON deserializer, so a record that is not valid JSON becomes an
   error object instead of crashing `poll()` forever.
2. **Process.** `OrderEventsListener` (3 threads, each owning a partition) passes the event to
   `InventoryService`. Stock is kept in memory: `SKU-1`, `SKU-2`, `SKU-3`, `FLAKY-SKU`, `DOWN-SKU`, 1000 units each.
3. **Idempotency.** If the `eventId` was already processed, the event is skipped. This makes
   at-least-once delivery safe.
4. **Commit.** `ack.acknowledge()` commits the offset **only after** success (`ack-mode: manual_immediate`).
   A crash before that means the record is delivered again.
5. **Rebalances** (instances joining or leaving) are logged by a `ConsumerAwareRebalanceListener`, using the
   `CooperativeStickyAssignor` so only moved partitions pause.

## Error handling

```mermaid
stateDiagram-v2
    [*] --> Processing
    Processing --> Committed: success
    Processing --> Retrying: StockDatabaseUnavailableException (transient)
    Retrying --> Processing: wait 1 s (max 3 retries)
    Retrying --> DeadLetter: retries exhausted
    Processing --> DeadLetter: InvalidOrderException (no retry)
    Processing --> DeadLetter: DeserializationException (no retry)
    DeadLetter --> Committed: published to orders-dlt, offset committed
    Committed --> [*]
```

| Situation | How to trigger | Outcome |
|---|---|---|
| Transient error that recovers | `"sku":"FLAKY-SKU"` | fails twice, succeeds on the 3rd try |
| Transient error that never recovers | `"sku":"DOWN-SKU"` | 1 try + 3 retries, then `orders-dlt` |
| Invalid data | `"quantity":0` or unknown sku | straight to `orders-dlt`, no retries |
| Poison pill | any non-JSON message | straight to `orders-dlt` with the raw bytes |
| Out of stock | quantity above stock | logged as a business outcome, no error |

Retries are **blocking**: while one record is retried, the records behind it in that partition wait.
That keeps per-order ordering (important for stock) at the cost of throughput. Compare with the
non-blocking retry topics in
[kafka-consumer-notification-service](https://github.com/maheesha2000/kafka-consumer-notification-service).

Each DLT record carries headers such as `kafka_dlt-exception-message`, `kafka_dlt-original-topic`,
`kafka_dlt-original-partition` and `kafka_dlt-original-offset` (visible in Kafka UI).

## Kafka concepts shown here

| Concept | Where | Lab ([EXERCISES.md](https://github.com/maheesha2000/kafka-producer-order-service/blob/main/docs/EXERCISES.md)) |
|---|---|---|
| Consumer groups, partitions per consumer | `@KafkaListener(groupId, concurrency)` | 4, 5 |
| Rebalancing, idle consumers | rebalance logger, `--scale inventory-service=4` | 5 |
| Consumer lag, catching up | `kafka-consumer-groups.sh --describe` | 6 |
| Offset reset and replay | `--reset-offsets --to-earliest` | 7 |
| At-least-once + idempotent consumer | manual ack + `processedEventIds` | 8 |
| Blocking retries + DLT | `KafkaErrorHandlingConfig` | 9 |
| Poison pills | `ErrorHandlingDeserializer` | 10 |
| Schema evolution | missing field → DLT, extra field → OK | 12 |
| `max.poll.interval.ms` rebalance storm | `PROCESSING_DELAY_MS`, `MAX_POLL_RECORDS` | 14 |

## REST API

| Method | Path | Returns |
|---|---|---|
| `GET` | `/inventory` | `{stock: {SKU-1: 998, …}, activeReservations, eventsProcessed, duplicatesSkipped}` |
| `GET` | `/inventory/dead-letters` | the last 50 DLT records: origin `topic-partition@offset` and reason |
| `GET` | `/actuator/health` | `{"status":"UP"}` |

## Configuration

`src/main/resources/application.yml`

| Property | Value | Why |
|---|---|---|
| `spring.kafka.consumer.group-id` | `inventory-service` | this service's group |
| `auto-offset-reset` | `earliest` | a brand-new group starts from the beginning |
| `enable-auto-commit` | `false` | we commit ourselves after processing |
| `spring.kafka.listener.ack-mode` | `manual_immediate` | `ack.acknowledge()` commits right away |
| `max-poll-records` | `${MAX_POLL_RECORDS:50}` | records per poll |
| `max.poll.interval.ms` | `${MAX_POLL_INTERVAL_MS:300000}` | max time between polls before the consumer is kicked out |
| `partition.assignment.strategy` | `CooperativeStickyAssignor` | incremental rebalances |
| value deserializer | `ErrorHandlingDeserializer` → `JacksonJsonDeserializer`, default type `OrderEvent` | poison-pill safe JSON |
| producer (for the DLT) | `JacksonJsonSerializer` (+ `ByteArraySerializer` for raw poison pills) | re-publishes failed records |
| `app.retry.interval-ms` / `max-attempts` | `1000` / `3` | blocking retry back-off |

| Environment variable | Default | Effect |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | broker address |
| `CONSUMER_CONCURRENCY` | `3` | listener threads |
| `PROCESSING_DELAY_MS` | `0` | simulate slow processing |
| `IDEMPOTENCY_ENABLED` | `true` | turn off to see duplicates double-reserve stock |
| `MAX_POLL_RECORDS` | `50` | records per poll |
| `MAX_POLL_INTERVAL_MS` | `300000` | poll deadline |

## Project structure

```
src/main/java/com/learn/kafka/inventory/
├── InventoryServiceApplication.java
├── OrderEventsListener.java            @KafkaListener on orders, manual ack
├── InventoryService.java               stock, reservations, idempotency, failure simulation
├── KafkaErrorHandlingConfig.java       DefaultErrorHandler + DLT recoverer + rebalance logger
├── DeadLetterListener.java             reads orders-dlt and its headers
├── InventoryController.java            /inventory endpoints
├── InvalidOrderException.java          not retryable
├── StockDatabaseUnavailableException.java  retryable
├── config/KafkaTopicsConfig.java       declares orders + orders-dlt
└── event/                              OrderEvent, OrderEventType, Topics (this repo's copy)
src/test/java/.../InventoryFlowTest.java
Dockerfile, Jenkinsfile, pom.xml
```

## Getting started

**Prerequisites:** Docker with Compose v2; Java 21 and Maven 3.9 to run outside Docker.
Clone this repo **next to** `kafka-producer-order-service`, which has the shared Kafka setup.

```bash
git clone https://github.com/maheesha2000/kafka-producer-order-service.git
git clone https://github.com/maheesha2000/kafka-consumer-inventory-service.git
# Start only Kafka + Kafka UI
cd kafka-producer-order-service/infra && docker compose up -d kafka kafka-ui
# Run this service from your machine (port 8082)
cd ../../kafka-consumer-inventory-service && mvn spring-boot:run
```

Or run all services in Docker from `kafka-producer-order-service/infra` with `docker compose up -d --build`
(this service is then on port 8090; scale it with `--scale inventory-service=3`).

Try it:

```bash
curl -s -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"alice","sku":"DOWN-SKU","quantity":1,"amount":10}'
curl -s localhost:8082/inventory/dead-letters
```

## Testing

```bash
mvn verify
```

`InventoryFlowTest` (embedded Kafka, 3 partitions) checks that:

1. the same event delivered twice reserves stock only once;
2. a `FLAKY-SKU` order is retried and then succeeds;
3. an invalid order and a non-JSON poison pill both end up in `orders-dlt`.

## CI/CD and deployment

`Jenkinsfile`: `mvn verify` → `docker build` → push to ECR `kafka-orders-lab/inventory-service:<build>-<commit>`
→ set `INVENTORY_SERVICE_TAG` in `.env` on EC2 → `docker compose up -d inventory-service` → health check on port 8090.

Run the `kafka-infra` job (`infra/Jenkinsfile` in kafka-producer-order-service) once before this one.
Parameters: `AWS_REGION`, `AWS_ACCOUNT_ID`, `EC2_HOST`, `DEPLOY`. Credentials: `aws-jenkins`, `ec2-ssh-key`.
See [AWS-DEPLOYMENT.md](https://github.com/maheesha2000/kafka-producer-order-service/blob/main/docs/AWS-DEPLOYMENT.md).

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Nothing is consumed | `kafka-consumer-groups.sh --describe --group inventory-service`: check members and lag |
| The same records are processed again and again | processing takes longer than `max.poll.interval.ms`; lower `MAX_POLL_RECORDS` |
| One instance has no partitions | more consumers than partitions (3): expected |
| Stock reset after restart | state is in memory on purpose; replaying the topic rebuilds it (Lab 7) |
