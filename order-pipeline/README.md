# Order pipeline (Kafka prototype 1)

An event-driven order flow built to practise the failure modes of Kafka, not to be a product.
Order service writes an order and publishes `OrderCreated`; Inventory reserves stock; Notification sends a (simulated) e-mail.

Stack: Spring Boot 4.1, Java 21, Spring Kafka, Kafka 4.3.1 (3-broker KRaft), Postgres 17, Confluent Schema Registry, Avro, Flyway + `JdbcClient`.

> Status: the code compiles, but most behaviour described here has not been run end to end by the author yet
> (see [Known gaps](#known-gaps)). Treat the "expected" notes as hypotheses to confirm.

## Architecture

```mermaid
flowchart LR
  client(["HTTP client"]) -->|"POST /orders"| api

  subgraph order["order-service :8082"]
    api["OrderController"] -->|"one DB transaction"| tx[("orders + outbox")]
    pub["OutboxPublisher<br/>polls, oldest first"] --> tx
  end

  pub -->|"Avro, key = orderId<br/>header eventId"| topic{{"order.created<br/>6 partitions, RF 3, min ISR 2"}}
  pub -.->|"schema id"| reg[("Schema Registry :8091")]

  topic -->|"group inventory, concurrency 3"| il
  topic -->|"group notification, concurrency 6"| nl

  subgraph inv["inventory-service :8083"]
    il["OrderEventListener"] -->|"dedup row + stock change<br/>one DB transaction"| idb[("schema inventory")]
  end
  subgraph notif["notification-service :8084"]
    nl["OrderEventListener<br/>with RetryableTopic"] --> ndb[("schema notification")]
  end

  il -->|"retries exhausted or non-retryable"| dlt1{{"order.created.DLT"}}
  nl -->|"backoff"| rt{{"retry topics<br/>order.created-retry-N"}}
  rt --> nl
  nl -->|"attempts exhausted"| dlt2{{"order.created-dlt"}}
  dlt1 -.->|"POST /admin/dlt-replay/start"| topic
  dlt2 -.->|"POST /admin/dlt-replay/start"| topic
```

Key ideas, in one line each:

| Concern | How it is handled |
|---|---|
| Dual write (DB + Kafka) | Transactional outbox: the order row and an outbox row commit together; a polling publisher sends later |
| Ordering | Key = orderId, a single publisher sending oldest first, stops at the first failure |
| Duplicates | At-least-once delivery; `eventId` header (outbox row id) + `processed_event` table with `INSERT ... ON CONFLICT DO NOTHING`, in the same DB transaction as the business effect |
| Failures, blocking | Inventory: `DefaultErrorHandler`, exponential backoff, then `.DLT`; invalid data is not retried |
| Failures, non-blocking | Notification: `@RetryableTopic` retry topics, then a DLT handler |
| Poison bytes | `ErrorHandlingDeserializer`; raw bytes preserved on the DLT |
| Recovery | DLT replay endpoints republish to the main topic with a `replayed` header; offset reset for range replays |
| Schemas | Avro + Schema Registry, BACKWARD compatibility; adding a field with a default is accepted, without a default is rejected (409) |
| Visibility | Kafbat UI (lag, topics, groups); Micrometer gauges `outbox.unpublished.count`, `outbox.oldest.unpublished.age`, `dlt.depth` |

## Run it

Prerequisites: Docker, JDK 21. Run from `kafka/` unless noted.

1. Stop the playground stack (it uses the same ports):
   ```bash
   docker compose down
   ```
2. Start the infrastructure (3 brokers, Postgres on 5433, Schema Registry on 8091, Kafbat on 7000):
   ```bash
   cd order-pipeline && docker compose up -d
   ```
   Use `docker compose down -v` first for a clean slate (old JSON messages would break the Avro deserializer).
3. Create topics by hand in Kafbat (http://localhost:7000): `order.created` and `order.created.DLT`, both with **6 partitions**
   (replication factor 3 and min ISR 2 are the cluster defaults). Retry topics for notification are created by Spring.
4. Start the services, each in its own terminal, from `kafka/`:
   ```bash
   ./gradlew :order-service:bootRun
   ./gradlew :inventory-service:bootRun
   ./gradlew :notification-service:bootRun
   ```
   Experiment switches are passed as arguments, for example
   `./gradlew :inventory-service:bootRun --args='--app.dedup-enabled=false'`.
5. Smoke test:
   ```http
   POST http://localhost:8082/orders
   Content-Type: application/json

   {"customerId": "c1", "sku": "SKU-RED-1", "quantity": 2}
   ```
   Then check `GET :8082/orders`, `GET :8082/outbox`, `GET :8083/reservations`, `GET :8083/stock`, `GET :8084/notifications`.

Ports: order 8082, inventory 8083, notification 8084, Kafbat 7000, Postgres 5433 (db/user/password `orders`, local only), Schema Registry 8091, brokers 9092/9192/9292.

## Useful endpoints

| Service | Endpoint | Purpose |
|---|---|---|
| order | `POST /orders` (`?fail=`) | create order through the outbox |
| order | `POST /orders/bulk?count&customerId` | load generator |
| order | `POST /orders/db-first`, `/orders/kafka-first` | the naive dual-write versions, kept for comparison |
| order | `GET /orders`, `GET /outbox` | state of the DB and the outbox |
| inventory | `GET /stock`, `/reservations`, `/processed-events` | state and dedup table |
| inventory, notification | `POST /admin/dlt-replay/start`, `/stop` | replay the DLT to the main topic |
| notification | `GET /notifications` | sent (simulated) e-mails |
| all | `GET /actuator/metrics/<name>` | health and metrics |

## Experiment switches

| Property | Service | Effect |
|---|---|---|
| `app.outbox.publisher-enabled=false` | order | stop publishing; rows accumulate |
| `app.outbox.crash-after-send=true` | order | halt after send, before marking published (duplicate send) |
| `app.dedup-enabled=false` | inventory | apply every delivery |
| `app.crash-before-commit=true` | inventory | halt inside the DB transaction (rolled back) |
| `app.crash-after-commit=true` | inventory | halt after DB commit, before offset commit (redelivery) |
| `app.simulate-bug=true` | inventory | quantity > 50 fails after the stock change |
| `app.processing-delay-ms=N` | inventory | slow handler, for lag and rebalance experiments |
| `app.simulate-failures=false` | notification | customers `flaky` and `always-fail` stop failing |

Failure experiments covered (each a short story to narrate): kill a broker; crash a consumer after processing; slow consumer and rebalance storm;
poison message to the DLT and replay; offset reset replay; outbox publisher stopped and restarted.

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
|---|---|---|---|
| Outbox relay | Polling `@Scheduled` publisher | Debezium CDC | Simple, no extra infrastructure. Costs: poll latency, DB load, single publisher limits throughput. CDC scales better but adds Connect. |
| Delivery | At-least-once + idempotent consumers | Kafka transactions / EOS | EOS stops at Kafka's boundary; DB side effects need idempotency anyway. |
| Dedup store | Postgres table in the business transaction | Redis / in-memory | Atomic with the effect. Costs a write per event and table growth (needs cleanup). |
| Wire format | Avro + Schema Registry | JSON | Compact, enforced compatibility. Costs a registry dependency and a publish-time failure mode (a rejected schema blocks the outbox head). |
| Schema registration | `auto.register.schemas=true` | Register in CI | Convenient for the lab. In production register in CI so a deploy cannot change schemas. |
| Retries | Blocking (inventory) and non-blocking (notification) | One strategy | Blocking keeps order but stalls the partition. Retry topics keep flowing but reorder retried records. |
| Data isolation | One Postgres, schema per service | Database per service | Cheap local stand-in. Does not isolate resources or credentials. |
| Concurrency | inventory 3, notification 6 over 6 partitions | more consumers | Consumers beyond the partition count idle. Inventory is lower because stock rows contend for locks. |
| Ordering | Key = orderId | Key = customerId | orderId spreads load evenly. If per-customer ordering were needed, key by customer and accept hot-key risk. |

## Known gaps

- **Not run end to end by the author.** Unconfirmed: Flyway schema creation per service, the Schema Registry image tag and env vars,
  retry-topic names, `eventId` header propagation to retry topics and the DLT, `@DltHandler` behaviour on raw bytes,
  Kafka client metric names in Micrometer, and the default partition assignor.
- **No automated tests yet.** Testcontainers integration tests (happy path, duplicate delivery, poison message) are deferred until the roadmap is done.
- Dedup table (`processed_event`) has no retention or cleanup.
- Only one outbox publisher instance is supported (ordering relies on it); no leader election or `SKIP LOCKED` scaling.
- Local-only credentials and plaintext listeners; not a security reference.
- Replays go to the main topic, not to the "original topic" header, because for retry-topic messages that header points at a retry topic.
