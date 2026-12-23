# Kafka learning roadmap (merged, interview-oriented)

Goal: learn Kafka in a structured, hands-on way and be interview-ready for senior backend roles at GCC / mid-size product companies (Bangalore).

How to use: pick the next unchecked item and run `/learn kafka <item>`.
Session-by-session state (what I could explain back, pending experiments) lives in `~/.claude/plans/learn-kafka-handoff.md`, not here.

Legend: `[x]` built and explained-back · `[~]` built in code, explain-back not confirmed yet · `[ ]` not started
Rule: tick `[x]` only if I can explain it out loud, without notes, in about 2 minutes.

## Principles (how the two source roadmaps were reconciled)
- **Pareto first.** Tier 1 and Tier 2 topics get hands-on work. Tier 3 topics (Streams, Connect, security, tiered storage, MirrorMaker) get one paragraph of notes each, no code. The old Phase 6 (Streams, Connect) and Phase 7 security hands-on were demoted for this reason.
- **Production-like beats toy.** The existing `producer-service` / `consumer-service` playground feeds into one real prototype (Order pipeline). A second prototype (Saga) is optional.
- **Every experiment ends with a 3-line story:** what I did / what I saw / why. These are interview ammunition (target: 8+).
- **Cap the scope.** Stop at two prototypes and four micro-labs, even if more ideas show up.
- Kafka 4.x, KRaft only. Ignore ZooKeeper.

---

## Stage 0: Foundations (mostly done)
- [x] Topics, partitions, offsets, broker (KRaft, single node in `compose.yml`)
- [x] Produce and consume with Spring Kafka
- [x] Consumer groups, assignment, rebalance (basic)
- [x] Offsets, commits, lag, at-least-once (`ack-mode=record`, reset-offsets)
- [x] Keys and partitioning (same key, same partition)

## Stage 1: Close the Tier 1 gaps in the playground services
Extends `producer-service` / `consumer-service`. Short experiments, one story each.

Producer
- [x] `acks`, retries, idempotent producer
- [x] Async vs sync send, what an ack really means
- [x] Batching: `linger.ms`, `batch.size`
- [x] Compression, and `max.in.flight.requests` (how retries can reorder messages)

Consumer
- [x] Retry with backoff, then skip (`DefaultErrorHandler`)
- [x] Poison pill (`ErrorHandlingDeserializer`) and dead-letter topic
- [x] Replay from the DLT (pending experiment from session 1)
- [x] Manual acks; the "processed but crashed before commit" scenario, shown with a real crash
- [x] `max.poll.interval.ms`, `max.poll.records`, `session.timeout.ms`, and why slow processing triggers rebalances
- [x] Listener concurrency set deliberately (concurrency vs partition count)
- [x] Idempotent consumer in principle (dedup by event id) before the DB-backed one in Stage 3

Delivery semantics (explain-back)
- [x] At-most-once / at-least-once / exactly-once, and why consumers must be idempotent
- [x] Transactions: atomic write to two topics (`/cars/events/atomic`)

## Stage 2: Cluster behaviour (3-broker KRaft)
Move `compose.yml` to 3 brokers (done in the first Stage 2 step), RF=3, `min.insync.replicas=2`. This is what makes `acks=all` meaningful.
- [x] Replication: leader/follower, ISR, leader election (explain-back)
- [x] Experiment: kill a broker with `acks=all` + `min.insync.replicas=2`; then kill two and watch producers fail (`NotEnoughReplicas`)
- [x] Experiment: kill the leader of a partition while producing; observe no loss, brief latency spike
- [x] Retention (time/size), segments, log compaction (compaction lab below)
- [x] Partitioning design: key choice, hot partitions, sizing partition count, why adding partitions breaks key ordering (see Lab B)
- [x] Why Kafka is fast: sequential I/O, page cache, zero-copy (warm-up question, explain-back only)

## Stage 3: Micro-labs (1 to 2 hours each, written takeaway at the end)
Do these right after the matching Stage 1/2 topic, while it is fresh. They live in this repo, not as a third prototype.
- [x] **Lab A: EOS consume-transform-produce** (high). Topic A to topic B in one transaction, consumer on `read_committed`, crash mid-transaction and confirm no partial output. Write down where EOS stops: DB and HTTP side effects need idempotency.
- [x] **Lab B: Keys, ordering, partitions** (high). With and without keys; skewed key creates a hot partition; add partitions and show key ordering break.
- [x] **Lab C: Rebalance tuning** (high). Eager vs cooperative assignor on join/leave; static membership restart with no rebalance; trigger a rebalance by exceeding `max.poll.interval.ms`.
- [x] **Lab D: Log compaction** (low, cap at 30 min). Several values per key, watch old ones cleaned; note compaction vs time retention.

## Stage 4: Prototype 1, Order pipeline (the main project)
New folder/module, e.g. `kafka/order-pipeline/`. Docker Compose with Order, Inventory, Notification services, 3-broker KRaft, Postgres, Schema Registry. README with architecture diagram, one-command run, and trade-offs.

- [x] Show the **dual-write failure** first (DB commit succeeds, Kafka publish fails, or the reverse), then fix it
- [x] **Transactional outbox** in Order service (business row + outbox row in one DB transaction; polling publisher first)
- [x] **Idempotent consumers** with DB-backed dedup (processed-event table, unique constraint)
- [x] Error handling: `DefaultErrorHandler` + backoff, `@RetryableTopic` (non-blocking retries), DLT for poison messages, a DLT replay path
- [x] Separate consumer groups per service; concurrency chosen and justified against partition count
- [x] **Avro + Schema Registry**, plus one compatibility change (add a field with default) to see backward compatibility; try one breaking change and see it rejected
- [x] Basic monitoring: consumer lag visible (kafbat-ui and/or Micrometer metrics); know what to alert on
- [x] Integration tests with Testcontainers Kafka (happy path + duplicate delivery + poison message)

Failure experiments (each a 3-line story):
- [x] Kill a broker
- [x] Kill a consumer mid-processing, observe duplicates, show dedup absorbing them
- [x] Slow consumer: observe lag growth and rebalance storm
- [x] Send a poison message to the DLT and replay it
- [x] Replay by resetting offsets
- [x] Stop the outbox publisher, accumulate rows, restart, confirm no loss

## Stage 5: Prototype 2, Saga (optional, only after Prototype 1 is solid)
- [ ] Add Payment service; Order, Payment, Inventory with compensating actions
- [ ] Choreography first. Orchestration only if choreography's pain justifies it; write the trade-offs either way
- [ ] Stretch: Debezium CDC in place of the polling outbox publisher (skip if time is short; Stage 6 notes cover it)

## Stage 6: Awareness only (one paragraph each: what it is for, when I'd pick it)
- [x] Kafka Connect and Debezium's role
- [x] Kafka Streams (KStream vs KTable, windowing, state stores) vs Flink
- [x] Security basics: TLS, SASL, ACLs
- [x] Monitoring: consumer lag, under-replicated partitions, request latency
- [x] Tiered storage, MirrorMaker 2, managed offerings (MSK, Confluent Cloud, Aiven)
- [x] Kafka vs SQS/SNS, RabbitMQ, Pulsar, Kinesis
- [x] When not to use Kafka

## Stage 7: Interview rehearsal (exit gate)
Answer out loud, about 2 minutes each, ideally recorded or with a mock partner.

Core questions
- [x] How do you guarantee ordering (and preserve it per customer in a scaled-out group)?
- [x] How do you guarantee no message loss, and what does it cost in latency?
- [x] What happens during a rebalance?
- [x] How would you achieve exactly-once, and where does it stop?
- [x] How do you handle poison messages?
- [x] How do you avoid duplicate processing?
- [x] How do you pick a partition count and a key?
- [x] Consumer crashed after processing but before committing: what happens?
- [x] Why is consumer lag growing, and what do you check?
- [x] Dual-write problem and the outbox pattern
- [x] Kafka vs RabbitMQ vs SQS: when would you pick each?

Design walkthroughs (for each: key, ordering needs, failure handling, scaling limits)
- [x] Notification service
- [x] Order processing / tracking
- [x] Payment or ledger events
- [x] Clickstream / analytics pipeline
- [x] Search indexing via CDC
- [x] Webhook delivery with retries

## Definition of done
- [ ] 1. All Stage 1 and Stage 2 explain-backs are `[x]`
- [ ] 2. Prototype 1 and all four labs run; Prototype 1 has a README (diagram, one-command run, trade-offs)
- [ ] 3. 8+ failure-experiment stories I can narrate
- [ ] 4. Every Stage 7 question answered without hesitation
- [ ] 5. Stage 6 notes exist, one paragraph each
- [ ] 6. Optional: Prototype 2 (Saga) done

## Out of scope (learn only if a job or interview demands it)
Streams depth, Flink, ksqlDB, Connect internals, MirrorMaker internals, controller election internals, broker tuning internals, advanced security, ZooKeeper.
