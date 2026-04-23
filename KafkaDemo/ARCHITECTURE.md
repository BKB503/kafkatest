# Kafka .NET 8 — Architecture & Patterns Guide

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        PRODUCER SIDE                            │
│                                                                 │
│  HTTP Request                                                   │
│      │                                                          │
│      ▼                                                          │
│  TransactionalOrderService                                      │
│      │                                                          │
│      ▼  (single DB transaction)                                 │
│  ┌───────────────┐    ┌─────────────────┐                       │
│  │  Orders Table │    │  Outbox Table   │  ← same transaction   │
│  │  (business)   │    │  (pending msgs) │                       │
│  └───────────────┘    └────────┬────────┘                       │
│                                │                                │
│                       OutboxPublisher (BackgroundService)       │
│                                │  polls every 5s               │
│                                ▼                                │
│                         Kafka Producer                          │
└────────────────────────────────┼────────────────────────────────┘
                                 │
                        Kafka Topic: orders
                                 │
┌────────────────────────────────┼────────────────────────────────┐
│                        CONSUMER SIDE                            │
│                                ▼                                │
│                  ResilientKafkaConsumer                         │
│                       │                                         │
│              ┌────────┴────────┐                                │
│              │                 │                                │
│        Deserialize?       Transient                             │
│           Fail?            Error?                               │
│              │                 │                                │
│              ▼                 ▼                                │
│       Send to DLQ        Retry (x3)                             │
│    (orders.dlq topic)    with backoff                           │
│                                │                                │
│                      ┌─────────┴──────────┐                     │
│                      │                    │                     │
│               Inbox Check           Max retries?                │
│             (deduplication)              │                      │
│                      │                   ▼                      │
│               Already seen?       Send to DLQ                   │
│                      │                                          │
│                      ▼                                          │
│                Handle Message                                   │
│                      │                                          │
│                      ▼                                          │
│                Mark Inbox                                       │
│                      │                                          │
│                      ▼                                          │
│                Safe Commit                                      │
└─────────────────────────────────────────────────────────────────┘
```

---

## Patterns Explained

### 1. Outbox Pattern (Producer Side)

**Problem:** If you publish to Kafka and then save to DB (or vice versa),
a crash between the two leaves them out of sync.

**Solution:** Write the domain event to an `OutboxMessages` table in the SAME
database transaction as your business data. A background relay (`OutboxPublisher`)
then reads pending rows and publishes to Kafka.

```
Without Outbox:                    With Outbox:
  Save order to DB ✅                Save order + outbox row (1 tx) ✅
  Publish to Kafka 💥 crash!         OutboxPublisher publishes later ✅
  Order saved, event lost ❌         Guaranteed delivery ✅
```

**Key benefits:**
- Atomic: either both the order and the event are saved, or neither is
- Kafka can be down — the outbox queues the message until it's back up
- No distributed transactions needed

---

### 2. Inbox Pattern (Consumer Side)

**Problem:** Kafka delivers at-least-once. Network issues or rebalances
can cause the same message to be delivered twice. Without deduplication,
an order could be processed twice.

**Solution:** Before processing, check if the message ID exists in an
`InboxMessages` table. If yes, skip it. After successful processing,
record the ID.

```
Message arrives:
  Check inbox: seen before? → skip (idempotent)
  Not seen → process → record in inbox → commit offset
```

**Key benefits:**
- Exactly-once processing semantics
- Safe to reprocess (on consumer restart, duplicates are skipped)
- Simple to implement

---

### 3. Dead Letter Queue (DLQ)

**Problem:** Some messages are unprocessable (bad JSON, unknown format,
permanent business rule violations). Retrying them forever blocks
the partition and stalls processing of all subsequent messages.

**Solution:** After max retries (or immediately for poison pills),
route the message to a `{topic}.dlq` topic with enriched error headers.

```
orders.dlq message headers:
  dlq-source-topic:       orders
  dlq-error-type:         HttpRequestException
  dlq-error-message:      Connection refused
  dlq-retry-count:        3
  dlq-failed-at:          2026-04-22T10:30:00Z
  dlq-original-offset:    12345
  dlq-original-partition: 2
```

**Operational workflow:**
1. Alert fires when DLQ has unprocessed messages
2. Engineer investigates the error
3. Fix the underlying issue (bad data, downstream service)
4. Replay messages from DLQ back to main topic

---

### 4. Retry with Exponential Back-off

**Problem:** Transient failures (DB connection blip, HTTP 503) should
be retried, but immediate retries can make things worse under load.

**Solution:** Retry only transient exceptions with increasing delays.
Non-transient exceptions go straight to the DLQ.

```
Attempt 1 fails → wait 1s  → retry
Attempt 2 fails → wait 5s  → retry
Attempt 3 fails → wait 15s → retry
Attempt 4 fails → send to DLQ
```

**Transient vs non-transient:**
- Transient: HttpRequestException, TimeoutException, IOException
- Non-transient: JsonException (bad data), ArgumentException, business rule violations

---

## Good Practices Checklist

### Producer
- [x] Use `Acks = All` — wait for all replicas to acknowledge
- [x] Use `EnableIdempotence = true` — prevents duplicate messages on retry
- [x] Set `MessageTimeoutMs` — don't block forever on slow brokers
- [x] Use the Outbox pattern for business-critical events
- [x] Include correlation IDs and event types in headers

### Consumer
- [x] Manual commit AFTER processing (at-least-once delivery)
- [x] Retry transient errors with back-off
- [x] DLQ for poison pills and max-retry failures
- [x] Inbox deduplication for exactly-once semantics
- [x] Tune `MaxPollIntervalMs` to be longer than your slowest handler
- [x] Make handlers idempotent as a safety net

### Operations
- [ ] Monitor DLQ topic — alert on any new messages
- [ ] Monitor consumer lag — alert when lag is growing
- [ ] Monitor outbox table — alert on Failed rows
- [ ] Set retention policy on DLQ (e.g. 7 days)
- [ ] Build a DLQ replay tool for recovery

---

## Common Pitfalls

| Pitfall | Fix |
|---------|-----|
| Committing before processing | Always process first, then commit |
| Auto-commit enabled | Disable it — you lose control of exactly when offset moves |
| Infinite retries on poison pill | Cap retries, send to DLQ |
| Not handling `ConsumeException` | Fatal broker errors need different handling than message errors |
| Slow handler causes rebalance | Tune `MaxPollIntervalMs` or offload to a task queue |
| Publishing to Kafka and DB in separate operations | Use Outbox pattern |
| No deduplication on consumer | Use Inbox pattern |
| DLQ has no alerting | You'll never know messages are being dropped |

---

## Further Reading

- [Confluent .NET Client docs](https://docs.confluent.io/kafka-clients/dotnet/current/overview.html)
- [Outbox Pattern — microservices.io](https://microservices.io/patterns/data/transactional-outbox.html)
- [Idempotent Consumer — microservices.io](https://microservices.io/patterns/communication-style/idempotent-consumer.html)
- [Saga Pattern](https://microservices.io/patterns/data/saga.html) — for multi-step distributed transactions
