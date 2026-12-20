# collections-worker

A **loan collections microservice** in C# on .NET 10. It consumes loan status events and promises to pay from **Kafka**, tracks each account in arrears as a collection case, moves it through days-past-due buckets, and publishes the right treatment for each stage back to Kafka: SMS reminders, agent calls, device-lock requests for financed devices, and referral to a recovery agency.

It is built for at-least-once messaging: duplicate, late, out-of-order and concurrent deliveries are expected and handled, not hoped away.

## Flow

```mermaid
flowchart LR
    S[(Kafka<br/>loan.status-changed)] --> C[Kafka consumer]
    P[(Kafka<br/>collections.promises)] --> C
    C -->|map + validate| H[CollectionsHandler]
    H -->|lock account, one transaction| DB[(PostgreSQL<br/>cases, inbox, actions)]
    C -->|poison or failed 5 times| DLT[(&lt;topic&gt;.DLT)]
    D[ActionDispatcher] -->|pending actions| DB
    D --> A[(Kafka<br/>collections.actions)]
    A --> X[SMS, call centre,<br/>device-lock service, agency]
```

## Treatment by stage

| Bucket | Days past due | Actions on entering the bucket |
|---|---|---|
| Early | 1 to 7 | Friendly SMS reminder |
| Dpd8To30 | 8 to 30 | SMS and an agent call to agree a payment plan |
| Dpd31To60 | 31 to 60 | Device-lock request for the financed device, senior agent call |
| Dpd61To90 | 61 to 90 | Final notice call before referral |
| Dpd90Plus | 91+ | Referral to a recovery agency |
| Current | 0 | Case closed with a thank-you message |

**Promise to pay.** When a customer promises to pay by a date, escalation (calls, device locks, agency referral) is held back until that date passes. A reminder of the promise is still sent. A promise dated in the past is rejected.

**Only changes trigger actions.** An event that keeps an account in the same bucket sends nothing new, so customers are not spammed.

## Kafka

| Topic | Direction | Key | Events |
|---|---|---|---|
| `loan.status-changed` | consumed | loan id | from the servicing system: status, days past due, amount overdue (published when an arrears band is crossed) |
| `collections.promises` | consumed | loan id | promises to pay from the call-centre and customer apps |
| `collections.actions` | produced | account (loan) id | `collections.SmsReminder`, `AgentCall`, `DeviceLockRequest`, `ExternalAgencyReferral`, `CaseClosedNotice` |
| `<topic>.DLT` | produced on failure | as received | unreadable or invalid messages (e.g. a promise dated in the past), or messages that failed 5 times |

**Commit after the transaction.** Offsets are committed only after the case change has committed. A crash in between means redelivery, which the inbox absorbs.

**Inbox for idempotency.** Every handled message id is stored in an `inbox` table in the same transaction as the case change and the new actions. Ids are derived from the event content (`status:<loan>:<status>:<days past due>`, `promise:<id>`), so a redelivered or re-published event is skipped without side effects.

**Out-of-order protection.** Each case remembers the timestamp of the newest event applied. An older event arriving late (a "paid" status from yesterday after today's "31 days overdue") is ignored instead of closing a case that is still in arrears.

**Actions are queued, not sent inline.** The handler writes actions to a `collection_actions` table (an outbox), and `ActionDispatcher` publishes them to `collections.actions` with a stable event id per action, so downstream services can de-duplicate retries. A Kafka outage never blocks consumption. Failed sends retry with exponential back-off and are parked for an operator after 6 attempts.

**Shared Kafka layer** (`Messaging/Kafka.cs`, the same in every service):
- retry with back-off, then the dead-letter topic with `error`, `original-topic` and `attempts` headers;
- one DI scope and one consumer span per message, with `traceparent` propagation;
- cooperative-sticky rebalancing and a clean group exit on shutdown;
- SASL settings for managed Kafka (Confluent Cloud, or the Kafka endpoint of Azure Event Hubs).

## Concurrency control

| Race | Protection |
|---|---|
| A status change and a promise for one account arrive on different topics (different partitions, different consumer threads) at the same moment | **Mutual exclusion per account.** Each message is handled in a transaction that first takes `pg_advisory_xact_lock(hashtextextended(account_id, 0))`, held across every replica and released on commit. The inbox check, the case read and the case update all happen under the lock, so no update overwrites another. |
| Two messages try to open the case for a new account | Same lock, plus a unique index on the account id. |
| The same event delivered twice | Inbox, checked under the lock. |
| Ordering within one source | Events are keyed by loan id, so one partition (one consumer) handles a loan's status changes in order. |

On SQLite (tests) `AccountLock` falls back to an in-process lock per account. `HandlerTests` sends a status change and five promises for one new account at the same moment and asserts one case, six processed messages and no lost update.

## Scaling

`deploy/k8s/keda-scaledobject.yaml` scales the worker with **KEDA** on Kafka consumer lag (1 replica when quiet, up to 6, one per partition). Partition assignment is cooperative-sticky, so scaling up or down moves only the partitions that must move.

## Observability

| Signal | How |
|---|---|
| Traces | OpenTelemetry, exported over OTLP to the collector and on to Jaeger. ASP.NET Core, HttpClient, EF Core and Kafka produce/consume spans; the W3C trace context is written to Kafka message headers and read back by consumers, so one trace follows a message across services. |
| Metrics | System.Diagnostics.Metrics meters exported over OTLP: ASP.NET Core, runtime and the business counters listed above, available in Prometheus through the collector. |
| Logs | Structured JSON console logs with trace and span ids (scopes included). |
| Health | `/health/live` and `/health/ready` (database and Kafka checks), used by the Kubernetes probes. |

## Production readiness

- **Graceful shutdown:** in-flight requests and messages finish before the process stops; consumers commit and leave the group cleanly.
- **Containers:** multi-stage Dockerfile, non-root user, read-only root filesystem, all Linux capabilities dropped.
- **Kubernetes:** Deployment with liveness and readiness probes, resource requests and limits, a PodDisruptionBudget, and a KEDA ScaledObject on Kafka consumer lag (`deploy/k8s`).
- **Configuration:** everything environment-specific comes from environment variables or a Secret; nothing sensitive is committed.
- **Database migrations:** EF Core model with explicit precision, unique indexes and concurrency tokens.
- **CI:** build and test on every push and pull request, Docker image build, CodeQL code scanning, and Dependabot for dependency, Action and base-image updates.
- **Repository hygiene:** `SECURITY.md`, `CHANGELOG.md`, `Makefile`, `.editorconfig`, `.dockerignore`, MIT licence.

## Run it

```bash
make up        # or: docker compose up --build
```

| Service | Address |
|---|---|
| This service | http://localhost:8081 (health only: `/health/live`, `/health/ready`) |
| Kafka (from the host) | localhost:9094 |
| Kafka UI | http://localhost:8090 |
| Jaeger (traces) | http://localhost:16686 |
| Prometheus (metrics) | http://localhost:9090 |

Compose also starts PostgreSQL where the service needs it, creates the Kafka topics with 6 partitions each, and runs an OpenTelemetry collector.

```bash
dotnet test
```
## Tests

- **Policy and case logic:** bucket boundaries, actions only on bucket changes, promise-to-pay hold-back, broken promises escalating to a device lock, stale messages ignored, case closure, past promise dates rejected.
- **Handler and dispatcher** (SQLite, `FakeTimeProvider`): duplicate delivery skipped by the inbox, invalid messages flagged, retry with back-off against a failing gateway.
- **Kafka:** status events and promises from Kafka driving a case, re-published events skipped, broken JSON and invalid promises dead-lettered, actions published to `collections.actions` keyed by account.
- **Concurrency:** a status change and five promises for one new account at the same moment: one case, no lost update.

## Project layout

```
src/Collections.Domain     buckets, treatment policy, CollectionCase (no dependencies)
src/Collections.Worker     Kafka consumer and producer, handler, account lock, inbox, action dispatcher, EF Core, metrics, health
tests/Collections.Tests    xUnit tests
deploy/k8s                 Deployment, Service, PodDisruptionBudget, KEDA ScaledObject (Kafka lag)
deploy/observability       OpenTelemetry Collector and Prometheus config
.github/workflows          build, test with coverage, Docker build, CodeQL
```

## Licence

MIT
