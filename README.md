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
| Application Insights | Set `APPLICATIONINSIGHTS_CONNECTION_STRING` and traces, metrics and logs are also exported to Azure Monitor. |
| Dashboards and alerts | Grafana dashboard and Prometheus SLO burn-rate alerts (see SLOs, alerting and on-call). |

## Azure

The service runs on Kafka by default and on **Azure Service Bus** when configured: the same handlers, outbox and idempotency rules, a different broker. `deploy/azure` holds the **Terraform** for a full Azure environment.

| Piece | Azure resource | Notes |
|---|---|---|
| Messaging | Azure Service Bus (Standard) topics and subscriptions | Duplicate detection on every topic (MessageId = event id, so an outbox re-publish is dropped); subscriptions dead-letter after 5 deliveries |
| Compute | AKS with workload identity, zone-spread autoscaling node pool | The pod signs in to Service Bus with a managed identity; local auth is disabled, so there are no connection strings to leak |
| Database | Azure Database for PostgreSQL Flexible Server 16 | Private access only, 14-day backups |
| Telemetry | Application Insights (workspace-based) on Log Analytics | Traces, metrics and logs exported through the Azure Monitor OpenTelemetry exporter |

How the transport switch works (`src/Collections.Worker/Messaging/ServiceBus.cs`):
- `ServiceBus:FullyQualifiedNamespace` (Azure, managed identity through `DefaultAzureCredential`) or `ServiceBus:ConnectionString` (local emulator) turns Service Bus on; with neither set, Kafka stays in charge.
- Publishing: `ServiceBusEventProducer` sets MessageId to the event id and the partition key to the aggregate id, so one aggregate's messages stay in order.
- Consuming: peek-lock with explicit settlement. A handled message is completed; an unreadable or invalid one is dead-lettered at once with the reason; a transient failure (database down, timeout) is abandoned, so Service Bus redelivers it and dead-letters it after `MaxDeliveryCount`.
- Tests cover each settlement outcome and the switch itself (`ServiceBusTransportTests`).

Deploy:

```bash
cd deploy/azure
terraform init
terraform apply -var subscription_id=<id> -var postgres_password=<secret>
# then: annotate deploy/azure/service-account.yaml with the workload_identity_client_id output and set
# ServiceBus__FullyQualifiedNamespace and APPLICATIONINSIGHTS_CONNECTION_STRING on the deployment
```

## SLOs, alerting and on-call

| SLO | Target | Alert |
|---|---|---|
| Availability | 99.9% of requests succeed (non-5xx) over 30 days | `ErrorBudgetFastBurn` pages when the error budget burns 14.4x too fast over 1 hour and 5 minutes; `ErrorBudgetSlowBurn` opens a ticket at 6x over 6 hours and 30 minutes |
| Latency | 95% of requests within 500 ms | `LatencyP95High` after 10 minutes above |

- Rules: `deploy/observability/alerts.yml` (multi-window burn-rate alerts, as in the Google SRE workbook), loaded by Prometheus in Docker Compose.
- Dashboard: **Grafana** at http://localhost:3000 after `docker compose up`, provisioned from `deploy/observability/grafana` (request rate, 5xx ratio against the budget, p95 latency by route, business events).
- Runbook: [`docs/runbook.md`](docs/runbook.md) gives the first steps for each alert, how to find a failing request's trace, how to roll back and how to replay dead-lettered messages safely.

## Production readiness

- **Graceful shutdown:** in-flight requests and messages finish before the process stops; consumers commit and leave the group cleanly.
- **Containers:** multi-stage Dockerfile, non-root user, read-only root filesystem, all Linux capabilities dropped.
- **Kubernetes:** Deployment with liveness and readiness probes, resource requests and limits, a PodDisruptionBudget, and a KEDA ScaledObject on Kafka consumer lag (`deploy/k8s`).
- **Configuration:** everything environment-specific comes from environment variables or a Secret; nothing sensitive is committed.
- **Database migrations:** EF Core model with explicit precision, unique indexes and concurrency tokens.
- **Infrastructure as code:** Terraform for Azure in `deploy/azure`, checked with `terraform fmt` and `terraform validate` in CI.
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
