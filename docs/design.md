# OrderFlow design (v0.1 scaffold)

Status: initial scaffold, pre-release. This document describes the design and states which parts are implemented and tested, and which are planned. The scope comes from the v0.1 spec for OrderFlow.

## 1. Purpose

OrderFlow is a small order-entry system that shows two reliability properties:

1. A client that retries a write request does not create a second order or a second cancellation (`Idempotency-Key`).
2. An order change that was committed is not lost on its way to RabbitMQ (transactional outbox).

Delivery to consumers is at-least-once. Consumers are idempotent, so a redelivery has no second effect. The system does not provide exactly-once delivery.

## 2. Architecture

```mermaid
flowchart LR
    client[Client] -->|HTTP + Idempotency-Key| api[OrderFlow.Api]
    api -->|one transaction: order, idempotency record, outbox row| pg[(PostgreSQL)]
    relay[Outbox relay in OrderFlow.Api] -->|read pending rows| pg
    relay -->|publish with confirms| mq[[RabbitMQ orderflow.events]]
    mq --> q[[orderflow.order-events]]
    q --> consumer[OrderFlow.Consumer]
    consumer -->|one transaction: inbox row, position| pg
    q -. rejected .-> dlq[[orderflow.order-events.dlq]]
```

| Component | Responsibility |
|---|---|
| `OrderFlow.Api` | HTTP endpoints, validation, idempotency, order storage, outbox writes, outbox relay (background service). |
| `OrderFlow.Consumer` | Reads order events, keeps an inbox of processed message ids and a net position per account and instrument. Exposes `GET /positions/{accountId}` for inspection. |
| PostgreSQL | Orders, idempotency records, outbox (API schema), inbox, consumed orders, positions (consumer schema). Each service has its own EF Core migration history table. |
| RabbitMQ | Topic exchange `orderflow.events`, durable queue `orderflow.order-events` bound with `order.*`, dead-letter exchange and queue. |

The API and the consumer share one database but own different tables. Splitting them into separate databases is possible later.

## 3. API

| Endpoint | Purpose | Success |
|---|---|---|
| `POST /orders` | Place an order. Requires `Idempotency-Key`. | 201 with the order and `Location` |
| `GET /orders/{id}` | Read an order. | 200 |
| `POST /orders/{id}/cancel` | Cancel an accepted order. Requires `Idempotency-Key`. | 200 with the cancelled order |

Order body: `accountId`, `instrument`, `side` (`Buy` or `Sell`), `quantity`, `price`. Unknown JSON properties are rejected.

Errors use RFC 9457 problem details (`application/problem+json`):

| Status | When |
|---|---|
| 400 | Missing or invalid `Idempotency-Key`; invalid body; unknown JSON property. |
| 404 | Unknown order. |
| 409 | A request with the same `Idempotency-Key` is still in flight (`Retry-After: 1`); cancelling an order that is already cancelled with a different key. |
| 422 | Same `Idempotency-Key` used with a different request. |
| 401 | Only when the optional `Auth__ApiKey` is configured and `X-Api-Key` is missing or wrong. |

A replayed response carries the header `Idempotent-Replayed: true`.

Health: `/health/live`, `/health/ready` (database reachable and migrations applied), `/health/outbox` (Degraded when outbox rows are in the Failed state). The OpenAPI document is served at `/openapi/v1.json`.

## 4. Idempotency-Key

Follows the intent of draft-ietf-httpapi-idempotency-key-header-09.

Table `idempotency_keys`: (`Scope`, `Key`) primary key, `Fingerprint`, `ResponseStatus`, `ResponseBody` (text, so the stored bytes are returned unchanged), `ResponseLocation`, `CreatedAt`, `ExpiresAt`.

- Scope: `POST /orders` for placing. For cancelling, the scope includes the order id, so one key can cancel different orders, and reusing a cancel key on the same order replays the stored response.
- Fingerprint: SHA-256 of the operation and the normalized request (trimmed identifiers, upper-cased instrument, side, quantity and price). JSON formatting does not change it.
- Flow for a write:
  1. Begin a transaction.
  2. `pg_try_advisory_xact_lock` on a hash of scope and key. If the lock is held by another transaction, return 409. The lock is released when the transaction ends, including on crash.
  3. Look up the key. If present and not expired: same fingerprint returns the stored response; different fingerprint returns 422.
  4. If present and expired: delete it and treat the key as new.
  5. Apply the order change, insert the outbox row and insert the key record with the response.
  6. Commit. The key record, the order change and the outbox row become visible together.
- Outcomes 404 and 409 from cancelling do not store the key, so the key can be used again.
- Retention: `Idempotency:RetentionHours` (default 24). A background service deletes expired records every `Idempotency:CleanupIntervalMs`. An expired key is also treated as new when it is used again, before cleanup runs.

Why an advisory lock instead of inserting an in-progress row: the key record can then be written in the same transaction as the order, and a concurrent retry gets 409 immediately instead of waiting for the first transaction to finish.

## 5. Transactional outbox

Table `outbox_messages`: `Id` (also the message id), `AggregateId` (order id), `Type` and `RoutingKey` (`order.placed` or `order.cancelled`), `Payload` (jsonb), `OccurredAt`, `Status` (`Pending`, `Published`, `Failed`), `Attempts`, `NextAttemptAt`, `LockedUntil`, `LockOwner`, `PublishedAt`, `LastError`.

Relay loop:

1. Claim a batch: select `Pending` rows whose `NextAttemptAt` has passed and whose lease is empty or expired, `FOR UPDATE SKIP LOCKED`, and set a lease (`LockedUntil`, `LockOwner`). Several relay instances can run side by side.
2. Publish each row as a persistent message with `mandatory` routing, and wait for the publisher confirm. A nack, an unroutable return or a timeout counts as failure.
3. After the confirm, mark the row `Published`.
4. On failure, increase `Attempts`, store `LastError`, and schedule the next attempt with exponential backoff (capped). After `Outbox:MaxAttempts` the row becomes `Failed`.

Stuck rows: if the relay stops after claiming, or after publishing but before marking the row, the lease expires and the row is claimed again. A crash after the confirm and before marking leads to a second publish of the same message id. The consumer handles that.

Failed rows stay in the table for inspection. `/health/outbox` reports Degraded while any row is `Failed`. There is no automatic retry of `Failed` rows and no endpoint to requeue them; that is planned.

Ordering: rows are claimed in `OccurredAt` order, but retries and several relay instances mean consumers cannot rely on order. The consumer therefore handles a cancel that arrives before its placed event.

## 6. Message flow

1. `POST /orders` commits the order, the key record and an `order.placed` outbox row.
2. The relay publishes `order.placed` to `orderflow.events`.
3. The consumer reads from `orderflow.order-events`.
4. In one transaction the consumer inserts the message id into `inbox_messages`, updates `consumed_orders`, and updates `positions`.
5. The consumer acknowledges the message only after the commit.
6. `POST /orders/{id}/cancel` commits the status change and an `order.cancelled` row; the consumer reverses the position if the placed event was applied.

Event payload: `messageId`, `type`, `occurredAt`, `orderId`, `accountId`, `instrument`, `side`, `quantity`, `price`. The AMQP `message_id` property carries the same id and is what the consumer uses for deduplication.

Position rules:

- Placed, not yet applied and not cancelled: add quantity for Buy, subtract for Sell.
- Cancelled, placed already applied: reverse it.
- Cancelled before placed: record the cancel; the later placed event does not change the position.
- Repeated cancel or placed events with new message ids do not apply twice, because `consumed_orders` records what was applied.

## 7. Data model

| Table | Owner | Key | Notes |
|---|---|---|---|
| `orders` | API | `Id` | account, instrument, side, quantity, price, status (`Accepted`, `Cancelled`), timestamps |
| `idempotency_keys` | API | (`Scope`, `Key`) | fingerprint, stored response, expiry |
| `outbox_messages` | API | `Id` | see section 5 |
| `inbox_messages` | Consumer | `MessageId` | processed message ids |
| `consumed_orders` | Consumer | `OrderId` | placed applied / cancelled flags |
| `positions` | Consumer | (`AccountId`, `Instrument`) | net quantity, updated with an upsert |

## 8. Failure handling

| Failure | Behaviour |
|---|---|
| Client times out and retries with the same key | Stored response is returned; no second order. |
| Retry while the first request is in flight | 409. |
| Same key, different payload | 422. |
| RabbitMQ unavailable | Orders are still accepted; rows stay `Pending`, attempts increase with backoff; published after recovery. |
| Relay crashes after publish, before marking | Lease expires, row is published again, consumer applies it once. |
| Two relay instances | `SKIP LOCKED` and leases prevent double claiming of the same row at the same time. |
| Message keeps failing to publish | Row becomes `Failed`; `/health/outbox` is Degraded. |
| Invalid message at the consumer | Rejected without requeue and routed to the dead-letter queue. |
| Consumer database error while processing | Message is not acknowledged; the channel closes, the message returns to the queue and is retried after reconnect. A message that always fails this way is retried indefinitely; a retry limit with dead-lettering is planned. |
| Redelivered message | Inbox primary key rejects it; acknowledged without changing positions. |

## 9. Security notes

- v0.1 has no authentication or authorization. Run it locally only. An optional shared API key (`Auth__ApiKey`, header `X-Api-Key`, compared in constant time) can be enabled; it is a simple gate, not real authentication.
- Secrets are read from environment variables. `.env` is git-ignored; `.env.example` contains placeholders only.
- Input is validated and bounded; unknown JSON properties are rejected; request size limits are the ASP.NET Core defaults.
- Compose publishes API, consumer and RabbitMQ management ports on `127.0.0.1` only. PostgreSQL and AMQP are not published to the host.
- Containers run as the non-root user of the .NET runtime image.
- The API and consumer use the same database user in the scaffold. Separate least-privilege users are planned.
- TLS for HTTP and AMQP is not configured in the scaffold.

## 10. Implemented versus planned

Summary:

Implemented in this scaffold:

- `POST /orders`, `GET /orders/{id}`, `POST /orders/{id}/cancel`.
- `Idempotency-Key` required on writes: one transaction for key record, order change and outbox row; stored response replay; 422, 409 and 400 as described; configurable retention and cleanup.
- RFC 9457 problem details, validation, OpenAPI document, health checks.
- Transactional outbox relay with publisher confirms, leases for stuck rows, backoff retries and a `Failed` state visible at `/health/outbox`.
- Separate consumer service with inbox table, positions, dead-letter queue.
- Docker Compose for PostgreSQL, RabbitMQ with management UI, API and consumer; `.http` examples.
- Unit tests and integration tests against real PostgreSQL and RabbitMQ containers.
- MIT license, CI on GitHub Actions, Dependabot, CONTRIBUTING, SECURITY, CHANGELOG.

Partial or different from the spec:

- Integration tests use Testcontainers to start PostgreSQL and RabbitMQ. They need Docker.
- The relay crash test kills a separate API process with SIGKILL. A test-only delay (`Outbox:TestOnlyDelayAfterPublishMs`, default 0) widens the window between the publisher confirm and marking the row, so the kill lands there. The delay is honored only in the Development environment; outside it, the delay is ignored and a warning is logged.
- The broker-down test stops a dedicated RabbitMQ container and starts it again on the same host port.
- Failed outbox rows are visible through a health check; there are no metrics.
- CI runs on GitHub for pushes to main and for pull requests.

Planned:

- Requeue or inspect `Failed` outbox rows.
- Retry limit and dead-lettering for consumer processing failures.
- Authentication and authorization.
- Separate database users per service.
- Metrics and tracing.

## Docker Compose networking

`compose.yaml` puts PostgreSQL, RabbitMQ, the API and the consumer on the default Compose bridge network and uses service names (`postgres`, `rabbitmq`). This is the intended setup and the one CI uses. The API and consumer have health checks that succeed once their HTTP port accepts connections, so `docker compose up --wait` returns only after both are listening.

On one development machine, containers on a newly created bridge network could not reach each other. Evidence collected there, without changing any firewall rule:

- The nftables iptables backend shows FORWARD policy ACCEPT, with rules that allow traffic within each bridge.
- iptables-legacy shows FORWARD policy DROP. It has ACCEPT rules for traffic within three older bridges, but none for newly created bridges.
- `net.bridge.bridge-nf-call-iptables = 1`, so bridged traffic passes through iptables.
- A container on a new user-defined bridge timed out connecting to PostgreSQL on the same bridge, and the legacy FORWARD DROP counter increased during the attempt. On an older bridge that has a legacy ACCEPT rule, and on the default docker0 bridge, the same check connected. Published ports were reachable from the host.

So the failure comes from the host firewall on that machine, not from `compose.yaml`. No project change is needed for normal Docker hosts. On an affected host, the host administrator can fix the firewall, or the stack can be run with a host-network override outside the repository. The firewall was not changed.
