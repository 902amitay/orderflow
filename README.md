# OrderFlow

OrderFlow: reliable order entry in .NET with an idempotent API and the transactional outbox pattern.

> Pre-release scaffold (0.x). APIs and schema can change. There is no authentication in v0.1; run it locally only.

## What it is

- **OrderFlow.Api**: ASP.NET Core minimal API with `POST /orders`, `GET /orders/{id}` and `POST /orders/{id}/cancel`. Write endpoints require an `Idempotency-Key` header.
- **Transactional outbox**: the order change, the idempotency record and the event are committed in one PostgreSQL transaction. A relay publishes events to RabbitMQ and marks them published only after a publisher confirm.
- **OrderFlow.Consumer**: consumes order events, stores processed message ids in an inbox table and keeps a net position per account and instrument.

See [docs/design.md](docs/design.md) for the design and for what is implemented and what is planned.

## Quick start

Prerequisites: Docker with Compose.

```bash
cp .env.example .env
# edit .env and set POSTGRES_PASSWORD and RABBITMQ_PASSWORD
docker compose up --build
```

- API: http://localhost:5080
- Consumer positions: http://localhost:5081/positions/{accountId}
- RabbitMQ management UI: http://localhost:15672
- OpenAPI document: http://localhost:5080/openapi/v1.json

Place an order:

```bash
curl -i -X POST http://localhost:5080/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-key-001' \
  -d '{"accountId":"ACC-1","instrument":"ABC","side":"Buy","quantity":10,"price":12.5}'
```

Repeat the same request with the same key: the same response is returned with `Idempotent-Replayed: true`, and no second order is created.

Send the same key with a different quantity: `422`. Omit the key: `400`.

Cancel the order (use the `id` from the response):

```bash
curl -i -X POST http://localhost:5080/orders/<id>/cancel -H 'Idempotency-Key: demo-cancel-001'
```

More examples are in [OrderFlow.Api.http](OrderFlow.Api.http).

## API overview

| Endpoint | Header | Success | Errors |
|---|---|---|---|
| `POST /orders` | `Idempotency-Key` required | 201 | 400, 409 (in flight), 422 (key reused with different payload) |
| `GET /orders/{id}` | | 200 | 404 |
| `POST /orders/{id}/cancel` | `Idempotency-Key` required | 200 | 400, 404, 409 (already cancelled or in flight) |

Errors are RFC 9457 problem details. Health: `/health/live`, `/health/ready`, `/health/outbox`.

## Run without Docker for the services

Start PostgreSQL and RabbitMQ, then:

```bash
export ConnectionStrings__OrderFlow='Host=localhost;Database=orderflow;Username=orderflow;Password=<password>'
export RabbitMQ__Uri='amqp://orderflow:<password>@localhost:5672/'
export Database__MigrateOnStartup=true
dotnet run --project src/OrderFlow.Api
dotnet run --project src/OrderFlow.Consumer
```

## Tests

Unit tests:

```bash
dotnet test --filter "Category!=Integration"
```

Integration tests start PostgreSQL and RabbitMQ themselves with Testcontainers, so they need a running Docker daemon that your user can access:

```bash
dotnet test
```

If Docker is not available, run the unit tests only with the filter above.

### What the failure tests do

- **Relay crash**: the API runs as a separate process. A test-only setting, `Outbox:TestOnlyDelayAfterPublishMs` (default 0), keeps the relay between the publisher confirm and marking the row. The setting is honored only in the Development environment and ignored with a warning elsewhere. The test kills that process with SIGKILL in this window, then starts the API again. The kill is real; the delay only widens the window so the kill lands there.
- **Broker down**: the test stops a dedicated RabbitMQ container, places an order, and starts the same container again.

### Docker Compose on some hosts

`docker compose up --build` uses the default Compose bridge network. `docker compose up --wait` waits until the API and consumer accept connections on their HTTP port, because both apply migrations before they start listening. On one development machine, a host firewall drops forwarded traffic between containers on new bridge networks, so the API and consumer cannot reach PostgreSQL there. That failure is specific to that machine, not a Compose problem. See [docs/design.md](docs/design.md#docker-compose-networking).

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `ConnectionStrings__OrderFlow` | none (required) | PostgreSQL connection string |
| `RabbitMQ__Uri` | none (required) | AMQP URI |
| `Database__MigrateOnStartup` | `false` | Apply EF Core migrations at startup |
| `Idempotency__RetentionHours` | `24` | How long keys and stored responses are kept |
| `Outbox__Enabled` | `true` | Run the outbox relay |
| `Outbox__MaxAttempts` | `10` | Attempts before a row becomes `Failed` |
| `Auth__ApiKey` | empty | Optional shared API key (at least 16 characters) |

## License

MIT. See [LICENSE](LICENSE).
