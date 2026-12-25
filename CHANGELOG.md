# Changelog

All notable changes to this project are recorded here.

## [Unreleased]

### Changed

- Integration tests start PostgreSQL and RabbitMQ with Testcontainers.
- The relay crash test kills a separate API process, and the broker-down test stops and restarts a RabbitMQ container.

### Fixed

- The API and consumer containers have health checks, so `docker compose up --wait` waits until they are listening.
- The compose smoke test prints the curl error, container state and API and consumer logs when a request fails.

### Changed

- `Outbox:TestOnlyDelayAfterPublishMs` is honored only in the Development environment and ignored with a warning elsewhere.

### Added

- Initial scaffold: order-entry API (`POST /orders`, `GET /orders/{id}`, `POST /orders/{id}/cancel`) with `Idempotency-Key`.
- Transactional outbox relay to RabbitMQ with publisher confirms, retries and a visible Failed state.
- Separate consumer service with an inbox table and per-account, per-instrument positions.
- Docker Compose stack, unit and integration tests, and CI on GitHub Actions.
