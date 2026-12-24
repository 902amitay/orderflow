# Changelog

All notable changes to this project are recorded here.

## [Unreleased]

### Added

- Initial scaffold: order-entry API (`POST /orders`, `GET /orders/{id}`, `POST /orders/{id}/cancel`) with `Idempotency-Key`.
- Transactional outbox relay to RabbitMQ with publisher confirms, retries and a visible Failed state.
- Separate consumer service with an inbox table and per-account, per-instrument positions.
- Docker Compose stack, unit and integration tests, CI workflow draft.
