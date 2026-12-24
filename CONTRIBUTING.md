# Contributing

Thank you for your interest in OrderFlow.

## Development setup

- .NET SDK 10
- Docker, for PostgreSQL and RabbitMQ

Build and run the unit tests:

```bash
dotnet build
dotnet test --filter "Category!=Integration"
```

Integration tests need PostgreSQL and RabbitMQ; see the README.

## Pull requests

- Keep changes focused and add or update tests.
- Update `CHANGELOG.md` under `[Unreleased]` for user-visible changes.
- Do not commit secrets.
