# Security

## Status

OrderFlow is an early scaffold (pre-release). It is meant to run locally. Authentication is not part of v0.1; an optional shared API key (`Auth__ApiKey`) can be enabled, but it is not a substitute for real authentication.

## Reporting a vulnerability

Please do not open a public issue for a suspected vulnerability. Use GitHub's private vulnerability reporting on the repository once it exists.

## Handling secrets

Connection strings, broker credentials and API keys are read from environment variables. Do not commit `.env` files or real credentials.
