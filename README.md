# Notification Service

Scala 3 foundation for the asynchronous notification platform described in `agents.md`.

## Prerequisites

- Java 21+
- sbt 1.10+
- Docker Desktop with Docker Compose

## Start local dependencies

```powershell
docker compose up -d
docker compose ps
```

## Run the service

```powershell
sbt run
```

The service reads connection settings from environment variables. Defaults are provided for the Docker Compose setup. Copy `.env.example` if you want a configuration template.

## Verify health

```powershell
Invoke-WebRequest http://localhost:8080/health
Invoke-WebRequest http://localhost:8080/health/live
```

`/health` checks PostgreSQL, Redis, and Kafka. `/health/live` only checks that the process is running.
