# Milestone 1 Fixes and Troubleshooting Notes

## Final working setup

The application runs with:

- Kafka: `localhost:9092`
- Redis: `localhost:6379`
- PostgreSQL container: `localhost:55432`
- PostgreSQL container port: `5432`
- HTTP API: `localhost:8080`

The PostgreSQL JDBC URL used by the application is:

```text
jdbc:postgresql://localhost:55432/notifications
```

## Issue 1: Scala compilation errors

The initial application did not compile because dependency APIs required:

- Doobie `HikariTransactor` needed an explicit `connectEC`.
- Redis4Cats needed a `Log` instance.
- The HTTP server resource needed to be acquired with `resources.use`, not
  `resources.flatMap`.

The fixes were:

```scala
connectEC = ExecutionContext.global
```

```scala
import dev.profunktor.redis4cats.effect.Log.Stdout.given
```

and changing the application resource handling from `flatMap` to `use`.

## Issue 2: PostgreSQL health check was down

The application reported:

```json
{"status":"DOWN","postgres":false,"redis":true,"kafka":true}
```

The PostgreSQL container itself was healthy, but the application received:

```text
FATAL: password authentication failed for user "notifications"
```

The important diagnostic was checking which process owned the host port:

```powershell
Get-NetTCPConnection -State Listen -LocalPort 5433
Get-Process -Id <OwningProcess>
```

That showed another Windows PostgreSQL process listening on port `5433`.
Therefore, the host-running Scala application was connecting to that separate
PostgreSQL instance instead of the Docker container.

## Permanent fix

The Docker host port was changed from `5433` to `55432`:

```yaml
ports:
  - "55432:5432"
```

The application default was updated to match:

```scala
postgresUrl = sys.env.getOrElse(
  "POSTGRES_URL",
  "jdbc:postgresql://localhost:55432/notifications"
)
```

The container was recreated without deleting its data volume:

```powershell
docker compose up -d --force-recreate postgres
```

## Future startup checklist

Start infrastructure:

```powershell
docker compose up -d
```

Confirm the PostgreSQL mapping:

```powershell
docker port notification-postgres
```

Expected output:

```text
5432/tcp -> 0.0.0.0:55432
```

Run the application:

```powershell
sbt "runMain com.notification.Application"
```

Check liveness and dependency readiness:

```powershell
Invoke-WebRequest http://localhost:8080/health/live
Invoke-WebRequest http://localhost:8080/health
```

`/health/live` only confirms that the application process is running.
`/health` confirms PostgreSQL, Redis, and Kafka are reachable.

## Important warning

Do not use this command unless deleting local database data is intentional:

```powershell
docker compose down -v
```

The `-v` option deletes the PostgreSQL data volume.
