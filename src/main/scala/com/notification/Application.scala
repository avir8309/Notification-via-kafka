package com.notification

import cats.effect.{IO, IOApp, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.*
import doobie.hikari.HikariTransactor
import doobie.implicits.*
import fs2.kafka.*
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig}
import org.http4s.*
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.implicits.*
import org.http4s.server.Router
import org.typelevel.ci.CIString
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.RedisCommands

import java.util.Properties
import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters.*

import dev.profunktor.redis4cats.effect.Log.Stdout.given

object Application extends IOApp.Simple:
  private val config = Config.fromEnvironment

  private def kafkaAdmin: Resource[IO, AdminClient] =
    Resource.make {
      IO.blocking {
        val properties = new Properties()
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafkaBootstrapServers)
        AdminClient.create(properties)
      }
    }(client => IO.blocking(client.close()))

  private def kafkaHealthy(admin: AdminClient): IO[Boolean] =
    IO.blocking(admin.describeCluster().nodes().get().asScala.nonEmpty).handleError(_ => false)

  private def databaseHealthy(transactor: HikariTransactor[IO]): IO[Boolean] =
    sql"SELECT 1".query[Int].unique.transact(transactor).as(true).handleErrorWith { error =>
      IO.println(s"PostgreSQL health check failed: ${error.getMessage}").as(false)
    }

  private def redisHealthy(redis: RedisCommands[IO, String, String]): IO[Boolean] =
    redis.ping.as(true).handleError(_ => false)

  private def healthRoutes(
      transactor: HikariTransactor[IO],
      redis: RedisCommands[IO, String, String],
      admin: AdminClient
  ): HttpRoutes[IO] =
    HttpRoutes.of[IO] {
      case GET -> Root / "health" =>
        (databaseHealthy(transactor), redisHealthy(redis), kafkaHealthy(admin)).parMapN {
          case (database, redisStatus, kafka) if database && redisStatus && kafka =>
            Response[IO](Status.Ok).withEntity("{\"status\":\"UP\"}")
          case statuses =>
            val (database, redisStatus, kafka) = statuses
            Response[IO](Status.ServiceUnavailable)
              .withEntity(
                s"{\"status\":\"DOWN\",\"postgres\":$database,\"redis\":$redisStatus,\"kafka\":$kafka}"
              )
        }
      case GET -> Root / "health" / "live" =>
        Ok("{\"status\":\"UP\"}")
    }

  private def transactor: Resource[IO, HikariTransactor[IO]] =
    HikariTransactor.newHikariTransactor[IO](
      driverClassName = "org.postgresql.Driver",
      url = config.postgresUrl,
      user = config.postgresUser,
      pass = config.postgresPassword,
      connectEC = ExecutionContext.global
    )

  private def resources: Resource[IO, (HikariTransactor[IO], RedisCommands[IO, String, String], AdminClient)] =
    for
      database <- transactor
      redis <- Redis[IO].utf8(config.redisUrl)
      admin <- kafkaAdmin
    yield (database, redis, admin)

  override def run: IO[Unit] =
    resources.use { case (database, redis, admin) =>
      val routes = Router("/" -> healthRoutes(database, redis, admin)).orNotFound
      EmberServerBuilder.default[IO]
        .withHost(config.httpHost)
        .withPort(config.httpPort)
        .withHttpApp(routes)
        .build
        .use(_ => IO.println(s"Notification service listening on http://${config.httpHost}:${config.httpPort}") *> IO.never)
    }

final case class Config(
    httpHost: Host,
    httpPort: Port,
    postgresUrl: String,
    postgresUser: String,
    postgresPassword: String,
    redisUrl: String,
    kafkaBootstrapServers: String
)

object Config:
  def fromEnvironment: Config =
    Config(
      httpHost = Host.fromString(sys.env.getOrElse("HTTP_HOST", "0.0.0.0")).get,
      httpPort = Port.fromInt(sys.env.getOrElse("HTTP_PORT", "8080").toInt).get,
      postgresUrl = sys.env.getOrElse("POSTGRES_URL", "jdbc:postgresql://localhost:55432/notifications"),
      postgresUser = sys.env.getOrElse("POSTGRES_USER", "notifications"),
      postgresPassword = sys.env.getOrElse("POSTGRES_PASSWORD", "notifications"),
      redisUrl = sys.env.getOrElse("REDIS_URL", "redis://localhost:6379"),
      kafkaBootstrapServers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
