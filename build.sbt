ThisBuild / scalaVersion := "3.3.6"
ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / organization := "com.notification"

val http4sVersion = "0.23.30"
val catsEffectVersion = "3.5.7"
val doobieVersion = "1.0.0-RC8"
val fs2KafkaVersion = "3.5.1"
val redis4catsVersion = "1.7.1"

lazy val root = (project in file("."))
  .settings(
    name := "notification-service",
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-effect" % catsEffectVersion,
      "org.http4s" %% "http4s-ember-server" % http4sVersion,
      "org.http4s" %% "http4s-dsl" % http4sVersion,
      "org.http4s" %% "http4s-circe" % http4sVersion,
      "io.circe" %% "circe-generic" % "0.14.10",
      "org.tpolecat" %% "doobie-core" % doobieVersion,
      "org.tpolecat" %% "doobie-hikari" % doobieVersion,
      "org.postgresql" % "postgresql" % "42.7.5",
      "com.github.fd4s" %% "fs2-kafka" % fs2KafkaVersion,
      "dev.profunktor" %% "redis4cats-effects" % redis4catsVersion,
      "dev.profunktor" %% "redis4cats-streams" % redis4catsVersion,
      "org.slf4j" % "slf4j-simple" % "2.0.17"
    ),
    Compile / run / fork := true,
    Compile / run / javaOptions ++= Seq(
      "-Dorg.slf4j.simpleLogger.defaultLogLevel=info"
    )
  )
