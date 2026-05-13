name := "distributed-task-scheduler"
version := "1.0"
scalaVersion := "2.13.12"

libraryDependencies ++= Seq(
  "com.typesafe.akka" %% "akka-actor" % "2.8.5",
  "com.typesafe.akka" %% "akka-http" % "10.5.2",
  "com.typesafe.akka" %% "akka-stream" % "2.8.5",
  "com.typesafe.akka" %% "akka-http-spray-json" % "10.5.2",
  "io.spray" %% "spray-json" % "1.3.6",
  "redis.clients" % "jedis" % "4.4.3",
  "com.typesafe.akka" %% "akka-slf4j" % "2.8.5",
  "ch.qos.logback" % "logback-classic" % "1.4.11"
)
