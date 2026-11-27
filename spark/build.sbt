ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version := "0.1.0"

val sparkVersion = "3.5.1"

// Spark 3.5 on Java 17 needs these when started from sbt (spark-submit adds them by itself).
val java17Options = Seq(
  "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio",
  "java.util", "java.util.concurrent", "java.util.concurrent.atomic",
  "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar"
).map(p => s"--add-opens=java.base/$p=ALL-UNNAMED") :+ "-Djdk.reflect.useDirectMethodHandle=false"

lazy val root = (project in file("."))
  .settings(
    name := "clickstream",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "org.mongodb.spark" %% "mongo-spark-connector" % "10.3.0",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    fork := true,
    javaOptions ++= java17Options,
    // Jobs run from the repository root, so data/, checkpoints/ and .env resolve there.
    Compile / run / baseDirectory := baseDirectory.value.getParentFile,
    run / outputStrategy := Some(StdoutOutput)
  )
