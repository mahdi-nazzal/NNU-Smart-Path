ThisBuild / scalaVersion := "2.12.18"
import sbtassembly.AssemblyPlugin.defaultUniversalScript

lazy val root = (project in file("."))
  .settings(
    name := "smartpath-streaming",
    version := "0.1.0",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "3.5.1" % "provided",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.1",
      "org.mongodb.spark" %% "mongo-spark-connector" % "10.4.1",
      "com.typesafe" % "config" % "1.4.3",
      "org.slf4j" % "slf4j-api" % "2.0.13"
    )
  )

// Assembly merge rules to resolve duplicate resources.

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "native-image", _ @ _*) => MergeStrategy.discard
  case PathList("META-INF", xs @ _*) if xs.nonEmpty =>
    xs.map(_.toLowerCase) match {
      case ("manifest.mf" :: Nil) => MergeStrategy.discard
      case _ => MergeStrategy.first
    }
  case x => (assembly / assemblyMergeStrategy).value(x)
}