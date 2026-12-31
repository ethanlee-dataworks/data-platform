// Scala UDFs for the PySpark apps. Versions must match pyspark in pyproject.toml.
name := "data-platform-udf"
organization := "io.revelly"
scalaVersion := "2.13.17"
javacOptions ++= Seq("--release", "17")
scalacOptions ++= Seq("-release", "17", "-deprecation", "-Xlint", "-Werror")

// Provided: Spark is already on the classpath, so the JAR holds only our classes.
libraryDependencies += "org.apache.spark" %% "spark-sql" % "4.1.1" % Provided

// A fixed name, so spark.conf and the Dockerfile need no version.
Compile / packageBin / artifactPath := target.value / "data-platform-udf.jar"
