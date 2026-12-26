plugins {
  java
  alias(libs.plugins.jmh)
}

dependencies {
  // Benchmarks consume public API from :lib
  implementation(project(":lib:kpipe-consumer"))
  implementation(project(":lib:kpipe-format-json"))
  implementation(project(":lib:kpipe-format-avro"))
  implementation(project(":lib:kpipe-format-protobuf"))

  // Benchmark targets
  implementation(libs.kafkaClients)
  implementation(libs.parallelConsumerCore)
  // Reactor Kafka 1.3.25 (Nov 2025) was the first release that avoids the deprecated
  // ConsumerRecord ctor that was removed in kafka-clients 4.x. Its POM still pins
  // kafka-clients:3.9.1 but the new binary works when Gradle conflict-resolves the classpath
  // to our 4.3.0. No `exclude` needed; conflict resolution picks the higher version.
  implementation(libs.reactorKafka)
  implementation(libs.atleonKafka)
  implementation(libs.avro)
  implementation(libs.protobufJava)

  // Logging for JMH forks
  implementation(libs.slf4jSimple)

  // Broker for the bench. Testcontainers boots a real Kafka 4.3.0 container in Docker, so the
  // broker runs in its own JVM on its own cores instead of competing with the consumer under
  // test for CPU. The old in-process `kafka-test-common-runtime` harness collapsed under load
  // (consumer + KRaft controller + group coordinator on the same cores).
  implementation(libs.testcontainersKafka)

  implementation(libs.junitJupiterApi)
}

// Parallel Consumer 0.5.3.3, its latest release, processes no records on kafka-clients 4.4.0: it is assigned its
// partitions, resets their offsets and then never hands a record to the user function, with nothing logged. Every
// arm resolves kafka-clients 4.3.0 so the comparison runs on one client version that all of them support. Remove
// the pin once a Parallel Consumer release works on the version the libraries build against.
//
// Dependabot rewrites every "group:name:version" literal of a dependency it updates, and it updates kafka-clients
// for the libraries, so the coordinate is spelled in parts. scripts/check-pins.sh fails a build that moves it.
val parallelConsumerKafkaClients = listOf("org.apache.kafka", "kafka-clients", "4.3.0").joinToString(":")
configurations.configureEach {
  resolutionStrategy.force(parallelConsumerKafkaClients)
}

jmh {
  fun intProp(
    name: String,
    default: Int,
  ): Int = providers.gradleProperty(name).orNull?.toIntOrNull() ?: default

  fun stringProp(
    name: String,
    default: String,
  ): String = providers
    .gradleProperty(name)
    .orNull
    ?.trim()
    ?.takeIf { it.isNotEmpty() } ?: default

  fun csvProp(name: String): List<String>? = providers
    .gradleProperty(name)
    .orNull
    ?.split(',')
    ?.map(String::trim)
    ?.filter(String::isNotEmpty)
    ?.takeIf { it.isNotEmpty() }

  // JMH 1.37's gc profiler reads the JVM-wide allocation counter. Earlier versions sum per-thread
  // counters over the threads alive at each snapshot, which drops everything allocated by a thread
  // that exits mid-iteration, such as a poll loop started and stopped on every invocation, so arms
  // that poll on short-lived platform threads under-report gc.alloc.rate.norm.
  jmhVersion = "1.37"
  // Probe: one drain per iteration, so every arm warms up on the same number of drains.
  benchmarkMode = listOf("ss")

  warmupIterations = intProp("jmh.warmupIterations", 3)
  iterations = intProp("jmh.iterations", 5)
  fork = intProp("jmh.fork", 1)
  threads = intProp("jmh.threads", 1)

  csvProp("jmh.includes")?.let { includes = it }
  csvProp("jmh.profilers")?.let { profilers = it }

  // Override the hardcoded `workMicros` @Param at runtime. The full sweep
  // (0/100/1000/10000/35000/50000/100000) is an overnight run because the single-threaded arm is
  // serial — 25k records × 100ms = ~42 min per iteration — which overflows CI's job cap. A published
  // capture passes one value per CI run, such as `-Pjmh.workMicros=100`. Empty = the benchmark's own
  // @Param default (full sweep).
  csvProp("jmh.workMicros")?.let { values ->
    benchmarkParameters.put("workMicros", objects.listProperty<String>().value(values))
  }

  // The `records` @Param of ConsumerLoopBenchmark. Empty = the benchmark's own default.
  csvProp("jmh.records")?.let { values ->
    benchmarkParameters.put("records", objects.listProperty<String>().value(values))
  }

  val jmhResultFormat = stringProp("jmh.resultFormat", "TEXT")
  val jmhTmpDir =
    layout.buildDirectory
      .dir("tmp/jmh")
      .get()
      .asFile.absolutePath
  val jmhResultFile =
    layout.buildDirectory
      .file("results/jmh/results.${jmhResultFormat.lowercase()}")
      .get()
      .asFile

  // Benchmark mode + time unit are NOT set globally on purpose: every benchmark class declares its
  // own `@BenchmarkMode` / `@OutputTimeUnit` (throughput benches → Throughput/SECONDS, the latency
  // bench → SampleTime+AverageTime/MILLISECONDS). A global `benchmarkMode = listOf("thrpt")` here
  // overrides those annotations — which silently forced ParallelProcessingLatencyBenchmark to run
  // in throughput mode and emit no percentiles. Let the annotations be the source of truth.
  failOnError = true
  // When true, JMH runs a full GC before each iteration. A running Kafka consumer does not get one,
  // so an arm collects only when its own garbage calls for it.
  forceGC = false
  resultFormat = jmhResultFormat
  resultsFile = jmhResultFile

  // Every arm creates a Kafka client per invocation, and a client logs its whole configuration at
  // INFO. The Kafka clients and the compared libraries log through SLF4J, KPipe through
  // java.util.logging, so both need the same level.
  jvmArgs = listOf(
    "-Djava.io.tmpdir=$jmhTmpDir",
    "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
    "-Djava.util.logging.config.file=${layout.projectDirectory.file("logging.properties").asFile}",
  )
}

tasks.withType<JavaCompile> {
  options.release.set(25)
}

// Not a JMH benchmark; the PerRecordLatencyHarness Javadoc says why. It is in the jmh source set for
// the benchmark classpath and the package-private Testcontainers infrastructure.
tasks.register<JavaExec>("perRecordLatency") {
  group = "benchmark"
  description = "Measures the latency of single records in each processing mode. Needs Docker."
  classpath = sourceSets["jmh"].runtimeClasspath
  mainClass.set("io.github.eschizoid.kpipe.benchmarks.PerRecordLatencyHarness")
  systemProperty(
    "latency.output",
    layout.buildDirectory
      .file("results/per-record-latency/results.json")
      .get()
      .asFile.absolutePath,
  )
  // Pass-through: -Platency.foo=bar becomes -Dlatency.foo=bar for the harness.
  listOf(
    "latency.arms",
    "latency.loads",
    "latency.warmupSeconds",
    "latency.measuredSeconds",
    "latency.seed",
    "latency.output",
  ).forEach { name ->
    providers.gradleProperty(name).orNull?.let { systemProperty(name, it) }
  }
}
