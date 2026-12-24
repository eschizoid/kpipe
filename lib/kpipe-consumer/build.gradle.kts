import org.pastalab.fray.gradle.FrayExtension

plugins {
  `java-library`
  jacoco
  alias(libs.plugins.fray)
}

description = "KPipe Consumer - Functional Kafka consumer with virtual threads"

dependencies {
  api(project(":lib:kpipe-core"))
  api(project(":lib:kpipe-producer"))
  api(project(":lib:kpipe-tracing"))

  implementation(libs.kafkaClients)

  testImplementation(platform(libs.junitBom))
  testImplementation(libs.junitJupiter)
  testRuntimeOnly(libs.junitPlatformLauncher)

  testImplementation(libs.mockitoCore)
  testImplementation(project(":lib:kpipe-format-json"))
  testImplementation(libs.mockitoJunitJupiter)

  testImplementation(libs.jqwik)

  testImplementation(libs.slf4jSimple)

  testImplementation(libs.testcontainers)
  testImplementation(libs.testcontainersJunitJupiter)
  testImplementation(libs.testcontainersKafka)
  testImplementation(libs.testcontainersToxiproxy)
  testImplementation(libs.testcontainersPostgresql)
  testImplementation(libs.postgresql)
}

// The Fray plugin derives its dependency configurations from the configured test-task name
// (`frayTestImplementation`, `frayTestCompileOnly`), so this source set's name is load-bearing:
// renaming it without renaming the task silently drops fray-core/fray-junit off the classpath.
val frayTest: SourceSet by sourceSets.creating {
  java.srcDir("src/frayTest/java")
  compileClasspath += sourceSets.main.get().output
  runtimeClasspath += sourceSets.main.get().output
}

val frayTestImplementation: Configuration by configurations.getting

dependencies {
  frayTestImplementation(platform(libs.junitBom))
  frayTestImplementation(libs.junitJupiter)
  frayTestImplementation(libs.kafkaClients)
  // Scenarios that build a pipeline or a batch sink need the core types by name. Declared
  // explicitly rather than by extending testImplementation, which would also drag Testcontainers
  // and the rest of the integration-test stack onto this source set.
  frayTestImplementation(project(":lib:kpipe-core"))
  frayTestImplementation(project(":lib:kpipe-tracing"))
  "frayTestRuntimeOnly"(libs.junitPlatformLauncher)
}

// This source set compiles against the main module's exported packages as plain classpath
// classes rather than through the module path.
tasks.named<JavaCompile>("compileFrayTestJava") {
  modularity.inferModulePath.set(false)
}

// The Fray plugin rewires whichever Test task `fray.testTask` names: it points the task at the
// jlink-instrumented Fray JDK, attaches the JVMTI + bytecode agents, and narrows the JUnit
// selection to the `FrayTest` tag. On an unsupported OS/arch it skips all of that and leaves the
// task as a plain Test run — which is exactly the silent no-op the instrumentation self-check in
// this source set exists to turn red.
tasks.register<Test>("frayTest") {
  group = "verification"
  description = "Runs the Fray controlled-concurrency suite for kpipe-consumer."
  testClassesDirs = frayTest.output.classesDirs
  classpath = frayTest.runtimeClasspath
  // Fray forks one JVM and drives scheduling itself; parallel forks would only fight over cores.
  maxParallelForks = 1
  // A fresh JVM per test class. Fray installs a global scheduler and instruments thread
  // lifecycle process-wide, so state from a finished class can leave the next one unable to
  // complete a single iteration — observed as a run that reports "Iterations: 0" forever for a
  // class that passes when run alone. Sharing one JVM across classes is the cheaper default but
  // not one this suite can rely on.
  forkEvery = 1
  testLogging { showStandardStreams = true }
}

configure<FrayExtension> {
  testTask = "frayTest"
}

// Hours of load on one consumer against a real broker; see SoakHarness. It has a source set of its
// own so that neither the published jar nor the test task carries it, and it needs Docker.
val soak: SourceSet by sourceSets.creating {
  java.srcDir("src/soak/java")
  compileClasspath += sourceSets.main.get().output
  runtimeClasspath += sourceSets.main.get().output
}

dependencies {
  "soakImplementation"(project(":lib:kpipe-core"))
  "soakImplementation"(project(":lib:kpipe-producer"))
  "soakImplementation"(project(":lib:kpipe-tracing"))
  "soakImplementation"(libs.kafkaClients)
  "soakImplementation"(libs.testcontainersKafka)
  "soakRuntimeOnly"(libs.slf4jSimple)
}

tasks.named<JavaCompile>("compileSoakJava") {
  modularity.inferModulePath.set(false)
}

tasks.register<JavaExec>("soak") {
  group = "verification"
  description = "Runs a consumer for hours and fails when something it holds keeps growing. Needs Docker."
  classpath = soak.runtimeClasspath
  mainClass.set("io.github.eschizoid.kpipe.consumer.SoakHarness")
  jvmArgs("-Xmx1g")
  systemProperty("org.slf4j.simpleLogger.defaultLogLevel", "warn")
  systemProperty("java.util.logging.config.file", file("src/soak/resources/logging.properties").absolutePath)
  systemProperty(
    "soak.output",
    layout.buildDirectory
      .dir("soak")
      .get()
      .asFile.absolutePath,
  )
  listOf("soak.mode", "soak.minutes", "soak.ratePerSecond", "soak.sabotage", "soak.memberEverySeconds").forEach { name ->
    providers.gradleProperty(name).orNull?.let { systemProperty(name, it) }
  }
}

tasks.test {
  minHeapSize = "1g"
  maxHeapSize = "4g"
  maxParallelForks = (Runtime.getRuntime().availableProcessors() / 2).coerceAtLeast(2)
  // How long MemoryOrderingTest runs; the arm64 CI job raises it.
  providers.gradleProperty("memoryOrderingRounds").orNull?.let { systemProperty("kpipe.memoryOrderingRounds", it) }
}
