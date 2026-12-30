package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/// An outage and a recovery against a real broker. Holding records back relies on the client
/// fetching them again after a `seek`, while it has later ones prefetched and its partitions are
/// paused and resumed around each probe, none of which a mock has.
///
/// CI-RUN-REQUIRED: this is a Testcontainers test (needs a Docker daemon to start the Kafka
/// broker).
@Testcontainers
class BreakerRecoveryProbeTest {

  private static final String KAFKA_VERSION = System.getProperty("kafkaVersion", "4.3.0");
  private static final Duration WAIT = Duration.ofMinutes(1);
  private static final int PARTITIONS = 3;
  private static final int RECORDS = 3_000;

  @Container
  static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:%s".formatted(KAFKA_VERSION)));

  @ParameterizedTest
  @CsvSource({ "consumer, KEY_ORDERED", "consumer, PARALLEL", "classic, KEY_ORDERED" })
  void repeat(final String protocol, final ProcessingMode mode) throws Exception {
    final var runs = Integer.getInteger("probe.runs", 40);
    var failures = 0;
    for (var i = 0; i < runs; i++) {
      final var started = System.nanoTime();
      try {
        anOutageCostsOneRecordPerProbeAndLosesNone(protocol, mode, i);
        System.out.println(
          "PROBE ok " + protocol + " " + mode + " " + i + " ms=" + (System.nanoTime() - started) / 1_000_000
        );
      } catch (final AssertionError e) {
        failures++;
        System.out.println("PROBE FAIL " + protocol + " " + mode + " " + i + " " + e.getMessage());
      }
    }
    assertEquals(0, failures);
  }

  void anOutageCostsOneRecordPerProbeAndLosesNone(final String protocol, final ProcessingMode mode, final int run)
    throws Exception {
    final var topic = "outage-" + protocol + "-" + mode + "-" + run;
    publish(topic);
    final var down = new AtomicBoolean(true);
    final var seen = new ConcurrentLinkedQueue<String>();
    try (
      final var consumer = KPipeConsumer.builder()
        .withProperties(properties(topic, protocol))
        .withTopic(topic)
        .withProcessingMode(mode)
        // Keeps records on the broker until the first trip, however slowly it comes.
        .withBackpressure(300, 150)
        .withPipeline(
          TestPipelines.sideEffect(value -> {
            seen.add(new String(value, UTF_8));
            if (down.get()) throw new IllegalStateException("the sink is down");
            return value;
          })
        )
        .withCircuitBreaker(new CircuitBreakerController(0.5, 10, Duration.ofMillis(500)))
        .build()
    ) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> consumer.metrics().circuitBreaker().trips() >= 1 && consumer.metrics().inFlight() == 0,
        WAIT,
        "the breaker tripped and nothing left in flight"
      );
      final var before = consumer.metrics();
      TestAwaits.pollUntil(
        () -> consumer.metrics().circuitBreaker().trips() >= before.circuitBreaker().trips() + 3,
        WAIT,
        "three failed probes"
      );
      final var after = consumer.metrics();
      // A probe counts as failed just before the breaker trips on it, so either reading can catch
      // one probe between the two.
      assertEquals(
        after.circuitBreaker().trips() - before.circuitBreaker().trips(),
        after.records().failed() - before.records().failed(),
        1.0
      );

      down.set(false);
      try {
        TestAwaits.pollUntil(
          () -> consumer.metrics().records().received() >= RECORDS && consumer.metrics().inFlight() == 0,
          WAIT,
          "every record received"
        );
      } catch (final AssertionError e) {
        diagnose(consumer, seen, topic);
        throw e;
      }
      assertEquals(CircuitBreakerState.CLOSED, consumer.health().circuitBreaker());
    }

    assertEquals(RECORDS, new HashSet<>(seen).size());
    assertEquals(RECORDS, seen.size(), "no record was processed twice");
    assertEquals(RECORDS, committed(topic));
  }

  private static void diagnose(
    final KPipeConsumer consumer,
    final ConcurrentLinkedQueue<String> seen,
    final String topic
  ) throws Exception {
    for (var i = 0; i < 3; i++) {
      System.out.println("PROBE metrics " + consumer.metrics());
      System.out.println("PROBE health " + consumer.health());
      System.out.println("PROBE seen=" + seen.size() + " distinct=" + new HashSet<>(seen).size());
      Thread.sleep(1_000);
    }
    final var missing = new java.util.ArrayList<Integer>();
    final var ids = new HashSet<>(seen);
    for (var i = 0; i < RECORDS; i++) if (!ids.contains(Integer.toString(i))) missing.add(i);
    System.out.println(
      "PROBE missing " + missing.size() + " first " + missing.subList(0, Math.min(12, missing.size()))
    );
    try (final var admin = Admin.create(brokers())) {
      System.out.println(
        "PROBE committed " +
          admin.listConsumerGroupOffsets(topic).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)
      );
      System.out.println("PROBE group " + admin.describeConsumerGroups(List.of(topic)).all().get(30, TimeUnit.SECONDS));
    }
    Thread.getAllStackTraces().forEach((thread, stack) -> {
      if (thread.getName().contains("kafka") || thread.getName().contains("consumer")) {
        System.out.println("PROBE thread " + thread.getName() + " " + thread.getState());
        for (final var frame : stack) System.out.println("PROBE   " + frame);
      }
    });
  }

  private static void publish(final String topic) throws Exception {
    try (final var admin = Admin.create(brokers())) {
      admin.createTopics(List.of(new NewTopic(topic, PARTITIONS, (short) 1))).all().get(30, TimeUnit.SECONDS);
    }
    try (final var producer = new KafkaProducer<>(brokers(), new ByteArraySerializer(), new ByteArraySerializer())) {
      for (int i = 0; i < RECORDS; i++) {
        final var id = Integer.toString(i).getBytes(UTF_8);
        producer.send(new ProducerRecord<>(topic, i % PARTITIONS, id, id));
      }
      producer.flush();
    }
  }

  /// The records the group's committed offsets have passed, over all partitions.
  private static long committed(final String group) throws Exception {
    try (final var admin = Admin.create(brokers())) {
      return admin
        .listConsumerGroupOffsets(group)
        .partitionsToOffsetAndMetadata()
        .get(30, TimeUnit.SECONDS)
        .values()
        .stream()
        .mapToLong(offset -> offset.offset())
        .sum();
    }
  }

  private static Map<String, Object> brokers() {
    return Map.of("bootstrap.servers", kafka.getBootstrapServers());
  }

  private static Properties properties(final String group, final String protocol) {
    final var props = new Properties();
    props.putAll(brokers());
    props.put("group.id", group);
    props.put("group.protocol", protocol);
    props.put("auto.offset.reset", "earliest");
    props.put("max.poll.records", "100");
    props.put("key.deserializer", ByteArrayDeserializer.class.getName());
    props.put("value.deserializer", ByteArrayDeserializer.class.getName());
    return props;
  }
}
