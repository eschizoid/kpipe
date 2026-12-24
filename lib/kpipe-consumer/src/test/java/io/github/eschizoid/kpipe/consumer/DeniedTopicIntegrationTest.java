package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/// A broker that denies the consumer its topic or its group, then allows it. The real client
/// decides which polls throw, which come back empty, and when it leaves its group for good, none
/// of which a mock can show.
///
/// CI-RUN-REQUIRED: this is a Testcontainers test (needs a Docker daemon to start the Kafka
/// broker).
@Testcontainers
class DeniedTopicIntegrationTest {

  private static final String KAFKA_VERSION = System.getProperty("kafkaVersion", "4.3.0");
  private static final Duration RECOVERY = Duration.ofMinutes(2);

  /// Everyone may do anything to a resource without an ACL, so only the ACLs added here deny.
  @Container
  static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:%s".formatted(KAFKA_VERSION)))
    .withEnv("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
    .withEnv("KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND", "true");

  private Admin admin;

  @BeforeEach
  void connect() {
    admin = Admin.create(brokers());
  }

  @AfterEach
  void disconnect() {
    admin.close();
  }

  /// The protocols report a denied topic differently: the consumer one throws again and again, the
  /// classic one throws once and then returns empty polls. A static member on the classic one also
  /// gets its old assignment back, without the topic, when it subscribes anew.
  @ParameterizedTest
  @CsvSource({ "classic, false", "classic, true", "consumer, false" })
  void aDeniedConsumerTurnsUnhealthyAndRecoversOnceAllowed(final String protocol, final boolean staticMember)
    throws Exception {
    final var name = "denied-" + protocol + "-" + staticMember;
    topicWithOneRecord(name);
    final var denied = deny(ResourceType.TOPIC, name);
    final var props = consumerProperties(name, protocol);
    if (staticMember) props.put("group.instance.id", "member-1");
    try (final var consumer = consumer(name, props)) {
      consumer.start();
      TestAwaits.pollUntil(
        () -> consumer.health().pollsFailing(),
        PollFailures.UNHEALTHY_AFTER.multipliedBy(3),
        "the denied consumer reports that its polls fail"
      );
      final var failures = consumer.metrics().pollFailures();
      assertTrue(failures <= 20, () -> failures + " failed polls: the retries are not backing off");

      allow(denied);
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().processed() == 1L && consumer.health().healthy(),
        RECOVERY,
        "the consumer recovers without a restart"
      );
    }
  }

  /// On the consumer protocol a denied group ends a client that had joined. When the topic is
  /// denied first, the client may never report the group. The consumer stops if it is told and
  /// stays unhealthy if not; it must not look healthy while it reads nothing.
  @Test
  void aConsumerWhoseGroupIsDeniedAfterItsTopicIsNeverHealthyAgain() throws Exception {
    final var name = "denied-group";
    topicWithOneRecord(name);
    try (final var consumer = consumer(name, consumerProperties(name, "consumer"))) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().records().processed() == 1L, RECOVERY, "the member joined");

      final var topicDenied = deny(ResourceType.TOPIC, name);
      TestAwaits.pollUntil(
        () -> consumer.metrics().pollFailures() >= 8L,
        PollFailures.UNHEALTHY_AFTER.multipliedBy(3),
        "the consumer waits its longest delay between polls"
      );
      final var groupDenied = deny(ResourceType.GROUP, name);
      Thread.sleep(PollFailures.MAX_DELAY.multipliedBy(3));
      allow(topicDenied);
      allow(groupDenied);

      assertStaysUnhealthy(consumer);
    }
  }

  /// The group may be looked up but not joined, so its coordinator rejects the first heartbeat. The
  /// client never recovers from that, even once the group is allowed.
  @Test
  void aConsumerThatMayNotJoinItsGroupStops() throws Exception {
    final var name = "denied-join";
    topicWithOneRecord(name);
    deny(ResourceType.GROUP, name);
    permit(ResourceType.GROUP, name, AclOperation.DESCRIBE);
    try (final var consumer = consumer(name, consumerProperties(name, "consumer"))) {
      consumer.start();

      assertTrue(consumer.awaitShutdown(RECOVERY), "the consumer stops");
      assertFalse(consumer.health().healthy());
    }
  }

  /// While the group may not even be looked up, the client keeps trying, so a consumer that starts
  /// before its ACLs are in place waits for them.
  @ParameterizedTest
  @ValueSource(strings = { "classic", "consumer" })
  void aConsumerStartedBeforeItsGroupIsAllowedWaitsForIt(final String protocol) throws Exception {
    final var name = "late-group-" + protocol;
    topicWithOneRecord(name);
    final var denied = deny(ResourceType.GROUP, name);
    try (final var consumer = consumer(name, consumerProperties(name, protocol))) {
      consumer.start();
      TestAwaits.pollUntil(() -> consumer.metrics().pollFailures() >= 3L, RECOVERY, "it keeps trying");

      allow(denied);
      TestAwaits.pollUntil(
        () -> consumer.metrics().records().processed() == 1L && consumer.health().healthy(),
        RECOVERY,
        "it joins once allowed"
      );
    }
  }

  /// A member without a partition gets the error only once and then returns empty polls.
  @Test
  void anIdleMemberWhoseGroupIsDeniedIsNeverHealthyAgain() throws Exception {
    final var name = "denied-idle-member";
    topicWithOneRecord(name);
    try (
      final var one = consumer(name, consumerProperties(name, "consumer"));
      final var two = consumer(name, consumerProperties(name, "consumer"))
    ) {
      one.start();
      two.start();
      TestAwaits.pollUntil(
        () -> one.metrics().records().processed() + two.metrics().records().processed() >= 1L,
        RECOVERY,
        "a member has the partition"
      );
      Thread.sleep(Duration.ofSeconds(15));

      deny(ResourceType.GROUP, name);
      for (final var consumer : List.of(one, two)) assertStaysUnhealthy(consumer);
    }
  }

  /// Waits until the consumer is unhealthy and then watches it for longer than a recovery takes.
  private static void assertStaysUnhealthy(final KPipeConsumer consumer) throws InterruptedException {
    TestAwaits.pollUntil(
      () -> !consumer.health().healthy(),
      PollFailures.UNHEALTHY_AFTER.multipliedBy(3),
      "the consumer turns unhealthy"
    );
    final var end = System.nanoTime() + PollFailures.QUIET_PERIOD.multipliedBy(3).toNanos();
    while (System.nanoTime() < end) {
      assertFalse(consumer.health().healthy(), "it reads nothing, so it must not look healthy");
      Thread.sleep(500);
    }
  }

  private static Map<String, Object> brokers() {
    return Map.of("bootstrap.servers", kafka.getBootstrapServers());
  }

  private void topicWithOneRecord(final String topic) throws Exception {
    admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
    try (final var producer = new KafkaProducer<>(brokers(), new ByteArraySerializer(), new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(topic, "v".getBytes(UTF_8))).get(30, TimeUnit.SECONDS);
    }
  }

  private AclBinding deny(final ResourceType type, final String name) throws Exception {
    return bind(type, name, AclOperation.READ, AclPermissionType.DENY);
  }

  private void permit(final ResourceType type, final String name, final AclOperation operation) throws Exception {
    bind(type, name, operation, AclPermissionType.ALLOW);
  }

  private AclBinding bind(
    final ResourceType type,
    final String name,
    final AclOperation operation,
    final AclPermissionType permission
  ) throws Exception {
    final var binding = new AclBinding(
      new ResourcePattern(type, name, PatternType.LITERAL),
      new AccessControlEntry("User:ANONYMOUS", "*", operation, permission)
    );
    admin.createAcls(List.of(binding)).all().get(30, TimeUnit.SECONDS);
    return binding;
  }

  private void allow(final AclBinding denied) throws Exception {
    admin.deleteAcls(List.of(denied.toFilter())).all().get(30, TimeUnit.SECONDS);
  }

  private static Properties consumerProperties(final String group, final String protocol) {
    final var props = new Properties();
    props.putAll(brokers());
    props.put("group.id", group);
    props.put("group.protocol", protocol);
    props.put("auto.offset.reset", "earliest");
    props.put("key.deserializer", ByteArrayDeserializer.class.getName());
    props.put("value.deserializer", ByteArrayDeserializer.class.getName());
    return props;
  }

  private static KPipeConsumer consumer(final String topic, final Properties props) {
    return KPipeConsumer.builder()
      .withProperties(props)
      .withTopic(topic)
      .withPipeline(TestPipelines.identity())
      .build();
  }
}
