package io.github.eschizoid.kpipe.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/// A broker that denies the consumer its topic, then allows it. The real client decides which
/// polls throw and which come back empty, which a mock cannot show.
///
/// CI-RUN-REQUIRED: this is a Testcontainers test (needs a Docker daemon to start the Kafka
/// broker).
@Testcontainers
class DeniedTopicIntegrationTest {

  private static final String KAFKA_VERSION = System.getProperty("kafkaVersion", "4.3.0");

  /// Everyone may do anything to a resource without an ACL, so only the topic's own ACL denies.
  @Container
  static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:%s".formatted(KAFKA_VERSION)))
    .withEnv("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
    .withEnv("KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND", "true");

  /// The two group protocols report a denied topic differently: the consumer one throws again and
  /// again, the classic one throws once and then returns empty polls.
  @ParameterizedTest
  @ValueSource(strings = { "classic", "consumer" })
  void aDeniedConsumerTurnsUnhealthyAndRecoversOnceAllowed(final String protocol) throws Exception {
    final var topic = "denied-" + protocol;
    final Map<String, Object> brokers = Map.of("bootstrap.servers", kafka.getBootstrapServers());
    final var denyRead = new AclBinding(
      new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL),
      new AccessControlEntry("User:ANONYMOUS", "*", AclOperation.READ, AclPermissionType.DENY)
    );
    try (final var admin = Admin.create(brokers)) {
      admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
      try (final var producer = new KafkaProducer<>(brokers, new ByteArraySerializer(), new ByteArraySerializer())) {
        producer.send(new ProducerRecord<>(topic, "v".getBytes(UTF_8))).get(30, TimeUnit.SECONDS);
      }
      admin.createAcls(List.of(denyRead)).all().get(30, TimeUnit.SECONDS);

      final var props = new Properties();
      props.putAll(brokers);
      props.put("group.id", "denied-group-" + protocol);
      props.put("group.protocol", protocol);
      props.put("key.deserializer", ByteArrayDeserializer.class.getName());
      props.put("value.deserializer", ByteArrayDeserializer.class.getName());
      props.put("auto.offset.reset", "earliest");
      try (
        final var consumer = KPipeConsumer.builder()
          .withProperties(props)
          .withTopic(topic)
          .withPipeline(TestPipelines.identity())
          .build()
      ) {
        consumer.start();
        TestAwaits.pollUntil(
          () -> consumer.health().pollsFailing(),
          PollFailures.UNHEALTHY_AFTER.multipliedBy(3),
          "the denied consumer reports that its polls fail"
        );
        final var failures = consumer.metrics().pollFailures();
        assertTrue(failures <= 20, () -> failures + " failed polls: the retries are not backing off");

        admin.deleteAcls(List.of(denyRead.toFilter())).all().get(30, TimeUnit.SECONDS);
        TestAwaits.pollUntil(
          () -> consumer.metrics().records().processed() == 1L && consumer.health().healthy(),
          Duration.ofSeconds(90),
          "the consumer recovers without a restart"
        );
      }
    }
  }
}
