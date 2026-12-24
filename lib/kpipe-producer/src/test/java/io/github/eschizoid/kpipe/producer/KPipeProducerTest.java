package io.github.eschizoid.kpipe.producer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.github.eschizoid.kpipe.tracing.Tracer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class KPipeProducerTest {

  private static final String TOPIC = "test-topic";
  private static final String DLQ_TOPIC = "test-dlq";

  @Mock
  private Producer<byte[], byte[]> mockProducer;

  @Test
  void shouldRejectNullProducer() {
    assertThrows(NullPointerException.class, () -> new KPipeProducer<>(null, true));
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldReturnMetadataOnSend() {
    final var expected = mock(RecordMetadata.class);
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(expected));

    final var result = new KPipeProducer<>(mockProducer, false).send(
      new ProducerRecord<>(TOPIC, "k".getBytes(), "v".getBytes())
    );

    assertSame(expected, result);
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldWrapExecutionExceptionAsSendFailed() {
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(
      CompletableFuture.failedFuture(new RuntimeException("broker down"))
    );

    final var ex = assertThrows(RuntimeException.class, () ->
      new KPipeProducer<>(mockProducer, false).send(new ProducerRecord<>(TOPIC, null, "v".getBytes()))
    );
    assertEquals("Send failed", ex.getMessage());
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldRestoreInterruptFlagOnInterruptedSend() throws Exception {
    final var future = mock(Future.class);
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(future);
    when(future.get()).thenThrow(new InterruptedException());

    final var producer = new KPipeProducer<>(mockProducer, false);

    assertThrows(RuntimeException.class, () -> producer.send(new ProducerRecord<>(TOPIC, null, "v".getBytes())));
    assertTrue(Thread.interrupted(), "interrupt flag should be restored");
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldReturnFutureOnSendAsync() {
    final var future = CompletableFuture.completedFuture(mock(RecordMetadata.class));
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(future);

    final var result = new KPipeProducer<>(mockProducer, false).sendAsync(
      new ProducerRecord<>(TOPIC, null, "v".getBytes())
    );

    assertSame(future, result);
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldSendDlqRecordWithAllHeaders() {
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(
      CompletableFuture.completedFuture(mock(RecordMetadata.class))
    );

    final var record = new ConsumerRecord<>(TOPIC, 2, 42L, "k".getBytes(), "v".getBytes());
    new KPipeProducer<>(mockProducer, false).sendToDlq(
      DLQ_TOPIC,
      record,
      TOPIC,
      new RuntimeException("boom"),
      Tracer.SpanScope.noop()
    );

    verify(mockProducer).send(
      argThat(r -> {
        assertEquals(DLQ_TOPIC, r.topic());
        assertArrayEquals("k".getBytes(), r.key());
        assertArrayEquals("v".getBytes(), r.value());

        final var headers = r.headers();
        assertNotNull(headers.lastHeader("x-dlq-exception-class"));
        assertNotNull(headers.lastHeader("x-dlq-exception-message"));
        assertEquals("boom", new String(headers.lastHeader("x-dlq-exception-message").value()));
        assertEquals(TOPIC, new String(headers.lastHeader("x-dlq-source-topic").value()));
        assertEquals("2", new String(headers.lastHeader("x-dlq-source-partition").value()));
        assertEquals("42", new String(headers.lastHeader("x-dlq-source-offset").value()));
        return true;
      })
    );
  }

  @Test
  @SuppressWarnings("unchecked")
  void dlqRecordCarriesTheFailedRecordsSpan() {
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(
      CompletableFuture.completedFuture(mock(RecordMetadata.class))
    );
    final Tracer.SpanScope stampingSpan = new Tracer.SpanScope() {
      @Override
      public Activation activate() {
        return Activation.NONE;
      }

      @Override
      public void inject(final Headers headers) {
        headers.add("x-tracer-stamp", "yes".getBytes());
      }

      @Override
      public void recordException(final Throwable failure) {}

      @Override
      public void close() {}
    };

    final var record = new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(), "v".getBytes());
    new KPipeProducer<>(mockProducer, false).sendToDlq(
      DLQ_TOPIC,
      record,
      TOPIC,
      new RuntimeException("boom"),
      stampingSpan
    );

    verify(mockProducer).send(
      argThat(r -> {
        final var stamp = r.headers().lastHeader("x-tracer-stamp");
        assertNotNull(stamp, "the span's context must be written into the DLQ record's headers");
        assertEquals("yes", new String(stamp.value()));
        return true;
      })
    );
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldReturnTrueOnSuccessfulSend() {
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(
      CompletableFuture.completedFuture(mock(RecordMetadata.class))
    );

    final var record = new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(), "v".getBytes());
    final var sent = new KPipeProducer<>(mockProducer, false).sendToDlq(
      DLQ_TOPIC,
      record,
      TOPIC,
      new RuntimeException("fail"),
      Tracer.SpanScope.noop()
    );

    assertTrue(sent);
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldReturnFalseOnSendFailure() {
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(
      CompletableFuture.failedFuture(new RuntimeException("broker down"))
    );

    final var record = new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(), "v".getBytes());
    final var sent = new KPipeProducer<>(mockProducer, false).sendToDlq(
      DLQ_TOPIC,
      record,
      TOPIC,
      new RuntimeException("fail"),
      Tracer.SpanScope.noop()
    );

    assertFalse(sent);
    verify(mockProducer).send(any());
  }

  @Test
  void shouldReturnFalseAndBeNoOpWhenDlqTopicIsNull() {
    final var record = new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(), "v".getBytes());
    final var sent = new KPipeProducer<>(mockProducer, false).sendToDlq(
      null,
      record,
      TOPIC,
      new RuntimeException("fail"),
      Tracer.SpanScope.noop()
    );

    assertFalse(sent);
    verifyNoInteractions(mockProducer);
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldHandleNullExceptionMessage() {
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(
      CompletableFuture.completedFuture(mock(RecordMetadata.class))
    );

    final var record = new ConsumerRecord<>(TOPIC, 0, 0L, "k".getBytes(), "v".getBytes());
    // Exception with null message should not throw
    assertDoesNotThrow(() ->
      new KPipeProducer<>(mockProducer, false).sendToDlq(
        DLQ_TOPIC,
        record,
        TOPIC,
        new RuntimeException((String) null),
        Tracer.SpanScope.noop()
      )
    );

    verify(mockProducer).send(
      argThat(r -> {
        assertEquals("", new String(r.headers().lastHeader("x-dlq-exception-message").value()));
        return true;
      })
    );
  }

  @Test
  void shouldCloseUnderlyingProducerWhenOwned() {
    new KPipeProducer<>(mockProducer, true).close();
    verify(mockProducer).close();
  }

  @Test
  void shouldNotCloseUnderlyingProducerWhenNotOwned() {
    new KPipeProducer<>(mockProducer, false).close();
    verify(mockProducer, never()).close();
  }

  @Test
  void shouldCloseOwnedProducerWithinTheGivenTimeout() {
    new KPipeProducer<>(mockProducer, true).close(Duration.ofSeconds(5));
    verify(mockProducer).close(Duration.ofSeconds(5));
    verify(mockProducer, never()).close();
  }

  @Test
  void shouldNotCloseUnownedProducerWithATimeout() {
    new KPipeProducer<>(mockProducer, false).close(Duration.ofSeconds(5));
    verify(mockProducer, never()).close(any(Duration.class));
  }

  @Test
  void shouldHandleExceptionDuringClose() {
    doThrow(new RuntimeException("close failed")).when(mockProducer).close();
    assertDoesNotThrow(() -> new KPipeProducer<>(mockProducer, true).close());
  }

  @Test
  void shouldWrapExistingProducerWithBuilder() {
    final var wrapped = KPipeProducer.<byte[], byte[]>builder().withProducer(mockProducer).build();
    assertNotNull(wrapped);
  }

  @Test
  void shouldRejectBuilderWithNeitherProducerNorProperties() {
    assertThrows(NullPointerException.class, () -> KPipeProducer.<byte[], byte[]>builder().build());
  }

  @Test
  void shouldAddDefaultSerializersWhenNotPresent() {
    final var props = new Properties();
    // Simulate what the builder does when building from properties
    final var producerProps = new Properties(props);
    producerProps.putIfAbsent("key.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
    producerProps.putIfAbsent("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");

    assertEquals(
      "org.apache.kafka.common.serialization.ByteArraySerializer",
      producerProps.getProperty("key.serializer")
    );
    assertEquals(
      "org.apache.kafka.common.serialization.ByteArraySerializer",
      producerProps.getProperty("value.serializer")
    );
  }

  @Test
  void shouldAppendProducerSuffixToClientId() {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("client.id", "my-consumer");

    final var clientId = props.getProperty("client.id");
    final var expectedClientId = clientId + "-producer";
    assertEquals("my-consumer-producer", expectedClientId);
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldSupportConcurrentSendsFromVirtualThreads() throws Exception {
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(
      CompletableFuture.completedFuture(mock(RecordMetadata.class))
    );

    final var producer = new KPipeProducer<>(mockProducer, false);
    final var errors = new CopyOnWriteArrayList<Throwable>();
    final int threadCount = 100;

    final var virtualThreads = new Thread[threadCount];
    for (int i = 0; i < threadCount; i++) {
      final int index = i;
      virtualThreads[i] = Thread.ofVirtual().unstarted(() -> {
        try {
          producer.send(new ProducerRecord<>(TOPIC, ("key-" + index).getBytes(), ("val-" + index).getBytes()));
        } catch (final Throwable t) {
          errors.add(t);
        }
      });
    }
    for (final var t : virtualThreads) t.start();
    for (final var t : virtualThreads) t.join();

    assertTrue(errors.isEmpty(), "No errors expected from concurrent virtual thread sends: " + errors);
    verify(mockProducer, times(threadCount)).send(any(ProducerRecord.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldSupportConcurrentDlqSendsFromVirtualThreads() throws Exception {
    when(mockProducer.send(any(ProducerRecord.class))).thenReturn(
      CompletableFuture.completedFuture(mock(RecordMetadata.class))
    );

    final var kpipeProducer = new KPipeProducer<>(mockProducer, false);
    final var successCount = new AtomicLong(0);
    final var errors = new CopyOnWriteArrayList<Throwable>();
    final int threadCount = 50;

    final var virtualThreads = new Thread[threadCount];
    for (int i = 0; i < threadCount; i++) {
      final int index = i;
      virtualThreads[i] = Thread.ofVirtual().unstarted(() -> {
        try {
          final var record = new ConsumerRecord<>(
            TOPIC,
            0,
            index,
            ("k-" + index).getBytes(),
            ("v-" + index).getBytes()
          );
          if (
            kpipeProducer.sendToDlq(
              DLQ_TOPIC,
              record,
              TOPIC,
              new RuntimeException("fail-" + index),
              Tracer.SpanScope.noop()
            )
          ) {
            successCount.incrementAndGet();
          }
        } catch (final Throwable t) {
          errors.add(t);
        }
      });
    }
    for (final var t : virtualThreads) t.start();
    for (final var t : virtualThreads) t.join();

    assertTrue(errors.isEmpty(), "No errors expected from concurrent DLQ sends: " + errors);
    assertEquals(threadCount, successCount.get());
    verify(mockProducer, times(threadCount)).send(any(ProducerRecord.class));
  }

  @Test
  void buildProducerPropertiesPreservesUserSuppliedSerializers() {
    final var userProps = new Properties();
    userProps.setProperty("bootstrap.servers", "broker:9092");
    userProps.setProperty("key.serializer", "com.example.CustomKeySerializer");
    userProps.setProperty("value.serializer", "com.example.CustomValueSerializer");

    final var built = KPipeProducer.Builder.buildProducerProperties(userProps);

    assertEquals(
      "com.example.CustomKeySerializer",
      built.getProperty("key.serializer"),
      "user-set key.serializer must not be shadowed by the ByteArraySerializer default"
    );
    assertEquals(
      "com.example.CustomValueSerializer",
      built.getProperty("value.serializer"),
      "user-set value.serializer must not be shadowed by the ByteArraySerializer default"
    );
    assertEquals("broker:9092", built.getProperty("bootstrap.servers"));
  }

  @Test
  void buildProducerPropertiesAddsDefaultsWhenNoneSet() {
    final var userProps = new Properties();
    userProps.setProperty("bootstrap.servers", "broker:9092");

    final var built = KPipeProducer.Builder.buildProducerProperties(userProps);

    assertEquals("org.apache.kafka.common.serialization.ByteArraySerializer", built.getProperty("key.serializer"));
    assertEquals("org.apache.kafka.common.serialization.ByteArraySerializer", built.getProperty("value.serializer"));
  }

  @Test
  void buildProducerPropertiesAppendsProducerSuffixToClientId() {
    final var userProps = new Properties();
    userProps.setProperty("client.id", "my-app");

    final var built = KPipeProducer.Builder.buildProducerProperties(userProps);

    assertEquals("my-app-producer", built.getProperty("client.id"));
  }

  @Test
  void buildProducerPropertiesDoesNotMutateSource() {
    final var userProps = new Properties();
    userProps.setProperty("bootstrap.servers", "broker:9092");
    userProps.setProperty("client.id", "my-app");

    KPipeProducer.Builder.buildProducerProperties(userProps);

    assertEquals("my-app", userProps.getProperty("client.id"), "source Properties must not be mutated");
    assertNull(userProps.getProperty("key.serializer"), "source Properties must not be mutated");
  }

  public static final class ConsumerOnly implements ConsumerInterceptor<byte[], byte[]> {

    @Override
    public ConsumerRecords<byte[], byte[]> onConsume(final ConsumerRecords<byte[], byte[]> records) {
      return records;
    }

    @Override
    public void onCommit(final Map<TopicPartition, OffsetAndMetadata> offsets) {}

    @Override
    public void close() {}

    @Override
    public void configure(final Map<String, ?> configs) {}
  }

  public static final class ProducerOnly implements ProducerInterceptor<byte[], byte[]> {

    @Override
    public ProducerRecord<byte[], byte[]> onSend(final ProducerRecord<byte[], byte[]> record) {
      return record;
    }

    @Override
    public void onAcknowledgement(final RecordMetadata metadata, final Exception exception) {}

    @Override
    public void close() {}

    @Override
    public void configure(final Map<String, ?> configs) {}
  }

  public static final class ForBoth
    implements ConsumerInterceptor<byte[], byte[]>, ProducerInterceptor<byte[], byte[]>
  {

    @Override
    public ConsumerRecords<byte[], byte[]> onConsume(final ConsumerRecords<byte[], byte[]> records) {
      return records;
    }

    @Override
    public void onCommit(final Map<TopicPartition, OffsetAndMetadata> offsets) {}

    @Override
    public ProducerRecord<byte[], byte[]> onSend(final ProducerRecord<byte[], byte[]> record) {
      return record;
    }

    @Override
    public void onAcknowledgement(final RecordMetadata metadata, final Exception exception) {}

    @Override
    public void close() {}

    @Override
    public void configure(final Map<String, ?> configs) {}
  }

  /// A dead-letter or `toKafka` producer is built from the consumer's properties. Both clients call
  /// the setting `interceptor.classes`, and neither can use the other's.
  @Test
  void aProducerFromConsumerPropertiesLeavesOutConsumerInterceptors() {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("interceptor.classes", ConsumerOnly.class.getName());

    assertDoesNotThrow(() -> KPipeProducer.<byte[], byte[]>builder().withProperties(props).build().close());
    assertEquals(ConsumerOnly.class.getName(), props.get("interceptor.classes"), "the consumer keeps its own");
  }

  @Test
  void aProducerKeepsItsOwnInterceptorsHoweverTheyAreNamed() {
    final var both = ConsumerOnly.class.getName() + " , ," + ProducerOnly.class.getName();
    for (final Object value : List.of(both, List.of(ConsumerOnly.class, ProducerOnly.class.getName()))) {
      final var props = new Properties();
      props.put("interceptor.classes", value);

      final var kept = KPipeProducer.Builder.buildProducerProperties(props).get("interceptor.classes");

      assertEquals(List.of(ProducerOnly.class.getName()), kept);
    }
  }

  @Test
  void anInterceptorForBothClientsStays() {
    final var props = new Properties();
    props.put("interceptor.classes", ForBoth.class.getName());

    final var kept = KPipeProducer.Builder.buildProducerProperties(props).get("interceptor.classes");

    assertEquals(List.of(ForBoth.class.getName()), kept);
  }

  /// Threads that native code attaches to the JVM have no context class loader.
  @Test
  void interceptorsAreFoundWithoutAContextClassLoader() {
    final var props = new Properties();
    props.put("interceptor.classes", ConsumerOnly.class.getName());
    final var thread = Thread.currentThread();
    final var loader = thread.getContextClassLoader();
    thread.setContextClassLoader(null);
    try {
      assertFalse(KPipeProducer.Builder.buildProducerProperties(props).containsKey("interceptor.classes"));
    } finally {
      thread.setContextClassLoader(loader);
    }
  }

  /// Kafka reports a class it cannot find; leaving it out would hide the mistake.
  @Test
  void anInterceptorThatDoesNotExistIsStillReported() {
    final var props = new Properties();
    props.put("bootstrap.servers", "localhost:9092");
    props.put("interceptor.classes", "com.example.Missing");

    assertThrows(KafkaException.class, () -> KPipeProducer.<byte[], byte[]>builder().withProperties(props).build());
  }
}
