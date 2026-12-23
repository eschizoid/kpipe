package io.github.eschizoid.kpipe.format.avro;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.eschizoid.kpipe.pipeline.MalformedRecordException;
import io.github.eschizoid.kpipe.pipeline.NonRetryableException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

/// With a recursive schema the record chooses how deep the Avro reader and writer recurse. Bytes
/// deep enough to exhaust the stack fail as [MalformedRecordException], on platform and virtual
/// threads, and the thread that overflowed keeps decoding afterwards. A record too deep to encode
/// fails as [NonRetryableException].
class AvroFormatDeepNestingTest {

  private static final String LINKED = """
    {"type":"record","name":"Linked","fields":[
      {"name":"next","type":["null","Linked"],"default":null}
    ]}""";

  /// Enough levels to exhaust a default thread stack inside the reader.
  private static final int TOO_DEEP = 200_000;

  /// `depth` nested records: one union-branch byte per level (0x02 selects `Linked`), closed by
  /// the null branch (0x00).
  private static byte[] nested(final int depth) {
    final var bytes = new byte[depth + 1];
    Arrays.fill(bytes, 0, depth, (byte) 0x02);
    return bytes;
  }

  private static byte[] withEnvelope(final int schemaId, final byte[] payload) {
    final var framed = new byte[5 + payload.length];
    ByteBuffer.wrap(framed, 1, 4).putInt(schemaId);
    System.arraycopy(payload, 0, framed, 5, payload.length);
    return framed;
  }

  @Test
  void staticModeFailsAsMalformedRecord() {
    final var format = new AvroFormat(new Schema.Parser().parse(LINKED));

    final var failure = assertThrows(MalformedRecordException.class, () -> format.deserialize(nested(TOO_DEEP)));

    assertInstanceOf(StackOverflowError.class, failure.getCause());
  }

  @Test
  void registryModeFailsAsMalformedRecord() {
    final var format = AvroFormat.withRegistry(_ -> LINKED);

    final var failure = assertThrows(MalformedRecordException.class, () ->
      format.deserialize(withEnvelope(7, nested(TOO_DEEP)))
    );

    assertInstanceOf(StackOverflowError.class, failure.getCause());
  }

  @Test
  void aVirtualThreadFailsTheSameWayAndKeepsDecoding() throws InterruptedException {
    final var format = new AvroFormat(new Schema.Parser().parse(LINKED));
    final var thrown = new AtomicReference<Throwable>();
    final var decodedAfterwards = new AtomicReference<GenericRecord>();

    Thread.ofVirtual()
      .start(() -> {
        try {
          format.deserialize(nested(TOO_DEEP));
        } catch (final Throwable t) {
          thrown.set(t);
        }
        decodedAfterwards.set(format.deserialize(nested(2)));
      })
      .join();

    assertInstanceOf(MalformedRecordException.class, thrown.get());
    assertNotNull(decodedAfterwards.get().get("next"));
  }

  @Test
  void aRecordTooDeepToEncodeFailsWithoutRetry() {
    final var schema = new Schema.Parser().parse(LINKED);
    GenericRecord record = new GenericData.Record(schema);
    for (int level = 0; level < TOO_DEEP; level++) {
      final var outer = new GenericData.Record(schema);
      outer.put("next", record);
      record = outer;
    }
    final var deepest = record;

    final var failure = assertThrows(NonRetryableException.class, () -> new AvroFormat(schema).serialize(deepest));

    assertInstanceOf(StackOverflowError.class, failure.getCause());
  }

  @Test
  void theConsoleSinkLogsBytesTooDeepToDecodeAndCarriesOn() {
    final var sink = new AvroConsoleSink<byte[]>(new Schema.Parser().parse(LINKED));

    assertDoesNotThrow(() -> sink.accept(nested(TOO_DEEP)));
  }
}
