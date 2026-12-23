package io.github.eschizoid.kpipe.format.avro;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.eschizoid.kpipe.pipeline.MalformedRecordException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

/// With a recursive schema the bytes choose how deep the Avro reader recurses. Bytes deep enough
/// to exhaust the stack are a bad record: they fail as [MalformedRecordException], on platform
/// and virtual threads, and the format keeps decoding afterwards.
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
  void aVirtualThreadFailsTheSameWayAndTheFormatKeepsDecoding() throws InterruptedException {
    final var format = new AvroFormat(new Schema.Parser().parse(LINKED));
    final var thrown = new AtomicReference<Throwable>();

    Thread.ofVirtual()
      .start(() -> {
        try {
          format.deserialize(nested(TOO_DEEP));
        } catch (final Throwable t) {
          thrown.set(t);
        }
      })
      .join();

    assertInstanceOf(MalformedRecordException.class, thrown.get());
    assertNotNull(format.deserialize(nested(2)).get("next"));
  }
}
