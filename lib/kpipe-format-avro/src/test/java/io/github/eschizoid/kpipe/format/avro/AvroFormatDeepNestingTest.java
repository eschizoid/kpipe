package io.github.eschizoid.kpipe.format.avro;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.pipeline.MalformedRecordException;
import io.github.eschizoid.kpipe.pipeline.SchemaResolver;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

/// A recursive Avro schema fed deeply nested input must fail as a malformed record, not as an
/// escaping `StackOverflowError`. The same bytes fail the same way every time, so the record
/// has to take the non-retryable path to the error handler and the DLQ.
class AvroFormatDeepNestingTest {

  private static final String RECURSIVE_SCHEMA = """
    {"type":"record","name":"Nested","fields":[
      {"name":"child","type":["null","Nested"],"default":null}
    ]}""";

  /// How many record levels the payload nests. Each level is one union-index byte (0x02 = the
  /// "Nested" branch of `["null","Nested"]`); the deepest level is the null branch (0x00).
  /// 50,000 levels overflows a default JVM stack inside the Avro reader.
  private static final int DEPTH = 50_000;

  private static byte[] deeplyNestedPayload() {
    final var out = new byte[DEPTH + 1];
    Arrays.fill(out, 0, DEPTH, (byte) 0x02);
    out[DEPTH] = 0x00;
    return out;
  }

  private static byte[] withEnvelope(final int schemaId, final byte[] payload) throws Exception {
    final var out = new ByteArrayOutputStream();
    out.write(0x00);
    out.write(ByteBuffer.allocate(4).putInt(schemaId).array());
    out.write(payload);
    return out.toByteArray();
  }

  @Test
  void staticModeReportsDeepNestingAsMalformedRecord() {
    final var format = new AvroFormat(new Schema.Parser().parse(RECURSIVE_SCHEMA));

    final var ex = assertThrows(MalformedRecordException.class, () -> format.deserialize(deeplyNestedPayload()));

    assertTrue(
      ex.getMessage() != null && ex.getMessage().contains("AvroFormat.deserialize failed"),
      () -> "expected an AvroFormat decode failure, got: " + ex
    );
  }

  @Test
  void registryModeReportsDeepNestingAsMalformedRecord() throws Exception {
    final Map<Integer, String> schemas = new HashMap<>();
    schemas.put(77, RECURSIVE_SCHEMA);
    final SchemaResolver resolver = id -> {
      final var json = schemas.get(id);
      if (json == null) throw new RuntimeException("Unknown schema id " + id);
      return json;
    };
    final var format = AvroFormat.withRegistry(resolver);

    final var ex = assertThrows(MalformedRecordException.class, () ->
      format.deserialize(withEnvelope(77, deeplyNestedPayload()))
    );

    assertTrue(
      ex.getMessage() != null && ex.getMessage().contains("Confluent wire envelope"),
      () -> "expected an AvroFormat envelope decode failure, got: " + ex
    );
  }
}
