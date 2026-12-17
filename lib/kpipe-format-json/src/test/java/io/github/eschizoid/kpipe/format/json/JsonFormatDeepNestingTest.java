package io.github.eschizoid.kpipe.format.json;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.pipeline.MalformedRecordException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/// Deeply nested JSON must fail as a malformed record, not as an escaping `StackOverflowError`
/// from the parser's recursion. The bytes decide the depth, so the record is bad, not the JVM.
class JsonFormatDeepNestingTest {

  private static final int DEPTH = 50_000;

  private static byte[] deeplyNestedArrays() {
    final var json = "{\"data\":" + "[".repeat(DEPTH) + "]".repeat(DEPTH) + "}";
    return json.getBytes(StandardCharsets.UTF_8);
  }

  @Test
  void deeplyNestedArraysAreReportedAsMalformedRecord() {
    final var ex = assertThrows(MalformedRecordException.class, () ->
      JsonFormat.INSTANCE.deserialize(deeplyNestedArrays())
    );

    assertTrue(
      ex.getMessage() != null && ex.getMessage().contains("JsonFormat.deserialize failed"),
      () -> "expected a JsonFormat decode failure, got: " + ex
    );
  }
}
