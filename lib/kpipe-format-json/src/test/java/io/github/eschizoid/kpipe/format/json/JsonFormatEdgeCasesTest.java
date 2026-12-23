package io.github.eschizoid.kpipe.format.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.eschizoid.kpipe.pipeline.MalformedRecordException;
import io.github.eschizoid.kpipe.pipeline.NonRetryableException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/// Payload-shape edge cases for [JsonFormat]: oversized documents, truncated UTF-8 input, and
/// non-object top-level JSON. The format must round-trip the large case and fail
/// loudly on the malformed cases — never quietly return a partial map.
class JsonFormatEdgeCasesTest {

  @Test
  void oversizedDocumentRoundTrips() {
    final var big = "y".repeat(2_000_000);
    final var bytes = JsonFormat.INSTANCE.serialize(Map.of("blob", big));

    final var decoded = JsonFormat.INSTANCE.deserialize(bytes);

    assertNotNull(decoded);
    assertEquals(big, decoded.get("blob"));
  }

  @Test
  void truncatedMidValueThrows() {
    // Valid prefix, cut off inside a string value — a partial parse must not be returned.
    final var truncated = "{\"name\":\"Alic".getBytes(StandardCharsets.UTF_8);
    assertDecodeFailure(truncated);
  }

  @Test
  void invalidUtf8InStringValueThrows() {
    // A lone leading byte of a 3-byte UTF-8 sequence (E2 = first byte of €) inside a string
    // value. The byte[] (UTF-8) decode path validates the encoding and throws rather than
    // returning a half-decoded map that downstream would treat as a processed record.
    final var bytes = new byte[] { '{', '"', 'k', '"', ':', '"', (byte) 0xE2, '"', '}' };
    assertDecodeFailure(bytes);
  }

  @Test
  void topLevelArrayThrowsRatherThanReturningNull() {
    // parseObject expects an object; a top-level array is not a Map<String, Object>. This must
    // throw, never surface as a quietly null or empty map the pipeline would mistake for a filter.
    final var array = "[1,2,3]".getBytes(StandardCharsets.UTF_8);
    assertDecodeFailure(array);
  }

  @Test
  void topLevelScalarThrowsRatherThanReturningNull() {
    final var scalar = "42".getBytes(StandardCharsets.UTF_8);
    assertDecodeFailure(scalar);
  }

  @Test
  void unbalancedBracesThrow() {
    final var unbalanced = "{\"a\":{\"b\":1}".getBytes(StandardCharsets.UTF_8);
    assertDecodeFailure(unbalanced);
  }

  /// fastjson2 throws `ArrayIndexOutOfBoundsException`, not `JSONException`, on a truncated UTF-8
  /// sequence; it is still bad bytes.
  @Test
  void truncatedUtf8SequenceThrows() {
    assertDecodeFailure(new byte[] { (byte) 0xee, (byte) 0x82 });
  }

  /// The parser's own nesting limit rejects the document before its recursion can exhaust the
  /// stack.
  @Test
  void deeplyNestedArraysThrow() {
    final var depth = 200_000;
    final var nested = "{\"a\":" + "[".repeat(depth) + "]".repeat(depth) + "}";
    assertDecodeFailure(nested.getBytes(StandardCharsets.UTF_8));
  }

  /// Nesting below the parser's limit still exhausts a small stack. The document then fails as
  /// bad bytes, and a map that deep fails to encode without a retry.
  @Test
  void nestingThatExhaustsASmallStackFailsAsABadRecord() throws InterruptedException {
    final var depth = 2_000;
    final var nested = ("{\"a\":".repeat(depth) + "1" + "}".repeat(depth)).getBytes(StandardCharsets.UTF_8);
    Map<String, Object> map = Map.of("a", 1);
    for (int level = 1; level < depth; level++) map = Map.of("a", map);
    final var deepest = map;
    final var decodeFailure = new AtomicReference<Throwable>();
    final var encodeFailure = new AtomicReference<Throwable>();

    final var smallStack = new Thread(
      null,
      () -> {
        try {
          JsonFormat.INSTANCE.deserialize(nested);
        } catch (final Throwable t) {
          decodeFailure.set(t);
        }
        try {
          JsonFormat.INSTANCE.serialize(deepest);
        } catch (final Throwable t) {
          encodeFailure.set(t);
        }
      },
      "small-stack",
      256 * 1024
    );
    smallStack.start();
    smallStack.join();

    assertInstanceOf(MalformedRecordException.class, decodeFailure.get());
    assertInstanceOf(StackOverflowError.class, decodeFailure.get().getCause());
    assertInstanceOf(NonRetryableException.class, encodeFailure.get());
    assertInstanceOf(StackOverflowError.class, encodeFailure.get().getCause());
  }

  /// Asserts the input fails as the format's own decode error: a [MalformedRecordException] whose
  /// message carries the `JsonFormat.deserialize failed` prefix.
  private static void assertDecodeFailure(final byte[] data) {
    final var ex = assertThrows(MalformedRecordException.class, () -> JsonFormat.INSTANCE.deserialize(data));
    assertTrue(
      ex.getMessage() != null && ex.getMessage().contains("JsonFormat.deserialize failed"),
      () -> "expected a JsonFormat decode failure, got: " + ex
    );
  }
}
