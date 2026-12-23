package io.github.eschizoid.kpipe.format.json;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONException;
import com.alibaba.fastjson2.JSONFactory;
import io.github.eschizoid.kpipe.pipeline.MalformedRecordException;
import io.github.eschizoid.kpipe.pipeline.MessageFormat;
import io.github.eschizoid.kpipe.pipeline.NonRetryableException;
import io.github.eschizoid.kpipe.pipeline.WireDiagnostics;
import java.util.Map;

/// JSON implementation of [MessageFormat] for KPipe.
///
/// Serializes / deserializes JSON payloads as `Map<String, Object>` via fastjson2. JSON is
/// schema-less here: there is no schema registration on the format. Users wanting typed payloads
/// should project the deserialized map to a domain object inside `.pipe(...)`.
///
/// Example:
/// ```java
/// final var jsonFormat = JsonFormat.INSTANCE;
/// byte[] bytes = jsonFormat.serialize(Map.of("id", "123", "name", "John"));
/// Map<String, Object> result = jsonFormat.deserialize(bytes);
/// ```
public final class JsonFormat implements MessageFormat<Map<String, Object>> {

  /// Shared singleton instance — JsonFormat is stateless, so there is no isolation concern.
  public static final JsonFormat INSTANCE = new JsonFormat();

  static {
    // Explicit lockdown: disable autoType globally so a malicious payload cannot
    // instantiate arbitrary classes via the `@type` discriminator. fastjson2's default is
    // already off; we make it explicit to remove any configuration-drift risk.
    JSONFactory.getDefaultObjectReaderProvider().setAutoTypeBeforeHandler(null);
  }

  /// Private constructor — use [JsonFormat#INSTANCE] to obtain the shared singleton.
  private JsonFormat() {
    // Singleton — JsonFormat is stateless; construction is reserved for the INSTANCE field.
  }

  /// Creates a new [JsonConsoleSink] for `Map<String, Object>` payloads.
  ///
  /// @return a new console sink
  public static JsonConsoleSink<Map<String, Object>> consoleSink() {
    return new JsonConsoleSink<>();
  }

  /// Serializes the given data to a byte array.
  ///
  /// @param data the data to serialize
  /// @return the serialized byte array
  /// @throws NonRetryableException if the map is nested too deeply to encode
  @Override
  public byte[] serialize(final Map<String, Object> data) {
    if (data == null) return null;
    try {
      return JSON.toJSONBytes(data);
    } catch (final JSONException e) {
      throw new RuntimeException("JsonFormat.serialize failed for map with " + data.size() + " entries", e);
    } catch (final StackOverflowError e) {
      // The writer recurses once per level of the map, so the map decides the depth. The same map
      // overflows on every attempt.
      throw new NonRetryableException(
        "JsonFormat.serialize failed for map with " + data.size() + " entries: nested too deeply to encode",
        e
      );
    }
  }

  /// Deserializes the given byte array to a `Map<String, Object>`.
  ///
  /// @param data the serialized byte array
  /// @return the deserialized map
  /// @throws MalformedRecordException if the bytes are not a JSON object; the record fails without
  ///     retries, since the same bytes fail the same way
  @Override
  public Map<String, Object> deserialize(final byte[] data) {
    if (data == null || data.length == 0) return null;
    try {
      return JSON.parseObject(data);
    } catch (final RuntimeException | StackOverflowError e) {
      // fastjson2 reads only the array, so any failure here is about the bytes: a JSONException
      // for bad syntax, an ArrayIndexOutOfBoundsException for a truncated UTF-8 sequence, and a
      // StackOverflowError when nesting below the parser's own limit still exhausts a small stack.
      throw new MalformedRecordException(
        "JsonFormat.deserialize failed on " +
          data.length +
          " bytes (first bytes " +
          WireDiagnostics.hexPreview(data) +
          ")",
        e
      );
    }
  }
}
