package io.github.eschizoid.kpipe.format.avro;

import io.github.eschizoid.kpipe.pipeline.ConfluentEnvelope;
import io.github.eschizoid.kpipe.pipeline.MalformedRecordException;
import io.github.eschizoid.kpipe.pipeline.MessageFormat;
import io.github.eschizoid.kpipe.pipeline.SchemaResolver;
import io.github.eschizoid.kpipe.pipeline.WireDiagnostics;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

/// Avro codec for KPipe. Operates in one of two modes:
///
/// **Static mode** — `new AvroFormat(schema)` or `AvroFormat.of(schemaJson)`. The codec is
/// bound to a single [Schema] for both serialize and deserialize. Suitable for inline /
/// classpath schemas or shops with strict append-only schema evolution (a v1-bound consumer
/// can decode v2 producer bytes as long as evolution only appends optional fields).
///
/// **Schema-Registry mode** — `AvroFormat.withRegistry(resolver)`. The codec reads the
/// Confluent wire envelope (1-byte magic + 4-byte big-endian schema ID) off each record,
/// looks up the writer's schema via the provided [SchemaResolver], and decodes against it.
/// Schemas resolved through the registry are cached in-process keyed by ID; cardinality is
/// naturally bounded by how often producers register new schemas. Serialize is not supported
/// in this mode (KPipe is a consumer-first library; if you need to write back to a topic
/// through SR, construct a static-mode format with the writer schema you want).
///
/// ```java
/// // Static — schema in hand.
/// final var fmt = new AvroFormat(userSchema);
///
/// // Static — inline JSON.
/// final var fmt = AvroFormat.of(userSchemaJson);
///
/// // Schema-Registry — per-record auto-lookup.
/// try (var resolver = new CachedSchemaResolver(
///     new ConfluentSchemaResolver(<http://schema-registry:8081>))) {
///   final var fmt = AvroFormat.withRegistry(resolver);
///   // fmt.deserialize(record.value()) reads the envelope, fetches the schema, decodes.
/// }
/// ```
///
/// Schema-Registry mode replaces the manual `KPipe.avro(topic, props,
/// format).skipBytes(5).pipe(...)` pattern. Do **not** combine `withRegistry(...)` with
/// `skipBytes(5)` — the format already consumes the envelope.
public final class AvroFormat implements MessageFormat<GenericRecord> {

  private final Schema staticSchema;
  private final SchemaResolver resolver;
  private final ConcurrentHashMap<Integer, Schema> resolvedSchemas;

  /// Constructs a static-mode codec bound to `schema`.
  ///
  /// @param schema the Avro schema used for both serialize and deserialize (must be non-null)
  public AvroFormat(final Schema schema) {
    this.staticSchema = Objects.requireNonNull(schema, "schema cannot be null");
    this.resolver = null;
    this.resolvedSchemas = null;
  }

  private AvroFormat(final SchemaResolver resolver) {
    this.staticSchema = null;
    this.resolver = Objects.requireNonNull(resolver, "resolver cannot be null");
    this.resolvedSchemas = new ConcurrentHashMap<>();
  }

  /// Convenience factory that parses the schema from inline JSON. Equivalent to
  /// `new AvroFormat(new Schema.Parser().parse(schemaJson))`.
  ///
  /// @param schemaJson the Avro schema as JSON
  /// @return a static-mode codec bound to the parsed schema
  public static AvroFormat of(final String schemaJson) {
    Objects.requireNonNull(schemaJson, "schemaJson cannot be null");
    return new AvroFormat(new Schema.Parser().parse(schemaJson));
  }

  /// Constructs a Schema-Registry-backed codec. Each call to [#deserialize] reads the wire
  /// envelope off the record, extracts the schema ID, looks up the writer's schema via
  /// `resolver`, and decodes the remaining bytes against it. Resolved schemas are cached
  /// internally by ID.
  ///
  /// @param resolver schema resolver (typically wrap with `CachedSchemaResolver` for the
  ///                 HTTP-call cache; this format also caches the parsed `Schema` per ID)
  /// @return a registry-backed codec
  public static AvroFormat withRegistry(final SchemaResolver resolver) {
    return new AvroFormat(resolver);
  }

  /// Returns the schema this codec is bound to in static mode.
  ///
  @Override
  public boolean isSchemaRegistryBacked() {
    return resolver != null;
  }

  /// @return the bound schema in static mode; null in Schema-Registry mode
  public Schema schema() {
    return staticSchema;
  }

  /// Creates an [AvroConsoleSink] using this format's schema. Only available in static mode.
  ///
  /// @return a console sink bound to this format's schema
  /// @throws IllegalStateException if this format is in Schema-Registry mode
  public AvroConsoleSink<GenericRecord> consoleSink() {
    if (staticSchema == null) throw new IllegalStateException(
      "consoleSink() requires a static schema; AvroFormat.withRegistry(...) has no fixed schema. " +
        "Either construct AvroFormat with a Schema, or instantiate AvroConsoleSink directly with the schema you want."
    );
    return new AvroConsoleSink<>(staticSchema);
  }

  /// Serializes a `GenericRecord` to bytes. Only available in static mode.
  ///
  /// @param data the record to serialize
  /// @return the binary-encoded bytes
  /// @throws UnsupportedOperationException if this format is in Schema-Registry mode
  @Override
  public byte[] serialize(final GenericRecord data) {
    if (resolver != null) throw new UnsupportedOperationException(
      "AvroFormat.withRegistry(...) is consumer-only — serialize would require a writer schema. " +
        "Use new AvroFormat(writerSchema) for the producer side."
    );
    if (data == null) return null;
    try (final var output = new ByteArrayOutputStream()) {
      final var writer = new GenericDatumWriter<GenericRecord>(data.getSchema());
      final var encoder = EncoderFactory.get().binaryEncoder(output, null);
      writer.write(data, encoder);
      encoder.flush();
      return output.toByteArray();
    } catch (final IOException e) {
      throw new RuntimeException(
        "AvroFormat.serialize failed for record with schema " + data.getSchema().getFullName(),
        e
      );
    }
  }

  /// Deserializes bytes to a `GenericRecord`. In static mode, the bound schema is used for
  /// both writer and reader. In Schema-Registry mode, the writer schema is resolved per record
  /// from the wire envelope and used to decode the remaining bytes.
  ///
  /// @param data the binary-encoded bytes (with Confluent envelope in Schema-Registry mode)
  /// @return the decoded record, or null if `data` is null/empty
  /// @throws MalformedRecordException if the bytes do not decode, or the envelope is malformed; the
  ///     record fails without retries. A failed schema lookup is thrown as the resolver threw it,
  ///     and is retried.
  @Override
  public GenericRecord deserialize(final byte[] data) {
    if (data == null || data.length == 0) return null;
    return resolver != null ? deserializeFromEnvelope(data) : deserializeStatic(data);
  }

  private GenericRecord deserializeStatic(final byte[] data) {
    final var reader = new GenericDatumReader<GenericRecord>(staticSchema);
    final var decoder = DecoderFactory.get().binaryDecoder(data, null);
    try {
      return reader.read(null, decoder);
    } catch (final StackOverflowError e) {
      // Input-controlled recursion (a recursive schema fed deeply nested bytes) exhausts the stack
      // in the reader. That is bad bytes, not a sick JVM, so it takes the same non-retryable path
      // as any other undecodable record instead of escaping past the attempt loop's Exception
      // catch and leaving the record's offset pending forever.
      throw new MalformedRecordException(
        "AvroFormat.deserialize failed in static mode on " +
          data.length +
          " bytes against schema " +
          staticSchema.getFullName() +
          ": nesting too deep to decode (first bytes " +
          WireDiagnostics.hexPreview(data) +
          ")",
        e
      );
    } catch (final IOException | RuntimeException e) {
      // RuntimeException is caught alongside IOException because malformed bytes surface as Avro's
      // own AvroRuntimeException (e.g. "Malformed data. Length is negative"), not IOException — so
      // the common bad-payload case would otherwise escape with a bare, context-free message. The
      // original cause is always attached, so a genuine programming error (e.g. an NPE) is still
      // visible in the cause chain rather than swallowed.
      throw new MalformedRecordException(
        "AvroFormat.deserialize failed in static mode on " +
          data.length +
          " bytes against schema " +
          staticSchema.getFullName() +
          " (first bytes " +
          WireDiagnostics.hexPreview(data) +
          ")",
        e
      );
    }
  }

  private GenericRecord deserializeFromEnvelope(final byte[] data) {
    final int schemaId = ConfluentEnvelope.readSchemaId(data);

    final var schema = resolvedSchemas.computeIfAbsent(schemaId, id ->
      new Schema.Parser().parse(resolver.lookupRequired(id))
    );

    final var reader = new GenericDatumReader<GenericRecord>(schema);
    final var decoder = DecoderFactory.get().binaryDecoder(
      data,
      ConfluentEnvelope.HEADER_LENGTH,
      data.length - ConfluentEnvelope.HEADER_LENGTH,
      null
    );
    try {
      return reader.read(null, decoder);
    } catch (final StackOverflowError e) {
      // Match the static path: deeply nested input under a valid envelope is bad bytes, so it
      // becomes the non-retryable decode failure instead of a raw StackOverflowError that escapes
      // record error handling.
      throw new MalformedRecordException(
        "Failed to decode Avro record under Confluent wire envelope (schema id " +
          schemaId +
          "): nesting too deep to decode (first bytes " +
          WireDiagnostics.hexPreview(data) +
          ")",
        e
      );
    } catch (final IOException | RuntimeException e) {
      // RuntimeException is caught alongside IOException to match the static path: a malformed
      // payload under a valid envelope surfaces as Avro's own AvroRuntimeException, not
      // IOException,
      // so the production SR path would otherwise debug worse than the static path (context-free
      // escape). The original cause is always attached.
      throw new MalformedRecordException(
        "Failed to decode Avro record under Confluent wire envelope (schema id " +
          schemaId +
          ", first bytes " +
          WireDiagnostics.hexPreview(data) +
          ")",
        e
      );
    }
  }
}
