package io.github.eschizoid.kpipe.format.protobuf;

import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL;
import static com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import io.github.eschizoid.kpipe.pipeline.MalformedRecordException;
import io.github.eschizoid.kpipe.pipeline.SchemaResolver;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

/// A recursive Protobuf message fed deeply nested wire bytes must fail as a malformed record,
/// not as an escaping `StackOverflowError`. Either the parser's own nesting limit or the
/// format's boundary has to convert the bad record into the non-retryable decode error.
class ProtobufFormatDeepNestingTest {

  /// `syntax = "proto3"; package kpipe; message Node { Node child = 1; }`
  private static Descriptor recursiveDescriptor() throws Exception {
    final var field = FieldDescriptorProto.newBuilder()
      .setName("child")
      .setNumber(1)
      .setType(TYPE_MESSAGE)
      .setTypeName(".kpipe.Node")
      .setLabel(LABEL_OPTIONAL)
      .build();
    final var proto = FileDescriptorProto.newBuilder()
      .setName("recursive.proto")
      .setSyntax("proto3")
      .setPackage("kpipe")
      .addMessageType(DescriptorProto.newBuilder().setName("Node").addField(field))
      .build();
    return FileDescriptor.buildFrom(proto, new FileDescriptor[0]).getMessageTypes().get(0);
  }

  /// How many nested `child` messages the payload carries. Protobuf's default parse recursion
  /// limit is 100; 2,000 levels is far past it and far past a safe stack.
  private static final int DEPTH = 2_000;

  /// Wraps an empty `Node` in DEPTH nested `child` fields: each level is tag 0x0a
  /// (field 1, length-delimited) + varint length + the inner message bytes.
  private static byte[] deeplyNestedPayload() {
    var inner = new byte[0];
    for (var i = 0; i < DEPTH; i++) {
      final var out = new ByteArrayOutputStream();
      out.write(0x0a);
      writeVarint(out, inner.length);
      out.writeBytes(inner);
      inner = out.toByteArray();
    }
    return inner;
  }

  private static void writeVarint(final ByteArrayOutputStream out, int value) {
    var v = value;
    while ((v & 0x7f) != 0) {
      out.write((v & 0x7f) | 0x80);
      v >>>= 7;
    }
    out.write(v);
  }

  private static byte[] withEnvelope(final int schemaId, final byte[] payload) {
    final var out = new ByteArrayOutputStream();
    out.write(0x00);
    out.writeBytes(ByteBuffer.allocate(4).putInt(schemaId).array());
    out.write(0x00); // single-message index shorthand: [0]
    out.writeBytes(payload);
    return out.toByteArray();
  }

  @Test
  void staticModeReportsDeepNestingAsMalformedRecord() throws Exception {
    final var format = new ProtobufFormat(recursiveDescriptor());

    final var ex = assertThrows(MalformedRecordException.class, () -> format.deserialize(deeplyNestedPayload()));

    assertTrue(
      ex.getMessage() != null && ex.getMessage().contains("ProtobufFormat.deserialize failed"),
      () -> "expected a ProtobufFormat decode failure, got: " + ex
    );
  }

  @Test
  void registryModeReportsDeepNestingAsMalformedRecord() throws Exception {
    final var descriptor = recursiveDescriptor();
    final SchemaResolver resolver = id -> "opaque .proto text";
    final ProtobufDescriptorCompiler compiler = (protoText, messageIndex) -> descriptor;
    final var format = ProtobufFormat.withRegistry(resolver, compiler);

    final var ex = assertThrows(MalformedRecordException.class, () ->
      format.deserialize(withEnvelope(55, deeplyNestedPayload()))
    );

    assertTrue(
      ex.getMessage() != null && ex.getMessage().contains("Confluent wire envelope"),
      () -> "expected a ProtobufFormat envelope decode failure, got: " + ex
    );
  }
}
