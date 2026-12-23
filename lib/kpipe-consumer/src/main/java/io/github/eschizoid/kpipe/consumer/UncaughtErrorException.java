package io.github.eschizoid.kpipe.consumer;

/// An `Error` that a deserializer, operator or sink threw for a record, such as a
/// `StackOverflowError` from deeply nested data, an `AssertionError`, or a `NoClassDefFoundError`.
/// The `Error` is its cause.
///
/// KPipe does not retry the record. It goes to the error handler and, when one is configured, the
/// dead-letter topic, and its offset advances. It counts toward the circuit breaker, so with a
/// breaker configured, an `Error` that every record hits, such as a class missing after a bad
/// deploy, opens it and pauses the consumer. Without a breaker, every such record is handled and
/// its offset advances, as it would for any exception.
///
/// The JVM's own failures are not routed this way: a `VirtualMachineError` other than
/// `StackOverflowError`, such as `OutOfMemoryError`, still escapes, because the JVM can no longer
/// be trusted to process records.
public final class UncaughtErrorException extends RuntimeException {

  private UncaughtErrorException(final Error cause) {
    super(
      cause.getClass().getName() +
        " while processing the record" +
        (cause.getMessage() == null ? "" : ": " + cause.getMessage()),
      cause
    );
  }

  /// @param error what a record's processing threw
  /// @return `error` as a record failure
  /// @throws VirtualMachineError `error` itself, when it is one of the JVM's own failures
  static UncaughtErrorException routing(final Error error) {
    if (isJvmFailure(error)) throw error;
    return new UncaughtErrorException(error);
  }

  /// @param failure anything thrown
  /// @return whether `failure` is one of the JVM's own failures, which no handler may swallow
  static boolean isJvmFailure(final Throwable failure) {
    return failure instanceof VirtualMachineError && !(failure instanceof StackOverflowError);
  }

  /// @return the `Error` that was thrown
  @Override
  public synchronized Error getCause() {
    return (Error) super.getCause();
  }
}
