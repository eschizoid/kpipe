package io.github.eschizoid.kpipe.consumer;

import com.sun.management.HotSpotDiagnosticMXBean;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.lang.management.ManagementFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/// Warns that this JVM compiles with GraalVM's compiler. Code from that compiler can read the
/// `ScopedValue` of another virtual thread after its own thread has waited, see
/// `oracle/graal#14501`. KPipe binds the current record and its span in scoped values, so an
/// operator or sink can see another record's key, headers and offset, and nothing fails.
final class GraalCompilerWarning {

  private static final Logger LOGGER = System.getLogger(GraalCompilerWarning.class.getName());
  private static final AtomicBoolean LOGGED = new AtomicBoolean();

  private GraalCompilerWarning() {}

  /// Logs the warning when it applies, once per JVM.
  static void logOnce() {
    logOnce(LOGGED, GraalCompilerWarning::compilesWithGraal);
  }

  static void logOnce(final AtomicBoolean logged, final BooleanSupplier compilesWithGraal) {
    if (logged.get() || !compilesWithGraal.getAsBoolean() || !logged.compareAndSet(false, true)) return;
    LOGGER.log(
      Level.WARNING,
      "This JVM uses the GraalVM compiler, which can give a virtual thread the ScopedValue of another one. " +
        "RecordContext.current() can then return another record, and toKafka can write a record with the wrong key. " +
        "Use another JDK, or start this one with -XX:-UseJVMCICompiler. " +
        "See https://github.com/oracle/graal/issues/14501"
    );
  }

  /// Whether GraalVM's compiler compiles this JVM's code.
  static boolean compilesWithGraal() {
    return isOn("UseJVMCICompiler");
  }

  /// Whether this JVM has `option` and it is on. Other JDKs do not have GraalVM's, and some do not
  /// have HotSpot's management classes at all.
  static boolean isOn(final String option) {
    try {
      final var options = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
      return Boolean.parseBoolean(options.getVMOption(option).getValue());
    } catch (final RuntimeException | LinkageError e) {
      return false;
    }
  }
}
