package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GraalCompilerWarningTest {

  private final List<LogRecord> logged = new CopyOnWriteArrayList<>();
  private final Logger logger = Logger.getLogger(GraalCompilerWarning.class.getName());
  private final Handler handler = new Handler() {
    @Override
    public void publish(final LogRecord record) {
      logged.add(record);
    }

    @Override
    public void flush() {}

    @Override
    public void close() {}
  };

  @BeforeEach
  void capture() {
    logger.addHandler(handler);
  }

  @AfterEach
  void release() {
    logger.removeHandler(handler);
  }

  @Test
  void warnsOnceHoweverManyConsumersStart() {
    final var alreadyLogged = new AtomicBoolean();

    GraalCompilerWarning.logOnce(alreadyLogged, () -> true);
    GraalCompilerWarning.logOnce(alreadyLogged, () -> true);

    assertEquals(1, logged.size());
    assertEquals(Level.WARNING, logged.getFirst().getLevel());
    assertTrue(logged.getFirst().getMessage().contains("-XX:-UseJVMCICompiler"));
  }

  @Test
  void saysNothingOnAnyOtherCompiler() {
    GraalCompilerWarning.logOnce(new AtomicBoolean(), () -> false);

    assertEquals(List.of(), logged);
  }

  @Test
  void anOptionThisJvmDoesNotHaveIsNotOn() {
    assertFalse(GraalCompilerWarning.isOn("NoJvmHasThisOption"));
    assertTrue(GraalCompilerWarning.isOn("UseCompressedClassPointers"));
  }

  /// GraalVM names its compiler interface in the version and compiles with it unless told not to,
  /// which this build never does. CI runs on GraalVM and a developer's machine often does not, so
  /// both answers are covered.
  @Test
  void recognizesTheCompilerOfThisJvm() {
    final var graalVm = System.getProperty("java.vm.version").contains("jvmci");

    assertEquals(graalVm, GraalCompilerWarning.compilesWithGraal());
  }
}
