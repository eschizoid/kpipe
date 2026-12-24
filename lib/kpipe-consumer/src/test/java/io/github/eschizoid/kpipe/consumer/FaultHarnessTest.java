package io.github.eschizoid.kpipe.consumer;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import org.junit.jupiter.api.RepeatedTest;

/// The probe that shows a fault is in effect must not outlast the fault itself.
class FaultHarnessTest {

  /// The socket takes connections and never answers, as a broker behind a silent link does. A
  /// Kafka admin client that is closed without a limit can wait for that answer until the
  /// connection ends.
  @RepeatedTest(60)
  void aProbeOfASilentBrokerReturnsOnTime() throws Exception {
    try (final var silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      final var bootstrap = "localhost:" + silent.getLocalPort();
      assertTimeoutPreemptively(Duration.ofSeconds(20), () ->
        assertFalse(FaultHarness.probeReachesBroker(bootstrap, Duration.ofMillis(100)))
      );
    }
  }
}
