package eu.wohlben.qits.cidaemon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

/** The production runner's bounds, against real processes. */
@EnabledOnOs(OS.LINUX)
class CommandRunnerTest {

  @Test
  void aChildStillWritingIsKilledAtItsBoundRatherThanReadToTheEnd() {
    // qits-2539: the runner used to read to EOF before it started the clock, so a child that kept
    // its output open was bounded by nothing at all.
    long started = System.nanoTime();

    CommandRunner.Result result =
        CommandRunner.forking(1).run(null, "sh", "-c", "echo started; exec sleep 30");

    long seconds = (System.nanoTime() - started) / 1_000_000_000L;
    assertEquals(-1, result.exitCode());
    assertTrue(seconds < 15, () -> "took " + seconds + " s");
    assertTrue(result.output().startsWith("started\n"), result::output);
    assertTrue(result.output().endsWith("timed out after 1s"), result::output);
  }

  @Test
  void aCallsOwnBoundReplacesTheRunnersBound() {
    CommandRunner runner = CommandRunner.forking(1);

    CommandRunner.Result outlived = runner.run(10, null, Map.of(), "sh", "-c", "sleep 2; echo ok");
    CommandRunner.Result cut = runner.run(1, null, Map.of(), "sh", "-c", "exec sleep 30");

    assertEquals(0, outlived.exitCode(), outlived::output);
    assertEquals("ok\n", outlived.output());
    assertTrue(cut.output().endsWith("timed out after 1s"), cut::output);
  }

  @Test
  void aChildThatExitsGivesItsWholeOutputAndExitCode() {
    CommandRunner.Result result =
        CommandRunner.forking(5)
            .run(null, Map.of("X", "y"), "sh", "-c", "echo $X; echo e >&2; exit 3");

    assertEquals(3, result.exitCode());
    assertEquals("y\ne\n", result.output());
  }
}
