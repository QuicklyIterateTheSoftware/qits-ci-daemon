package eu.wohlben.qits.cidaemon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import eu.wohlben.qits.cidaemon.protocol.InitProgress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The sampler behind {@link InitProgress}, against real files in a temp directory laid out like a
 * bare mirror: what it measures, that it follows the phase it is told, and that nothing reaches
 * the listener once it is closed.
 */
class SetupProgressTest {

  private static final Duration FAST = Duration.ofMillis(20);

  @TempDir Path tmp;

  private final List<InitProgress> heard = Collections.synchronizedList(new ArrayList<>());

  @Test
  void theSamplerReportsPhaseTransitionsAndAGrowingTmpPack() throws Exception {
    Path mirror = tmp.resolve("repo.git");
    Path pack = Files.createDirectories(mirror.resolve("objects/pack"));
    try (SetupProgress progress =
        SetupProgress.start(heard::add, FAST, InitProgress.Phase.LOCK_WAIT, mirror)) {
      await(s -> s.phase() == InitProgress.Phase.LOCK_WAIT && s.bytes() == 0);

      // Another container's fetch, seen while this one waits for the lock: its pack is ours to see.
      Path tmpPack = pack.resolve("tmp_pack_AbC123");
      Files.write(tmpPack, new byte[1000]);
      await(s -> s.phase() == InitProgress.Phase.LOCK_WAIT && s.bytes() == 1000);

      progress.enter(InitProgress.Phase.MIRROR_FETCH);
      Files.write(tmpPack, new byte[2500], StandardOpenOption.APPEND);
      await(s -> s.phase() == InitProgress.Phase.MIRROR_FETCH && s.bytes() == 3500);

      // The pack completes and is renamed into place: the snapshot falls, which is still a change.
      Files.move(tmpPack, pack.resolve("pack-0123.pack"));
      await(s -> s.phase() == InitProgress.Phase.MIRROR_FETCH && s.bytes() == 0);

      progress.enter(InitProgress.Phase.WORKTREE);
      await(s -> s.phase() == InitProgress.Phase.WORKTREE);
    }
  }

  @Test
  void nothingReachesTheListenerOnceTheSamplerIsClosed() throws Exception {
    Path mirror = tmp.resolve("repo.git");
    SetupProgress progress =
        SetupProgress.start(heard::add, FAST, InitProgress.Phase.MIRROR_CLONE, mirror);
    await(s -> s.phase() == InitProgress.Phase.MIRROR_CLONE);

    progress.close();
    int afterClose = heard.size();
    Thread.sleep(FAST.toMillis() * 10);

    assertEquals(afterClose, heard.size(), () -> "heard after close: " + heard);
    progress.close(); // idempotent
  }

  @Test
  void aSetupFasterThanOneIntervalReportsNothing() {
    try (SetupProgress progress =
        SetupProgress.start(
            heard::add, Duration.ofSeconds(10), InitProgress.Phase.LOCK_WAIT, tmp.resolve("x"))) {
      progress.enter(InitProgress.Phase.WORKTREE);
    }
    assertEquals(List.of(), heard);
  }

  @Test
  void quarantinedObjectsAndSubmoduleClonesCountAndFinishedPacksDoNot() throws Exception {
    Path mirror = tmp.resolve("repo.git");
    Files.createDirectories(mirror.resolve("objects/pack"));
    Files.write(mirror.resolve("objects/pack/pack-done.pack"), new byte[5000]);
    Path incoming = Files.createDirectories(mirror.resolve("objects/incoming-xyz/pack"));
    Files.write(incoming.resolve("tmp_pack_q"), new byte[300]);
    Files.write(incoming.getParent().resolve("ab"), new byte[20]);
    // A submodule named with a slash clones its gitdir two levels down under modules/.
    Path modules = tmp.resolve("admin/modules");
    Path nested = Files.createDirectories(modules.resolve("libs/sub/objects/pack"));
    Files.write(nested.resolve("tmp_pack_s"), new byte[40]);
    Files.write(nested.resolve("pack-done.pack"), new byte[9000]);
    Path loose = Files.createDirectories(modules.resolve("libs/sub/objects/ab"));
    Files.write(loose.resolve("tmp_pack_not_really"), new byte[7]); // loose fan-out: skipped

    assertEquals(320, SetupProgress.pendingBytes(mirror));
    try (SetupProgress progress =
        SetupProgress.start(
            SetupProgress.NONE, FAST, InitProgress.Phase.SUBMODULES, mirror)) {
      progress.watchModules(modules);
      assertEquals(new InitProgress(InitProgress.Phase.SUBMODULES, 360), progress.snapshot());
      progress.watch(tmp.resolve("absent.git"));
      assertEquals(360, progress.snapshot().bytes(), "a mirror not there yet counts 0");
    }
  }

  @Test
  void aDirectoryThatDoesNotExistMeasuresZeroRatherThanFailing() {
    assertEquals(0, SetupProgress.pendingBytes(tmp.resolve("never-cloned.git")));
  }

  /** Wait, bounded, until the listener has heard a snapshot matching {@code wanted}. */
  private void await(Predicate<InitProgress> wanted) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      synchronized (heard) {
        if (heard.stream().anyMatch(wanted)) {
          return;
        }
      }
      Thread.sleep(5);
    }
    synchronized (heard) {
      assertFalse(true, "never heard the wanted snapshot; heard " + heard);
    }
  }

  @Test
  void theNoneListenerStartsNoSampler() {
    long before = threads();
    try (SetupProgress progress =
        SetupProgress.start(SetupProgress.NONE, FAST, InitProgress.Phase.LOCK_WAIT, tmp)) {
      assertTrue(threads() <= before, "a sampler thread was started for nobody");
    }
  }

  private static long threads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().equals("ci-daemon-setup-progress"))
        .count();
  }
}
