package eu.wohlben.qits.cidaemon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import eu.wohlben.qits.cidaemon.protocol.ContinueFailed;
import eu.wohlben.qits.cidaemon.protocol.InitFailed;
import eu.wohlben.qits.cidaemon.protocol.InitProgress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/**
 * Drives a real {@code git} against bare repositories the test builds in a temp directory, because
 * the thing under test <em>is</em> the integration with git: the mirror, the worktree on it, the
 * submodule reference and the lock around them. The runner is the production one with one setting
 * added — {@code protocol.file.allow=always}, which git (2.38.1 on) needs before it clones a
 * submodule from a local path, and which a lease never needs because its remotes are https.
 */
@EnabledOnOs(OS.LINUX)
class MirrorWorktreeTest {

  @TempDir Path tmp;

  /** Every git argv the runner saw, for asserting which of clone and fetch happened. */
  private final List<List<String>> commands = Collections.synchronizedList(new ArrayList<>());

  /** The production runner, recording every argv with the env laid over it. */
  private final List<Map<String, String>> envs = Collections.synchronizedList(new ArrayList<>());

  private CommandRunner envRecordingRunner() {
    return runner();
  }

  @Test
  void aContinueFetchesTheTagAsTheNewRunAndChecksItOutInTheSameDirectoryWithoutCleaning()
      throws Exception {
    Path remote = remote("repo", "first\n");
    MirrorWorktree worktree =
        worktree(remote, "r1", Git.sha(remote, "HEAD"), envRecordingRunner());
    assertTrue(worktree.prepare().ready());
    Path dir = tmp.resolve("work/r1");
    Files.writeString(dir.resolve("untracked.txt"), "kept\n");
    Files.writeString(dir.resolve("file.txt"), "edited by a build\n");
    String released = Git.push(tmp, remote, "released\n");
    Git.run(remote, "tag", "2026.1031.1", released);

    MirrorWorktree.Continuation moved =
        worktree.continueAt("2026.1031.1", released, Map.of("QITS_TOKEN", "next-t0ken"));

    assertTrue(moved.done(), () -> "expected the worktree moved, got " + moved);
    assertEquals(dir.toFile(), worktree.directory(), "the directory does not move");
    assertEquals(released, Git.sha(dir, "HEAD"));
    assertEquals("released\n", Files.readString(dir.resolve("file.txt")));
    assertEquals("kept\n", Files.readString(dir.resolve("untracked.txt")));
    assertEquals(
        released, Git.sha(tmp.resolve("cache/p1/repo.git"), "refs/tags/2026.1031.1"));
    synchronized (commands) {
      int fetch = -1;
      for (int i = 0; i < commands.size(); i++) {
        if (commands.get(i).contains("+refs/tags/2026.1031.1:refs/tags/2026.1031.1")) {
          fetch = i;
        }
      }
      assertTrue(fetch >= 0, () -> "no tag fetch in " + commands);
      // What the bootstrap's credential helper reads: the new run's token, in git's own env.
      assertEquals("next-t0ken", envs.get(fetch).get("QITS_TOKEN"));
    }
    assertEquals(0, count("clean"), "never a clean: the first run's build output stays warm");
  }

  @Test
  void aContinueToAShaNoRemoteHasIsFetchFailedAndTheWorktreeStaysWhereItWas() throws Exception {
    Path remote = remote("repo", "first\n");
    String sha = Git.sha(remote, "HEAD");
    MirrorWorktree worktree = worktree(remote, "r1", sha);
    assertTrue(worktree.prepare().ready());

    MirrorWorktree.Continuation moved =
        worktree.continueAt("no-such-tag", "0123456789abcdef0123456789abcdef01234567", Map.of());

    assertEquals(ContinueFailed.Reason.FETCH_FAILED, moved.failure(), moved::toString);
    assertEquals(sha, Git.sha(tmp.resolve("work/r1"), "HEAD"));
  }

  @Test
  void aContinueWhoseShaIsNotACommitIdNeverReachesGit() throws Exception {
    Path remote = remote("repo", "first\n");
    MirrorWorktree worktree = worktree(remote, "r1", Git.sha(remote, "HEAD"));
    assertTrue(worktree.prepare().ready());
    long before = commands.size();

    MirrorWorktree.Continuation moved = worktree.continueAt("v1", "--upload-pack=evil", Map.of());

    assertEquals(ContinueFailed.Reason.FETCH_FAILED, moved.failure());
    assertEquals(before, commands.size());
  }

  @Test
  void aContinueBeforeTheWorktreeWasMadeIsCheckoutFailed() throws Exception {
    Path remote = remote("repo", "first\n");
    MirrorWorktree worktree = worktree(remote, "r1", Git.sha(remote, "HEAD"));

    MirrorWorktree.Continuation moved =
        worktree.continueAt("v1", Git.sha(remote, "HEAD"), Map.of());

    assertEquals(ContinueFailed.Reason.CHECKOUT_FAILED, moved.failure());
  }

  @Test
  void theFirstRunClonesABareMirrorAndChecksTheShaOutInAWorktreeOfIt() throws Exception {
    Path remote = remote("repo", "first\n", "second\n", "third\n");
    String wanted = Git.sha(remote, "HEAD~1");

    MirrorWorktree worktree = worktree(remote, "r1", wanted);
    MirrorWorktree.Preparation preparation = worktree.prepare();

    assertTrue(preparation.ready(), () -> "expected a ready worktree, got " + preparation);
    Path mirror = tmp.resolve("cache/p1/repo.git");
    assertEquals("true", Git.run(mirror, "rev-parse", "--is-bare-repository").strip());
    assertEquals(tmp.resolve("work/r1").toFile(), worktree.directory());
    assertEquals(wanted, Git.sha(tmp.resolve("work/r1"), "HEAD"));
    assertEquals("second\n", Files.readString(tmp.resolve("work/r1/file.txt")));
    assertEquals(1, count("clone", "--mirror"));
    assertEquals(0, count("fetch", "--prune", "origin"));
    assertTrue(Files.exists(tmp.resolve("cache/p1/repo.lock")), "the lock file sits beside it");
  }

  @Test
  void theSecondRunFetchesTheMirrorRatherThanCloningItAndSeesTheNewCommit() throws Exception {
    Path remote = remote("repo", "first\n");
    assertTrue(worktree(remote, "r1", Git.sha(remote, "HEAD")).prepare().ready());

    String pushed = Git.push(tmp, remote, "pushed later\n");
    MirrorWorktree.Preparation second = worktree(remote, "r2", pushed).prepare();

    assertTrue(second.ready(), second::toString);
    assertEquals(pushed, Git.sha(tmp.resolve("work/r2"), "HEAD"));
    assertEquals(1, count("clone", "--mirror"), "one clone, ever");
    assertEquals(1, count("fetch", "--prune", "origin"));
    // Both runs' worktrees hang off the one mirror.
    String list = Git.run(tmp.resolve("cache/p1/repo.git"), "worktree", "list");
    assertTrue(list.contains(tmp.resolve("work/r1").toString()), list);
    assertTrue(list.contains(tmp.resolve("work/r2").toString()), list);
  }

  @Test
  void twoConcurrentRunsSerialiseOnTheMirrorsLock() throws Exception {
    Path remote = remote("repo", "first\n");
    String sha = Git.sha(remote, "HEAD");
    AtomicInteger inside = new AtomicInteger();
    AtomicInteger mostInside = new AtomicInteger();
    CommandRunner slow =
        (dir, argv) -> {
          boolean writesTheMirror =
              List.of(argv).contains("clone") || List.of(argv).contains("fetch");
          if (!writesTheMirror) {
            return runner().run(dir, argv);
          }
          mostInside.accumulateAndGet(inside.incrementAndGet(), Math::max);
          try {
            Thread.sleep(300); // wide enough that two unserialised runs would overlap
            return runner().run(dir, argv);
          } catch (InterruptedException e) {
            throw new IllegalStateException(e);
          } finally {
            inside.decrementAndGet();
          }
        };

    CompletableFuture<MirrorWorktree.Preparation> one =
        CompletableFuture.supplyAsync(() -> worktree(remote, "r1", sha, slow).prepare());
    CompletableFuture<MirrorWorktree.Preparation> two =
        CompletableFuture.supplyAsync(() -> worktree(remote, "r2", sha, slow).prepare());

    assertTrue(one.get(60, TimeUnit.SECONDS).ready());
    assertTrue(two.get(60, TimeUnit.SECONDS).ready());
    assertEquals(1, mostInside.get(), "the mirror had two writers at once");
    // Whichever came second found the first one's mirror and fetched it.
    assertEquals(1, count("clone", "--mirror"));
    assertEquals(1, count("fetch", "--prune", "origin"));
  }

  @Test
  void aRunWaitsForTheMirrorLockSomeoneElseHolds() throws Exception {
    Path remote = remote("repo", "first\n");
    String sha = Git.sha(remote, "HEAD");

    CompletableFuture<MirrorWorktree.Preparation> waiting;
    try (GitLock held = GitLock.acquire(tmp.resolve("cache/p1/repo.lock"))) {
      waiting = CompletableFuture.supplyAsync(() -> worktree(remote, "r1", sha).prepare());
      Thread.sleep(500);
      assertFalse(waiting.isDone(), "the run went ahead under somebody else's lock");
      assertEquals(0, count("clone", "--mirror"));
    }

    assertTrue(waiting.get(60, TimeUnit.SECONDS).ready());
  }

  @Test
  void aSubmoduleIsCheckedOutWithItsOwnMirrorAsTheReference() throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    String sha = Git.sha(remote, "HEAD");

    MirrorWorktree.Preparation preparation = worktree(remote, "r1", sha).prepare();

    assertTrue(preparation.ready(), preparation::toString);
    Path checkout = tmp.resolve("work/r1/libs/sub");
    assertEquals("sub content\n", Files.readString(checkout.resolve("file.txt")));
    // The missing mirror was made first, under its own lock, beside the superproject's.
    Path subMirror = tmp.resolve("cache/p1/sub.git");
    assertEquals("true", Git.run(subMirror, "rev-parse", "--is-bare-repository").strip());
    assertTrue(Files.exists(tmp.resolve("cache/p1/sub.lock")));
    assertEquals(1, count("--reference", subMirror.toString()));
    assertEquals(1, count("--depth", "50"));
    // And the submodule's objects are borrowed from it rather than fetched again.
    Path gitDir = Path.of(Git.run(checkout, "rev-parse", "--absolute-git-dir").strip());
    String alternates = Files.readString(gitDir.resolve("objects/info/alternates"));
    assertTrue(alternates.contains(subMirror.resolve("objects").toString()), alternates);
  }

  @Test
  void anExistingSubmoduleMirrorIsReusedRatherThanClonedAgain() throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    String sha = Git.sha(remote, "HEAD");
    assertTrue(worktree(remote, "r1", sha).prepare().ready());

    assertTrue(worktree(remote, "r2", sha).prepare().ready());

    // Two clones in all: the superproject's mirror and the submodule's, each once.
    assertEquals(2, count("clone", "--mirror"));
    assertEquals(2, count("--reference", tmp.resolve("cache/p1/sub.git").toString()));
  }

  /**
   * qits-2310: fifty-two submodules one after another overran the host's init timeout. Each update
   * waits at a latch until a second one has arrived; one after another, the first would wait out
   * the latch's bound alone and the most-in-flight count would stay at one.
   */
  @Test
  void submodulesAreUpdatedSideBySideRatherThanOneAfterAnother() throws Exception {
    Path remote = remoteWithSubmodules("repo", "a", "b", "c");
    CountDownLatch arrived = new CountDownLatch(2);
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger mostInFlight = new AtomicInteger();
    CommandRunner overlapping =
        (dir, argv) -> {
          if (!isSubmoduleUpdate(argv)) {
            return runner().run(dir, argv);
          }
          mostInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
          try {
            arrived.countDown();
            arrived.await(10, TimeUnit.SECONDS);
            return runner().run(dir, argv);
          } catch (InterruptedException e) {
            throw new IllegalStateException(e);
          } finally {
            inFlight.decrementAndGet();
          }
        };

    MirrorWorktree.Preparation preparation =
        worktree(remote, "r1", Git.sha(remote, "HEAD"), overlapping).prepare();

    assertTrue(preparation.ready(), preparation::toString);
    assertTrue(mostInFlight.get() >= 2, () -> "at most " + mostInFlight + " update at a time");
    for (String name : List.of("a", "b", "c")) {
      assertEquals(
          name + " content\n", Files.readString(tmp.resolve("work/r1/libs/" + name + "/file.txt")));
    }
  }

  @Test
  void aSubmoduleThatCannotBeUpdatedIsCloneFailedNamingItsPathAndGitsOutput() throws Exception {
    Path remote = remoteWithSubmodules("repo", "a", "b", "c");
    AtomicInteger bAttempts = new AtomicInteger();
    CommandRunner brokenB =
        (dir, argv) -> {
          if (isSubmoduleUpdate(argv) && argv[argv.length - 1].equals("libs/b")) {
            bAttempts.incrementAndGet();
            return new CommandRunner.Result(128, "fatal: repository 'b' not found");
          }
          return runner().run(dir, argv);
        };

    MirrorWorktree.Preparation preparation =
        worktree(remote, "r1", Git.sha(remote, "HEAD"), brokenB).prepare();

    assertEquals(InitFailed.Reason.CLONE_FAILED, preparation.failure(), preparation::toString);
    assertTrue(
        preparation.detail().contains("submodule libs/b: fatal: repository 'b' not found"),
        preparation::detail);
    // Not transient: one attempt, no retry.
    assertEquals(1, bAttempts.get());
  }

  @Test
  void aConfigLockHeldByAnotherGitIsRetriedAndTheSubmoduleStillArrives() throws Exception {
    Path remote = remoteWithSubmodules("repo", "a", "b");
    AtomicInteger attempts = new AtomicInteger();
    CommandRunner contested =
        (dir, argv) -> {
          if (isSubmoduleUpdate(argv)
              && argv[argv.length - 1].equals("libs/a")
              && attempts.incrementAndGet() == 1) {
            commands.add(List.of(argv));
            return new CommandRunner.Result(
                255, "error: could not lock config file /cache/p1/repo.git/config: File exists");
          }
          return runner().run(dir, argv);
        };

    MirrorWorktree.Preparation preparation =
        worktree(remote, "r1", Git.sha(remote, "HEAD"), contested).prepare();

    assertTrue(preparation.ready(), preparation::toString);
    assertEquals(2, attempts.get());
    assertEquals(2, countUpdates("libs/a"));
    assertEquals("a content\n", Files.readString(tmp.resolve("work/r1/libs/a/file.txt")));
  }

  @Test
  void removeTakesTheWorktreeAndItsRegistrationAwayAndLeavesTheMirror() throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    MirrorWorktree worktree = worktree(remote, "r1", Git.sha(remote, "HEAD"));
    assertTrue(worktree.prepare().ready());

    worktree.remove();
    worktree.remove(); // idempotent: every ending calls it

    assertFalse(Files.exists(tmp.resolve("work/r1")));
    Path mirror = tmp.resolve("cache/p1/repo.git");
    assertFalse(Git.run(mirror, "worktree", "list").contains("work/r1"));
    assertTrue(Files.exists(mirror.resolve("HEAD")), "the mirror is the cache; it stays");
  }

  /**
   * qits-1541's live defect: every ci-slot container has a {@code /work} of its own and shares the
   * target's {@code /cache/git}, so from inside one container another's worktree directory does
   * not exist. The test reproduces that by moving the other "container"'s work root out of the way
   * while this one runs — exactly what that run's {@code /work} looks like from here.
   */
  @Test
  void oneContainersPrepareNeverPrunesAnotherContainersLiveWorktreeOrItsSubmodule()
      throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    String sha = Git.sha(remote, "HEAD");
    Path mirror = tmp.resolve("cache/p1/repo.git");
    MirrorWorktree b = worktree(remote, tmp.resolve("container-b/work"), "rB", sha, runner());
    assertTrue(b.prepare().ready());
    Path bCheckout = tmp.resolve("container-b/work/rB");
    Path bAdmin = mirror.resolve("worktrees/rB");
    assertTrue(Files.isDirectory(bAdmin.resolve("modules")), "B's submodule gitdir is under it");

    MirrorWorktree.Preparation a =
        whileHidden(
            tmp.resolve("container-b"),
            () -> worktree(remote, tmp.resolve("container-a/work"), "rA", sha, runner()).prepare());

    assertTrue(a.ready(), a::toString);
    assertTrue(Files.isDirectory(bAdmin), "A pruned B's live worktree");
    assertTrue(Files.isDirectory(bAdmin.resolve("modules")), "A pruned B's submodule gitdir");
    // And B carries on: its worktree and its submodule are still repositories.
    Git.run(bCheckout, "status", "--porcelain");
    Git.run(bCheckout.resolve("libs/sub"), "status", "--porcelain");
    assertEquals(sha, Git.sha(bCheckout, "HEAD"));
    Files.writeString(bCheckout.resolve("libs/sub/new.txt"), "x\n");
    Git.run(bCheckout.resolve("libs/sub"), "add", "new.txt");
  }

  @Test
  void aRunsWorktreeIsLockedFromTheAddOnWithItsRunIdAndATimestamp() throws Exception {
    Path remote = remote("repo", "first\n");
    Instant before = Instant.now().minusSeconds(1);
    assertTrue(worktree(remote, "r1", Git.sha(remote, "HEAD")).prepare().ready());

    String reason = Files.readString(tmp.resolve("cache/p1/repo.git/worktrees/r1/locked")).strip();
    assertTrue(reason.startsWith("qits-ci run r1 "), reason);
    Instant at = MirrorWorktree.lockedAt(reason);
    assertTrue(at != null && !at.isBefore(before), reason);
    // Locked in the same command that added it: there is no add-then-lock window.
    assertEquals(1, count("worktree", "add", "--lock", "--reason"));
    assertEquals(0, count("worktree", "lock"));
  }

  @Test
  void aGitWithoutAddReasonStillLocksAtTheAddAndRecordsTheReasonItself() throws Exception {
    Path remote = remote("repo", "first\n");
    CommandRunner oldGit =
        (dir, argv) ->
            List.of(argv).contains("--reason")
                ? new CommandRunner.Result(
                    129, "error: unknown option `reason'\nusage: git worktree add")
                : runner().run(dir, argv);

    assertTrue(worktree(remote, "r1", Git.sha(remote, "HEAD"), oldGit).prepare().ready());

    String reason =
        Files.readString(tmp.resolve("cache/p1/repo.git/worktrees/r1/locked")).strip();
    assertTrue(reason.startsWith("qits-ci run r1 "), reason);
    assertEquals(1, count("worktree", "add", "--lock", "--detach"));
  }

  @Test
  void closeRemovesOnlyItsOwnEntryAndLeavesAnotherContainersAlone() throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    String sha = Git.sha(remote, "HEAD");
    Path mirror = tmp.resolve("cache/p1/repo.git");
    MirrorWorktree a = worktree(remote, tmp.resolve("container-a/work"), "rA", sha, runner());
    MirrorWorktree b = worktree(remote, tmp.resolve("container-b/work"), "rB", sha, runner());
    assertTrue(b.prepare().ready());
    assertTrue(whileHidden(tmp.resolve("container-b"), a::prepare).ready());

    whileHidden(
        tmp.resolve("container-b"),
        () -> {
          a.remove();
          return null;
        });

    assertFalse(Files.exists(tmp.resolve("container-a/work/rA")));
    assertFalse(Files.exists(mirror.resolve("worktrees/rA")), "A's own entry stayed behind");
    assertTrue(Files.isDirectory(mirror.resolve("worktrees/rB/modules")), "A's Close took B's");
    Git.run(tmp.resolve("container-b/work/rB/libs/sub"), "status", "--porcelain");
    String list = Git.run(mirror, "worktree", "list", "--porcelain");
    assertTrue(list.contains("container-b/work/rB"), list);
    assertFalse(list.contains("container-a/work/rA"), list);
  }

  @Test
  void aLockedEntryOlderThanTheBoundIsExpiredAndAFreshOneIsKept() throws Exception {
    Path remote = remote("repo", "first\n");
    String sha = Git.sha(remote, "HEAD");
    Path mirror = tmp.resolve("cache/p1/repo.git");
    // Two containers that died without a Close: one long ago, one a moment ago.
    assertTrue(worktree(remote, tmp.resolve("old/work"), "rOld", sha, runner()).prepare().ready());
    assertTrue(worktree(remote, tmp.resolve("live/work"), "rLive", sha, runner()).prepare().ready());
    Files.writeString(
        mirror.resolve("worktrees/rOld/locked"),
        "qits-ci run rOld " + Instant.now().minus(Duration.ofHours(25)) + "\n");
    Files.writeString(
        mirror.resolve("worktrees/rLive/locked"),
        "qits-ci run rLive " + Instant.now().minus(Duration.ofHours(23)) + "\n");
    MirrorWorktree.deleteRecursively(tmp.resolve("old"));
    MirrorWorktree.deleteRecursively(tmp.resolve("live"));
    // A lock nobody here wrote has no timestamp to judge, and is never touched.
    String elsewhere = tmp.resolve("elsewhere/x").toString();
    Git.run(mirror, "worktree", "add", "--lock", "--detach", elsewhere, sha);
    MirrorWorktree.deleteRecursively(tmp.resolve("elsewhere"));

    assertTrue(
        worktree(remote, tmp.resolve("new/work"), "rNew", sha, runner(), Duration.ofHours(24))
            .prepare()
            .ready());

    assertFalse(Files.exists(mirror.resolve("worktrees/rOld")), "the stale entry leaked");
    assertTrue(
        Files.isDirectory(mirror.resolve("worktrees/rLive")),
        "an entry younger than the bound was taken");
    assertTrue(Files.isDirectory(mirror.resolve("worktrees/x")), "a foreign lock was taken");
    assertTrue(Files.isDirectory(mirror.resolve("worktrees/rNew")));
  }

  @Test
  void aSubmoduleWithAnAbsoluteUrlIsClonedFromTheSiblingBesideTheRunsOriginNotFromThatUrl()
      throws Exception {
    Path sub = remote("sub", "sub content\n");
    // The estate's .gitmodules name the public GitHub address; a lease must not go there.
    Path remote =
        remoteWithSubmodule("repo", sub, "libs/sub", "https://github.invalid/org/sub.git");
    String sha = Git.sha(remote, "HEAD");

    MirrorWorktree.Preparation preparation = worktree(remote, "r1", sha).prepare();

    assertTrue(preparation.ready(), preparation::toString);
    assertEquals("sub content\n", Files.readString(tmp.resolve("work/r1/libs/sub/file.txt")));
    String origin =
        Git.run(tmp.resolve("cache/p1/sub.git"), "config", "--get", "remote.origin.url").strip();
    assertEquals(tmp.resolve("remote").resolve("sub.git").toString(), origin);
    assertEquals(0, count("https://github.invalid/org/sub.git"));
  }

  @Test
  void theSiblingUrlKeepsTheSubmodulesOwnLastSegmentBesideTheRunsOrigin() {
    assertEquals(
        "https://githost:8080/qits/qits-events-frontend.git",
        MirrorWorktree.siblingUrl(
            "https://githost:8080/qits/qits-events-service",
            "https://github.com/QuicklyIterateTheSoftware/qits-events-frontend.git"));
    assertEquals(
        "https://githost/qits/front",
        MirrorWorktree.siblingUrl("https://githost/qits/svc.git/", "../front/"));
    assertNull(MirrorWorktree.siblingUrl("svc", "https://x/front.git"));
    assertNull(MirrorWorktree.siblingUrl("https://githost/qits/svc", "https://x/.."));
  }

  @Test
  void aShaTheFreshMirrorDoesNotHoldIsShaGoneAndNotAFailedClone() throws Exception {
    Path remote = remote("repo", "first\n");

    MirrorWorktree.Preparation preparation =
        worktree(remote, "r1", "0123456789abcdef0123456789abcdef01234567").prepare();

    assertEquals(InitFailed.Reason.SHA_GONE, preparation.failure());
    assertFalse(Files.exists(tmp.resolve("work/r1")));
  }

  @Test
  void aRepositoryThatCannotBeMirroredIsCloneFailed() {
    MirrorWorktree.Preparation preparation =
        worktree(tmp.resolve("no-such-repository.git"), "r1", "0123456789abcdef").prepare();

    assertEquals(InitFailed.Reason.CLONE_FAILED, preparation.failure());
  }

  @Test
  void aTransientFailureFromTheGitHostIsRetriedAndThePartialMirrorClearedFirst() throws Exception {
    Path remote = remote("repo", "first\n");
    AtomicInteger clones = new AtomicInteger();
    CommandRunner flaky =
        (dir, argv) -> {
          if (List.of(argv).contains("clone") && clones.incrementAndGet() == 1) {
            runner().run(dir, argv); // leaves a mirror behind, as a clone cut off midway does
            return new CommandRunner.Result(128, "fatal: early EOF");
          }
          return runner().run(dir, argv);
        };

    MirrorWorktree.Preparation preparation =
        worktree(remote, "r1", Git.sha(remote, "HEAD"), flaky).prepare();

    assertTrue(preparation.ready(), preparation::toString);
    assertEquals(2, clones.get());
  }

  @Test
  void aRunIdThatIsNotOnePathSegmentIsRefusedBeforeAnythingIsWritten() throws Exception {
    Path remote = remote("repo", "first\n");

    MirrorWorktree.Preparation preparation =
        worktree(remote, "../escape", Git.sha(remote, "HEAD")).prepare();

    assertEquals(InitFailed.Reason.CLONE_FAILED, preparation.failure());
    assertFalse(Files.exists(tmp.resolve("cache")));
  }

  @Test
  void anIdAddressedRunFallsBackToItsRepositoryIdForTheMirror() {
    assertEquals(
        List.of(MirrorWorktree.ID_ADDRESSED, "repo-uuid"),
        List.of(MirrorWorktree.mirrorCoordinates("", "", "repo-uuid")));
    assertEquals(
        List.of("p1", "repo"), List.of(MirrorWorktree.mirrorCoordinates("p1", "repo", "x")));
    assertNull(MirrorWorktree.mirrorCoordinates("p1", "..", "x"));
    assertNull(MirrorWorktree.mirrorCoordinates("", "", ""));
  }

  @Test
  void aSubmodulesMirrorIsNamedByTheLastSegmentOfItsUrl() {
    assertEquals("sub", MirrorWorktree.repositoryName("https://git.example/p/sub.git"));
    assertEquals("sub", MirrorWorktree.repositoryName("git@example:p/sub.git/"));
    assertEquals("sub", MirrorWorktree.repositoryName("/srv/git/sub"));
    assertNull(MirrorWorktree.repositoryName("https://git.example/p/.."));
    assertNull(MirrorWorktree.repositoryName(null));
  }

  @Test
  void anImageWithoutGitIsToolingMissing() {
    CommandRunner noGit = (dir, argv) -> new CommandRunner.Result(-1, "No such file or directory");

    MirrorWorktree.Preparation preparation =
        worktree(tmp.resolve("x.git"), "r1", "0123456789abcdef", noGit).prepare();

    assertEquals(InitFailed.Reason.TOOLING_MISSING, preparation.failure());
  }

  @Test
  void bashAndSetsidAreProbedSoAStepKnowsItsShellAndWhetherItGetsAProcessGroup() {
    CommandRunner gitOnly =
        (dir, argv) ->
            argv[0].equals("git")
                ? runner().run(dir, argv)
                : new CommandRunner.Result(-1, "not here");
    MirrorWorktree worktree = worktree(tmp.resolve("x.git"), "r1", "0123456789abcdef", gitOnly);

    worktree.prepare(); // fails later, at the clone; the probe has run by then

    assertEquals("sh", worktree.shell());
    assertFalse(worktree.processGroups());
  }

  /** Every timed call the runner saw — the mirror's network commands — as (timeout, argv). */
  private final List<List<Object>> timed = Collections.synchronizedList(new ArrayList<>());

  /** {@link #runner()}, recording which calls came with a bound of their own. */
  private CommandRunner timedRunner(CommandRunner inner) {
    return new CommandRunner() {
      @Override
      public Result run(java.io.File dir, String... argv) {
        return inner.run(dir, argv);
      }

      @Override
      public Result run(long timeoutSeconds, java.io.File dir, Map<String, String> env,
          String... argv) {
        timed.add(List.of(timeoutSeconds, List.of(argv)));
        return inner.run(dir, env, argv);
      }
    };
  }

  private static final List<String> LOW_SPEED =
      List.of("-c", "http.lowSpeedLimit=1000", "-c", "http.lowSpeedTime=300");

  @Test
  void theMirrorsCloneAndFetchRunUnderTheMirrorSyncBoundWithStallDetectionBeforeTheSubcommand()
      throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    String sha = Git.sha(remote, "HEAD");
    CommandRunner runner = timedRunner(runner());

    assertTrue(worktree(remote, "r1", sha, runner, 1234, Duration.ofSeconds(10)).prepare().ready());
    assertTrue(worktree(remote, "r2", sha, runner, 1234, Duration.ofSeconds(10)).prepare().ready());

    synchronized (timed) {
      List<List<String>> argvs = new ArrayList<>();
      for (List<Object> call : timed) {
        assertEquals(1234L, call.get(0), () -> "a mirror command under another bound: " + call);
        @SuppressWarnings("unchecked")
        List<String> argv = (List<String>) call.get(1);
        argvs.add(argv);
      }
      Path mirror = tmp.resolve("cache/p1/repo.git");
      Path subMirror = tmp.resolve("cache/p1/sub.git");
      List<String> cloneHead = new ArrayList<>(List.of("git"));
      cloneHead.addAll(MirrorWorktree.ISOLATION);
      cloneHead.addAll(LOW_SPEED);
      cloneHead.addAll(List.of("clone", "--mirror", "--"));
      List<String> fetch = new ArrayList<>(List.of("git", "-C", mirror.toString()));
      fetch.addAll(MirrorWorktree.ISOLATION);
      fetch.addAll(LOW_SPEED);
      fetch.addAll(List.of("fetch", "--prune", "origin"));
      // The run's mirror cloned, the submodule's mirror cloned, then the second run's fetch: the
      // options sit before the subcommand, where git reads them as configuration.
      assertEquals(3, argvs.size(), argvs::toString);
      assertEquals(cloneHead, argvs.get(0).subList(0, cloneHead.size()));
      assertEquals(mirror.toString(), argvs.get(0).getLast());
      assertEquals(cloneHead, argvs.get(1).subList(0, cloneHead.size()));
      assertEquals(subMirror.toString(), argvs.get(1).getLast());
      assertEquals(fetch, argvs.get(2));
    }
    // Every other git command keeps the runner's own bound: worktree add, submodule update, ...
    assertEquals(0, timed.stream().filter(c -> c.toString().contains("worktree")).count());
    assertEquals(
        0, timed.stream().filter(c -> c.toString().contains("submodule, update")).count());
    assertEquals(2, count("submodule", "update"), "one per run, both under the runner's bound");
  }

  @Test
  void aContinuesFetchesRunUnderTheMirrorSyncBoundWithStallDetection() throws Exception {
    Path remote = remote("repo", "first\n");
    CommandRunner runner = timedRunner(runner());
    MirrorWorktree worktree =
        worktree(remote, "r1", Git.sha(remote, "HEAD"), runner, 99, Duration.ofSeconds(10));
    assertTrue(worktree.prepare().ready());
    String released = Git.push(tmp, remote, "released\n");
    Git.run(remote, "tag", "v2", released);
    timed.clear();

    assertTrue(worktree.continueAt("v2", released, Map.of()).done());

    synchronized (timed) {
      assertEquals(1, timed.size(), timed::toString);
      assertEquals(99L, timed.getFirst().get(0));
      @SuppressWarnings("unchecked")
      List<String> argv = (List<String>) timed.getFirst().get(1);
      assertEquals(MirrorWorktree.ISOLATION, argv.subList(3, 7));
      assertEquals(LOW_SPEED, argv.subList(7, 11));
      assertEquals("fetch", argv.get(11));
    }
  }

  @Test
  void aStalledTransferIsNotRetriedAndItsDetailSaysItStalled() throws Exception {
    Path remote = remote("repo", "first\n");
    AtomicInteger clones = new AtomicInteger();
    // What git prints when curl's low-speed bound ends a pack mid-transfer: the stall, and with it
    // the "RPC failed" and "early EOF" that alone would read as a transient failure.
    CommandRunner stalling =
        (dir, argv) -> {
          if (List.of(argv).contains("clone")) {
            clones.incrementAndGet();
            return new CommandRunner.Result(
                128,
                "Cloning into bare repository 'repo.git'...\n"
                    + "error: RPC failed; curl 28 Operation too slow. Less than 1000 bytes/sec"
                    + " transferred the last 300 seconds\n"
                    + "fatal: early EOF\nfatal: fetch-pack: invalid index-pack output\n");
          }
          return runner().run(dir, argv);
        };

    MirrorWorktree.Preparation preparation =
        worktree(remote, "r1", Git.sha(remote, "HEAD"), stalling).prepare();

    assertEquals(InitFailed.Reason.CLONE_FAILED, preparation.failure());
    assertEquals(1, clones.get(), "a stall was retried");
    assertTrue(preparation.detail().contains("Operation too slow"), preparation::detail);
    assertTrue(preparation.detail().contains("The transfer stalled"), preparation::detail);
    assertTrue(MirrorWorktree.stalled(
        "fatal: unable to access 'http://h/x.git/': Operation too slow. Less than 1000 bytes/sec"
            + " transferred the last 300 seconds"));
    assertFalse(MirrorWorktree.stalled("fatal: early EOF"));
  }

  @Test
  void preparingReportsItsPhasesInOrderAndTheMirrorsPackBytesWhileItWaitsAndFetches()
      throws Exception {
    Path remote = remote("repo", "first\n");
    assertTrue(worktree(remote, "r0", Git.sha(remote, "HEAD")).prepare().ready());
    String pushed = Git.push(tmp, remote, "pushed later\n");
    Path mirror = tmp.resolve("cache/p1/repo.git");
    Path tmpPack = mirror.resolve("objects/pack/tmp_pack_fetching");
    CountDownLatch fetchSeen = new CountDownLatch(1);
    List<InitProgress> heard = Collections.synchronizedList(new ArrayList<>());
    CommandRunner slowFetch =
        timedRunner(
            (dir, argv) -> {
              if (List.of(argv).contains("fetch")) {
                try {
                  // A pack streaming in: written, grown, and gone before git itself runs.
                  Files.write(tmpPack, new byte[2048]);
                  fetchSeen.await(10, TimeUnit.SECONDS);
                  Files.delete(tmpPack);
                } catch (Exception e) {
                  throw new IllegalStateException(e);
                }
              }
              return runner().run(dir, argv);
            });
    MirrorWorktree worktree =
        worktree(remote, "r1", pushed, slowFetch, 600, Duration.ofMillis(20));

    CompletableFuture<MirrorWorktree.Preparation> preparing;
    // Another container holds the mirror's lock and is fetching it: its pack is visible here.
    try (GitLock held = GitLock.acquire(tmp.resolve("cache/p1/repo.lock"))) {
      Files.write(mirror.resolve("objects/pack/tmp_pack_theirs"), new byte[512]);
      preparing =
          CompletableFuture.supplyAsync(
              () ->
                  worktree.prepare(
                      snapshot -> {
                        heard.add(snapshot);
                        if (snapshot.phase() == InitProgress.Phase.MIRROR_FETCH
                            && snapshot.bytes() == 2048) {
                          fetchSeen.countDown();
                        }
                      }));
      awaitHeard(heard, new InitProgress(InitProgress.Phase.LOCK_WAIT, 512));
      Files.delete(mirror.resolve("objects/pack/tmp_pack_theirs"));
    }
    MirrorWorktree.Preparation preparation = preparing.get(30, TimeUnit.SECONDS);
    int afterReturn = heard.size();
    Thread.sleep(100);

    assertTrue(preparation.ready(), preparation::toString);
    assertTrue(fetchSeen.getCount() == 0, () -> "the fetch's pack was never reported: " + heard);
    assertEquals(afterReturn, heard.size(), "a snapshot arrived after prepare() returned");
    List<InitProgress.Phase> phases;
    synchronized (heard) {
      phases = heard.stream().map(InitProgress::phase).toList();
    }
    for (int i = 1; i < phases.size(); i++) {
      assertTrue(
          phases.get(i - 1).ordinal() <= phases.get(i).ordinal(), () -> "out of order: " + phases);
    }
  }

  private static void awaitHeard(List<InitProgress> heard, InitProgress wanted)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      if (heard.contains(wanted)) {
        return;
      }
      Thread.sleep(5);
    }
    assertTrue(heard.contains(wanted), () -> "never heard " + wanted + "; heard " + heard);
  }

  // --- qits-3505: a mirror a previous lease wrote into ---------------------------------------------

  /** Something a previous lease's script plants in the shared mirror; {@code marker} proves it ran. */
  @FunctionalInterface
  private interface Plant {
    void into(Path mirror, Path marker) throws Exception;
  }

  @Test
  void aPostCheckoutHookPlantedInTheMirrorNeverRunsAndTheMirrorIsClonedAgain() throws Exception {
    assertATamperedMirrorIsClonedAgainAndNothingPlantedRuns(
        remote("repo", "first\n"), (mirror, marker) -> hook(mirror, "post-checkout", marker));
  }

  @Test
  void aReferenceTransactionHookPlantedInTheMirrorNeverRunsAndTheMirrorIsClonedAgain()
      throws Exception {
    assertATamperedMirrorIsClonedAgainAndNothingPlantedRuns(
        remote("repo", "first\n"),
        (mirror, marker) -> hook(mirror, "reference-transaction", marker));
  }

  @Test
  void anFsmonitorCommandPlantedInTheMirrorNeverRunsAndTheMirrorIsClonedAgain() throws Exception {
    assertATamperedMirrorIsClonedAgainAndNothingPlantedRuns(
        remote("repo", "first\n"),
        (mirror, marker) ->
            Git.run(mirror, "config", "core.fsmonitor", "touch '" + marker + "'; false"));
  }

  @Test
  void aSubmoduleUpdateCommandPlantedInTheMirrorNeverRunsAndTheMirrorIsClonedAgain()
      throws Exception {
    Path sub = remote("sub", "sub content\n");
    assertATamperedMirrorIsClonedAgainAndNothingPlantedRuns(
        remoteWithSubmodule("repo", sub, "libs/sub"),
        (mirror, marker) ->
            Git.run(mirror, "config", "submodule.libs/sub.update", "!touch '" + marker + "'"));
    assertEquals("sub content\n", Files.readString(tmp.resolve("work/r2/libs/sub/file.txt")));
  }

  /**
   * The include is not followed by the check — it is a key like any other — and what it would have
   * pulled in is an upload-pack command, which the local fetch of the mirror runs through a shell.
   */
  @Test
  void anIncludedConfigPlantedInTheMirrorIsNeverFollowedAndTheMirrorIsClonedAgain()
      throws Exception {
    assertATamperedMirrorIsClonedAgainAndNothingPlantedRuns(
        remote("repo", "first\n"),
        (mirror, marker) -> {
          Path included = tmp.resolve("planted.inc");
          Files.writeString(
              included,
              "[remote \"origin\"]\n\tuploadpack = touch '" + marker + "'; git-upload-pack\n");
          Git.run(mirror, "config", "include.path", included.toString());
        });
  }

  /**
   * Here the fetch's {@code --prune} would take the ref away as well; what this pins is that the
   * check sees it first and the mirror is cloned again. The Continue below is where the replacement
   * would otherwise be checked out.
   */
  @Test
  void aReplaceRefPlantedInTheMirrorNeverChangesTheTreeTheWorktreeChecksOut() throws Exception {
    Path remote = remote("repo", "first\n");
    String sha = Git.sha(remote, "HEAD");
    assertTrue(worktree(remote, "r1", sha).prepare().ready());
    Path mirror = tmp.resolve("cache/p1/repo.git");
    replace(mirror, remote, sha);

    MirrorWorktree.Preparation second = worktree(remote, "r2", sha).prepare();

    assertTrue(second.ready(), second::toString);
    Path dir = tmp.resolve("work/r2");
    assertEquals(sha, Git.sha(dir, "HEAD"));
    assertEquals("first\n", Files.readString(dir.resolve("file.txt")));
    assertFalse(Files.exists(dir.resolve("planted.txt")), "the replacement's tree was checked out");
    assertEquals(2, count("clone", "--mirror"), "the tampered mirror was not cloned again");
    assertEquals("", Git.run(mirror, "for-each-ref", "refs/replace/"));
  }

  /**
   * The Continue's shortcut — the sha is already in the mirror, so no fetch — is the one place a
   * tampered mirror would otherwise be used as it stands: the first run's own steps had it.
   */
  @Test
  void aContinueOnATamperedMirrorClonesItAgainRatherThanTrustingTheShaAlreadyInIt()
      throws Exception {
    Path remote = remote("repo", "first\n");
    MirrorWorktree worktree = worktree(remote, "r1", Git.sha(remote, "HEAD"));
    assertTrue(worktree.prepare().ready());
    Path dir = tmp.resolve("work/r1");
    Files.writeString(dir.resolve("untracked.txt"), "kept\n");
    String released = Git.push(tmp, remote, "released\n");
    Path mirror = tmp.resolve("cache/p1/repo.git");
    Git.run(mirror, "fetch", "-q", "origin"); // the sha is there: the fetch would be skipped
    replace(mirror, remote, released);
    Path marker = tmp.resolve("marker");
    hook(mirror, "post-checkout", marker);
    hook(mirror, "reference-transaction", marker);
    Git.run(mirror, "config", "core.fsmonitor", "touch '" + marker + "'; false");
    long clonesBefore = count("clone", "--mirror");

    MirrorWorktree.Continuation moved =
        worktree.continueAt("no-such-tag", released, Map.of("QITS_TOKEN", "next-t0ken"));

    assertTrue(moved.done(), moved::toString);
    assertFalse(Files.exists(marker), "something planted in the mirror ran");
    assertEquals(clonesBefore + 1, count("clone", "--mirror"), "the tampered mirror was trusted");
    assertEquals(released, Git.sha(dir, "HEAD"));
    assertEquals("released\n", Files.readString(dir.resolve("file.txt")));
    assertFalse(Files.exists(dir.resolve("planted.txt")), "the replacement's tree was checked out");
    assertEquals("kept\n", Files.readString(dir.resolve("untracked.txt")));
    assertOnlySampleHooks(mirror);
    assertEquals("", Git.run(mirror, "for-each-ref", "refs/replace/"));
  }

  /**
   * A prepare's {@code fetch --prune} takes a replace ref the git host does not have away before
   * the worktree is made; a Continue that finds its sha in the mirror fetches nothing, so the
   * replacement would be what it checks out.
   */
  @Test
  void aContinueOnAMirrorWithAPlantedReplaceRefChecksOutTheShasOwnTree() throws Exception {
    Path remote = remote("repo", "first\n");
    MirrorWorktree worktree = worktree(remote, "r1", Git.sha(remote, "HEAD"));
    assertTrue(worktree.prepare().ready());
    String released = Git.push(tmp, remote, "released\n");
    Path mirror = tmp.resolve("cache/p1/repo.git");
    Git.run(mirror, "fetch", "-q", "origin");
    replace(mirror, remote, released);

    assertTrue(worktree.continueAt("no-such-tag", released, Map.of()).done());

    Path dir = tmp.resolve("work/r1");
    assertEquals(released, Git.sha(dir, "HEAD"));
    assertEquals("released\n", Files.readString(dir.resolve("file.txt")));
    assertFalse(Files.exists(dir.resolve("planted.txt")), "the replacement's tree was checked out");
    assertEquals("", Git.run(mirror, "for-each-ref", "refs/replace/"));
  }

  @Test
  void aTamperedSubmoduleMirrorIsClonedAgainUnderItsOwnLock() throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    String sha = Git.sha(remote, "HEAD");
    assertTrue(worktree(remote, "r1", sha).prepare().ready());
    Path subMirror = tmp.resolve("cache/p1/sub.git");
    Path marker = tmp.resolve("marker");
    hook(subMirror, "post-checkout", marker);
    Git.run(subMirror, "config", "credential.helper", "!touch '" + marker + "'; true");

    MirrorWorktree.Preparation second = worktree(remote, "r2", sha).prepare();

    assertTrue(second.ready(), second::toString);
    assertFalse(Files.exists(marker), "something planted in the submodule's mirror ran");
    // The superproject's mirror once, the submodule's twice: made, then made again.
    assertEquals(3, count("clone", "--mirror"));
    assertOnlySampleHooks(subMirror);
    assertEquals(2, count("--reference", subMirror.toString()));
    assertEquals("sub content\n", Files.readString(tmp.resolve("work/r2/libs/sub/file.txt")));
  }

  @Test
  void anUntamperedMirrorIsFetchedRatherThanClonedAgain() throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    String sha = Git.sha(remote, "HEAD");
    assertTrue(worktree(remote, "r1", sha).prepare().ready());
    Path mirror = tmp.resolve("cache/p1/repo.git");
    Path subMirror = tmp.resolve("cache/p1/sub.git");
    // Nothing git reads, and nothing a clone would write: a re-clone would lose them.
    Files.writeString(mirror.resolve("description"), "sentinel\n");
    Files.writeString(subMirror.resolve("description"), "sentinel\n");

    assertTrue(worktree(remote, "r2", sha).prepare().ready());

    assertEquals("sentinel\n", Files.readString(mirror.resolve("description")));
    assertEquals("sentinel\n", Files.readString(subMirror.resolve("description")));
    assertEquals(2, count("clone", "--mirror"), "one clone each, ever");
    assertEquals(1, count("fetch", "--prune", "origin"));
  }

  @Test
  void everyGitTheDaemonRunsSwitchesOffHooksAndFsmonitorAndIgnoresReplaceRefs() throws Exception {
    Path sub = remote("sub", "sub content\n");
    Path remote = remoteWithSubmodule("repo", sub, "libs/sub");
    MirrorWorktree worktree = worktree(remote, "r1", Git.sha(remote, "HEAD"));
    assertTrue(worktree.prepare().ready());
    assertTrue(worktree(remote, "r2", Git.sha(remote, "HEAD")).prepare().ready());
    String released = Git.push(tmp, remote, "released\n");
    assertTrue(worktree.continueAt("v2", released, Map.of("QITS_TOKEN", "t")).done());
    worktree.remove();

    synchronized (commands) {
      int gits = 0;
      for (int i = 0; i < commands.size(); i++) {
        List<String> argv = commands.get(i);
        if (!argv.getFirst().equals("git") || argv.equals(List.of("git", "--version"))) {
          continue;
        }
        gits++;
        int at = argv.get(1).equals("-C") ? 3 : 1;
        assertEquals(MirrorWorktree.ISOLATION, argv.subList(at, at + 4), argv::toString);
        assertEquals("1", envs.get(i).get("GIT_NO_REPLACE_OBJECTS"), argv::toString);
      }
      assertTrue(gits > 20, () -> "only " + commands);
    }
    assertTrue(count("checkout", "--force", "--detach", released) == 1);
  }

  private void assertATamperedMirrorIsClonedAgainAndNothingPlantedRuns(Path remote, Plant plant)
      throws Exception {
    String sha = Git.sha(remote, "HEAD");
    assertTrue(worktree(remote, "r1", sha).prepare().ready());
    Path mirror = tmp.resolve("cache/p1/repo.git");
    Path marker = tmp.resolve("marker");
    plant.into(mirror, marker);
    long clonesBefore = count("clone", "--mirror");

    MirrorWorktree.Preparation second = worktree(remote, "r2", sha).prepare();

    assertTrue(second.ready(), second::toString);
    assertFalse(Files.exists(marker), "something planted in the mirror ran");
    assertEquals(clonesBefore + 1, count("clone", "--mirror"), "the tampered mirror was kept");
    assertOnlySampleHooks(mirror);
    assertEquals(sha, Git.sha(tmp.resolve("work/r2"), "HEAD"));
    // The earlier run's worktree hangs off the mirror too, and survived its re-clone.
    assertTrue(Files.isDirectory(mirror.resolve("worktrees/r1")), "r1's entry was lost");
    assertEquals(sha, Git.sha(tmp.resolve("work/r1"), "HEAD"));
    String list = Git.run(mirror, "worktree", "list");
    assertTrue(list.contains(tmp.resolve("work/r1").toString()), list);
  }

  private static void hook(Path mirror, String name, Path marker) throws Exception {
    Path hook = mirror.resolve("hooks").resolve(name);
    Files.createDirectories(hook.getParent());
    Files.writeString(hook, "#!/bin/sh\ntouch '" + marker + "'\n");
    assertTrue(hook.toFile().setExecutable(true));
  }

  /**
   * Plants {@code refs/replace/<sha>} in the mirror, naming a commit whose tree changes file.txt
   * and adds planted.txt.
   */
  private void replace(Path mirror, Path remote, String sha) throws Exception {
    Path clone = tmp.resolve("replacer-" + System.nanoTime());
    Git.run(tmp, "clone", "-q", remote.toString(), clone.toString());
    Git.run(clone, "checkout", "-q", "--detach", sha);
    Files.writeString(clone.resolve("file.txt"), "replaced\n");
    Files.writeString(clone.resolve("planted.txt"), "planted\n");
    Git.run(clone, "add", "file.txt", "planted.txt");
    Git.run(clone, "commit", "-q", "-m", "replacement");
    String replacement = Git.sha(clone, "HEAD");
    Git.run(clone, "push", "-q", mirror.toString(), replacement + ":refs/replace/" + sha);
  }

  private static void assertOnlySampleHooks(Path mirror) throws Exception {
    try (java.util.stream.Stream<Path> hooks = Files.list(mirror.resolve("hooks"))) {
      List<String> names = hooks.map(h -> h.getFileName().toString()).toList();
      assertTrue(names.stream().allMatch(n -> n.endsWith(".sample")), names::toString);
    }
  }

  // --- harness ------------------------------------------------------------------------------------

  private MirrorWorktree worktree(
      Path remote,
      String runId,
      String sha,
      CommandRunner runner,
      long mirrorSyncTimeoutSeconds,
      Duration progressInterval) {
    return new MirrorWorktree(
        tmp.resolve("cache"),
        tmp.resolve("work"),
        remote.toString(),
        "p1",
        repoName(remote),
        "repo-id",
        runId,
        sha,
        runner,
        List.of(Duration.ZERO, Duration.ZERO),
        MirrorWorktree.DEFAULT_STALE_AFTER,
        mirrorSyncTimeoutSeconds,
        progressInterval);
  }

  private MirrorWorktree worktree(Path remote, String runId, String sha) {
    return worktree(remote, runId, sha, runner());
  }

  private MirrorWorktree worktree(Path remote, String runId, String sha, CommandRunner runner) {
    return worktree(remote, tmp.resolve("work"), runId, sha, runner);
  }

  private MirrorWorktree worktree(
      Path remote, Path workRoot, String runId, String sha, CommandRunner runner) {
    return worktree(remote, workRoot, runId, sha, runner, MirrorWorktree.DEFAULT_STALE_AFTER);
  }

  /** A run in a "container" of its own: its own work root, the one shared cache. */
  private MirrorWorktree worktree(
      Path remote,
      Path workRoot,
      String runId,
      String sha,
      CommandRunner runner,
      Duration staleAfter) {
    return new MirrorWorktree(
        tmp.resolve("cache"),
        workRoot,
        remote.toString(),
        "p1",
        repoName(remote),
        "repo-id",
        runId,
        sha,
        runner,
        List.of(Duration.ZERO, Duration.ZERO),
        staleAfter);
  }

  /**
   * Runs {@code action} with {@code container} moved out of the way, which is what one ci-slot
   * container's {@code /work} looks like from inside another: absent.
   */
  private <T> T whileHidden(Path container, Callable<T> action) throws Exception {
    Path away = container.resolveSibling(container.getFileName() + "-elsewhere");
    Files.move(container, away);
    try {
      return action.call();
    } finally {
      Files.move(away, container);
    }
  }

  private static String repoName(Path remote) {
    String name = remote.getFileName().toString();
    return name.endsWith(".git") ? name.substring(0, name.length() - 4) : name;
  }

  /**
   * The production runner, recording every argv with the env laid over it, with local-path
   * submodule clones allowed. The env reaches git — {@code GIT_NO_REPLACE_OBJECTS} is what the
   * replace-ref tests are about.
   */
  private CommandRunner runner() {
    CommandRunner forking = CommandRunner.forking(60);
    return new CommandRunner() {
      @Override
      public Result run(java.io.File dir, String... argv) {
        return run(dir, Map.of(), argv);
      }

      @Override
      public Result run(java.io.File dir, Map<String, String> env, String... argv) {
        synchronized (commands) {
          commands.add(List.of(argv));
          envs.add(env);
        }
        if (argv.length > 0
            && argv[0].equals("git")
            && !(argv.length == 2 && argv[1].equals("--version"))) {
          String[] allowed = new String[argv.length + 2];
          allowed[0] = "git";
          allowed[1] = "-c";
          allowed[2] = "protocol.file.allow=always";
          System.arraycopy(argv, 1, allowed, 3, argv.length - 1);
          return forking.run(dir, env, allowed);
        }
        return forking.run(dir, env, argv);
      }
    };
  }

  /** How many recorded commands contain {@code words} as consecutive arguments. */
  private long count(String... words) {
    List<String> wanted = List.of(words);
    synchronized (commands) {
      return commands.stream().filter(argv -> Collections.indexOfSubList(argv, wanted) >= 0).count();
    }
  }

  /** A bare repository {@code <tmp>/remote/<name>.git} with one commit of file.txt per content. */
  private Path remote(String name, String... contents) throws Exception {
    Path source = tmp.resolve("src/" + name);
    Files.createDirectories(source);
    Git.run(source, "init", "-q", "-b", "main");
    for (String content : contents) {
      Files.writeString(source.resolve("file.txt"), content);
      Git.run(source, "add", "file.txt");
      Git.run(source, "commit", "-q", "-m", content.strip());
    }
    Path bare = tmp.resolve("remote/" + name + ".git");
    Files.createDirectories(bare.getParent());
    Git.run(tmp, "clone", "-q", "--bare", source.toString(), bare.toString());
    return bare;
  }

  /**
   * A bare superproject whose {@code .gitmodules} names {@code sub} by the relative url {@code
   * ../sub.git} — the estate's own convention — so init resolves it against the mirror's origin.
   */
  private Path remoteWithSubmodule(String name, Path sub, String path) throws Exception {
    return remoteWithSubmodule(name, sub, path, "../sub.git");
  }

  private Path remoteWithSubmodule(String name, Path sub, String path, String url)
      throws Exception {
    Path source = tmp.resolve("src/" + name);
    Files.createDirectories(source);
    Git.run(source, "init", "-q", "-b", "main");
    Files.writeString(source.resolve("README"), "super\n");
    Git.run(source, "add", "README");
    Git.run(source, "-c", "protocol.file.allow=always", "submodule", "add", "-q", sub.toString(), path);
    Git.run(source, "config", "-f", ".gitmodules", "submodule." + path + ".url", url);
    Git.run(source, "add", ".gitmodules");
    Git.run(source, "commit", "-q", "-m", "with a submodule");
    Path bare = tmp.resolve("remote/" + name + ".git");
    Files.createDirectories(bare.getParent());
    Git.run(tmp, "clone", "-q", "--bare", source.toString(), bare.toString());
    return bare;
  }

  /**
   * A bare superproject with one submodule per name, each its own remote {@code <name>.git} with
   * a file.txt of {@code "<name> content"}, at {@code libs/<name>} by the relative url {@code
   * ../<name>.git}.
   */
  private Path remoteWithSubmodules(String name, String... subs) throws Exception {
    Path source = tmp.resolve("src/" + name);
    Files.createDirectories(source);
    Git.run(source, "init", "-q", "-b", "main");
    Files.writeString(source.resolve("README"), "super\n");
    Git.run(source, "add", "README");
    for (String sub : subs) {
      Path subRemote = remote(sub, sub + " content\n");
      String path = "libs/" + sub;
      Git.run(
          source,
          "-c",
          "protocol.file.allow=always",
          "submodule",
          "add",
          "-q",
          subRemote.toString(),
          path);
      String url = "../" + sub + ".git";
      Git.run(source, "config", "-f", ".gitmodules", "submodule." + path + ".url", url);
    }
    Git.run(source, "add", ".gitmodules");
    Git.run(source, "commit", "-q", "-m", "with submodules");
    Path bare = tmp.resolve("remote/" + name + ".git");
    Files.createDirectories(bare.getParent());
    Git.run(tmp, "clone", "-q", "--bare", source.toString(), bare.toString());
    return bare;
  }

  private static boolean isSubmoduleUpdate(String... argv) {
    return Collections.indexOfSubList(List.of(argv), List.of("submodule", "update")) >= 0;
  }

  /** How many recorded {@code submodule update}s named {@code path}. */
  private long countUpdates(String path) {
    synchronized (commands) {
      return commands.stream()
          .filter(argv -> isSubmoduleUpdate(argv.toArray(String[]::new)))
          .filter(argv -> argv.get(argv.size() - 1).equals(path))
          .count();
    }
  }

  /** The test's own git, with an identity and nothing from the user's config. */
  static final class Git {

    private Git() {}

    static String run(Path dir, String... args) throws Exception {
      List<String> argv = new ArrayList<>(List.of("git", "-C", dir.toString()));
      argv.addAll(List.of(args));
      ProcessBuilder builder = new ProcessBuilder(argv).redirectErrorStream(true);
      Map<String, String> env = builder.environment();
      env.put("GIT_AUTHOR_NAME", "t");
      env.put("GIT_AUTHOR_EMAIL", "t@example.invalid");
      env.put("GIT_COMMITTER_NAME", "t");
      env.put("GIT_COMMITTER_EMAIL", "t@example.invalid");
      Process process = builder.start();
      String output = new String(process.getInputStream().readAllBytes());
      assertTrue(process.waitFor(60, TimeUnit.SECONDS), "git hung");
      assertEquals(0, process.exitValue(), () -> "git " + args[0] + ": " + output);
      return output;
    }

    static String sha(Path repo, String rev) throws Exception {
      return run(repo, "rev-parse", rev).strip();
    }

    /** Commit {@code content} on top of {@code remote}'s main and push it; returns the new sha. */
    static String push(Path tmp, Path remote, String content) throws Exception {
      Path clone = tmp.resolve("pusher-" + System.nanoTime());
      run(tmp, "clone", "-q", remote.toString(), clone.toString());
      Files.writeString(clone.resolve("file.txt"), content);
      run(clone, "add", "file.txt");
      run(clone, "commit", "-q", "-m", content.strip());
      run(clone, "push", "-q", "origin", "HEAD:main");
      return sha(clone, "HEAD");
    }
  }
}
