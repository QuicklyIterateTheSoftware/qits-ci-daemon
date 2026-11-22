package eu.wohlben.qits.cidaemon;

import eu.wohlben.qits.cidaemon.protocol.InitProgress;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import org.jboss.logging.Logger;

/**
 * The sampler behind {@link InitProgress} (qits-2539): while {@link MirrorWorktree} prepares or
 * continues, a thread of this object's own measures, every {@link #DEFAULT_INTERVAL}, how many
 * bytes of unfinished pack data sit in the git directories being written, and hands the listener
 * one {@code (phase, bytes)} snapshot. The phase is set by the preparation as it moves ({@link
 * #enter}); the directories are named by it too ({@link #watch}, {@link #watchModules}).
 *
 * <p><b>Measured on disk, never parsed out of git.</b> Every git that receives a pack — clone,
 * fetch, a submodule's clone — streams it into {@code objects/pack/tmp_pack_*} and renames it into
 * place once it is complete; the receive side's quarantine is {@code objects/incoming-*}. Their
 * sizes are the one signal that is the same for every git version, needs no {@code --progress}
 * (whose output is a terminal animation, and a field for the untrusted checkout's hooks to forge),
 * and sees <em>another</em> container's fetch of the same mirror, which is what {@link
 * InitProgress.Phase#LOCK_WAIT} relies on. The cost is that the number is a snapshot that falls
 * when a pack completes; the host compares snapshots for change, not for growth.
 *
 * <p><b>It lives exactly as long as the preparation.</b> {@link MirrorWorktree} opens it in a
 * try-with-resources around the work, and {@link #close()} stops the thread and waits — bounded —
 * for a tick already running, so no snapshot reaches the listener after the method that made it
 * has returned: an {@code InitProgress} can never follow the {@code Initialized} it led up to. A
 * listener of {@link #NONE} starts no thread at all.
 *
 * <p><b>A file that vanishes mid-walk is skipped</b>, never an error: a pack being renamed into
 * place, a quarantine being migrated, a failed clone being removed for its retry — the directories
 * measured are the ones changing fastest. Nothing here can fail a preparation; the worst outcome of
 * a bad sample is a snapshot that reads 0.
 */
final class SetupProgress implements AutoCloseable {

  private static final Logger LOG = Logger.getLogger(SetupProgress.class);

  /**
   * How often a snapshot is sent: "at most every ~10 s", the {@code Heartbeat}'s cadence. The host
   * waits minutes for a change, so a finer grain buys nothing but frames.
   */
  static final Duration DEFAULT_INTERVAL = Duration.ofSeconds(10);

  /** A listener that wants nothing; the sampler starts no thread for it. */
  static final Consumer<InitProgress> NONE = snapshot -> {};

  /** How long {@link #close()} waits for a tick that is already measuring. */
  private static final long CLOSE_WAIT_SECONDS = 5;

  /** The loose-object fan-out directories, skipped by the walk: never where a pack is written. */
  private static final Pattern LOOSE_FANOUT = Pattern.compile("[0-9a-f]{2}");

  private final Consumer<InitProgress> listener;
  private final ScheduledExecutorService sampler;

  private volatile InitProgress.Phase phase;

  /** Git directories measured by {@code objects/pack/tmp_pack_*} and {@code objects/incoming-*}. */
  private final Set<Path> gitDirs = ConcurrentHashMap.newKeySet();

  /** Roots walked whole for the same files: a worktree's {@code modules/}, nested names and all. */
  private final Set<Path> moduleRoots = ConcurrentHashMap.newKeySet();

  private volatile boolean closed;

  private SetupProgress(Consumer<InitProgress> listener, Duration interval) {
    this.listener = listener;
    if (listener == NONE) {
      this.sampler = null;
      return;
    }
    this.sampler =
        Executors.newSingleThreadScheduledExecutor(
            task -> {
              Thread thread = new Thread(task, "ci-daemon-setup-progress");
              thread.setDaemon(true);
              return thread;
            });
    long millis = Math.max(1, interval.toMillis());
    // The first snapshot after one interval, not at once: a setup that is done within it has
    // nothing to report, and the host is not waiting on it yet.
    sampler.scheduleWithFixedDelay(this::tick, millis, millis, TimeUnit.MILLISECONDS);
  }

  /** Start sampling into {@code listener}, in {@code phase}, measuring {@code gitDir}. */
  static SetupProgress start(
      Consumer<InitProgress> listener,
      Duration interval,
      InitProgress.Phase phase,
      Path gitDir) {
    SetupProgress progress = new SetupProgress(listener == null ? NONE : listener, interval);
    progress.phase = phase;
    progress.watch(gitDir);
    return progress;
  }

  /** The preparation moved on. The next snapshot carries the new phase. */
  void enter(InitProgress.Phase next) {
    phase = next;
  }

  /** Measure {@code gitDir} too — a submodule's mirror being cloned, say. */
  void watch(Path gitDir) {
    if (gitDir != null) {
      gitDirs.add(gitDir);
    }
  }

  /** Stop measuring {@code gitDir}: its clone is done, and what is left there is not this run's. */
  void unwatch(Path gitDir) {
    if (gitDir != null) {
      gitDirs.remove(gitDir);
    }
  }

  /**
   * Walk {@code root} whole for unfinished packs: a worktree's {@code worktrees/<id>/modules/},
   * where every {@code submodule update} clones its gitdir. Walked rather than globbed because a
   * submodule's name may hold slashes, and its gitdir then sits more than one level down.
   */
  void watchModules(Path root) {
    if (root != null) {
      moduleRoots.add(root);
    }
  }

  /** What a tick would send now; also what the tests read. */
  InitProgress snapshot() {
    long bytes = 0;
    for (Path gitDir : List.copyOf(gitDirs)) {
      bytes += pendingBytes(gitDir);
    }
    for (Path root : List.copyOf(moduleRoots)) {
      bytes += walk(root);
    }
    return new InitProgress(phase, bytes);
  }

  private void tick() {
    if (closed) {
      return;
    }
    try {
      InitProgress snapshot = snapshot();
      if (!closed) {
        listener.accept(snapshot);
      }
    } catch (RuntimeException e) {
      // A throwing tick would cancel every later one; a missed snapshot costs nothing.
      LOG.debugf("ci-daemon could not report setup progress: %s", e);
    }
  }

  /**
   * Stop the sampler and wait, bounded, for a tick in flight: after this returns the listener is
   * not called again. Idempotent.
   */
  @Override
  public void close() {
    closed = true;
    if (sampler == null) {
      return;
    }
    sampler.shutdownNow();
    try {
      if (!sampler.awaitTermination(CLOSE_WAIT_SECONDS, TimeUnit.SECONDS)) {
        LOG.warnf("ci-daemon setup-progress sampler did not stop within %d s", CLOSE_WAIT_SECONDS);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * The unfinished pack bytes in one git directory: every {@code objects/pack/tmp_pack_*} and
   * everything under {@code objects/incoming-*}. 0 for a directory that does not exist (yet).
   */
  static long pendingBytes(Path gitDir) {
    Path objects = gitDir.resolve("objects");
    long bytes = 0;
    bytes += sizes(objects.resolve("pack"), "tmp_pack_");
    try (var entries = Files.newDirectoryStream(objects, "incoming-*")) {
      for (Path incoming : entries) {
        bytes += walk(incoming);
      }
    } catch (IOException | RuntimeException e) {
      // No objects/ yet, or it went away mid-listing.
    }
    return bytes;
  }

  /** The sizes of {@code dir}'s regular files whose names start with {@code prefix}. */
  private static long sizes(Path dir, String prefix) {
    long bytes = 0;
    try (var entries = Files.newDirectoryStream(dir, prefix + "*")) {
      for (Path file : entries) {
        bytes += size(file);
      }
    } catch (IOException | RuntimeException e) {
      // Absent, or gone mid-listing: nothing to count.
    }
    return bytes;
  }

  private static long size(Path file) {
    try {
      BasicFileAttributes attributes = Files.readAttributes(file, BasicFileAttributes.class);
      return attributes.isRegularFile() ? attributes.size() : 0;
    } catch (IOException | RuntimeException e) {
      return 0; // renamed into place, or removed, between the listing and the stat
    }
  }

  /**
   * Under {@code root}: every regular file named {@code tmp_pack_*}, and every regular file inside
   * an {@code incoming-*} directory. Loose-object fan-out directories are skipped; a failure to
   * read any entry skips that entry.
   */
  private static long walk(Path root) {
    AtomicLong bytes = new AtomicLong();
    try {
      Files.walkFileTree(
          root,
          new SimpleFileVisitor<>() {
            private int incomingDepth;

            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
              Path name = dir.getFileName();
              Path parent = dir.getParent();
              if (name != null
                  && parent != null
                  && parent.getFileName() != null
                  && parent.getFileName().toString().equals("objects")
                  && LOOSE_FANOUT.matcher(name.toString()).matches()) {
                return FileVisitResult.SKIP_SUBTREE;
              }
              if (name != null && name.toString().startsWith("incoming-")) {
                incomingDepth++;
              }
              return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException e) {
              Path name = dir.getFileName();
              if (name != null && name.toString().startsWith("incoming-")) {
                incomingDepth--;
              }
              return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
              if (attrs.isRegularFile()
                  && (incomingDepth > 0
                      || file.getFileName().toString().startsWith("tmp_pack_"))) {
                bytes.addAndGet(attrs.size());
              }
              return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException e) {
              return FileVisitResult.CONTINUE; // vanished mid-walk
            }
          });
    } catch (IOException | RuntimeException e) {
      // The root itself is gone; nothing to count.
    }
    return bytes.get();
  }
}
