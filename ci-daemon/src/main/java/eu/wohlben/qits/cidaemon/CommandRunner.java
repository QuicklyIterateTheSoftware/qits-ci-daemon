package eu.wohlben.qits.cidaemon;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * A one-shot command invocation seam: runs an argv to completion and returns its exit code plus its
 * combined stdout+stderr. {@link MirrorWorktree} is the only caller; the seam exists so its failure
 * mapping — which is load-bearing, since {@code SHA_GONE} drives the host's commit-gone discard —
 * can be tested without arranging every failure against a real git.
 *
 * <p><b>Combined</b> streams on purpose, unlike {@link StepProcess} which keeps them apart. Git
 * writes its diagnostics to stderr and its progress to stderr as well, so a clone failure whose
 * detail came from stdout alone would report nothing at all. Nobody parses this text: it is the
 * bounded {@code detail} a human reads.
 *
 * <p>A spawn failure — no such binary — surfaces as a nonzero {@link Result} rather than an
 * exception, which is what lets a {@code git --version} probe answer "this image does not satisfy
 * the contract" without a second code path.
 */
@FunctionalInterface
public interface CommandRunner {

  /**
   * How long a forked child's output may still be drained once the child is gone (or killed): a
   * descendant can hold the pipe past its parent's exit, and its output is not worth waiting on.
   */
  long DRAIN_MILLIS = 10_000;

  /** The outcome of one invocation: its process exit code and its combined output. */
  record Result(int exitCode, String output) {
    public boolean ok() {
      return exitCode == 0;
    }
  }

  /** Run {@code argv} in {@code dir} ({@code null} = inherit the daemon's working directory). */
  Result run(File dir, String... argv);

  /**
   * As {@link #run(File, String...)}, with {@code env} laid over the daemon's environment for this
   * child alone. What a {@code Continue} needs (qits-732): the git credential helper the bootstrap
   * wrote answers with {@code $QITS_TOKEN} as git's child sees it, and the daemon's own environment
   * still holds the first run's token, which a process cannot rewrite in itself. A runner that does
   * not fork — a test's scripted one — may ignore it; the default does.
   */
  default Result run(File dir, Map<String, String> env, String... argv) {
    return run(dir, argv);
  }

  /**
   * As {@link #run(File, Map, String...)}, bounded by {@code timeoutSeconds} instead of the
   * runner's own bound. What the mirror's clone and fetch need (qits-2539): a slow target's fetch
   * of a mirror far behind takes many minutes and must be able to outlive the host's total setup
   * cap, while every other git command keeps the runner's shorter bound, so a wedged {@code
   * worktree add} still fails in minutes rather than half an hour. A runner that does not fork — a
   * test's scripted one — may ignore the bound; the default does.
   */
  default Result run(long timeoutSeconds, File dir, Map<String, String> env, String... argv) {
    return run(dir, env, argv);
  }

  /**
   * The production runner: forks {@code argv} with stderr merged into stdout, bounded by {@code
   * timeoutSeconds}. Any spawn, timeout or interrupt failure surfaces as {@code exitCode -1} with
   * the reason as its output, so a caller only ever branches on {@link Result#ok()}.
   */
  static CommandRunner forking(long timeoutSeconds) {
    return new CommandRunner() {
      @Override
      public Result run(File dir, String... argv) {
        return run(dir, Map.of(), argv);
      }

      @Override
      public Result run(File dir, Map<String, String> env, String... argv) {
        return fork(timeoutSeconds, dir, env, argv);
      }

      @Override
      public Result run(long ownTimeoutSeconds, File dir, Map<String, String> env, String... argv) {
        return fork(ownTimeoutSeconds, dir, env, argv);
      }
    };
  }

  /**
   * The child's output is drained on a thread of its own while this one waits on the bound, so the
   * bound holds while git is still writing — qits-2539: reading to the end first and only then
   * waiting meant {@code timeoutSeconds} began at the child's exit, so a fetch that kept trickling
   * (or never finished) was bounded by nothing at all, and only the host's init timeout ever ended
   * it. On the bound or an interrupt the child is killed with its descendants ({@code
   * git-remote-https}, which holds the pipe too), and the output read so far is kept ahead of the
   * reason, so the detail a human reads still says how far it got.
   */
  private static Result fork(long timeoutSeconds, File dir, Map<String, String> env, String... argv) {
    Process process;
    try {
      ProcessBuilder builder =
          new ProcessBuilder(argv)
              .directory(dir != null && dir.isDirectory() ? dir : null)
              .redirectErrorStream(true);
      if (env != null && !env.isEmpty()) {
        builder.environment().putAll(env);
      }
      process = builder.start();
    } catch (Exception e) {
      // Missing binary, or a directory that vanished. Not distinguished from a nonzero exit
      // here — the caller's probe order is what turns "cannot spawn git" into TOOLING_MISSING.
      return new Result(-1, String.valueOf(e.getMessage()));
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Thread reader =
        new Thread(
            () -> {
              try (InputStream in = process.getInputStream()) {
                byte[] buffer = new byte[8192];
                int read;
                while ((read = in.read(buffer)) >= 0) {
                  synchronized (out) {
                    out.write(buffer, 0, read);
                  }
                }
              } catch (IOException e) {
                // The stream closes under us when the child is killed; what was read is kept.
              }
            },
            "ci-daemon-command-output");
    reader.setDaemon(true);
    reader.start();
    try {
      if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
        kill(process, reader);
        return new Result(-1, text(out) + "timed out after " + timeoutSeconds + "s");
      }
      // A child that exited may still have a descendant holding the pipe; its output is not worth
      // waiting on past a bound of its own.
      reader.join(DRAIN_MILLIS);
      return new Result(process.exitValue(), text(out));
    } catch (InterruptedException e) {
      kill(process, reader);
      Thread.currentThread().interrupt();
      return new Result(-1, text(out) + "interrupted");
    } catch (Exception e) {
      return new Result(-1, String.valueOf(e.getMessage()));
    }
  }

  /** Kill the child and its descendants, and give its output a bounded moment to drain. */
  private static void kill(Process process, Thread reader) {
    process.descendants().forEach(ProcessHandle::destroyForcibly);
    process.destroyForcibly();
    try {
      process.waitFor(DRAIN_MILLIS, TimeUnit.MILLISECONDS);
      reader.join(DRAIN_MILLIS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static String text(ByteArrayOutputStream out) {
    synchronized (out) {
      return out.toString(StandardCharsets.UTF_8);
    }
  }
}
