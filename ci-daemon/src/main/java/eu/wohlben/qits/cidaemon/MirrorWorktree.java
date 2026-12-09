package eu.wohlben.qits.cidaemon;

import eu.wohlben.qits.cidaemon.protocol.ContinueFailed;
import eu.wohlben.qits.cidaemon.protocol.InitFailed;
import eu.wohlben.qits.cidaemon.protocol.InitProgress;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.nio.file.LinkOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.jboss.logging.Logger;

/**
 * The run's checkout: a worktree of a warm bare mirror on the target, rather than a clone per step.
 *
 * <pre>
 *   every git below runs as  git [-C dir] -c core.hooksPath=/dev/null -c core.fsmonitor=false …
 *   with GIT_NO_REPLACE_OBJECTS=1 in its environment (qits-3505)
 *   every 10 s until it returns, an InitProgress{phase, bytes} snapshot (qits-2539):
 *   [LOCK_WAIT] flock &lt;cache&gt;/&lt;projectId&gt;/&lt;repoName&gt;.lock, then under it:
 *     an existing mirror is checked (qits-3505): config keys allowlisted, read with
 *         git config --file &lt;mirror&gt;/config --list --name-only; remote.origin.url the run's;
 *         no hook but *.sample; no refs/replace/*; no info/grafts
 *       — any deviation: warn, delete it (its worktrees/ kept aside) and clone it again
 *     [MIRROR_CLONE] git -c http.lowSpeed… clone --mirror (first use, or a discarded one)
 *     | [MIRROR_FETCH] git -c http.lowSpeed… fetch --prune origin (every later one)
 *                    (both bounded by the mirror-sync timeout, 30 min; a stall is not retried)
 *     [WORKTREE] expire locked qits-ci entries older than the bound;
 *                git worktree prune --expire &lt;bound&gt;
 *     git worktree add --lock --reason "qits-ci run &lt;runId&gt; &lt;ISO instant&gt;" --detach
 *         &lt;work&gt;/&lt;runId&gt; &lt;sha&gt;
 *     git submodule init + sync, each url set to the sibling beside the run's origin,
 *         any update mode init copied from .gitmodules unset (they write the mirror's shared
 *         config)
 *   [SUBMODULES] then, for every submodule, at most 8 at once (qits-2310), all waited for:
 *     its own mirror, under its own lock: checked as above, cloned if missing or discarded
 *         (the mirror-sync bound again)
 *     git -c submodule.&lt;name&gt;.url=&lt;sibling&gt; submodule update --init --depth 50
 *         [--reference &lt;its mirror&gt;] -- &lt;path&gt;    (transient failures retried)
 *     the first failure stops the ones not yet started; the running ones finish
 *   on Continue (qits-732), the lease's next run in the same worktree, snapshots again:
 *     [LOCK_WAIT] then under the lock, the mirror checked as above ([MIRROR_CLONE] when it
 *                 is discarded), then [MIRROR_FETCH]:
 *                     git fetch origin +refs/tags/&lt;branch&gt;:refs/tags/&lt;branch&gt;
 *                     | git fetch origin &lt;sha&gt;          (skipped when the mirror has it)
 *     [WORKTREE] git checkout --force --detach &lt;sha&gt;   (no clean: target/ stays warm)
 *   on Close (under the lock again), this run's entry and nothing else:
 *     git worktree unlock; git worktree remove --force   | rm the dir and worktrees/&lt;id&gt;
 * </pre>
 *
 * <p><b>Why every worktree is locked (qits-1541).</b> Every ci-slot container on a target has a
 * {@code /work} of its own and shares {@code /cache/git}, so from inside one container another
 * run's worktree directory does not exist — and to {@code git worktree prune} a worktree whose
 * directory is missing is a dead one. An unconditional prune before the add therefore deleted every
 * other live run's {@code worktrees/<id>}, and with it the submodule gitdirs under its {@code
 * modules/}: six runs started together on one target all died at the submodule clone. The flock
 * never helped, because it serialises the commands, not the judgement. A locked worktree is one
 * prune never touches, so the lock is taken by the {@code add} itself — there is no add-then-lock
 * window for another container's prune to land in — and given up only by this run's own Close.
 *
 * <p><b>Why an expiry, and why prune stays.</b> A container killed before its Close leaves a locked
 * entry nothing will ever unlock. The lock's reason carries the moment it was taken, so the next
 * run on the mirror takes away a qits-ci entry older than {@code staleAfter} — a bound set far past
 * the longest lease, because removing a live entry breaks that run outright, while leaking a dead
 * one costs a few kilobytes for a day. A lock without a qits-ci reason has no age to judge and is
 * never touched. {@code git worktree prune --expire <bound>} stays beside it for the unlocked
 * entries a daemon from before this change leaves behind: they are live for a while too, and the
 * same bound keeps prune from judging one before it could possibly be dead.
 *
 * <p><b>Submodule urls.</b> The estate's {@code .gitmodules} name the public GitHub address, and a
 * lease must fetch from the platform's git host it was handed, as the java-service release step's
 * own {@code git -c submodule.$name.url=$origin_parent/$name submodule update} did before this
 * class recursed. So each submodule's url is the repository of the same last path segment beside
 * {@link #repositoryUrl}, written into the shared config under the lock (what a step's own {@code
 * git submodule} later reads) and passed again with {@code -c} on the update, which runs outside
 * the lock where another run's {@code sync} could rewrite the shared value in between.
 *
 * <p><b>Why a mirror.</b> A CI lease runs every step of a run in one container on a target that
 * keeps {@code /cache/git} between leases, so the second run of a repository pays a fetch of the
 * delta instead of a clone, and a step's checkout is a worktree of objects already on disk. A bare
 * {@code --mirror} rather than a normal clone because it carries every ref the git host has, so any
 * sha the host may name — a branch tip, a sha a few pushes behind it, a tag — is there after one
 * fetch, with no depth to guess (the old per-step clone was 50 deep for exactly that reason).
 *
 * <p><b>Why the lock covers the worktree add too.</b> Two leases of the same repository on one
 * target share the mirror. A fetch running while another run's {@code worktree prune} or {@code
 * worktree add} rewrites {@code worktrees/} is the race; one lock around all of it is what makes the
 * mirror single-writer. The submodule clones run outside it — they are the slow part, and they write
 * only into this worktree's own {@code worktrees/<id>/modules/}, which the worktree's lock protects
 * like the rest of the entry; what they share is a read of the submodule's mirror through {@code
 * objects/info/alternates}, which nothing here ever deletes — and a submodule's own mirror is
 * created under its own lock, never while the parent's is held, so the two locks are never taken in
 * opposite orders.
 *
 * <p><b>Why the submodules run side by side (qits-2310).</b> Each one is a few round trips to the
 * git host — a fetch into its mirror's clone when that is missing, then the update's own fetch —
 * and the wrapper has 52 of them: one after another they took 36–62 s, which with the parent's
 * fetch overran qits-ci-service's 120 s init timeout. They are independent of one another — each
 * writes its own {@code modules/<name>} and its own path, and reads its own mirror — so {@link
 * #SUBMODULE_PARALLELISM} of them run at once on a pool that lives only as long as {@link
 * #prepare()}. What they do share is the mirror's config, which {@code --init} reads and git locks
 * with a {@code config.lock} it fails on rather than waits for; that failure is retried like a
 * 5xx. A failed submodule stops the ones not yet started and waits for the running ones, so the
 * run fails with the first broken submodule's path and no git child outlives the preparation.
 *
 * <p><b>Why progress (qits-2539).</b> qits-ci gave a lease a flat 120 s from dial to {@code
 * Initialized} and heard only a content-free heartbeat meanwhile. On a slow-link target a mirror
 * 233 MiB behind needs about thirteen minutes of fetch — even a fast link took 111 s for it — so
 * the host ended the lease, the container died, the fetch's half-written {@code tmp_pack} was
 * discarded, and every retry started from zero: the run could never converge. So the setup now
 * reports where it is ({@link InitProgress}): a phase set as this class moves, and the bytes of
 * unfinished pack under the mirror being written, measured on disk by {@link SetupProgress} rather
 * than parsed from git — which also sees another container's fetch of the same mirror while this
 * one waits for its lock. The host keeps waiting while snapshots change, up to a total cap of half
 * an hour, and so the mirror's network commands run under a bound of that length ({@link
 * #mirrorSyncTimeoutSeconds}) instead of the 10 minutes every other git command keeps, with curl's
 * low-speed abort ({@link #LOW_SPEED_LIMIT_BYTES}) so that a link that stops moving ends the run in
 * five minutes, not thirty. The listener is handed in by {@link DaemonMain}, which alone decides
 * whether a snapshot goes on the wire; this class only reports.
 *
 * <p><b>Why the daemon's git trusts nothing in the mirror (qits-3505).</b> A step's script shares
 * {@code /cache/git} read-write with this daemon and runs as the same user, so a previous lease —
 * of any repository on the target — can write into a mirror: a {@code hooks/post-checkout} or
 * {@code hooks/reference-transaction}, a {@code core.fsmonitor}, a {@code
 * submodule.<name>.update=!cmd}, an {@code include.path}, a {@code credential.helper}, a {@code
 * url.*.insteadOf}. Every one of them would then run, or redirect, inside the next lease's
 * daemon git — the one whose environment carries that lease's {@code QITS_TOKEN}. And a planted
 * {@code refs/replace/<sha>} makes {@code checkout <sha>} silently check out another tree while
 * {@code HEAD} still prints {@code <sha>}. Two layers answer it. The ones git would execute with no
 * configuration at all — hooks, and the fsmonitor a config names — are switched off on the command
 * line of every git this class runs ({@link #ISOLATION}), and replace refs are ignored through the
 * environment ({@link #ISOLATION_ENV}); that lives in {@link #git} and {@link #networkGit} so no
 * call site can forget it. Everything else is configuration, and configuration cannot be switched
 * off key by key, so an existing mirror is trusted only if its config holds nothing but what {@code
 * clone --mirror} and {@code submodule init}/{@code sync} themselves write ({@link #tampering}).
 * Anything else is not repaired but discarded and cloned again: a repair would have to know every
 * vector, an allowlist only has to know what git writes. Its {@code worktrees/} is carried across
 * the re-clone, because the other live runs on the target — and on a {@code Continue}, this run —
 * hang off it (qits-1541's reason, again). The check reads the config with {@code --file}, never
 * git's own lookup, which would follow the very {@code include.path} it is looking for. What it
 * cannot close is the window between the check and a later command, since a step's script never
 * takes the lock; the command-line layer is what holds inside that window.
 *
 * <p><b>Credentials</b> are the bootstrap's, exactly as for the old clone: the bootstrap writes a git
 * credential helper that answers with {@code $QITS_TOKEN}, and every git invocation here inherits
 * it. Nothing in this class reads the token: after a {@code Continue} the new run's {@code
 * QITS_TOKEN} reaches the helper as an environment entry laid over git's child, never as an argv.
 *
 * <p><b>The failure mapping</b> drives host behaviour, not just a log line: no usable {@code git} ⇒
 * {@link InitFailed.Reason#TOOLING_MISSING}; the mirror could not be cloned or fetched, or the
 * worktree or a submodule could not be made ⇒ {@link InitFailed.Reason#CLONE_FAILED}; <b>the
 * mirror is current but the sha is not in it ⇒ {@link InitFailed.Reason#SHA_GONE}</b>, the
 * force-push backstop qits-ci answers by re-reading its config source and discarding the run.
 */
public final class MirrorWorktree implements DaemonMain.Worktree {

  private static final Logger LOG = Logger.getLogger(MirrorWorktree.class);

  /** A submodule's checkout depth, as the dossier names it. */
  static final int SUBMODULE_DEPTH = 50;

  /**
   * How many submodules are made at once (qits-2310). The wrapper has 52, and one after another
   * their round trips to the git host took 36–62 s, past qits-ci-service's 120 s init timeout once
   * the parent mirror's own fetch was added; eight at a time took 18–27 s on a quiet host. Bounded
   * rather than one thread each because every one is a git process and a connection to the one
   * git host, and the slot shares its target with other leases.
   */
  static final int SUBMODULE_PARALLELISM = 8;

  /**
   * qits-1253, kept from the clone this replaced: a git host that answers with a transient
   * condition — a 503, a dropped connection — is tried again, twice, rather than failing the run.
   */
  static final List<Duration> DEFAULT_RETRY_DELAYS =
      List.of(Duration.ofSeconds(2), Duration.ofSeconds(5));

  private static final List<Pattern> TRANSIENT_FAILURES =
      List.of(
          Pattern.compile("The requested URL returned error: 5\\d\\d", Pattern.CASE_INSENSITIVE),
          Pattern.compile("Could not resolve host", Pattern.CASE_INSENSITIVE),
          Pattern.compile("Connection refused", Pattern.CASE_INSENSITIVE),
          Pattern.compile("Connection reset", Pattern.CASE_INSENSITIVE),
          Pattern.compile("Connection timed out", Pattern.CASE_INSENSITIVE),
          Pattern.compile("Operation timed out", Pattern.CASE_INSENSITIVE),
          Pattern.compile("early EOF", Pattern.CASE_INSENSITIVE),
          Pattern.compile("RPC failed", Pattern.CASE_INSENSITIVE),
          Pattern.compile("unexpected disconnect", Pattern.CASE_INSENSITIVE),
          // qits-2310: git fails rather than waits on a held config.lock, and the submodule
          // updates now run side by side with each other and with other runs' init and sync on
          // the mirror's shared config.
          Pattern.compile("could not lock config file", Pattern.CASE_INSENSITIVE));

  /**
   * How long the mirror's clone or fetch may run (qits-2539), against {@code
   * qits.ci.git-timeout-seconds} for every other git command: half an hour, the host's total cap on
   * a setup that keeps reporting progress, so it is the host that decides when a slow fetch has had
   * enough rather than this bound cutting it off first. A stall does not wait this long — see
   * {@link #LOW_SPEED_TIME_SECONDS}.
   */
  static final long DEFAULT_MIRROR_SYNC_TIMEOUT_SECONDS = Duration.ofMinutes(30).toSeconds();

  /**
   * Stall detection on every git command that talks to the git host for a mirror (qits-2539):
   * {@code -c http.lowSpeedLimit=1000 -c http.lowSpeedTime=300}, so curl gives up on a transfer
   * that moved under 1000 B/s for five minutes. Five minutes and not less, because the git host
   * (JGit) spends 50–60 s preparing a large pack before its first byte reaches a non-tty client —
   * "nothing for a minute" is the normal start of a big fetch, and a bound near it would abort the
   * very fetches the long timeout exists for.
   */
  static final int LOW_SPEED_LIMIT_BYTES = 1000;

  /** See {@link #LOW_SPEED_LIMIT_BYTES}. */
  static final int LOW_SPEED_TIME_SECONDS = 300;

  /**
   * What curl says when the low-speed bound fires — "Operation too slow. Less than 1000 bytes/sec
   * transferred the last 300 seconds", as git reports it after {@code fatal: unable to access
   * '<url>': } or {@code error: RPC failed; curl 28 }. Checked before {@link #TRANSIENT_FAILURES}
   * (whose "RPC failed" and "early EOF" the same failure also prints) and never retried: a transfer
   * that stalled for five minutes is a link or a git host in trouble, and two more attempts would
   * triple the wait before the run hears about it.
   */
  private static final Pattern STALLED =
      Pattern.compile(
          "Operation too slow|Less than \\d+ bytes/sec transferred", Pattern.CASE_INSENSITIVE);

  /** The {@code detail} budget, matching a step chunk's; the tail is kept. */
  static final int DETAIL_MAX_CHARS = 8192;

  /**
   * What a commit id can look like — validated because it crosses from the environment into an
   * argv, and a value that cannot name a commit must not reach git as something it might read as an
   * option.
   */
  private static final Pattern COMMIT_ID = Pattern.compile("[0-9a-fA-F]{7,64}");

  /**
   * One path segment of a cache or work path: the project id, a repository name, the run id. They
   * arrive from the environment and from a checkout's {@code .gitmodules} (untrusted), and become
   * directories, so a {@code ..}, a slash or a leading dot or dash is refused at this boundary.
   */
  private static final Pattern SEGMENT = Pattern.compile("[A-Za-z0-9_][A-Za-z0-9._-]{0,127}");

  /**
   * What a {@code Continue}'s branch — a version tag — may look like before it is spliced into a
   * refspec: it arrives over the socket and becomes an argv element, so a leading dash, a colon, a
   * {@code ..} or anything else git's ref grammar or option parser would read is refused. A name
   * that does not match is not an error; the sha is fetched directly instead.
   */
  private static final Pattern TAG_NAME = Pattern.compile("[A-Za-z0-9_][A-Za-z0-9._/-]{0,254}");

  /**
   * How old a qits-ci lock may grow before the next run on the mirror judges its run dead: a day,
   * against a lease that is a handful of steps of at most an hour each.
   */
  static final Duration DEFAULT_STALE_AFTER = Duration.ofHours(24);

  /** The lock reason's prefix; what marks an entry as this daemon's to expire. */
  static final String LOCK_REASON_PREFIX = "qits-ci run ";

  private static final Pattern LOCK_REASON =
      Pattern.compile("qits-ci run (\\S+) (\\S+)\\s*");

  /** The project directory of an id-addressed run, whose (projectId, repoName) pair is empty. */
  static final String ID_ADDRESSED = "_by-id";

  /**
   * Before the subcommand of every git this class runs (qits-3505): no hook and no fsmonitor,
   * whatever the mirror's config or {@code hooks/} say. {@code /dev/null} as the hooks directory
   * because git then finds no hook of any name in it; {@code core.fsmonitor=false} because a
   * command there is run by every index-reading command — the checkout, the worktree add.
   * Command-line {@code -c} reaches git's own children (the submodule update's clone) through
   * {@code GIT_CONFIG_PARAMETERS}, and overrides the files, which is the whole point.
   */
  static final List<String> ISOLATION =
      List.of("-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false");

  /**
   * In the environment of every git this class runs (qits-3505): a planted {@code
   * refs/replace/<sha>} would otherwise make {@code checkout <sha>} write another commit's tree
   * under {@code <sha>}'s name. The environment rather than {@code --no-replace-objects} because it
   * reaches git's children too, and because it is one place, not one per subcommand.
   */
  static final Map<String, String> ISOLATION_ENV = Map.of("GIT_NO_REPLACE_OBJECTS", "1");

  /**
   * The only keys a trusted mirror's config may hold (qits-3505), besides {@code
   * submodule.<name>.url} and {@code submodule.<name>.active}: what {@code clone --mirror} writes
   * (git 2.39 on Linux: the first three {@code core} keys and the three {@code remote.origin} ones;
   * {@code core.logallrefupdates} is what it writes for a non-bare clone and names no command). Not
   * {@code core.ignorecase} or {@code core.precomposeunicode}: git writes those only on a
   * case-insensitive or macOS filesystem, never on a target's {@code /cache}. Not {@code
   * submodule.<name>.update}, which {@code submodule init} copies from {@code .gitmodules} but
   * which can be {@code !command} — this class unsets the copy instead.
   */
  private static final Set<String> MIRROR_CONFIG_KEYS =
      Set.of(
          "core.repositoryformatversion",
          "core.filemode",
          "core.bare",
          "core.logallrefupdates",
          "remote.origin.url",
          "remote.origin.fetch",
          "remote.origin.mirror");

  private final Path cacheRoot;
  private final Path workRoot;
  private final String repositoryUrl;
  private final String projectId;
  private final String repoName;
  private final String repoId;
  private final String runId;
  private final String sha;
  private final CommandRunner runner;
  private final List<Duration> retryDelays;
  private final Duration staleAfter;
  private final long mirrorSyncTimeoutSeconds;
  private final Duration progressInterval;

  private volatile String shell = "sh";
  private volatile boolean processGroups;

  /** Set once {@code worktree add} succeeded: what {@link #remove()} has to undo. */
  private volatile Path worktree;

  /** The run's own {@code <mirror>/worktrees/<id>}, read back from the worktree's {@code .git}. */
  private volatile Path adminDir;

  private volatile Path mirror;

  /**
   * @param cacheRoot {@code /cache/git} in a lease; the bare mirrors and their lock files
   * @param workRoot {@code /work} in a lease; the run's worktree is {@code <workRoot>/<runId>}
   * @param projectId with {@code repoName}, names the mirror; both blank on an id-addressed run,
   *     which falls back to {@code <cacheRoot>/_by-id/<repoId>.git}
   * @param staleAfter how old another run's locked entry on the mirror must be before this run
   *     takes it away as the leftover of a container that died without a Close
   */
  public MirrorWorktree(
      Path cacheRoot,
      Path workRoot,
      String repositoryUrl,
      String projectId,
      String repoName,
      String repoId,
      String runId,
      String sha,
      CommandRunner runner,
      List<Duration> retryDelays,
      Duration staleAfter) {
    this(
        cacheRoot,
        workRoot,
        repositoryUrl,
        projectId,
        repoName,
        repoId,
        runId,
        sha,
        runner,
        retryDelays,
        staleAfter,
        DEFAULT_MIRROR_SYNC_TIMEOUT_SECONDS,
        SetupProgress.DEFAULT_INTERVAL);
  }

  /**
   * @param mirrorSyncTimeoutSeconds the bound on the mirror's clone and fetch alone (qits-2539);
   *     every other git command keeps {@code runner}'s own
   * @param progressInterval how often {@link InitProgress} snapshots are taken while preparing
   */
  public MirrorWorktree(
      Path cacheRoot,
      Path workRoot,
      String repositoryUrl,
      String projectId,
      String repoName,
      String repoId,
      String runId,
      String sha,
      CommandRunner runner,
      List<Duration> retryDelays,
      Duration staleAfter,
      long mirrorSyncTimeoutSeconds,
      Duration progressInterval) {
    this.mirrorSyncTimeoutSeconds = mirrorSyncTimeoutSeconds;
    this.progressInterval = progressInterval;
    this.cacheRoot = cacheRoot;
    this.workRoot = workRoot;
    this.repositoryUrl = repositoryUrl;
    this.projectId = projectId;
    this.repoName = repoName;
    this.repoId = repoId;
    this.runId = runId;
    this.sha = sha;
    this.runner = runner;
    this.retryDelays = List.copyOf(retryDelays);
    this.staleAfter = staleAfter;
  }

  /**
   * The outcome of {@link #prepare()}: ready, or a reason the host branches on plus bounded human
   * detail.
   */
  public record Preparation(InitFailed.Reason failure, String detail) {

    public static final Preparation READY = new Preparation(null, null);

    public boolean ready() {
      return failure == null;
    }
  }

  /** The outcome of {@link #continueAt}: done, or a reason the host branches on plus detail. */
  public record Continuation(ContinueFailed.Reason failure, String detail) {

    public static final Continuation DONE = new Continuation(null, null);

    public boolean done() {
      return failure == null;
    }
  }

  /** {@link #prepare(Consumer)} with nobody listening for progress. */
  public Preparation prepare() {
    return prepare(SetupProgress.NONE);
  }

  /**
   * Make the worktree, or report why not, handing {@code progress} an {@link InitProgress}
   * snapshot every {@link #progressInterval} while it works — and none after it returns. Never
   * throws.
   */
  @Override
  public Preparation prepare(Consumer<InitProgress> progress) {
    long started = System.nanoTime();
    Preparation tooling = probeTooling();
    if (tooling != null) {
      return tooling;
    }
    if (sha == null || !COMMIT_ID.matcher(sha).matches()) {
      // SHA_GONE rather than a new reason: to the host a sha that cannot name a commit is one that
      // no longer exists, and its answer to SHA_GONE re-reads its config source before discarding.
      return new Preparation(
          InitFailed.Reason.SHA_GONE, "QITS_CI_SHA is not a commit id: " + tail(sha));
    }
    if (!segment(runId)) {
      return new Preparation(
          InitFailed.Reason.CLONE_FAILED, "QITS_CI_RUN_ID cannot name a directory: " + tail(runId));
    }
    String[] coordinates = mirrorCoordinates(projectId, repoName, repoId);
    if (coordinates == null) {
      return new Preparation(
          InitFailed.Reason.CLONE_FAILED,
          "no mirror coordinates: QITS_CI_PROJECT_ID/QITS_CI_REPO_NAME and QITS_CI_REPO_ID are"
              + " blank or not path segments");
    }
    Path projectDir = cacheRoot.resolve(coordinates[0]);
    Path mirrorDir = projectDir.resolve(coordinates[1] + ".git");
    Path target = workRoot.resolve(runId);
    mirror = mirrorDir;
    // LOCK_WAIT measures the mirror itself: whoever holds its lock is normally fetching it, and the
    // pack they are writing is on this same volume — waiting behind a moving fetch is progress.
    try (SetupProgress sampler =
        SetupProgress.start(
            progress, progressInterval, InitProgress.Phase.LOCK_WAIT, mirrorDir)) {
      return prepare(sampler, projectDir, mirrorDir, coordinates[1], target, started);
    }
  }

  private Preparation prepare(
      SetupProgress progress,
      Path projectDir,
      Path mirrorDir,
      String mirrorName,
      Path target,
      long started) {
    List<Submodule> submodules;
    try (GitLock lock = GitLock.acquire(projectDir.resolve(mirrorName + ".lock"))) {
      CommandRunner.Result synced = syncMirror(mirrorDir, repositoryUrl, progress);
      if (!synced.ok()) {
        return new Preparation(InitFailed.Reason.CLONE_FAILED, failureDetail(synced.output()));
      }
      progress.enter(InitProgress.Phase.WORKTREE);
      Instant now = Instant.now();
      expireStaleEntries(mirrorDir, now);
      // Never a bare prune: see the class comment. Locked entries are skipped by prune whatever the
      // expiry; the expiry is for the unlocked ones a daemon from before qits-1541 leaves.
      git(mirrorDir, "worktree", "prune", "--expire", staleAfter.toSeconds() + ".seconds.ago");
      Path ownAdmin = mirrorDir.resolve("worktrees").resolve(runId);
      if (Files.exists(target) || Files.exists(ownAdmin)) {
        // A daemon restarted in the same container, or this run id's entry from an earlier attempt:
        // what is there is not ours to keep, and `worktree add` refuses a non-empty directory. The
        // run id is unique to this run, so the entry it names is this run's and nobody else's.
        removeOwnEntry(mirrorDir, target, adminDirOf(mirrorDir, target));
      }
      CommandRunner.Result present = git(mirrorDir, "cat-file", "-e", sha + "^{commit}");
      if (!present.ok()) {
        return new Preparation(
            InitFailed.Reason.SHA_GONE,
            tail("the mirror, fetched just now, has no commit " + sha + ". " + present.output()));
      }
      Files.createDirectories(workRoot);
      String reason = LOCK_REASON_PREFIX + runId + " " + now;
      CommandRunner.Result added =
          git(
              mirrorDir,
              "worktree",
              "add",
              "--lock",
              "--reason",
              reason,
              "--detach",
              target.toString(),
              sha);
      boolean reasonRecorded = added.ok();
      if (!added.ok() && rejectsReason(added.output())) {
        // git before 2.31 knows `add --lock` but not `--reason`. The lock is still taken by the add
        // itself; the reason, which is what lets a later run judge its age, is written after.
        added = git(mirrorDir, "worktree", "add", "--lock", "--detach", target.toString(), sha);
      }
      if (!added.ok()) {
        return new Preparation(InitFailed.Reason.CLONE_FAILED, tail(added.output()));
      }
      worktree = target;
      adminDir = adminDirOf(mirrorDir, target);
      if (!reasonRecorded) {
        Files.writeString(adminDir.resolve("locked"), reason + "\n");
      }
      submodules = new ArrayList<>();
      if (Files.exists(target.resolve(".gitmodules"))) {
        // init resolves each relative url against the mirror's origin and writes it, with `active`,
        // into the config every worktree of this mirror shares — hence under the lock. sync then
        // corrects a url a previous run wrote from an older .gitmodules.
        CommandRunner.Result init = git(target, "submodule", "init");
        CommandRunner.Result sync = init.ok() ? git(target, "submodule", "sync", "--quiet") : init;
        if (!sync.ok()) {
          return new Preparation(InitFailed.Reason.CLONE_FAILED, tail(sync.output()));
        }
        unsetUpdateModes(target);
        submodules = new ArrayList<>();
        for (Submodule found : submodules(target)) {
          String sibling =
              configKeyName(found.name()) ? siblingUrl(repositoryUrl, found.url()) : null;
          if (sibling == null) {
            LOG.warnf(
                "ci-daemon: submodule %s has no sibling beside the run's origin; using %s",
                found.path(), found.url());
            submodules.add(found);
            continue;
          }
          CommandRunner.Result set =
              git(target, "config", "submodule." + found.name() + ".url", sibling);
          if (!set.ok()) {
            return new Preparation(InitFailed.Reason.CLONE_FAILED, tail(set.output()));
          }
          submodules.add(new Submodule(found.name(), found.path(), sibling));
        }
      }
    } catch (IOException e) {
      return new Preparation(
          InitFailed.Reason.CLONE_FAILED, tail("the mirror could not be locked or written: " + e));
    }

    long submodulesStarted = System.nanoTime();
    progress.enter(InitProgress.Phase.SUBMODULES);
    // Each `submodule update` clones its gitdir under this worktree's own admin modules/.
    Path admin = adminDir;
    if (admin != null) {
      progress.watchModules(admin.resolve("modules"));
    }
    Preparation updated = updateSubmodules(projectDir, target, submodules, progress);
    if (updated != null) {
      return updated;
    }
    long finished = System.nanoTime();
    LOG.infof(
        "ci-daemon worktree ready: %d submodules in %.1f s, init %.1f s",
        submodules.size(), seconds(finished - submodulesStarted), seconds(finished - started));
    return Preparation.READY;
  }

  private static double seconds(long nanos) {
    return nanos / 1_000_000_000.0;
  }

  /**
   * Every submodule's mirror and {@code submodule update}, {@link #SUBMODULE_PARALLELISM} at a
   * time; null when all of them succeeded, the failure to report otherwise.
   *
   * <p><b>Nothing is interrupted.</b> An interrupt makes {@link CommandRunner#forking} kill its
   * git, but a pool torn down with {@code shutdownNow} returns without waiting for those kills to
   * land, so its git children could still be writing into this worktree after {@link #prepare()}
   * returned — and a submodule killed halfway leaves a gitdir the next attempt has to untangle. A
   * failure instead stops further submodules from <em>starting</em> and waits for the ones already
   * running, each bounded by the runner's own timeout, so no git child outlives {@link
   * #prepare()}; an interrupt of the preparing thread does the same and is re-asserted on the way
   * out.
   *
   * <p>The failure reported is the first in {@code .gitmodules} order among those that ran, not
   * whichever finished first, so the same broken submodule gives the same detail from one run to
   * the next.
   */
  private Preparation updateSubmodules(
      Path projectDir, Path target, List<Submodule> submodules, SetupProgress progress) {
    if (submodules.isEmpty()) {
      return null;
    }
    AtomicBoolean failed = new AtomicBoolean();
    AtomicInteger threads = new AtomicInteger();
    ExecutorService pool =
        Executors.newFixedThreadPool(
            Math.min(SUBMODULE_PARALLELISM, submodules.size()),
            task -> {
              Thread thread =
                  new Thread(task, "ci-daemon-submodule-" + threads.incrementAndGet());
              thread.setDaemon(true);
              return thread;
            });
    List<Future<CommandRunner.Result>> futures = new ArrayList<>();
    boolean interrupted = false;
    try {
      for (Submodule submodule : submodules) {
        futures.add(
            pool.submit(
                () -> {
                  if (failed.get()) {
                    return null; // another submodule failed: this one never starts
                  }
                  CommandRunner.Result result;
                  try {
                    result = updateSubmodule(projectDir, target, submodule, progress);
                  } catch (RuntimeException e) {
                    result = new CommandRunner.Result(-1, String.valueOf(e));
                  }
                  if (!result.ok()) {
                    failed.set(true);
                  }
                  return result;
                }));
      }
    } finally {
      pool.shutdown();
      // Queued submodules see `failed` (or the shutdown) and return at once; running ones are
      // waited out, whatever happens to this thread meanwhile.
      while (true) {
        try {
          if (pool.awaitTermination(1, TimeUnit.MINUTES)) {
            break;
          }
        } catch (InterruptedException e) {
          interrupted = true;
          failed.set(true);
        }
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
    for (int i = 0; i < futures.size(); i++) {
      CommandRunner.Result result = finished(futures.get(i));
      if (result != null && !result.ok()) {
        return new Preparation(
            InitFailed.Reason.CLONE_FAILED,
            tail("submodule " + submodules.get(i).path() + ": " + result.output()));
      }
    }
    if (interrupted) {
      return new Preparation(
          InitFailed.Reason.CLONE_FAILED, "interrupted while updating the submodules");
    }
    return null;
  }

  /** A terminated pool's result for one submodule; null when it never started. */
  private static CommandRunner.Result finished(Future<CommandRunner.Result> future) {
    try {
      return future.get(0, TimeUnit.SECONDS);
    } catch (ExecutionException e) {
      return new CommandRunner.Result(-1, String.valueOf(e.getCause()));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    } catch (TimeoutException | CancellationException e) {
      return null;
    }
  }

  /**
   * One submodule: its mirror for {@code --reference}, then its {@code submodule update}. Runs on
   * the submodule pool, so it touches no field this class writes after {@link #prepare()}'s locked
   * phase, and {@link #runner} is called from several threads at once — the production runner
   * keeps no state between calls, each fork being its own {@code ProcessBuilder}.
   */
  private CommandRunner.Result updateSubmodule(
      Path projectDir, Path target, Submodule submodule, SetupProgress progress) {
    Path reference = referenceMirror(projectDir, submodule, progress);
    List<String> argv = new ArrayList<>();
    if (submodule.url() != null && configKeyName(submodule.name())) {
      argv.add("-c");
      argv.add("submodule." + submodule.name() + ".url=" + submodule.url());
    }
    argv.addAll(List.of("submodule", "update", "--init", "--depth"));
    argv.add(String.valueOf(SUBMODULE_DEPTH));
    if (reference != null) {
      argv.add("--reference");
      argv.add(reference.toString());
    }
    argv.add("--");
    argv.add(submodule.path());
    String[] args = argv.toArray(String[]::new);
    // No partial clone to clear before a retry. The contested config is the mirror's shared one,
    // which the --init step reads (and writes only for a submodule init has not already set up)
    // before any clone starts, so a lock failure there leaves nothing on disk; a clone cut off by
    // a 5xx removes its own gitdir and work tree on the way out, as `git clone` always does; and a
    // gitdir that did survive under modules/ is complete, which the retry reconnects rather than
    // refusing. Clearing it ourselves would mean joining the untrusted name onto worktrees/<id>/
    // modules/ — a path this class would rather never build.
    return withRetry(() -> git(target, args), null);
  }

  /**
   * Move the existing worktree to the lease's next run (qits-732): fetch {@code refs/tags/<branch>}
   * into the mirror — or the sha itself when the tag cannot be fetched — under the mirror's lock,
   * then {@code git checkout --force --detach <sha>} in the same directory. Never throws.
   *
   * <p><b>No {@code git clean}, on purpose.</b> Untracked and ignored files — {@code target/},
   * {@code node_modules/}, whatever the first run built — survive the move; that warm tree is what
   * sharing the lease between a release request's two runs is for, and the second run's commit is
   * the first's plus a version bump. {@code --force} only discards changes to tracked files, which a
   * build that edits its own sources leaves behind and the new commit must not inherit.
   *
   * <p>{@code env} is laid over every git child here: it carries the new run's {@code QITS_TOKEN},
   * which the bootstrap's credential helper answers with. The directory does not move — it is still
   * {@code <workRoot>/<first runId>}, locked under the first run's reason, and removed by the Close
   * as before. Submodules are not updated: the tag is the fold it was cut from plus a version
   * commit, which moves no gitlink.
   *
   * <p>{@code progress} hears {@link InitProgress} snapshots as {@link #prepare(Consumer)}'s does —
   * {@link InitProgress.Phase#LOCK_WAIT}, {@link InitProgress.Phase#MIRROR_FETCH}, then {@link
   * InitProgress.Phase#WORKTREE} for the checkout — because the re-fetch is the same kind of wait
   * on the same mirror, and the host holds the Continue on the same evidence.
   */
  @Override
  public Continuation continueAt(
      String branch, String sha, Map<String, String> env, Consumer<InitProgress> progress) {
    Path mirrorDir = mirror;
    try (SetupProgress sampler =
        SetupProgress.start(progress, progressInterval, InitProgress.Phase.LOCK_WAIT, mirrorDir)) {
      return continueAt(branch, sha, env, sampler);
    }
  }

  /** {@link #continueAt(String, String, Map, Consumer)} with nobody listening for progress. */
  public Continuation continueAt(String branch, String sha, Map<String, String> env) {
    return continueAt(branch, sha, env, SetupProgress.NONE);
  }

  private Continuation continueAt(
      String branch, String sha, Map<String, String> env, SetupProgress progress) {
    Path target = worktree;
    Path mirrorDir = mirror;
    if (target == null || mirrorDir == null) {
      return new Continuation(
          ContinueFailed.Reason.CHECKOUT_FAILED, "there is no worktree to move: it was never made");
    }
    if (sha == null || !COMMIT_ID.matcher(sha).matches()) {
      // Crosses from the socket into an argv; see COMMIT_ID.
      return new Continuation(
          ContinueFailed.Reason.FETCH_FAILED, "the Continue's sha is not a commit id: " + tail(sha));
    }
    Map<String, String> gitEnv = env == null ? Map.of() : env;
    try (GitLock lock = GitLock.acquire(mirrorDir.resolveSibling(lockName(mirrorDir)))) {
      // qits-3505: the first run's own steps had the mirror for as long as they ran, so "the sha
      // is already there" is believed only of a mirror that passes the check; one that does not
      // is cloned again from the origin, with the new run's token.
      if (!trusted(mirrorDir, repositoryUrl)) {
        CommandRunner.Result cloned = cloneMirror(mirrorDir, repositoryUrl, gitEnv, progress);
        if (!cloned.ok()) {
          return new Continuation(
              ContinueFailed.Reason.FETCH_FAILED,
              tail("the mirror could not be cloned again. " + failureDetail(cloned.output())));
        }
      }
      progress.enter(InitProgress.Phase.MIRROR_FETCH);
      if (!hasCommit(mirrorDir, sha)) {
        StringBuilder said = new StringBuilder();
        if (branch != null && TAG_NAME.matcher(branch).matches() && !branch.contains("..")
            && !branch.endsWith("/") && !branch.endsWith(".lock")) {
          String ref = "refs/tags/" + branch;
          CommandRunner.Result byTag =
              withRetry(
                  () -> networkGit(gitEnv, mirrorDir, "fetch", "origin", "+" + ref + ":" + ref),
                  null);
          if (!byTag.ok()) {
            said.append(failureDetail(byTag.output()));
          }
        }
        if (!hasCommit(mirrorDir, sha)) {
          CommandRunner.Result bySha =
              withRetry(() -> networkGit(gitEnv, mirrorDir, "fetch", "origin", sha), null);
          if (!bySha.ok()) {
            said.append(failureDetail(bySha.output()));
          }
        }
        if (!hasCommit(mirrorDir, sha)) {
          return new Continuation(
              ContinueFailed.Reason.FETCH_FAILED,
              tail("the mirror has no commit " + sha + " after fetching refs/tags/" + branch
                  + " and the sha itself. " + said));
        }
      }
    } catch (IOException e) {
      return new Continuation(
          ContinueFailed.Reason.FETCH_FAILED, tail("the mirror could not be locked: " + e));
    }
    progress.enter(InitProgress.Phase.WORKTREE);
    CommandRunner.Result checkout = git(gitEnv, target, "checkout", "--force", "--detach", sha);
    if (!checkout.ok()) {
      return new Continuation(ContinueFailed.Reason.CHECKOUT_FAILED, tail(checkout.output()));
    }
    CommandRunner.Result head = git(target, "rev-parse", "HEAD");
    CommandRunner.Result wanted = git(target, "rev-parse", "--verify", sha + "^{commit}");
    if (!head.ok()
        || !wanted.ok()
        || !head.output().strip().equals(wanted.output().strip())) {
      return new Continuation(
          ContinueFailed.Reason.CHECKOUT_FAILED,
          tail("the worktree is at " + head.output().strip() + " after checking out " + sha));
    }
    return Continuation.DONE;
  }

  private boolean hasCommit(Path mirrorDir, String sha) {
    return git(mirrorDir, "cat-file", "-e", sha + "^{commit}").ok();
  }

  /**
   * This run's entry and nothing else, under the mirror's lock: unlock, {@code git worktree remove
   * --force}, and a plain delete of the directory and of {@code worktrees/<id>} behind it for
   * whatever git did not take — git refuses to remove a worktree holding submodules. Never a {@code
   * prune}: from this container every other run's worktree looks dead. Idempotent, never throws: it
   * runs on every ending, and an ending is no place to fail.
   */
  @Override
  public void remove() {
    Path target = worktree;
    Path mirrorDir = mirror;
    if (target == null || mirrorDir == null) {
      return;
    }
    worktree = null;
    try (GitLock lock = GitLock.acquire(mirrorDir.resolveSibling(lockName(mirrorDir)))) {
      removeOwnEntry(mirrorDir, target, adminDir);
    } catch (IOException e) {
      LOG.warnf("ci-daemon could not remove the worktree %s: %s", target, e.getMessage());
    }
  }

  /** Called under the mirror's lock. {@code admin} is this run's own {@code worktrees/<id>}. */
  private void removeOwnEntry(Path mirrorDir, Path target, Path admin) throws IOException {
    git(mirrorDir, "worktree", "unlock", target.toString());
    CommandRunner.Result removed =
        git(mirrorDir, "worktree", "remove", "--force", target.toString());
    if (!removed.ok() || Files.exists(target) || Files.exists(admin)) {
      LOG.infof(
          "ci-daemon: git worktree remove left %s behind (%s); deleting it and %s",
          target, tail(removed.output()), admin);
      deleteRecursively(target);
      deleteRecursively(admin);
    }
  }

  /**
   * The worktree's own administrative directory, as its {@code .git} file names it — git suffixes
   * the name when it collides — and {@code worktrees/<runId>} when that file is gone or names
   * anything outside this mirror's {@code worktrees/}, which is never this run's to delete.
   */
  private Path adminDirOf(Path mirrorDir, Path target) {
    Path worktrees = mirrorDir.resolve("worktrees");
    Path fallback = worktrees.resolve(runId);
    try {
      String dotGit = Files.readString(target.resolve(".git")).strip();
      if (dotGit.startsWith("gitdir:")) {
        Path named = Path.of(dotGit.substring("gitdir:".length()).strip()).normalize();
        if (named.getParent() != null
            && named.getParent().equals(worktrees.toAbsolutePath().normalize())) {
          return named;
        }
      }
    } catch (IOException | RuntimeException e) {
      // no readable .git: the fallback is the name git gives an uncontested add
    }
    return fallback;
  }

  /**
   * Under the mirror's lock: every entry locked by a qits-ci run whose lock is older than {@link
   * #staleAfter} is the leftover of a container that died before its Close; it is unlocked and its
   * metadata removed. An entry without a qits-ci reason, or younger than the bound, is left alone.
   * Its worktree directory is in that dead container's {@code /work}, out of reach and gone with
   * it.
   */
  private void expireStaleEntries(Path mirrorDir, Instant now) {
    Path worktrees = mirrorDir.resolve("worktrees");
    if (!Files.isDirectory(worktrees)) {
      return;
    }
    Instant bound = now.minus(staleAfter);
    try (Stream<Path> entries = Files.list(worktrees)) {
      for (Path entry : entries.toList()) {
        Path locked = entry.resolve("locked");
        if (!Files.isRegularFile(locked, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
          continue;
        }
        String reason = Files.readString(locked);
        Instant at = lockedAt(reason);
        if (at == null || at.isAfter(bound)) {
          continue;
        }
        LOG.warnf(
            "ci-daemon: expiring %s, locked at %s by a run that never closed (%s)",
            entry.getFileName(), at, reason.strip());
        Files.deleteIfExists(locked);
        deleteRecursively(entry);
      }
    } catch (IOException e) {
      // Leaking a dead entry for one more run costs kilobytes; failing this run for it costs a run.
      LOG.warnf("ci-daemon could not expire stale worktrees of %s: %s", mirrorDir, e.getMessage());
    }
  }

  /** The instant a qits-ci lock reason records, or null when it is not one of ours. */
  static Instant lockedAt(String reason) {
    if (reason == null) {
      return null;
    }
    Matcher matcher = LOCK_REASON.matcher(reason.strip());
    if (!matcher.matches()) {
      return null;
    }
    try {
      return Instant.parse(matcher.group(2));
    } catch (DateTimeParseException e) {
      return null;
    }
  }

  private static boolean rejectsReason(String output) {
    return output != null && output.contains("unknown option") && output.contains("reason");
  }

  /**
   * The repository beside {@code repositoryUrl} with {@code submoduleUrl}'s last path segment — the
   * same {@code ${QITS_CI_REPOSITORY_URL%/*}/<name>} the release step used — or null when either
   * has no such segment. The segment is kept as written, {@code .git} and all.
   */
  static String siblingUrl(String repositoryUrl, String submoduleUrl) {
    if (repositoryUrl == null || repositoryName(submoduleUrl) == null) {
      return null;
    }
    String origin = stripTrailingSlashes(repositoryUrl.strip());
    int slash = origin.lastIndexOf('/');
    if (slash <= 0) {
      return null;
    }
    String sub = stripTrailingSlashes(submoduleUrl.strip());
    String last = sub.substring(Math.max(sub.lastIndexOf('/'), sub.lastIndexOf(':')) + 1);
    return origin.substring(0, slash) + "/" + last;
  }

  private static String stripTrailingSlashes(String value) {
    String trimmed = value;
    while (trimmed.endsWith("/")) {
      trimmed = trimmed.substring(0, trimmed.length() - 1);
    }
    return trimmed;
  }

  /**
   * Whether a submodule name from the untrusted {@code .gitmodules} can sit in a {@code -c
   * key=value} argument: an {@code =} would end the key early, a control character would not
   * survive the round trip.
   */
  private static boolean configKeyName(String name) {
    return name != null && !name.isEmpty() && name.chars().noneMatch(c -> c == '=' || c < 0x20);
  }

  private static String lockName(Path mirrorDir) {
    String name = mirrorDir.getFileName().toString();
    return name.substring(0, name.length() - ".git".length()) + ".lock";
  }

  /** {@code [projectDir, repoName]} for the mirror, or null when nothing names one safely. */
  static String[] mirrorCoordinates(String projectId, String repoName, String repoId) {
    if (segment(projectId) && segment(repoName)) {
      return new String[] {projectId, repoName};
    }
    if (blank(projectId) && blank(repoName) && segment(repoId)) {
      return new String[] {ID_ADDRESSED, repoId};
    }
    return null;
  }

  /**
   * Clone the mirror on first use — or when {@link #trusted} discarded it — and fetch it on every
   * later one; transient failures retried, a stall not (see {@link #STALLED}). Both run under the
   * mirror-sync bound with stall detection ({@link #networkGit}). {@code progress}, when given, is
   * moved to {@link InitProgress.Phase#MIRROR_CLONE} or {@link InitProgress.Phase#MIRROR_FETCH}.
   * Called under the mirror's lock.
   *
   * <p>No {@code remote set-url} any more (qits-3505): the url is part of what {@link #trusted}
   * checks, so a mirror that answers to another one is cloned again rather than re-pointed — a
   * planted url is a tampered mirror like any other, and the same repository is no longer
   * addressed differently from one plane to the next.
   */
  private CommandRunner.Result syncMirror(Path mirrorDir, String url, SetupProgress progress)
      throws IOException {
    if (trusted(mirrorDir, url)) {
      if (progress != null) {
        progress.enter(InitProgress.Phase.MIRROR_FETCH);
      }
      return withRetry(
          () -> networkGit(Map.of(), mirrorDir, "fetch", "--prune", "origin"), null);
    }
    return cloneMirror(mirrorDir, url, Map.of(), progress);
  }

  /**
   * {@code git clone --mirror}, under the mirror's lock, into a {@code mirrorDir} that does not
   * exist. A {@code worktrees/} that {@link #discard} kept aside is moved into the new mirror once
   * the clone succeeded, and dropped when it did not: a mirror directory holding only {@code
   * worktrees/} has no {@code HEAD}, and the next run's clone would refuse the non-empty directory.
   */
  private CommandRunner.Result cloneMirror(
      Path mirrorDir, String url, Map<String, String> env, SetupProgress progress)
      throws IOException {
    Files.createDirectories(mirrorDir.getParent());
    if (progress != null) {
      progress.enter(InitProgress.Phase.MIRROR_CLONE);
    }
    // `--` so a url beginning with a dash is a positional, never an option.
    CommandRunner.Result cloned =
        withRetry(
            () -> networkGit(env, null, "clone", "--mirror", "--", url, mirrorDir.toString()),
            mirrorDir);
    Path kept = keptWorktrees(mirrorDir);
    if (Files.exists(kept, LinkOption.NOFOLLOW_LINKS)) {
      if (cloned.ok() && !Files.exists(mirrorDir.resolve("worktrees"), LinkOption.NOFOLLOW_LINKS)) {
        Files.move(kept, mirrorDir.resolve("worktrees"));
      } else {
        deleteRecursively(kept);
      }
    }
    return cloned;
  }

  /**
   * Whether the mirror is there and may be used (qits-3505); when it is there but {@link
   * #tampering} names something, it is {@link #discard}ed first, so false always means "clone it".
   * Called under the mirror's lock.
   */
  private boolean trusted(Path mirrorDir, String url) throws IOException {
    if (!Files.isRegularFile(mirrorDir.resolve("HEAD"), LinkOption.NOFOLLOW_LINKS)) {
      return false;
    }
    String tampered = tampering(mirrorDir, url);
    if (tampered == null) {
      return true;
    }
    discard(mirrorDir, tampered);
    return false;
  }

  /**
   * The first thing in an existing mirror that neither {@code clone --mirror} nor this class wrote,
   * or null when there is none (qits-3505). The config is read with {@code --file}, so an {@code
   * include.path} is listed as a key rather than followed; the hooks, grafts and replace refs are
   * looked at even though {@link #ISOLATION} and {@link #ISOLATION_ENV} already neutralise them,
   * because a mirror somebody wrote a hook into is a mirror somebody wrote into, and what else they
   * wrote is not this method's to guess. The answer names a key or a path, never a value, and is cut
   * to printable characters: it is a log line about untrusted bytes.
   */
  String tampering(Path mirrorDir, String url) {
    Path config = mirrorDir.resolve("config");
    if (!Files.isRegularFile(config, LinkOption.NOFOLLOW_LINKS)) {
      return "config is not a regular file";
    }
    CommandRunner.Result keys =
        git(mirrorDir, "config", "--file", config.toString(), "--list", "--name-only");
    if (!keys.ok()) {
      return "config cannot be read: " + printable(keys.output());
    }
    for (String key : keys.output().split("\n")) {
      if (!key.isBlank() && !mirrorConfigKey(key.strip())) {
        return "config key " + printable(key.strip());
      }
    }
    CommandRunner.Result origin =
        git(mirrorDir, "config", "--file", config.toString(), "--get-all", "remote.origin.url");
    String[] origins = origin.ok() ? origin.output().strip().split("\n") : new String[0];
    if (origins.length != 1 || !sameRepository(origins[0], url)) {
      return "remote.origin.url is not the run's repository url";
    }
    Path hooks = mirrorDir.resolve("hooks");
    if (Files.exists(hooks, LinkOption.NOFOLLOW_LINKS)) {
      if (!Files.isDirectory(hooks, LinkOption.NOFOLLOW_LINKS)) {
        return "hooks is not a directory";
      }
      try (Stream<Path> entries = Files.list(hooks)) {
        for (Path entry : entries.toList()) {
          String name = entry.getFileName().toString();
          if (!name.endsWith(".sample")) {
            return "hooks/" + printable(name);
          }
        }
      } catch (IOException e) {
        return "hooks cannot be listed: " + printable(e.getMessage());
      }
    }
    if (Files.exists(mirrorDir.resolve("info/grafts"), LinkOption.NOFOLLOW_LINKS)) {
      return "info/grafts";
    }
    // for-each-ref reads loose refs and packed-refs alike.
    CommandRunner.Result replaced =
        git(mirrorDir, "for-each-ref", "--count=1", "--format=%(refname)", "refs/replace/");
    if (!replaced.ok()) {
      return "refs cannot be listed: " + printable(replaced.output());
    }
    if (!replaced.output().isBlank()) {
      return printable(replaced.output().strip());
    }
    return null;
  }

  private static boolean mirrorConfigKey(String key) {
    if (MIRROR_CONFIG_KEYS.contains(key)) {
      return true;
    }
    String prefix = "submodule.";
    if (!key.startsWith(prefix)) {
      return false;
    }
    int dot = key.lastIndexOf('.');
    String variable = key.substring(dot + 1);
    // A name is required: `submodule.url` has none, and names no submodule.
    return dot > prefix.length() && (variable.equals("url") || variable.equals("active"));
  }

  /**
   * Whether two urls name the same repository: equal but for trailing slashes and one {@code .git}
   * suffix, which every git host answers alike. A submodule's mirror is named by its url's last
   * segment with {@code .git} stripped, so two superprojects that spell the sibling differently
   * share it — and must not throw it away for each other on every run.
   */
  static boolean sameRepository(String a, String b) {
    return a != null && b != null && repositoryKey(a).equals(repositoryKey(b));
  }

  private static String repositoryKey(String url) {
    String key = stripTrailingSlashes(url.strip());
    return key.endsWith(".git") ? key.substring(0, key.length() - ".git".length()) : key;
  }

  /**
   * Under the mirror's lock: a warning naming the mirror and what was found, then the mirror
   * deleted — all but its {@code worktrees/}, moved aside for {@link #cloneMirror} to put back,
   * because every live run on the target hangs off it (qits-1541) and the planted thing is in the
   * shared parts, not in a run's entry.
   */
  private void discard(Path mirrorDir, String tampered) throws IOException {
    LOG.warnf(
        "ci-daemon: the mirror %s holds %s, which git did not write; discarding it and cloning it"
            + " again (qits-3505)",
        mirrorDir, tampered);
    Path kept = keptWorktrees(mirrorDir);
    deleteRecursively(kept);
    Path worktrees = mirrorDir.resolve("worktrees");
    if (Files.isDirectory(worktrees, LinkOption.NOFOLLOW_LINKS)) {
      Files.move(worktrees, kept);
    }
    deleteRecursively(mirrorDir);
  }

  /**
   * Where {@link #discard} keeps a mirror's {@code worktrees/} across the re-clone: beside it, as
   * {@code <name>.worktrees} — never a name a mirror ({@code .git}) or a lock ({@code .lock}) can
   * take.
   */
  private static Path keptWorktrees(Path mirrorDir) {
    String name = mirrorDir.getFileName().toString();
    return mirrorDir.resolveSibling(
        name.substring(0, name.length() - ".git".length()) + ".worktrees");
  }

  /** Untrusted text bound for a log line: printable ASCII only, 200 characters at most. */
  private static String printable(String text) {
    if (text == null) {
      return "";
    }
    String cut = text.replaceAll("[^\\x20-\\x7e]", "?");
    return cut.length() <= 200 ? cut : cut.substring(0, 200) + "…";
  }

  /**
   * qits-3505: {@code submodule init} copies a {@code submodule.<name>.update} from the checkout's
   * {@code .gitmodules} into the mirror's shared config, where {@link #tampering} would then find
   * it on the next run and throw the mirror away every time. The daemon only ever wants the
   * default checkout, so the copy is unset right after init, under the lock. A name that cannot sit
   * in a config key is left alone; init refuses a {@code !command} there in any case.
   */
  private void unsetUpdateModes(Path target) {
    CommandRunner.Result modes =
        git(target, "config", "-f", ".gitmodules", "--get-regexp", "^submodule\\..*\\.update$");
    if (!modes.ok() || modes.output() == null) {
      return;
    }
    for (String line : modes.output().split("\n")) {
      int space = line.indexOf(' ');
      String key = space > 0 ? line.substring(0, space) : line.strip();
      if (!key.startsWith("submodule.") || !key.endsWith(".update")) {
        continue;
      }
      String name = key.substring("submodule.".length(), key.length() - ".update".length());
      if (configKeyName(name)) {
        git(target, "config", "--unset-all", "submodule." + name + ".update");
      }
    }
  }

  /**
   * A submodule's own mirror for {@code --reference}: used when present and {@link #trusted},
   * cloned under its own lock when missing or discarded. Null — no reference, a full fetch from the
   * remote — when its name cannot be a path segment or its clone failed; a missing reference makes
   * the update slower, never wrong. The lock is taken even for a mirror that is there, because the
   * check that it may be used is a read of what another run's {@link #discard} may be deleting.
   */
  private Path referenceMirror(Path projectDir, Submodule submodule, SetupProgress progress) {
    String name = repositoryName(submodule.url());
    if (name == null) {
      return null;
    }
    Path subMirror = projectDir.resolve(name + ".git");
    // Watched from before the lock, as the parent's is: another run cloning it is progress too.
    progress.watch(subMirror);
    try (GitLock lock = GitLock.acquire(projectDir.resolve(name + ".lock"))) {
      if (trusted(subMirror, submodule.url())) {
        return subMirror;
      }
      CommandRunner.Result cloned = cloneMirror(subMirror, submodule.url(), Map.of(), null);
      if (cloned.ok()) {
        return subMirror;
      }
      LOG.warnf(
          "ci-daemon could not create the mirror for submodule %s (%s); updating it without one",
          submodule.path(), failureDetail(cloned.output()));
    } catch (IOException e) {
      LOG.warnf("ci-daemon could not lock the mirror for submodule %s: %s", submodule.path(), e);
    } finally {
      progress.unwatch(subMirror);
    }
    return null;
  }

  /** The last path segment of a repository url, {@code .git} stripped, if it is a safe segment. */
  static String repositoryName(String url) {
    if (url == null) {
      return null;
    }
    String trimmed = url.strip();
    while (trimmed.endsWith("/")) {
      trimmed = trimmed.substring(0, trimmed.length() - 1);
    }
    int slash = Math.max(trimmed.lastIndexOf('/'), trimmed.lastIndexOf(':'));
    String last = slash >= 0 ? trimmed.substring(slash + 1) : trimmed;
    if (last.endsWith(".git")) {
      last = last.substring(0, last.length() - ".git".length());
    }
    return segment(last) ? last : null;
  }

  private record Submodule(String name, String path, String url) {}

  /** The worktree's submodules, as {@code .gitmodules} names them and init resolved their urls. */
  private List<Submodule> submodules(Path target) {
    CommandRunner.Result paths =
        git(target, "config", "-f", ".gitmodules", "--get-regexp", "^submodule\\..*\\.path$");
    List<Submodule> found = new ArrayList<>();
    if (!paths.ok() || paths.output() == null) {
      return found;
    }
    for (String line : paths.output().split("\n")) {
      int space = line.indexOf(' ');
      if (space <= 0 || !line.startsWith("submodule.") || !line.substring(0, space).endsWith(".path")) {
        continue;
      }
      String name = line.substring("submodule.".length(), space - ".path".length());
      String path = line.substring(space + 1).strip();
      CommandRunner.Result url = git(target, "config", "--get", "submodule." + name + ".url");
      found.add(new Submodule(name, path, url.ok() ? url.output().strip() : null));
    }
    return found;
  }

  @FunctionalInterface
  private interface Attempt {
    CommandRunner.Result run();
  }

  /**
   * qits-1253's retry: only a failure whose output matches {@link #TRANSIENT_FAILURES} is tried
   * again; a 4xx or a bad url fails after one attempt. A clone that failed is removed before the
   * next attempt, because git refuses to clone into what it left.
   */
  private CommandRunner.Result withRetry(Attempt attempt, Path partialClone) {
    CommandRunner.Result result = attempt.run();
    for (int i = 0; i < retryDelays.size(); i++) {
      String reason = result.ok() ? null : transientReason(result.output());
      if (reason == null) {
        return result;
      }
      Duration delay = retryDelays.get(i);
      LOG.warnf(
          "ci-daemon git attempt %d/%d failed with a transient error (%s); retrying in %s",
          i + 1, retryDelays.size() + 1, reason, delay);
      if (!sleep(delay)) {
        return result;
      }
      if (partialClone != null) {
        try {
          deleteRecursively(partialClone);
        } catch (IOException e) {
          LOG.warnf("ci-daemon could not clear %s before retrying: %s", partialClone, e.getMessage());
        }
      }
      result = attempt.run();
    }
    return result;
  }

  private CommandRunner.Result git(Path dir, String... args) {
    return git(Map.of(), dir, args);
  }

  /**
   * Every git this class runs that is not {@link #networkGit}: {@link #ISOLATION} before the
   * subcommand and {@link #ISOLATION_ENV} laid over {@code env} (qits-3505). Always the runner's
   * env-taking overload, so the isolation is applied even when the caller had no env of its own.
   */
  private CommandRunner.Result git(Map<String, String> env, Path dir, String... args) {
    List<String> argv = new ArrayList<>(List.of("git", "-C", dir.toString()));
    argv.addAll(ISOLATION);
    argv.addAll(List.of(args));
    return runner.run(null, isolated(env), argv.toArray(String[]::new));
  }

  /** {@code env} with {@link #ISOLATION_ENV} over it: a caller cannot switch the isolation off. */
  private static Map<String, String> isolated(Map<String, String> env) {
    Map<String, String> merged = new HashMap<>(env == null ? Map.of() : env);
    merged.putAll(ISOLATION_ENV);
    return Map.copyOf(merged);
  }

  /**
   * A git command that moves a mirror's pack over the network (qits-2539): bounded by {@link
   * #mirrorSyncTimeoutSeconds} rather than the runner's own, and with curl's low-speed abort set
   * ({@link #LOW_SPEED_LIMIT_BYTES}) so a stall ends in minutes rather than at that bound. The
   * {@code -c} options go before the subcommand, where git reads them as configuration; after it
   * they would be the subcommand's own arguments. {@code dir} null runs without {@code -C} — the
   * clone, which names its target itself. Isolated as {@link #git} is (qits-3505).
   */
  private CommandRunner.Result networkGit(Map<String, String> env, Path dir, String... args) {
    List<String> argv = new ArrayList<>();
    argv.add("git");
    if (dir != null) {
      argv.add("-C");
      argv.add(dir.toString());
    }
    argv.addAll(ISOLATION);
    argv.add("-c");
    argv.add("http.lowSpeedLimit=" + LOW_SPEED_LIMIT_BYTES);
    argv.add("-c");
    argv.add("http.lowSpeedTime=" + LOW_SPEED_TIME_SECONDS);
    argv.addAll(List.of(args));
    return runner.run(
        mirrorSyncTimeoutSeconds, null, isolated(env), argv.toArray(String[]::new));
  }

  /** Whether git's output says the low-speed bound ended the transfer. */
  static boolean stalled(String output) {
    return output != null && STALLED.matcher(output).find();
  }

  /**
   * The bounded detail for a failed network command, with a closing line saying so when it was a
   * stall — at the end, so {@link #tail} never cuts it away, and so the run's reader learns that
   * it was the link that stopped moving, not the repository that was refused.
   */
  private static String failureDetail(String output) {
    if (!stalled(output)) {
      return tail(output);
    }
    return tail(
        (output == null ? "" : output)
            + "\nThe transfer stalled: under "
            + LOW_SPEED_LIMIT_BYTES
            + " bytes/s for "
            + LOW_SPEED_TIME_SECONDS
            + " s (http.lowSpeedLimit/http.lowSpeedTime), so git gave up; not retried.");
  }

  private static String transientReason(String output) {
    if (output == null || stalled(output)) {
      // A stall also prints "RPC failed" and "early EOF"; it is still not worth a retry.
      return null;
    }
    for (Pattern pattern : TRANSIENT_FAILURES) {
      Matcher matcher = pattern.matcher(output);
      if (matcher.find()) {
        return matcher.group();
      }
    }
    return null;
  }

  private static boolean sleep(Duration delay) {
    try {
      if (!delay.isZero() && !delay.isNegative()) {
        Thread.sleep(delay.toMillis());
      }
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  static void deleteRecursively(Path path) throws IOException {
    if (!Files.exists(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
      return;
    }
    if (Files.isDirectory(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
      try (Stream<Path> entries = Files.list(path)) {
        for (Path entry : entries.toList()) {
          deleteRecursively(entry);
        }
      }
    }
    Files.deleteIfExists(path);
  }

  /**
   * {@code git} is required; {@code bash} is preferred and {@code sh} the fallback (see the README
   * on what demanding bash once cost); {@code setsid} decides whether a step gets a process group of
   * its own, which is what lets {@code Cancel} and a timeout take its background children with it.
   */
  private Preparation probeTooling() {
    CommandRunner.Result git = runner.run(null, "git", "--version");
    if (!git.ok()) {
      return new Preparation(
          InitFailed.Reason.TOOLING_MISSING,
          "the step image has no usable `git` (a ci step image must provide git): "
              + tail(git.output()));
    }
    shell = runner.run(null, "bash", "--version").ok() ? "bash" : "sh";
    processGroups = runner.run(null, "setsid", "--version").ok();
    return null;
  }

  private static boolean segment(String value) {
    return value != null && SEGMENT.matcher(value).matches() && !value.contains("..");
  }

  private static boolean blank(String value) {
    return value == null || value.isBlank();
  }

  private static String tail(String text) {
    if (text == null) {
      return null;
    }
    return text.length() <= DETAIL_MAX_CHARS
        ? text
        : text.substring(text.length() - DETAIL_MAX_CHARS);
  }

  /** {@code <workRoot>/<runId>}: every step's working directory. */
  public File directory() {
    return workRoot.resolve(runId == null ? "" : runId).toFile();
  }

  /** {@code bash} when the image has it, {@code sh} otherwise. Read after {@link #prepare()}. */
  public String shell() {
    return shell;
  }

  /** Whether {@code setsid} is there to give each step its own process group. */
  public boolean processGroups() {
    return processGroups;
  }
}
