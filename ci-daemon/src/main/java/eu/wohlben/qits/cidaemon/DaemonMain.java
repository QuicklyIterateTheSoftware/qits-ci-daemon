package eu.wohlben.qits.cidaemon;

import eu.wohlben.qits.cidaemon.protocol.Ack;
import eu.wohlben.qits.cidaemon.protocol.AckReceived;
import eu.wohlben.qits.cidaemon.protocol.Cancel;
import eu.wohlben.qits.cidaemon.protocol.CiDaemonMessage;
import eu.wohlben.qits.cidaemon.protocol.CiDaemonProtocol;
import eu.wohlben.qits.cidaemon.protocol.Close;
import eu.wohlben.qits.cidaemon.protocol.Continue;
import eu.wohlben.qits.cidaemon.protocol.ContinueFailed;
import eu.wohlben.qits.cidaemon.protocol.Continued;
import eu.wohlben.qits.cidaemon.protocol.Hello;
import eu.wohlben.qits.cidaemon.protocol.InitFailed;
import eu.wohlben.qits.cidaemon.protocol.InitProgress;
import eu.wohlben.qits.cidaemon.protocol.Initialized;
import eu.wohlben.qits.cidaemon.protocol.RunStep;
import eu.wohlben.qits.cidaemon.protocol.StepFinished;
import eu.wohlben.qits.cidaemon.protocol.StepChunk;
import io.vertx.core.Vertx;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.jboss.logging.Logger;

/**
 * The whole life of a CI lease's container, in one flow:
 *
 * <pre>
 *   dial → Hello → Ack → AckReceived → mirror + worktree (InitProgress*) → Initialized →
 *     (RunStep → StepChunk* → StepFinished)*
 *     [ Continue → fetch + checkout in the same worktree (InitProgress*) → Continued
 *         (RunStep{stepIndex from 0} → StepChunk* → StepFinished)* ]
 *     → Close → flush telemetry → worktree remove → exit 0
 * </pre>
 *
 * with {@code Heartbeat} underneath from dial to close, {@code InitFailed} standing in for {@code
 * Initialized} when the worktree cannot be made, and {@code Cancel} killing the step that is
 * running. Steps run one at a time, in the order they arrive, on one lane that also runs the
 * initialization and the {@code Close} — so a {@code RunStep} that arrives early waits for the
 * worktree (one that arrives before the {@code Ack} itself is parked until the Ack has queued the
 * initialization ahead of it), and the worktree is removed only after the last step on the lane is
 * done.
 *
 * <p><b>One lease, two runs (capability 3, qits-732).</b> A release request's QA run on the fold and
 * its build of the cut tag share a lease: after the first run's last {@code StepFinished} the host
 * sends {@code Continue} instead of {@code Close}. Accepted only while idle — initialized, no step
 * running or queued — and otherwise answered {@code ContinueFailed{NOT_IDLE}} with the current run
 * untouched. On the lane it swaps the run-scoped identity ({@link RunIdentity}: the bearer the
 * socket re-dials and the telemetry posts with, and the env layer each later step gets between the
 * lease env and its own), re-points the credentials the bootstrap baked into the container at the
 * new token ({@link CredentialRefresh}), moves the same worktree to the new sha without cleaning it, resets the
 * step index so {@code RunStep{0}} runs again — the lease-wide output {@code seq} goes on counting —
 * and answers {@code Continued}, or {@code ContinueFailed} and stays up for the host's {@code
 * Close}.
 *
 * <p><b>Progress while the worktree is made (capability 4, qits-2539).</b> The worktree hands this
 * class an {@link InitProgress} snapshot every ~10 s while it prepares or continues; whether it
 * goes on the wire is decided here, where the socket and the host's {@code Ack} are: only to a
 * host whose Ack said 4 or above ({@link #hostCapability}), only while the socket is live, and
 * never held through an outage. A host at 2 or 3 hears exactly the conversation it always did.
 *
 * <p><b>Every ending is an exit</b>, and every ending after initialization removes the worktree
 * first: the mirror lives on the target's cache volume and outlives this container, so a worktree
 * left registered in it is bookkeeping the next run's {@code worktree prune} has to find. See {@link
 * ExitCode} for which ending is which; only a {@code Close} answered is a zero.
 *
 * <p><b>A dropped socket is not an ending</b> while {@link ControlSocket} is re-dialling it. The
 * steps keep running through the outage, and what they must not lose is held here, in the order it
 * was produced: an {@code Initialized} that failed to send, every step's chunks (bounded, oldest
 * dropped first) and every {@code StepFinished} (never dropped). On the new socket the daemon says
 * {@code Hello} again, and the host's {@code Ack} releases the held frames in order. An {@code
 * Initialized} that was written but never answered by a {@code RunStep} is sent again too, and so
 * is a Continue's answer ({@code Continued} or {@code ContinueFailed}), after the replay. A re-dial
 * after a Continue presents the new run's token. Only a reconnect budget that runs out ends the
 * process, as exit 6.
 *
 * <p>A {@code StepFinished} the socket accepted is not one the host read either (qits-3556): in
 * production one was written, the connection dropped a second later with no close frame, and the
 * frame never arrived. Holding it could not help — the write had succeeded, so nothing knew to —
 * and re-sending every finished step's result on every re-Ack would flood a host with frames it
 * mostly has. The host already says which result it lacks: re-admitting the launch, it sends the
 * {@code RunStep} it still thinks is in flight again. So a repeated {@code RunStep} for a step of
 * this run that has finished is answered with that step's {@code StepFinished} once more, never
 * run; the host takes a result for its in-flight step once and ignores any other, so the duplicate
 * is harmless. A repeat for a step still queued or running stays ignored — its own result is still
 * coming.
 *
 * <p><b>A running step is worth re-dialling for until it cannot be running any more</b> (qits-2163).
 * The budget alone ended every step of every target in an edge outage longer than 90 seconds, steps
 * that were healthy and that qits-ci now holds for as long. So while a step runs, or its {@code
 * StepFinished} waits to be delivered, the socket is told to keep re-dialling past the budget ({@link
 * #holdRemainingMillis}) until the step's own deadline — its {@code timeoutSeconds} plus the
 * builder-wait cap its clock may pause for (qits-1807), counted from its start — and one more
 * reconnect budget after it, for the kill and the frame's flight. No step, no hold: the budget is the
 * end, as before, and so is a host that refuses the re-dial ({@link ControlSocket}).
 *
 * <p><b>Telemetry is flushed before the worktree is removed, not just before the socket closes.</b>
 * qits-ci waits for this daemon to close its socket after {@code Close} — bounded by its own {@code
 * qits.ci.daemon.close-grace-seconds} (20 by default) — before it ends the lease and deletes the
 * run's token, so the flush races that grace window rather than the kill it used to. {@link
 * #teardown} composes the flush in front of everything else an ending does: only once it completes
 * or times out does the worktree get removed — a possibly-seconds-long {@code git worktree remove
 * --force} that used to run first and eat into the same window — and only then, when {@code Close}
 * is what ended the lease, is the socket closed. An {@code InitFailed} is still flushed before it is
 * sent, because the host ends the lease the moment it reads one.
 *
 * <p>A plain class with a plain constructor, not a bean: {@link Main} is the one place that resolves
 * configuration, and everything here arrives as an argument. That is also what lets the suite drive
 * this flow against a real in-JVM Vert.x server with a scripted worktree and real steps.
 */
public final class DaemonMain implements ControlSocket.Listener {

  private static final Logger LOG = Logger.getLogger(DaemonMain.class);

  /** The run's checkout. {@link MirrorWorktree} in production. */
  public interface Worktree {
    /**
     * Make the worktree, or say why not, handing {@code progress} a snapshot of where it is every
     * ~10 s meanwhile (qits-2539) — never after returning. {@code progress} only reports; whether
     * a snapshot reaches the host is the caller's decision, so an implementation never asks.
     */
    MirrorWorktree.Preparation prepare(Consumer<InitProgress> progress);

    /** Remove it again; idempotent, never throws, a no-op when nothing was made. */
    void remove();

    /**
     * Move the prepared worktree to {@code sha} for the lease's next run (qits-732), in place and
     * without cleaning it, with {@code env} — the new run's identity — over every git child, and
     * {@code progress} hearing about the re-fetch as {@link #prepare} does. Never throws.
     */
    MirrorWorktree.Continuation continueAt(
        String branch, String sha, Map<String, String> env, Consumer<InitProgress> progress);
  }

  /** Builds one step's execution. {@link StepProcess}'s constructor in production. */
  @FunctionalInterface
  public interface Steps {
    Step create(RunStep request, Consumer<CiDaemonMessage> emit);
  }

  private final DaemonEnv env;

  /** Who the lease serves now: the launch's run until a Continue makes it the next one. */
  private final RunIdentity identity;

  private final ControlSocket socket;
  private final Worktree worktree;
  private final Steps steps;
  private final Telemetry telemetry;

  /** The bootstrap's baked credentials, re-pointed on a Continue. */
  private final CredentialRefresh credentials;

  /** Off-event-loop pool for what must not wait behind the lane: a cancel's kill and its grace. */
  private final ExecutorService workers =
      Executors.newCachedThreadPool(
          runnable -> {
            Thread thread = new Thread(runnable, "ci-daemon-worker");
            thread.setDaemon(true);
            return thread;
          });

  /**
   * The lane: initialization, every step and the teardown, one after another. One thread is the
   * whole ordering guarantee — two steps cannot share the worktree at once, and the worktree is not
   * removed under a step.
   */
  private final ExecutorService lane =
      Executors.newSingleThreadExecutor(
          runnable -> {
            Thread thread = new Thread(runnable, "ci-daemon-lane");
            thread.setDaemon(true);
            return thread;
          });

  /**
   * How much chunk text an outage may hold before the oldest is dropped. About a megabyte: an edge
   * redeploy is seconds, and a step that prints faster than this across one loses its oldest output
   * rather than the daemon its memory.
   */
  static final int MAX_HELD_CHUNK_CHARS = 1 << 20;

  private final CompletableFuture<Integer> exit = new CompletableFuture<>();
  private final AtomicBoolean acked = new AtomicBoolean();

  /**
   * The capability version of the latest {@code Ack}, 0 before the first. What decides whether an
   * {@link InitProgress} goes on the wire: a host that Acked 2 or 3 predates the frame, and its
   * codec would fail to decode it — an undecodable frame logged once every ten seconds of setup,
   * for a conversation that otherwise works. The latest rather than the first, because a re-dial
   * during a deploy may land on a host of the other version.
   */
  private volatile int hostCapability;

  private final AtomicBoolean ending = new AtomicBoolean();

  /** A RunStep has been accepted at all; the Initialized resend and exit 7 both ask. */
  private final AtomicBoolean anyStep = new AtomicBoolean();

  /**
   * Highest {@code stepIndex} accepted; a RunStep at or below it is a replay and never runs again —
   * answered from {@link #finishedSteps} when that step is done, ignored while it is still queued
   * or running. Back to -1 when a Continue succeeds, because the next run counts its steps from 0
   * again.
   */
  private int lastStepIndex = -1;

  /**
   * The {@code StepFinished} of every step of the current run that has finished, by index; under
   * {@code this}. What a repeated RunStep is answered with, because a written result can still be
   * lost with its socket (qits-3556). Recorded before the result is first delivered, so a repeat
   * either finds it here or finds the step unfinished while the first delivery is still to come —
   * never neither. Cleared with {@link #lastStepIndex} on a Continue: the next run's {@code
   * RunStep{0}} is a new step, not a repeat of the old run's. One small record per step of one run,
   * so it is never trimmed.
   */
  private final Map<Integer, StepFinished> finishedSteps = new java.util.HashMap<>();

  /** Accepted RunSteps not yet finished on the lane; under {@code this}. A Continue needs zero. */
  private int queuedSteps;

  /**
   * RunSteps accepted before the first {@code Ack}, in the order they arrived (which is step-index
   * order: acceptance only ever moves {@link #lastStepIndex} up); under {@code this}. They count in
   * {@link #queuedSteps} and hold their index from the moment they are accepted, so a re-send after
   * the Ack is the repeat it looks like.
   *
   * <p>Parked rather than queued, because the lane is the ordering: the initialization goes on it
   * only when the Ack arrives, so a step queued earlier would run ahead of it, find no worktree and
   * return — no {@code StepFinished}, and its index already spent, so the host's re-send on
   * re-admission was ignored as a repeat and the run waited out the host's backstop with no output
   * (qits-1893). The Ack queues the initialization and then these behind it, under one lock with
   * this list, so nothing can slip between them. A failed initialization still ends them the way it
   * ends any step behind it: {@code runStep} finds the worktree not ready and the {@code InitFailed}
   * is the host's answer.
   */
  private final java.util.List<RunStep> beforeAck = new java.util.ArrayList<>();

  /** A Continue is on the lane; under {@code this}. A second one meanwhile is NOT_IDLE. */
  private boolean continuing;

  private volatile boolean ready;
  private volatile Step step;
  private volatile boolean cancelRequested;

  /** The first step failure, as the root span's error at the ending; null while all passed. */
  private volatile String firstFailure;

  /**
   * First connect to first {@code Ack}; see {@link Spans}. The other children live on the lane that
   * runs them, so only this one, which ends on the event loop, is a field.
   */
  private volatile Spans.Span dialSpan;

  /**
   * Guards everything below. One lock across the decision to send and the send itself is what keeps
   * a frame from a step overtaking the replay of the ones held before it.
   */
  private final Object outbox = new Object();

  /** True from the host's Ack on a socket until that socket drops. Frames go out only while true. */
  private boolean live;

  private boolean initializedPending;

  /** The worktree is ready and {@code Initialized} was sent at least once. */
  private boolean initializedSent;

  /**
   * Held frames by the order they were produced in — chunks and {@code StepFinished}s alike. A key
   * is taken when a frame is first delivered, so a write that fails on a dying socket after later
   * frames were already held still goes back in its own place.
   */
  private final TreeMap<Long, CiDaemonMessage> held = new TreeMap<>();

  /**
   * The latest answer to a Continue — {@code Continued} or {@code ContinueFailed} — until a RunStep
   * comes back after it. Sent again after every re-Ack, like an unanswered {@code Initialized}: a
   * write the socket accepted is not a frame the host read.
   */
  private CiDaemonMessage continueAnswer;

  private long nextOrdinal;
  private long heldChars;
  private long droppedChunks;

  /** The builder-wait cap a step env does not state its own of; see {@link BuilderGate}. */
  static final long DEFAULT_BUILDER_WAIT_MAX_SECONDS = 3600;

  /** The cap on a step's paused clock when its env names none — part of how long it can run. */
  private final long builderWaitMaxSeconds;

  /** How long an outage may last with no step to hold for; also the hold's tail after a deadline. */
  private final long reconnectBudgetMillis;

  /**
   * The {@link System#nanoTime} by which the step on the lane can no longer be running and its result
   * no longer be deliverable; read only while {@link #stepOwed} or a held {@code StepFinished} says
   * there is a step to hold for (qits-2163).
   */
  private volatile long stepHoldUntilNanos;

  /** From a step's start until its {@code StepFinished} was handed to {@link #deliver}. */
  private volatile boolean stepOwed;

  /** The terminal frame ({@code InitFailed}) and the exit it ends in; kept until it is written. */
  private CiDaemonMessage terminal;
  private int terminalCode;
  private boolean terminalInFlight;

  /** A daemon whose telemetry is off. */
  public DaemonMain(
      Vertx vertx, DaemonEnv env, ControlSocket.Settings settings, Worktree worktree, Steps steps) {
    this(vertx, env, settings, worktree, steps, Telemetry.off());
  }

  public DaemonMain(
      Vertx vertx,
      DaemonEnv env,
      ControlSocket.Settings settings,
      Worktree worktree,
      Steps steps,
      Telemetry telemetry) {
    this(vertx, env, settings, worktree, steps, telemetry, CredentialRefresh.none());
  }

  public DaemonMain(
      Vertx vertx,
      DaemonEnv env,
      ControlSocket.Settings settings,
      Worktree worktree,
      Steps steps,
      Telemetry telemetry,
      CredentialRefresh credentials) {
    this(
        vertx,
        env,
        settings,
        worktree,
        steps,
        telemetry,
        credentials,
        DEFAULT_BUILDER_WAIT_MAX_SECONDS);
  }

  public DaemonMain(
      Vertx vertx,
      DaemonEnv env,
      ControlSocket.Settings settings,
      Worktree worktree,
      Steps steps,
      Telemetry telemetry,
      CredentialRefresh credentials,
      long builderWaitMaxSeconds) {
    this.builderWaitMaxSeconds = builderWaitMaxSeconds;
    this.reconnectBudgetMillis = settings.reconnectBudgetMillis();
    this.credentials = credentials;
    this.env = env;
    this.worktree = worktree;
    this.steps = steps;
    this.telemetry = telemetry;
    this.identity = new RunIdentity(env);
    this.socket =
        new ControlSocket(
            vertx, env.daemonUrl(), identity::token, settings, this, this::holdRemainingMillis);
  }

  /**
   * How much longer the socket is worth re-dialling for past its budget ({@link
   * ControlSocket.Hold}, qits-2163): until {@link #stepHoldUntilNanos} while a step runs or its
   * {@code StepFinished} is held for the host, and not at all otherwise — between steps, before the
   * first, or once the lease is ending.
   */
  long holdRemainingMillis() {
    if (ending.get()) {
      return 0;
    }
    boolean owed = stepOwed;
    if (!owed) {
      synchronized (outbox) {
        owed = held.values().stream().anyMatch(StepFinished.class::isInstance);
      }
    }
    if (!owed) {
      return 0;
    }
    return Math.max(0, (stepHoldUntilNanos - System.nanoTime()) / 1_000_000L);
  }

  /**
   * Run to a terminal condition and return the process exit code. Blocks the calling thread, which
   * is the application's main thread — there is nothing else for it to do, and the daemon exiting
   * <em>is</em> the container's completion.
   */
  public int run() {
    String missing = env.missing();
    if (missing != null) {
      // Nothing to report this over: the socket needs the very values that are absent. The
      // container's stdout is the only channel, so this line is the diagnosis a human gets.
      LOG.errorf("ci-daemon cannot start: %s is not set. Exiting.", missing);
      return ExitCode.MISCONFIGURED;
    }
    // The subject and never the token: it is what lets a human match this container to the run
    // the token was commissioned for, and it is the only part of the credential that may be read.
    LOG.infof(
        "ci-daemon presents the run's token (subject %s).",
        env.tokenSubject() == null || env.tokenSubject().isBlank()
            ? "unnamed"
            : env.tokenSubject());
    telemetry.start();
    dialSpan = telemetry.span("dial");
    socket.start();
    try {
      return exit.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return ExitCode.SOCKET_CLOSED_EARLY;
    } catch (Exception e) {
      LOG.error("ci-daemon ended abnormally", e);
      return ExitCode.SOCKET_CLOSED_EARLY;
    } finally {
      workers.shutdownNow();
      lane.shutdownNow();
      socket.shutdown();
      telemetry.shutdown();
    }
  }

  @Override
  public void onConnected() {
    LOG.infof("ci-daemon registered as %s; awaiting Ack.", env.daemonId());
    hello();
  }

  @Override
  public void onReconnected() {
    LOG.infof("ci-daemon re-registering as %s; awaiting Ack.", env.daemonId());
    hello();
  }

  @Override
  public void onDisconnected() {
    synchronized (outbox) {
      live = false;
    }
  }

  /**
   * A Hello that fails to send needs no handling of its own: the socket it was written to is gone,
   * and the re-dial that follows says it again.
   */
  private void hello() {
    socket
        .send(new Hello(env.daemonId(), CiDaemonProtocol.CAPABILITY_VERSION))
        .onFailure(t -> LOG.debugf("ci-daemon could not send Hello: %s", t.getMessage()));
  }

  @Override
  public void onMessage(CiDaemonMessage message) {
    switch (message) {
      case Ack ack -> onAck(ack);
      case RunStep request -> onRunStep(request);
      case Cancel cancel -> onCancel(cancel);
      case Close close -> onClose();
      case Continue next -> onContinue(next);
      default ->
          // Everything else in the sealed set is daemon→host. A host echoing one back is not a
          // conversation this version has, and there is nothing to do about it but say so.
          LOG.debugf("ci-daemon ignored a %s from the host", message.getClass().getSimpleName());
    }
  }

  /**
   * The host versions this daemon can talk to: its own, 3 and 2. Capability 3 only added {@code
   * Continue}, which a host speaking 2 never sends; capability 4 only added {@link InitProgress},
   * which this daemon never sends to a host below 4 ({@link #hostCapability}). So nothing in either
   * older conversation is half-understood. Anything else is still an exit, not a guess.
   */
  static boolean understands(int hostVersion) {
    return hostVersion >= 2 && hostVersion <= CiDaemonProtocol.CAPABILITY_VERSION;
  }

  /** The first capability whose host decodes {@link InitProgress}. */
  static final int INIT_PROGRESS_CAPABILITY = 4;

  private void onAck(Ack ack) {
    if (!understands(ack.capabilityVersion())) {
      LOG.errorf(
          "ci-daemon speaks capability version %d, the host answered %d — exiting rather than"
              + " guessing.",
          CiDaemonProtocol.CAPABILITY_VERSION, ack.capabilityVersion());
      String why =
          "the host answered capability version "
              + ack.capabilityVersion()
              + ", this binary speaks "
              + CiDaemonProtocol.CAPABILITY_VERSION;
      endSpan(dialSpan, why);
      closeAndFinish(ExitCode.CAPABILITY_MISMATCH, why);
      return;
    }
    hostCapability = ack.capabilityVersion();
    java.util.List<RunStep> parked = null;
    boolean firstAck;
    synchronized (this) {
      firstAck = acked.compareAndSet(false, true);
      if (firstAck) {
        // Logged before the initialization is queued, not after: a scripted or fast worktree's
        // "worktree ready" otherwise overtook it on the lane and the log read out of order.
        LOG.infof(
            "ci-daemon acknowledged by the host (capability %d); preparing the worktree",
            ack.capabilityVersion());
        endSpan(dialSpan, null);
        // Confirms host→daemon delivery, which Hello never did — see AckReceived's javadoc. Fired
        // before the worktree is made and best-effort. Only for the first Ack: the one a reconnect
        // earns re-admits a launch that was confirmed long ago, and a second worktree for the same
        // run would be a second initialization of one lease.
        socket
            .send(new AckReceived())
            .onFailure(t -> LOG.debugf("ci-daemon could not confirm the Ack: %s", t.getMessage()));
        lane.execute(this::initialize);
        // Behind the initialization, still under the lock onRunStep parks under: a RunStep that
        // arrives now is queued after these, never between them and the initialization.
        parked = new java.util.ArrayList<>(beforeAck);
        beforeAck.clear();
        parked.forEach(this::enqueue);
      }
    }
    // The only lines a healthy lease's container log carries past "awaiting Ack" — a person
    // reading `docker logs` on one otherwise sees nothing again until the step output starts
    // (qits-2522), which took three healthy builds for hung ones.
    if (!firstAck) {
      // A reconnect re-admitting this launch: the worktree already exists, nothing more to prepare.
      LOG.infof("ci-daemon re-acknowledged by the host (capability %d)", ack.capabilityVersion());
    }
    if (parked != null && !parked.isEmpty()) {
      LOG.infof(
          "ci-daemon queued %d RunStep(s) that arrived before the Ack behind the initialization",
          parked.size());
    }
    release();
  }

  /**
   * The mirror and the worktree, on the lane. A failure ends the lease here: there is no step to run
   * without a checkout, and {@code InitFailed} carries the reason the host branches on — {@code
   * SHA_GONE} in particular, which is what makes the force-push case a discarded run rather than a
   * recorded failure against a commit nobody can look at.
   */
  private void initialize() {
    Spans.Span checkout = telemetry.span("checkout");
    MirrorWorktree.Preparation preparation;
    try {
      preparation = worktree.prepare(this::progress);
    } catch (RuntimeException e) {
      LOG.error("ci-daemon initialization threw", e);
      preparation =
          new MirrorWorktree.Preparation(
              InitFailed.Reason.CLONE_FAILED, String.valueOf(e.getMessage()));
    }
    if (!preparation.ready()) {
      LOG.errorf("ci-daemon initialization failed: %s", preparation.failure());
      String why = "InitFailed " + preparation.failure() + ": " + preparation.detail();
      checkout.end(why);
      // Whatever half of it was made goes before the frame does: the host ends the lease on it.
      worktree.remove();
      sendAndFinish(
          new InitFailed(preparation.failure(), preparation.detail()),
          ExitCode.INIT_FAILED_SENT,
          why);
      return;
    }
    checkout.end();
    ready = true;
    LOG.infof("ci-daemon worktree ready at %s (%s)", env.sha(), env.branch());
    synchronized (outbox) {
      initializedSent = true;
      deliver(new Initialized());
    }
  }

  /** On the event loop: accept or drop, then queue on the lane. */
  private void onRunStep(RunStep request) {
    StepFinished answer;
    synchronized (this) {
      if (ending.get()) {
        LOG.infof(
            "ci-daemon ignored RunStep %d (%s): the lease is ending",
            request.stepIndex(), request.correlationId());
        return;
      }
      if (request.stepIndex() <= lastStepIndex) {
        // A host re-admitting this launch after an outage may send a step again. Running it twice
        // would give one step two results; a finished one is answered with the one it has.
        answer = finishedSteps.get(request.stepIndex());
        if (answer == null) {
          LOG.infof(
              "ci-daemon ignored a repeated RunStep %d (%s)",
              request.stepIndex(), request.correlationId());
          return;
        }
      } else {
        answer = null;
        lastStepIndex = request.stepIndex();
        queuedSteps++;
        if (!acked.get()) {
          // Not on the lane yet: the initialization is not on it either. See beforeAck.
          LOG.infof(
              "ci-daemon holding RunStep %d (%s) until the Ack: the worktree is not made yet",
              request.stepIndex(), request.correlationId());
          beforeAck.add(request);
        } else {
          enqueue(request);
        }
      }
    }
    if (answer != null) {
      LOG.infof(
          "ci-daemon answered a repeated RunStep %d (%s) with its result: it already finished",
          request.stepIndex(), request.correlationId());
      // Outside this lock, as every other deliver is: the outbox is never taken under it. Through
      // deliver rather than a bare send, so a socket that drops again holds it like any result.
      // Like the ignored repeat, it leaves anyStep and continueAnswer as they are.
      deliver(answer);
      return;
    }
    anyStep.set(true);
    synchronized (outbox) {
      continueAnswer = null; // the host read it: it is sending the next run's steps
    }
  }

  /**
   * Under {@code this}, for a step already counted in {@link #queuedSteps}: put it on the lane,
   * behind the initialization — which is why it is called only once the first Ack has queued that.
   */
  private void enqueue(RunStep request) {
    try {
      lane.execute(
          () -> {
            try {
              runStep(request);
            } finally {
              synchronized (this) {
                queuedSteps--;
              }
            }
          });
    } catch (java.util.concurrent.RejectedExecutionException e) {
      synchronized (this) {
        queuedSteps--;
      }
    }
  }

  /**
   * On the event loop: a Continue is taken only between runs. Anything else — a step running or
   * queued, the worktree not made yet, another Continue on the lane — is NOT_IDLE, answered at once
   * and changing nothing, so the run in progress finishes exactly as it would have.
   */
  private void onContinue(Continue next) {
    boolean idle;
    synchronized (this) {
      if (ending.get()) {
        LOG.infof("ci-daemon ignored Continue (run %s): the lease is ending", next.runId());
        return;
      }
      idle = ready && !continuing && queuedSteps == 0 && step == null;
      if (idle) {
        continuing = true;
      }
    }
    if (!idle) {
      LOG.warnf(
          "ci-daemon refused Continue (run %s): a step is running or queued, or the worktree is not"
              + " ready",
          next.runId());
      answerContinue(
          new ContinueFailed(
              next.runId(),
              ContinueFailed.Reason.NOT_IDLE,
              "the daemon was not idle: a step is running or queued, or the worktree is not ready"));
      return;
    }
    try {
      lane.execute(() -> continueRun(next));
    } catch (java.util.concurrent.RejectedExecutionException e) {
      synchronized (this) {
        continuing = false;
      }
    }
  }

  /**
   * On the lane: identity first, so the fetch already authenticates as the new run and a re-dial
   * during it presents the new bearer; then the worktree; then the step index; then the answer. A
   * failure leaves the daemon up — the host follows a {@code ContinueFailed} with {@code Close}.
   */
  private void continueRun(Continue next) {
    Spans.Span span = telemetry.span("continue");
    if (next.runId() != null) {
      span.attribute("qits.ci.run_id", next.runId());
    }
    try {
      if (ending.get()) {
        span.end("the lease ended before the Continue ran");
        return;
      }
      String oldToken = identity.token();
      String newToken = next.token() == null || next.token().isBlank() ? oldToken : next.token();
      identity.continueAs(next, credentials.inheritedOverlay(oldToken, newToken, next.env()));
      telemetry.continueAs(identity.token(), next.runId(), next.branch(), next.sha());
      // Before the worktree moves and before Continued: the host revokes the first run's token on
      // Continued, and a file the bootstrap baked it into would refuse every later step. No new
      // wire reason — the host decodes against the released enum — so CHECKOUT_FAILED with a
      // "credentials:" detail.
      String unwritten = credentials.refresh(oldToken, newToken, next.env());
      if (unwritten != null) {
        String detail = "credentials: " + unwritten;
        LOG.errorf("ci-daemon could not continue as run %s: %s", next.runId(), detail);
        span.end("ContinueFailed CHECKOUT_FAILED: " + detail);
        answerContinue(
            new ContinueFailed(next.runId(), ContinueFailed.Reason.CHECKOUT_FAILED, detail));
        return;
      }
      LOG.infof(
          "ci-daemon continuing as run %s at %s (%s), presenting its token (subject %s).",
          next.runId(),
          next.sha(),
          next.branch(),
          identity.tokenSubject() == null || identity.tokenSubject().isBlank()
              ? "unnamed"
              : identity.tokenSubject());
      MirrorWorktree.Continuation moved;
      try {
        moved = worktree.continueAt(next.branch(), next.sha(), identity.env(), this::progress);
      } catch (RuntimeException e) {
        LOG.error("ci-daemon Continue threw", e);
        moved =
            new MirrorWorktree.Continuation(
                ContinueFailed.Reason.CHECKOUT_FAILED, String.valueOf(e.getMessage()));
      }
      if (!moved.done()) {
        String why = "ContinueFailed " + moved.failure() + ": " + moved.detail();
        LOG.errorf("ci-daemon could not continue as run %s: %s", next.runId(), why);
        span.end(why);
        answerContinue(new ContinueFailed(next.runId(), moved.failure(), moved.detail()));
        return;
      }
      synchronized (this) {
        lastStepIndex = -1;
        finishedSteps.clear();
      }
      span.end();
      LOG.infof("ci-daemon worktree ready at %s (%s)", next.sha(), next.branch());
      answerContinue(new Continued(next.runId()));
    } finally {
      synchronized (this) {
        continuing = false;
      }
    }
  }

  /**
   * A worktree's progress snapshot, from its sampler thread: on the wire to a host at capability 4
   * or above while the socket is live, and otherwise dropped. Never held for a re-Ack like the
   * frames {@link #deliver} keeps — by the time the socket is back a snapshot describes the past,
   * and the next one is at most ten seconds away. It still takes its place in the outbox's order,
   * so it cannot overtake an {@code Initialized} or a replay.
   */
  private void progress(InitProgress snapshot) {
    if (hostCapability < INIT_PROGRESS_CAPABILITY || ending.get()) {
      return;
    }
    synchronized (outbox) {
      if (live) {
        transmit(nextOrdinal++, snapshot); // a failed write is dropped by hold(): see its default
      }
    }
  }

  /** Deliver a Continue's answer and keep it for re-sending until a RunStep follows it. */
  private void answerContinue(CiDaemonMessage answer) {
    synchronized (outbox) {
      continueAnswer = answer;
      deliver(answer);
    }
  }

  /**
   * The step as it runs: the current run's identity layer under the step's own {@code env}. Empty
   * until a Continue, when the lease env already is the run's.
   */
  private RunStep withRunEnv(RunStep request) {
    Map<String, String> runEnv = identity.env();
    if (runEnv.isEmpty()) {
      return request;
    }
    Map<String, String> merged = new LinkedHashMap<>(runEnv);
    merged.putAll(request.env());
    return new RunStep(
        request.correlationId(),
        request.stepIndex(),
        request.script(),
        request.timeoutSeconds(),
        merged);
  }

  /** On the lane. */
  private void runStep(RunStep request) {
    if (ending.get() || !ready) {
      // Initialization failed (InitFailed is on its way) or a Close got here first. Never "not
      // initialized yet": a step reaches the lane only behind the initialization (see beforeAck).
      return;
    }
    Spans.Span script = telemetry.span("script");
    script.attribute("qits.ci.step_index", (long) request.stepIndex());
    String runId = identity.runId();
    if (runId != null && !runId.isBlank()) {
      script.attribute("qits.ci.run_id", runId);
    }
    cancelRequested = false;
    // The longest this step can be running, and then one reconnect budget for its kill and its
    // result's flight: how long an outage is worth re-dialling through for it (qits-2163).
    long runsFor =
        TimeUnit.SECONDS.toMillis(
                Math.max(0, request.timeoutSeconds())
                    + BuilderGate.waitMaxSeconds(request.env(), builderWaitMaxSeconds))
            + reconnectBudgetMillis;
    stepHoldUntilNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(runsFor);
    stepOwed = true;
    Step running =
        steps.create(
            withRunEnv(request),
            message -> {
              if (message instanceof StepChunk chunk) {
                telemetry.output(chunk);
              }
              deliver(message);
            });
    step = running;
    LOG.infof("ci-daemon running step %d (%s)", request.stepIndex(), request.correlationId());
    long startedAtNanos = System.nanoTime();
    StepFinished finished;
    try {
      finished = running.run();
    } finally {
      step = null;
    }
    String elapsed = StepProcess.minutesSeconds(System.nanoTime() - startedAtNanos);
    String outcome;
    if (finished.timedOut()) {
      outcome = "timed out";
    } else if (cancelRequested) {
      outcome = "cancelled";
    } else {
      outcome = "exit " + finished.exitCode();
    }
    LOG.infof("ci-daemon step %d finished: %s after %s", request.stepIndex(), outcome, elapsed);
    String why = failure(finished);
    script.attribute("qits.ci.exit_code", (long) finished.exitCode());
    script.attribute("qits.ci.timed_out", finished.timedOut());
    if (cancelRequested) {
      script.attribute("qits.ci.cancelled", true);
    }
    script.end(why);
    if (why != null && firstFailure == null) {
      firstFailure = "step " + request.stepIndex() + ": " + why;
    }
    // Before the first delivery, so a repeated RunStep racing it is answered or ignored, never
    // neither: see finishedSteps.
    synchronized (this) {
      finishedSteps.put(request.stepIndex(), finished);
    }
    // Not the terminal frame any more: the lease goes on to the next RunStep or the Close. It is
    // held through an outage like the chunks before it, and after them.
    deliver(finished);
    // Sent, or held — and a held one keeps the hold up (holdRemainingMillis).
    stepOwed = false;
  }

  private void onCancel(Cancel cancel) {
    Step running = step;
    if (running == null) {
      if (!anyStep.get()) {
        LOG.warnf(
            "ci-daemon received Cancel (%s) with no step run yet — exiting.",
            cancel.correlationId());
        teardown(ExitCode.CANCELLED_BEFORE_STEP, "cancelled before a step ran", true);
      } else {
        // Between steps there is nothing to kill; the host follows with Close.
        LOG.infof(
            "ci-daemon received Cancel (%s) between steps; nothing to kill",
            cancel.correlationId());
      }
      return;
    }
    LOG.infof("ci-daemon cancelling step %s", cancel.correlationId());
    cancelRequested = true;
    // Off the event loop and off the lane: the kill waits out its own grace period, and the lane is
    // the thread the step it kills is blocking.
    workers.execute(running::cancel);
  }

  /**
   * The host is done with the lease. A step still running is killed — its {@code StepFinished} is
   * still sent — and the teardown queues behind it on the lane, so the worktree is removed only once
   * nothing is using it.
   */
  private void onClose() {
    LOG.info("ci-daemon received Close; removing the worktree and exiting.");
    // The root span's error is read on the lane, once the step this Close may kill has finished.
    teardown(ExitCode.OK, null, true);
  }

  /**
   * Every ending after the dial: kill the running step, then — on the lane, behind it — flush
   * telemetry first, remove the worktree once that completes, close the socket (when it is still
   * ours to close) and exit. Runs once.
   */
  private void teardown(int code, String rootError, boolean closeSocket) {
    teardown(code, rootError, closeSocket, null);
  }

  private void teardown(int code, String rootError, boolean closeSocket, String why) {
    if (!ending.compareAndSet(false, true)) {
      return;
    }
    synchronized (this) {
      // An ending before the first Ack: what was parked for it will never run. Not queued, so not
      // finished on the lane either — uncount it here.
      queuedSteps -= beforeAck.size();
      beforeAck.clear();
    }
    Step running = step;
    if (running != null) {
      cancelRequested = true;
      workers.execute(running::cancel);
    }
    try {
      lane.execute(() -> flushThenRemoveWorktree(code, rootError, closeSocket, why));
    } catch (java.util.concurrent.RejectedExecutionException e) {
      finish(code, why);
    }
  }

  /**
   * On the lane, behind the step this ending may have killed: the root span's error is read here,
   * once that step is done, exactly as before. The flush is a future — nothing on the lane blocks
   * for it — and only once it completes (or times out) is the worktree removed, back on the lane,
   * because that is the blocking half and the one {@code GitLock} needs kept off any thread that
   * might also be touching the mirror. qits-ci waits for this daemon's socket to close before it
   * ends the lease and deletes the run's token (qits-2572); putting the worktree removal — seconds,
   * against a large checkout — in front of the flush used to spend most of that window on the part
   * that does not race anything.
   */
  private void flushThenRemoveWorktree(int code, String rootError, boolean closeSocket, String why) {
    String error = rootError != null ? rootError : firstFailure;
    telemetry
        .flush(error)
        .onComplete(
            flushed -> {
              try {
                lane.execute(() -> removeWorktreeThenFinish(code, closeSocket, why));
              } catch (java.util.concurrent.RejectedExecutionException e) {
                finish(code, why);
              }
            });
  }

  /** On the lane: the blocking removal, then the close (when ours) and the exit. */
  private void removeWorktreeThenFinish(int code, boolean closeSocket, String why) {
    worktree.remove();
    if (closeSocket) {
      socket.close().onComplete(v -> finish(code, null));
    } else {
      finish(code, why);
    }
  }

  @Override
  public void onClosed() {
    String why =
        "the control socket dropped and could not be re-established before the host closed the"
            + " lease";
    teardown(ExitCode.SOCKET_CLOSED_EARLY, "socket lost: " + why, false, why);
  }

  @Override
  public void onDialFailed(String detail) {
    LOG.errorf("ci-daemon could not reach qits-ci: %s", detail);
    endSpan(dialSpan, detail);
    // Nothing was made: the worktree comes after the first Ack.
    flushAndFinish(ExitCode.DIAL_FAILED, detail, "dial failed: " + detail);
  }

  /**
   * Send a frame that must survive an outage — {@code Initialized}, a step chunk, a {@code
   * StepFinished} — or hold it until the host has re-admitted this launch.
   */
  private void deliver(CiDaemonMessage message) {
    synchronized (outbox) {
      long ordinal = nextOrdinal++;
      if (live) {
        transmit(ordinal, message);
      } else {
        hold(ordinal, message);
      }
    }
  }

  /** Under {@link #outbox}. A write that fails means the socket is going; keep the frame. */
  private void transmit(long ordinal, CiDaemonMessage message) {
    socket
        .send(message)
        .onFailure(
            t -> {
              synchronized (outbox) {
                live = false;
                hold(ordinal, message);
              }
            });
  }

  /** Under {@link #outbox}. */
  private void hold(long ordinal, CiDaemonMessage message) {
    switch (message) {
      case Initialized initialized -> initializedPending = true;
      case StepChunk chunk -> {
        if (held.put(ordinal, chunk) == null) {
          heldChars += chunk.text().length();
        }
        dropOldestChunks();
      }
      case StepFinished finished -> held.put(ordinal, finished);
      default -> {}
    }
  }

  /** Under {@link #outbox}. Only chunks are dropped; a step's result never is. */
  private void dropOldestChunks() {
    var it = held.entrySet().iterator();
    while (heldChars > MAX_HELD_CHUNK_CHARS && it.hasNext()) {
      CiDaemonMessage oldest = it.next().getValue();
      if (oldest instanceof StepChunk chunk && heldChars - chunk.text().length() > 0) {
        it.remove();
        heldChars -= chunk.text().length();
        if (droppedChunks++ == 0) {
          LOG.warnf(
              "ci-daemon holds more than %d characters of output for the control socket's"
                  + " return; dropping the oldest",
              MAX_HELD_CHUNK_CHARS);
        }
      }
    }
  }

  /**
   * The host has Acked on this socket: send what the outage held, in the order it was produced, and
   * go live. On the first Ack there is nothing held and this only opens the gate.
   */
  private void release() {
    synchronized (outbox) {
      if (droppedChunks > 0) {
        LOG.warnf("ci-daemon dropped %d chunk(s) of output during the outage", droppedChunks);
        droppedChunks = 0;
      }
      var replay = new java.util.ArrayList<>(held.entrySet());
      held.clear();
      heldChars = 0;
      live = true;
      // Also re-sent when the first copy was written but no RunStep has come back: a write the
      // socket accepted is not a frame the host read, and a host still waiting for Initialized
      // would otherwise wait out its own init deadline. The host ignores a duplicate.
      if (initializedPending || (initializedSent && !anyStep.get())) {
        initializedPending = false;
        socket
            .send(new Initialized())
            .onFailure(
                t -> {
                  synchronized (outbox) {
                    live = false;
                    initializedPending = true;
                  }
                });
      }
      if (!replay.isEmpty()) {
        LOG.infof("ci-daemon replaying %d frame(s) held through the outage", replay.size());
      }
      replay.forEach(e -> transmit(e.getKey(), e.getValue()));
      // After the replay: a Continue is only taken once the run before it is done, so everything
      // held is that run's and goes first. Re-sent until a RunStep answers it; the host ignores a
      // duplicate.
      if (continueAnswer != null) {
        transmit(nextOrdinal++, continueAnswer);
      }
      if (terminal != null && !terminalInFlight) {
        transmitTerminal();
      }
    }
  }

  /**
   * For {@code InitFailed}, the one terminal frame left: the telemetry flush, then the frame, then
   * the close, then the exit — each waiting on the last, so the frame cannot be lost to a process
   * that exited while the write was still queued, and the telemetry cannot be lost to a lease the
   * host ends on the frame's arrival. A write
   * that fails keeps the frame for the reconnect; only the reconnect budget running out gives up on
   * it.
   *
   * <p>Composed, not awaited: this runs on a worker, the flush's requests and the frame's write run
   * on event loops, and the flush's bound is a Vert.x timer — so no thread parks, and the frame goes
   * out on whichever thread completes the flush. The frame is not the terminal one until then, which
   * is what keeps a re-Ack arriving mid-flush ({@link #release()}) from sending it early.
   */
  private void sendAndFinish(CiDaemonMessage message, int code, String rootError) {
    telemetry
        .flush(rootError)
        .onComplete(
            flushed -> {
              synchronized (outbox) {
                terminal = message;
                terminalCode = code;
                if (live) {
                  transmitTerminal();
                } else {
                  LOG.infof(
                      "ci-daemon holding its %s until the control socket is back",
                      message.getClass().getSimpleName());
                }
              }
            });
  }

  /** Why a finished step is an ERROR span, or null when it is not. */
  private String failure(StepFinished finished) {
    if (finished.timedOut()) {
      return "the script timed out (exit " + finished.exitCode() + ")";
    }
    if (finished.exitCode() != 0) {
      return "the script exited "
          + finished.exitCode()
          + (cancelRequested ? " (cancelled)" : "");
    }
    return null;
  }

  private static void endSpan(Spans.Span span, String error) {
    if (span != null) {
      span.end(error);
    }
  }

  /** Under {@link #outbox}. */
  private void transmitTerminal() {
    CiDaemonMessage message = terminal;
    int code = terminalCode;
    terminalInFlight = true;
    socket
        .send(message)
        .onComplete(
            written -> {
              if (written.succeeded()) {
                // Already flushed, before the frame: the flush below returns that same outcome.
                closeAndFinish(code, null);
                return;
              }
              LOG.warnf(
                  "ci-daemon could not deliver its %s (%s); holding it for the reconnect",
                  message.getClass().getSimpleName(), written.cause().getMessage());
              synchronized (outbox) {
                terminalInFlight = false;
                live = false;
              }
            });
  }

  /** An ending with nothing more to send: flush (bounded, once), close, exit. */
  private void closeAndFinish(int code, String rootError) {
    telemetry
        .flush(rootError)
        .onComplete(flushed -> socket.close().onComplete(v -> finish(code, null)));
  }

  /** An ending whose socket is already gone: flush (bounded, once), exit. */
  private void flushAndFinish(int code, String why, String rootError) {
    telemetry.flush(rootError).onComplete(flushed -> finish(code, why));
  }

  /**
   * The exit, announced by two lines: what became of the telemetry, then the code. The first is
   * the last thing a runner's {@code docker logs} tail of a reaped container can show about it.
   */
  private void finish(int code, String why) {
    // Under one lock, so two endings racing each other (a socket that drops while the terminal
    // frame's close completes) print one pair of lines, adjacent, rather than interleaved ones.
    synchronized (exit) {
      if (exit.isDone()) {
        return;
      }
      LOG.info(telemetry.outcome());
      if (why != null) {
        LOG.warnf("ci-daemon exiting %d: %s", code, why);
      } else {
        LOG.infof("ci-daemon exiting %d", code);
      }
      exit.complete(code);
    }
  }
}
