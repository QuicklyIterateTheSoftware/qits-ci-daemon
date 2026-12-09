package eu.wohlben.qits.cidaemon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import eu.wohlben.qits.cidaemon.protocol.Ack;
import eu.wohlben.qits.cidaemon.protocol.AckReceived;
import eu.wohlben.qits.cidaemon.protocol.Cancel;
import eu.wohlben.qits.cidaemon.protocol.CiDaemonCodec;
import eu.wohlben.qits.cidaemon.protocol.CiDaemonMessage;
import eu.wohlben.qits.cidaemon.protocol.CiDaemonProtocol;
import eu.wohlben.qits.cidaemon.protocol.Close;
import eu.wohlben.qits.cidaemon.protocol.Continue;
import eu.wohlben.qits.cidaemon.protocol.ContinueFailed;
import eu.wohlben.qits.cidaemon.protocol.Continued;
import eu.wohlben.qits.cidaemon.protocol.Heartbeat;
import eu.wohlben.qits.cidaemon.protocol.Hello;
import eu.wohlben.qits.cidaemon.protocol.InitFailed;
import eu.wohlben.qits.cidaemon.protocol.InitProgress;
import eu.wohlben.qits.cidaemon.protocol.Initialized;
import eu.wohlben.qits.cidaemon.protocol.RunStep;
import eu.wohlben.qits.cidaemon.protocol.StepChunk;
import eu.wohlben.qits.cidaemon.protocol.StepFinished;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.ServerWebSocket;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.PfxOptions;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/**
 * The flow, against a real in-JVM Vert.x WebSocket server standing in for qits-ci. Real socket, real
 * frames, real codec — the only thing scripted is the host's side of the conversation, which is the
 * point: the daemon's endings are what these tests are about, and each one is a real close, a real
 * timeout, or a real frame.
 *
 * <p>The step itself is a real {@link StepProcess} driving real {@code bash} wherever a step runs,
 * so the happy path proves the whole chain rather than the flow's opinion of it. Only the checkout
 * is scripted — a git clone would add nothing here that {@code WorkspaceTest} does not already pin.
 */
@EnabledOnOs(OS.LINUX)
class DaemonMainTest {

  private final Vertx vertx = Vertx.vertx();
  private final List<Host> hosts = Collections.synchronizedList(new ArrayList<>());

  @TempDir Path workDir;

  @AfterEach
  void tearDown() throws Exception {
    for (Host host : List.copyOf(hosts)) {
      host.close();
    }
    for (FakeCollector collector : List.copyOf(collectors)) {
      collector.close();
    }
    vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
  }

  @Test
  void theDialCarriesNoIdentityInThePath() throws Exception {
    Host host = host((h, message) -> h.reply(message));

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);

    assertEquals(ExitCode.OK, code);
    // The workspace control socket identifies its caller by a path parameter and that is its known
    // impersonation bug. The path here carries no identity at all; the bearer proves the run and
    // the Hello names the launch.
    assertEquals("/ci/daemon", host.requestPath);
    assertEquals("Bearer run-t0ken", host.headers.get(ControlSocket.HEADER_AUTHORIZATION));
    assertEquals("daemon-1", host.first(Hello.class).daemonId());
  }

  @Test
  void aRunTokenIsPresentedAsABearerAndCarriesNoOtherHeader() throws Exception {
    Host host = host((h, message) -> h.reply(message));

    int code = runDaemon(tokenEnv(host.url("/ci/daemon")), 30).get(30, TimeUnit.SECONDS);

    assertEquals(ExitCode.OK, code);
    assertEquals("Bearer run-t0ken", host.headers.get(ControlSocket.HEADER_AUTHORIZATION));
    // The edge strips asserted identity on every inbound request; a daemon that still sent it would
    // be presenting exactly the claim the token exists to replace.
    assertFalse(host.headers.contains("X-Qits-User"));
    assertFalse(host.headers.contains("X-Qits-Roles"));
    // And it strips X-Qits-* of every shape, so an id/secret pair would travel here for nothing:
    // the token already proves this container's run, and which launch it is travels in the Hello
    // that follows instead — never as a header. Spelled out here because the daemon no longer has
    // a constant for a header it does not send.
    assertFalse(host.headers.contains("X-Qits-Ci-Daemon-Id"));
    assertFalse(host.headers.contains("X-Qits-Ci-Daemon-Secret"));
    assertFalse(
        host.headers.names().stream().anyMatch(name -> name.toLowerCase().startsWith("x-qits-")));
    // The subject is for the daemon's own log line and is never announced.
    assertFalse(host.headers.entries().toString().contains("run:42"));
  }

  @Test
  void aWssUrlIsDialledOverTlsAgainstTheDefaultTrustStore() throws Exception {
    TestTls tls = TestTls.generate(workDir.resolve("tls"));
    Host host = host((h, message) -> h.reply(message), tls);

    int code;
    String previous = System.getProperty("javax.net.ssl.trustStore");
    // The default trust store and not a trust option on the client: that is the path the native
    // binary takes with its embedded cacerts, and pointing the JDK's default at the stub's root is
    // the only way to walk it with a certificate no public root signed.
    System.setProperty("javax.net.ssl.trustStore", tls.trustStore().toString());
    System.setProperty("javax.net.ssl.trustStorePassword", TestTls.PASSWORD);
    System.setProperty("javax.net.ssl.trustStoreType", "PKCS12");
    try {
      code = runDaemon(tokenEnv(host.tlsUrl("/ci/daemon")), 5_000).get(30, TimeUnit.SECONDS);
    } finally {
      if (previous == null) {
        System.clearProperty("javax.net.ssl.trustStore");
      } else {
        System.setProperty("javax.net.ssl.trustStore", previous);
      }
      System.clearProperty("javax.net.ssl.trustStorePassword");
      System.clearProperty("javax.net.ssl.trustStoreType");
    }

    assertEquals(ExitCode.OK, code);
    assertEquals("/ci/daemon", host.requestPath);
    assertEquals("Bearer run-t0ken", host.headers.get(ControlSocket.HEADER_AUTHORIZATION));
    assertNotNull(host.first(Hello.class));
  }

  @Test
  void aWssHostWhoseCertificateIsNotTrustedIsADialFailureRatherThanAnUnverifiedConnection()
      throws Exception {
    TestTls tls = TestTls.generate(workDir.resolve("tls"));
    Host host = host((h, message) -> h.reply(message), tls);

    // No trust store pointed at the stub: the JDK's own roots, which never signed it. A client that
    // quietly trusted everything would register here, and hand its bearer to whoever answered.
    int code = runDaemon(tokenEnv(host.tlsUrl("/ci/daemon")), 400).get(30, TimeUnit.SECONDS);

    assertEquals(ExitCode.DIAL_FAILED, code);
    assertNull(host.headers);
  }

  @Test
  void aUrlWithAQueryIsDialledVerbatimRatherThanReassembled() throws Exception {
    Host host = host((h, message) -> h.reply(message));

    int code = runDaemon(host.url("/ci/daemon?x=1"), ready(), 30).get(30, TimeUnit.SECONDS);

    assertEquals(ExitCode.OK, code);
    assertEquals("/ci/daemon?x=1", host.requestUri);
  }

  @Test
  void aStepRunsAndItsOutputAndResultReachTheHostBeforeTheSocketCloses() throws Exception {
    Host host = host((h, message) -> h.reply(message, "echo hello; echo oops >&2; exit 4"));

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(
        new Hello("daemon-1", CiDaemonProtocol.CAPABILITY_VERSION), host.first(Hello.class));
    assertNotNull(host.first(Initialized.class));
    assertNull(host.first(InitFailed.class));
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertTrue(out.toString().contains("hello"), out::toString);
    assertTrue(out.toString().contains("oops"), out::toString);
    StepFinished finished = host.first(StepFinished.class);
    assertEquals(4, finished.exitCode());
    assertFalse(finished.timedOut());
    // The terminal frame is the LAST thing on the wire: chunks are drained before it is sent, so a
    // host that stops reading at StepFinished has already seen everything the step printed.
    assertEquals(StepFinished.class, host.received.get(host.received.size() - 1).getClass());
  }

  @Test
  void aHealthyLeaseLogsItsAckWorktreeAndEachStepBeyondAwaitingAck() throws Exception {
    // qits-2522: nothing on this path logged at INFO past "awaiting Ack", so a person reading the
    // container log of a healthy build saw the same line a hung one shows.
    Host host = host((h, message) -> h.reply(message, "exit 7"));
    List<String> logged = Collections.synchronizedList(new ArrayList<>());

    int code =
        withTelemetryHandler(
            Telemetry.off(),
            logged,
            () -> runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    List<String> lifecycle =
        logged.stream()
            .filter(
                line ->
                    line.contains("ci-daemon registered as")
                        || line.contains("ci-daemon acknowledged by the host")
                        || line.contains("ci-daemon worktree ready")
                        || line.contains("ci-daemon running step")
                        || line.contains("ci-daemon step 0 finished"))
            .toList();
    assertEquals(5, lifecycle.size(), () -> "logged: " + logged);
    assertTrue(lifecycle.get(0).contains("awaiting Ack"), lifecycle::toString);
    assertTrue(lifecycle.get(1).contains("acknowledged by the host"), lifecycle::toString);
    assertTrue(lifecycle.get(2).contains("worktree ready"), lifecycle::toString);
    assertTrue(lifecycle.get(3).contains("running step 0"), lifecycle::toString);
    assertTrue(lifecycle.get(4).contains("finished: exit 7"), lifecycle::toString);
  }

  @Test
  void anAckCarryingACapabilityVersionThisBinaryDoesNotKnowEndsTheProcessNonzero()
      throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION + 7));
              }
            });

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.CAPABILITY_MISMATCH, code);
    // No compat mode, and nothing half-done: the daemon does not clone for a host it cannot talk to.
    assertNull(host.first(Initialized.class));
  }

  @Test
  void anAckOfCapabilityTwoIsUnderstoodBecauseThreeOnlyAddedContinue() throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(2));
              } else if (message instanceof Initialized) {
                h.send(new RunStep("c1", 0, "true", 30, Map.of()));
              }
            });

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(4, host.first(Hello.class).capabilityVersion(), "the daemon announces 4");
    assertNotNull(host.first(StepFinished.class));
    assertTrue(DaemonMain.understands(2));
    assertTrue(DaemonMain.understands(3));
    assertTrue(DaemonMain.understands(4));
    assertFalse(DaemonMain.understands(1));
    assertFalse(DaemonMain.understands(5));
  }

  /** A host acking {@code capability}, answering Initialized with a step, the step with Close. */
  private Host hostAcking(int capability) throws Exception {
    return host(
        (h, message) -> {
          if (message instanceof Hello) {
            h.send(new Ack(capability));
          } else if (message instanceof Initialized) {
            h.send(new RunStep("c1", 0, "true", 30, Map.of()));
          }
        });
  }

  /**
   * A worktree whose preparation reports progress the way the sampler does, a few times over a
   * stretch long enough for the Ack's release to have opened the socket's gate.
   */
  private ScriptedWorktree reportingWorktree() {
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);
    worktree.reports =
        List.of(
            new InitProgress(InitProgress.Phase.LOCK_WAIT, 0),
            new InitProgress(InitProgress.Phase.MIRROR_FETCH, 4096),
            new InitProgress(InitProgress.Phase.MIRROR_FETCH, 65536));
    return worktree;
  }

  @Test
  void aHostThatAckedCapabilityFourHearsTheSetupProgressBeforeInitialized() throws Exception {
    Host host = hostAcking(4);

    int code =
        runDaemon(host.url("/ci/daemon"), reportingWorktree(), 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    List<InitProgress> progress = host.all(InitProgress.class);
    assertEquals(
        List.of(
            new InitProgress(InitProgress.Phase.LOCK_WAIT, 0),
            new InitProgress(InitProgress.Phase.MIRROR_FETCH, 4096),
            new InitProgress(InitProgress.Phase.MIRROR_FETCH, 65536)),
        progress);
    synchronized (host.received) {
      // Every snapshot precedes the Initialized it led up to: none may arrive after it.
      int initialized = indexOfFirst(host.received, Initialized.class);
      int lastProgress = -1;
      for (int i = 0; i < host.received.size(); i++) {
        if (host.received.get(i) instanceof InitProgress) {
          lastProgress = i;
        }
      }
      assertTrue(initialized > lastProgress, () -> "out of order: " + host.received);
    }
  }

  @Test
  void aHostThatAckedCapabilityThreeIsNeverSentSetupProgressAndTheRunStillCompletes()
      throws Exception {
    // A capability-3 host's codec does not know the frame: sending it would be an undecodable frame
    // logged every ten seconds of setup. The daemon speaking 4 stays silent instead, as before.
    Host host = hostAcking(3);
    ScriptedWorktree worktree = reportingWorktree();

    int code = runDaemon(host.url("/ci/daemon"), worktree, 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(3, worktree.reported.get(), "the worktree reported; the daemon kept it back");
    assertEquals(List.of(), host.all(InitProgress.class));
    assertNotNull(host.first(Initialized.class));
    assertNotNull(host.first(StepFinished.class));
  }

  @Test
  void aContinuesRefetchReportsProgressToAHostAtCapabilityFour() throws Exception {
    Host host =
        host(
            (h, message) -> {
              switch (message) {
                case Hello hello -> h.send(new Ack(4));
                case Initialized i -> h.send(new RunStep("p1", 0, "true", 30, Map.of()));
                case StepFinished f when f.correlationId().equals("p1") -> h.send(phaseTwo());
                case Continued c -> h.send(new RunStep("p2", 0, "true", 30, Map.of()));
                case StepFinished f -> h.send(new Close());
                default -> {}
              }
            });
    host.closeAfterStep = false;
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);
    worktree.continueReports = List.of(new InitProgress(InitProgress.Phase.MIRROR_FETCH, 777));

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), worktree, 30, 10_000).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(
        List.of(new InitProgress(InitProgress.Phase.MIRROR_FETCH, 777)),
        host.all(InitProgress.class));
    synchronized (host.received) {
      assertTrue(
          indexOfFirst(host.received, InitProgress.class)
              < indexOfFirst(host.received, Continued.class),
          () -> "out of order: " + host.received);
    }
  }

  /** The second run of a release request, as qits-ci sends it after the first run's last step. */
  private static Continue phaseTwo() {
    return new Continue(
        "run-10",
        "2026.1031.120000",
        "fedcba9876543210",
        "next-t0ken",
        Map.of(
            "QITS_CI_RUN_ID", "run-10",
            "QITS_CI_SHA", "fedcba9876543210",
            "QITS_TOKEN_SUBJECT", "run:10",
            "QITS_MAVEN_AUTH_PSW", "maven-secret"));
  }

  @Test
  void aContinueAfterTheLastStepMovesTheWorktreeAndTheNextRunStartsAgainAtStepZero()
      throws Exception {
    Host host =
        host(
            (h, message) -> {
              switch (message) {
                case Hello hello -> h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                case Initialized i ->
                    h.send(new RunStep("p1", 0, "echo \"one $QITS_CI_RUN_ID\"", 30, Map.of()));
                case StepFinished f when f.correlationId().equals("p1") -> h.send(phaseTwo());
                case Continued c ->
                    h.send(
                        new RunStep(
                            "p2",
                            0,
                            "echo \"two $QITS_CI_RUN_ID $QITS_TOKEN $QITS_MAVEN_AUTH_PSW $MINE\"",
                            30,
                            Map.of("MINE", "step-own")));
                case StepFinished f -> h.send(new Close());
                default -> {}
              }
            });
    host.closeAfterStep = false;
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), worktree, 30, 10_000).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(new Continued("run-10"), host.first(Continued.class));
    assertNull(host.first(ContinueFailed.class));
    List<StepFinished> finished = host.all(StepFinished.class);
    assertEquals(List.of("p1", "p2"), finished.stream().map(StepFinished::correlationId).toList());
    assertEquals(List.of(0, 0), finished.stream().map(StepFinished::stepIndex).toList());
    // The second run's RunStep{0} ran rather than being answered with the first run's result.
    assertEquals(2, stepsCreated.get());
    // The worktree was moved, once, to the Continue's tag and sha, with the new run's identity
    // over git — its token included, which is what the credential helper answers with.
    assertEquals(1, worktree.continuations.size());
    List<Object> moved = worktree.continuations.getFirst();
    assertEquals("2026.1031.120000", moved.get(0));
    assertEquals("fedcba9876543210", moved.get(1));
    @SuppressWarnings("unchecked")
    Map<String, String> gitEnv = (Map<String, String>) moved.get(2);
    assertEquals("next-t0ken", gitEnv.get("QITS_TOKEN"));
    // A step before the Continue sees the lease env; one after it sees the new run's identity
    // between the lease env and its own.
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertTrue(out.toString().contains("two run-10 next-t0ken maven-secret step-own"), out::toString);
    assertFalse(out.toString().contains("one run-10"), out::toString);
    // seq is the lease's: it goes on counting across the Continue rather than restarting.
    List<Long> seqs = host.all(StepChunk.class).stream().map(StepChunk::seq).toList();
    assertEquals(seqs.stream().sorted().distinct().toList(), seqs);
    assertEquals(1, worktree.removals.get(), "Close removes the one worktree");
  }

  @Test
  void aContinueWhileAStepRunsIsNotIdleAndTheRunningStepFinishesNormally() throws Exception {
    Host host =
        host(
            (h, message) -> {
              switch (message) {
                case Hello hello -> h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                case Initialized i ->
                    h.send(new RunStep("c1", 0, "echo started; sleep 1; echo done", 30, Map.of()));
                case StepChunk chunk when chunk.text().contains("started") -> h.send(phaseTwo());
                case StepFinished f -> h.send(new Close());
                default -> {}
              }
            });
    host.closeAfterStep = false;
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), worktree, 30, 10_000).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    ContinueFailed refused = host.first(ContinueFailed.class);
    assertNotNull(refused, () -> "expected NOT_IDLE in " + host.received);
    assertEquals("run-10", refused.runId());
    assertEquals(ContinueFailed.Reason.NOT_IDLE, refused.reason());
    assertNull(host.first(Continued.class));
    assertTrue(worktree.continuations.isEmpty(), "the worktree was not touched");
    StepFinished finished = host.first(StepFinished.class);
    assertEquals(0, finished.exitCode());
    assertFalse(finished.timedOut());
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertEquals("started\ndone\n", out.toString());
  }

  @Test
  void aContinueWhoseShaCannotBeFetchedIsReportedAndTheDaemonStaysUpUntilClose()
      throws Exception {
    AtomicInteger stepsAfterFailure = new AtomicInteger();
    Host host =
        host(
            (h, message) -> {
              switch (message) {
                case Hello hello -> h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                case Initialized i -> h.send(new RunStep("p1", 0, "true", 30, Map.of()));
                case StepFinished f when f.correlationId().equals("p1") -> h.send(phaseTwo());
                case ContinueFailed failed ->
                    // Answered only after a pause: the daemon has to still be there for it.
                    vertx.setTimer(300, id -> h.send(new Close()));
                case StepFinished f -> stepsAfterFailure.incrementAndGet();
                default -> {}
              }
            });
    host.closeAfterStep = false;
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);
    worktree.continuation =
        new MirrorWorktree.Continuation(
            ContinueFailed.Reason.FETCH_FAILED, "fatal: couldn't find remote ref refs/tags/x");

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), worktree, 30, 10_000).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    ContinueFailed failed = host.first(ContinueFailed.class);
    assertEquals(
        new ContinueFailed(
            "run-10",
            ContinueFailed.Reason.FETCH_FAILED,
            "fatal: couldn't find remote ref refs/tags/x"),
        failed);
    assertNull(host.first(Continued.class));
    assertEquals(0, stepsAfterFailure.get());
    assertEquals(1, worktree.removals.get());
  }

  @Test
  void aReDialAfterAContinuePresentsTheNewRunsTokenAndResendsTheUnansweredContinued()
      throws Exception {
    List<String> bearers = Collections.synchronizedList(new ArrayList<>());
    Host host =
        host(
            (h, message) -> {
              switch (message) {
                case Hello hello -> {
                  bearers.add(h.headers.get(ControlSocket.HEADER_AUTHORIZATION));
                  h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                }
                case Initialized i -> h.send(new RunStep("p1", 0, "true", 30, Map.of()));
                case StepFinished f when f.correlationId().equals("p1") -> h.send(phaseTwo());
                case Continued c when h.upgrades.get() == 1 ->
                    h.socket.close(); // the edge goes away before the host answered it
                case Continued c ->
                    h.send(new RunStep("p2", 0, "echo \"$QITS_TOKEN\"", 30, Map.of()));
                case StepFinished f -> h.send(new Close());
                default -> {}
              }
            });
    host.closeAfterStep = false;

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), 30, 10_000, 10_000)
            .get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(2, host.upgrades.get(), "one re-dial");
    assertEquals(List.of("Bearer run-t0ken", "Bearer next-t0ken"), bearers);
    assertEquals(
        1,
        host.receivedOn(2).stream().filter(Continued.class::isInstance).count(),
        () -> "Continued sent again on the new socket: " + host.receivedOn(2));
    assertEquals(
        List.of("p1", "p2"),
        host.all(StepFinished.class).stream().map(StepFinished::correlationId).toList());
  }

  private static final String NEW_AUTH = "{\"auths\":{\"registry.qits.example\":{\"auth\":\"bmV4dA==\"}}}";

  /** phaseTwo() as a lease with a registry credential receives it. */
  private static Continue phaseTwoWithRegistry() {
    Map<String, String> env = new java.util.HashMap<>(phaseTwo().env());
    env.put("QITS_CI_REGISTRY_AUTH_CONFIG", NEW_AUTH);
    Continue base = phaseTwo();
    return new Continue(base.runId(), base.branch(), base.sha(), base.token(), env);
  }

  /** Phase 1, then the Continue, then one phase-2 step running {@code script}, then Close. */
  private Host continuingHost(Continue next, String script) throws Exception {
    Host host =
        host(
            (h, message) -> {
              switch (message) {
                case Hello hello -> h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                case Initialized i -> h.send(new RunStep("p1", 0, "true", 30, Map.of()));
                case StepFinished f when f.correlationId().equals("p1") -> h.send(next);
                case Continued c -> h.send(new RunStep("p2", 0, script, 30, Map.of()));
                case ContinueFailed failed -> vertx.setTimer(300, id -> h.send(new Close()));
                case StepFinished f -> h.send(new Close());
                default -> {}
              }
            });
    host.closeAfterStep = false;
    return host;
  }

  private CompletableFuture<Integer> runDaemon(
      DaemonEnv env, DaemonMain.Worktree initializer, CredentialRefresh credentials) {
    DaemonMain daemon =
        new DaemonMain(
            vertx,
            env,
            new ControlSocket.Settings(10_000, 30, 50, 200, 2_000),
            initializer,
            this::step,
            Telemetry.off(),
            credentials);
    return CompletableFuture.supplyAsync(daemon::run);
  }

  @Test
  void aContinueRePointsEveryCredentialTheBootstrapBakedAtTheNewRunsToken() throws Exception {
    Path baked = workDir.resolve("baked");
    Path docker = baked.resolve("docker");
    Files.createDirectories(docker);
    Files.writeString(docker.resolve("config.json"), "{\"auths\":{\"x\":{\"auth\":\"b2xk\"}}}");
    Path deploy = baked.resolve("qits-deploy-settings.xml");
    Files.writeString(
        deploy,
        "<value>Bearer run-t0ken</value>\n<value>Bearer run-t0ken</value>\n"
            + "<value>Bearer run-t0ken</value>\n");
    Files.setPosixFilePermissions(
        deploy, java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
    Path npmrc = baked.resolve("home/.npmrc");
    Files.createDirectories(npmrc.getParent());
    Files.writeString(
        npmrc,
        "color=false\n//registry.qits.example/:_authToken=run-t0ken\n"
            + "//mirror.qits.example/:_authToken=run-t0ken\n");
    CredentialRefresh credentials =
        new CredentialRefresh(
            Map.of("QITS_PUBLISH_TOKEN", "run-t0ken", "QITS_TOKEN", "run-t0ken", "CI", "true"),
            docker,
            deploy,
            npmrc);
    Host host = continuingHost(phaseTwoWithRegistry(), "echo \"publish=$QITS_PUBLISH_TOKEN\"");

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), credentials).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(new Continued("run-10"), host.first(Continued.class), host.received::toString);
    assertEquals(NEW_AUTH, Files.readString(docker.resolve("config.json")));
    assertEquals(
        "rw-------",
        java.nio.file.attribute.PosixFilePermissions.toString(
            Files.getPosixFilePermissions(docker.resolve("config.json"))));
    String settings = Files.readString(deploy);
    assertFalse(settings.contains("run-t0ken"), settings);
    assertEquals(3, settings.split("Bearer next-t0ken", -1).length - 1, settings);
    assertEquals(
        "rw-------",
        java.nio.file.attribute.PosixFilePermissions.toString(
            Files.getPosixFilePermissions(deploy)));
    assertEquals(
        "color=false\n//registry.qits.example/:_authToken=next-t0ken\n"
            + "//mirror.qits.example/:_authToken=next-t0ken\n",
        Files.readString(npmrc));
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertEquals("publish=next-t0ken\n", out.toString());
    try (var left = Files.list(baked)) {
      assertTrue(
          left.noneMatch(p -> p.getFileName().toString().endsWith(".tmp")), "no temp file left");
    }
  }

  @Test
  void aCredentialFileThatCannotBeWrittenFailsTheContinueAndTheDaemonStaysUpUntilClose()
      throws Exception {
    Path notADirectory = workDir.resolve("a-file");
    Files.writeString(notADirectory, "x");
    CredentialRefresh credentials =
        new CredentialRefresh(Map.of(), notADirectory.resolve("docker"), null, null);
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);
    Host host = continuingHost(phaseTwoWithRegistry(), "true");

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), worktree, credentials)
            .get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    ContinueFailed failed = host.first(ContinueFailed.class);
    assertNotNull(failed, host.received::toString);
    assertEquals(ContinueFailed.Reason.CHECKOUT_FAILED, failed.reason());
    assertTrue(failed.detail().startsWith("credentials: "), failed.detail());
    assertFalse(failed.detail().contains("next-t0ken"), failed.detail());
    assertNull(host.first(Continued.class));
    assertTrue(worktree.continuations.isEmpty(), "the worktree does not move under bad credentials");
    assertEquals(List.of("p1"), host.all(StepFinished.class).stream().map(StepFinished::correlationId).toList());
  }

  @Test
  void aMatchingAckIsConfirmedBeforeTheCloneStarts() throws Exception {
    Host host = host((h, message) -> h.reply(message));

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    List<CiDaemonMessage> received = host.received;
    int ackReceivedAt = indexOfFirst(received, AckReceived.class);
    int initializedAt = indexOfFirst(received, Initialized.class);
    assertTrue(ackReceivedAt >= 0, "expected an AckReceived confirming the host's Ack");
    assertTrue(
        ackReceivedAt < initializedAt,
        "AckReceived must reach the host before the clone's own Initialized: " + received);
  }

  @Test
  void aFailedCheckoutIsReportedAsInitFailedAndTheDaemonExitsNonzero() throws Exception {
    Host host = host((h, message) -> h.reply(message));

    int code =
        runDaemon(
                host.url("/ci/daemon"),
                worktree(
                    () ->
                        new MirrorWorktree.Preparation(
                            InitFailed.Reason.SHA_GONE, "fatal: reference is not a tree")),
                30)
            .get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    // The frame carries the outcome the host branches on; the exit code says the container did not
    // run its step. Those are two different statements and both are true.
    assertEquals(ExitCode.INIT_FAILED_SENT, code);
    InitFailed failed = host.first(InitFailed.class);
    assertEquals(InitFailed.Reason.SHA_GONE, failed.reason());
    assertEquals("fatal: reference is not a tree", failed.detail());
    assertNull(host.first(Initialized.class));
  }

  @Test
  void aSocketDroppedMidStepIsReDialledAndTheStepFinishesOnTheNewSocket() throws Exception {
    AtomicInteger initializations = new AtomicInteger();
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                if (h.upgrades.get() == 1) {
                  h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                } else {
                  // Re-admit late, as a host behind a redeploying edge does: the step finishes
                  // while the daemon is waiting, so its last output and its result are both held.
                  ServerWebSocket ws = h.socket;
                  vertx.setTimer(
                      1_000,
                      id ->
                          ws.writeTextMessage(
                              new JsonObject(
                                      CiDaemonCodec.encode(
                                          new Ack(CiDaemonProtocol.CAPABILITY_VERSION)))
                                  .encode()));
                }
              } else if (message instanceof Initialized) {
                h.send(
                    new RunStep(
                        "c1", 0, "echo before; sleep 0.3; echo during; exit 3", 300, Map.of()));
              } else if (message instanceof StepChunk && h.upgrades.get() == 1) {
                h.socket.close(); // the edge goes away with the step demonstrably running
              }
            });

    int code =
        runDaemon(
                tokenEnv(host.url("/ci/daemon")),
                worktree(
                    () -> {
                      initializations.incrementAndGet();
                      return MirrorWorktree.Preparation.READY;
                    }),
                30,
                10_000,
                10_000)
            .get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(2, host.upgrades.get(), "one re-dial");
    assertEquals(2, host.all(Hello.class).size(), "a Hello on each socket");
    assertEquals(1, initializations.get(), "a second Ack must not clone again");
    assertEquals(1, host.all(Initialized.class).size());
    assertEquals(1, host.all(AckReceived.class).size());
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertTrue(out.toString().contains("before"), out::toString);
    assertTrue(out.toString().contains("during"), out::toString);
    // The held output reached the new socket, in seq order and ahead of the result.
    List<CiDaemonMessage> second = host.receivedOn(2);
    assertEquals(Hello.class, second.get(0).getClass(), () -> "Hello first: " + second);
    assertEquals(StepFinished.class, second.get(second.size() - 1).getClass(), second::toString);
    List<Long> seqs =
        second.stream()
            .filter(StepChunk.class::isInstance)
            .map(m -> ((StepChunk) m).seq())
            .toList();
    assertFalse(seqs.isEmpty(), () -> "expected held chunks replayed on the new socket: " + second);
    assertEquals(seqs.stream().sorted().toList(), seqs);
    assertEquals(3, host.first(StepFinished.class).exitCode());
  }

  @Test
  void anInitializedTheHostNeverAnsweredIsSentAgainOnTheNewSocket() throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                if (h.upgrades.get() == 1) {
                  // Written and read here, but the socket goes before any RunStep: from the host's
                  // side the frame may as well have been lost with the edge.
                  h.socket.close();
                } else {
                  h.send(new RunStep("c1", 0, "echo resumed", 300, Map.of()));
                }
              }
            });

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), 30, 10_000, 10_000)
            .get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(2, host.upgrades.get());
    assertEquals(1, host.receivedOn(2).stream().filter(Initialized.class::isInstance).count());
    assertNotNull(host.first(StepFinished.class));
  }

  @Test
  void aSocketThatCannotBeReEstablishedWithinTheReconnectBudgetExitsSocketClosedEarly()
      throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.closeServer(); // the host has reaped us; nothing answers the re-dial
              }
            });

    long startedAt = System.nanoTime();
    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), 30, 10_000, 600)
            .get(30, TimeUnit.SECONDS);
    long elapsedMillis = (System.nanoTime() - startedAt) / 1_000_000L;

    assertEquals(ExitCode.SOCKET_CLOSED_EARLY, code);
    assertTrue(elapsedMillis >= 500, () -> "the close ended the daemon before any re-dial: " + elapsedMillis + "ms");
    assertTrue(elapsedMillis < 10_000, () -> "the reconnect budget did not bound the retry: " + elapsedMillis + "ms");
  }

  /**
   * qits-2163, the 2026-11-12 edge outage in miniature: the socket drops with a step running and
   * every re-dial is refused for more than three reconnect budgets. The step can still be running, so
   * the daemon keeps re-dialling past the budget, is re-admitted once the host is back, and the step
   * finishes with its own exit code — no SOCKET_CLOSED_EARLY teardown.
   */
  @Test
  void aHostUnreachableForLongerThanTheReconnectBudgetWhileAStepRunsIsReDialledUntilItIsBack()
      throws Exception {
    java.util.concurrent.atomic.AtomicBoolean dropped =
        new java.util.concurrent.atomic.AtomicBoolean();
    java.util.concurrent.atomic.AtomicLong droppedAt = new java.util.concurrent.atomic.AtomicLong();
    java.util.concurrent.atomic.AtomicLong backAt = new java.util.concurrent.atomic.AtomicLong();
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                if (h.upgrades.get() > 1) {
                  backAt.set(System.nanoTime());
                }
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.send(
                    new RunStep(
                        "c1", 0, "echo before; sleep 2.5; echo after; exit 4", 300, Map.of()));
              } else if (message instanceof StepChunk && dropped.compareAndSet(false, true)) {
                // The edge goes dark with the step running, and stays dark past the budget.
                h.rejecting = true;
                droppedAt.set(System.nanoTime());
                h.socket.close();
                vertx.setTimer(2_000, id -> h.rejecting = false);
              }
            });

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), 30, 10_000, 600)
            .get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code, "re-admitted and closed by the host, not SOCKET_CLOSED_EARLY");
    assertTrue(host.rejected.get() >= 2, () -> "re-dials refused: " + host.rejected.get());
    long gapMillis = (backAt.get() - droppedAt.get()) / 1_000_000L;
    assertTrue(gapMillis >= 3 * 600, () -> "back after three budgets, not inside one: " + gapMillis);
    assertEquals(2, host.upgrades.get(), "one admitted re-dial");
    StepFinished finished = host.first(StepFinished.class);
    assertNotNull(finished);
    assertEquals(4, finished.exitCode(), "the step's own result");
    assertFalse(finished.timedOut());
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertTrue(out.toString().contains("after"), out::toString);
  }

  /** A host that refuses the re-dial outright (1008: the launch is gone) is not waited out. */
  @Test
  void aReDialTheHostRefusesWhileAStepRunsEndsWithinTheReconnectBudget() throws Exception {
    java.util.concurrent.atomic.AtomicBoolean dropped =
        new java.util.concurrent.atomic.AtomicBoolean();
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                if (h.upgrades.get() == 1) {
                  h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                } else {
                  h.socket.close((short) 1008, "UNKNOWN_DAEMON");
                }
              } else if (message instanceof Initialized) {
                h.send(new RunStep("c1", 0, "echo before; sleep 20", 300, Map.of()));
              } else if (message instanceof StepChunk && dropped.compareAndSet(false, true)) {
                h.socket.close();
              }
            });

    long startedAt = System.nanoTime();
    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), 30, 10_000, 600)
            .get(30, TimeUnit.SECONDS);
    long elapsedMillis = (System.nanoTime() - startedAt) / 1_000_000L;

    assertEquals(ExitCode.SOCKET_CLOSED_EARLY, code);
    assertTrue(host.upgrades.get() >= 2, () -> "expected a re-dial, saw " + host.upgrades.get());
    assertTrue(elapsedMillis < 10_000, () -> "a refusal must not be held for: " + elapsedMillis + "ms");
  }

  /** The hold is the step's own deadline plus one budget, not forever. */
  @Test
  void aHostThatNeverComesBackIsReDialledOnlyUntilTheStepsDeadlineAndOneBudgetMore()
      throws Exception {
    java.util.concurrent.atomic.AtomicBoolean dropped =
        new java.util.concurrent.atomic.AtomicBoolean();
    java.util.concurrent.atomic.AtomicLong droppedAt = new java.util.concurrent.atomic.AtomicLong();
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                // A two-second step whose clock may not pause at all: it can run for 2s, no more.
                h.send(
                    new RunStep(
                        "c1",
                        0,
                        "echo before; sleep 30",
                        2,
                        Map.of("QITS_CI_BUILDER_WAIT_MAX_SECONDS", "0")));
              } else if (message instanceof StepChunk && dropped.compareAndSet(false, true)) {
                h.rejecting = true;
                droppedAt.set(System.nanoTime());
                h.socket.close();
              }
            });

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), 30, 10_000, 600)
            .get(30, TimeUnit.SECONDS);
    long outageMillis = (System.nanoTime() - droppedAt.get()) / 1_000_000L;

    assertEquals(ExitCode.SOCKET_CLOSED_EARLY, code);
    assertTrue(outageMillis >= 2_000, () -> "held past the budget for the step: " + outageMillis);
    assertTrue(outageMillis < 10_000, () -> "bounded by the step's deadline: " + outageMillis);
  }

  @Test
  void aHostThatAcceptsTheReDialButNeverSpeaksDoesNotResetTheReconnectBudget() throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (h.upgrades.get() > 1) {
                h.socket.close(); // upgrade, then hang up on the Hello: not a re-admission
              } else if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.socket.close();
              }
            });

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), 30, 10_000, 600)
            .get(30, TimeUnit.SECONDS);

    assertEquals(ExitCode.SOCKET_CLOSED_EARLY, code);
    assertTrue(host.upgrades.get() >= 2, () -> "expected a re-dial, saw " + host.upgrades.get());
  }

  @Test
  void aCloseTheDaemonAsksForItselfIsNeverReDialled() throws Exception {
    Host host = host((h, message) -> {});
    CompletableFuture<Void> connected = new CompletableFuture<>();
    AtomicInteger outages = new AtomicInteger();
    ControlSocket socket =
        new ControlSocket(
            vertx,
            host.url("/ci/daemon"),
            "run-t0ken",
            new ControlSocket.Settings(10_000, 5_000, 50, 200, 5_000),
            new ControlSocket.Listener() {
              @Override
              public void onConnected() {
                connected.complete(null);
              }

              @Override
              public void onReconnected() {
                outages.incrementAndGet();
              }

              @Override
              public void onDisconnected() {
                outages.incrementAndGet();
              }

              @Override
              public void onMessage(CiDaemonMessage message) {}

              @Override
              public void onClosed() {
                outages.incrementAndGet();
              }

              @Override
              public void onDialFailed(String detail) {}
            });
    try {
      socket.start();
      connected.get(10, TimeUnit.SECONDS);
      socket.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
      host.awaitDrained();
      // Several backoffs' worth: a re-dial would have upgraded again by now.
      Thread.sleep(600);

      assertEquals(1, host.upgrades.get());
      assertEquals(0, outages.get());
    } finally {
      socket.shutdown();
    }
  }

  @Test
  void aHostThatCannotBeReachedEndsTheDialWithinItsBudgetRatherThanRetryingForever()
      throws Exception {
    // A port with nothing on it. The budget is a total across attempts, so this must end promptly:
    // the container is one the host will reap on its own register timeout anyway.
    long startedAt = System.nanoTime();
    int code =
        runDaemon("ws://127.0.0.1:1/ci/daemon", ready(), 400).get(30, TimeUnit.SECONDS);
    long elapsedMillis = (System.nanoTime() - startedAt) / 1_000_000L;

    assertEquals(ExitCode.DIAL_FAILED, code);
    assertTrue(elapsedMillis < 10_000, () -> "the dial budget did not bound the retry: " + elapsedMillis + "ms");
  }

  @Test
  void aMalformedDialUrlEndsImmediatelyBecauseItWillNotBecomeParseableOnRetry() throws Exception {
    int code = runDaemon("not a url at all", ready(), 30_000).get(30, TimeUnit.SECONDS);

    assertEquals(ExitCode.DIAL_FAILED, code);
  }

  @Test
  void anEnvironmentMissingItsTokenExitsBeforeAnythingIsDialledAndNamesTheVariable() {
    DaemonEnv env =
        new DaemonEnv(
            "ws://127.0.0.1:1/ci/daemon", "daemon-1", "file:///origin", "main", "abc123f", "", "", "run-9");

    int code = runToExit(env);

    assertEquals(ExitCode.MISCONFIGURED, code);
    assertEquals(2, code);
    assertEquals("QITS_TOKEN", env.missing());
  }

  @Test
  void aBlankTokenIsAMissingTokenRatherThanAnEmptyBearer() {
    DaemonEnv env =
        new DaemonEnv(
            "ws://127.0.0.1:1/ci/daemon", "daemon-1", "file:///origin", "main", "abc123f", "  ", "", "run-9");

    assertEquals(ExitCode.MISCONFIGURED, runToExit(env));
    assertEquals("QITS_TOKEN", env.missing());
  }

  @Test
  void aCompleteEnvironmentIsMissingNothing() {
    assertNull(tokenEnv("ws://127.0.0.1:1/ci/daemon").missing());
  }

  @Test
  void aCancelAfterRunStepEndsTheStepWithAStepFinishedRatherThanASilence() throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.send(new RunStep("c1", 0, "echo started; sleep 60", 300, Map.of()));
              } else if (message instanceof StepChunk) {
                // The step is demonstrably running; cancel it.
                h.send(new Cancel("c1"));
              }
            });

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(60, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    StepFinished finished = host.first(StepFinished.class);
    assertNotNull(finished, "a cancelled step still finishes — the host must not await a silence");
    assertFalse(finished.timedOut(), "a cancellation is not a timeout");
  }

  @Test
  void aCancelWithNoStepRunningEndsTheProcess() throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.send(new Cancel("c1"));
              }
            });

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);

    assertEquals(ExitCode.CANCELLED_BEFORE_STEP, code);
  }

  @Test
  void heartbeatsRunUnderneathTheConversationFromDialUntilClose() throws Exception {
    AtomicInteger heartbeats = new AtomicInteger();
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Heartbeat) {
                heartbeats.incrementAndGet();
                return;
              }
              // Hold the step open long enough for a few beats: the host's step timeout is a
              // backstop, not a liveness probe, so a step printing nothing must still look alive.
              h.reply(message, "sleep 1");
            });

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30, 100).get(30, TimeUnit.SECONDS);

    assertEquals(ExitCode.OK, code);
    assertTrue(heartbeats.get() >= 2, () -> "expected heartbeats, saw " + heartbeats.get());
  }

  @Test
  void anUndecodableFrameFromTheHostIsDroppedRatherThanEndingTheConnection() throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.socket.writeTextMessage("{\"type\":\"nonsense\"}");
                h.socket.writeTextMessage("not json at all");
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.send(new RunStep("c1", 0, "echo survived", 30, Map.of()));
              }
            });

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    // The daemon is the party that can least afford to die of a frame it did not understand: to the
    // host it would be indistinguishable from a container that went quiet mid-step.
    assertEquals(ExitCode.OK, code);
    assertNotNull(host.first(StepFinished.class));
  }

  // --- the lease: many steps, one worktree, Close ends it ------------------------------------------

  @Test
  void aCloseRemovesTheWorktreeAndIsTheOnlyCleanEnding() throws Exception {
    Host host = host((h, message) -> h.reply(message));
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);

    int code = runDaemon(tokenEnv(host.url("/ci/daemon")), worktree, 30, 10_000).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(1, worktree.removals.get());
  }

  @Test
  void aRunStepRepeatedAfterAnOutageIsNotRunTwiceButTheNextIndexIs() throws Exception {
    // The repeat arrives while step 0 is provably still running: the step waits on a gate that
    // opens only once the daemon has logged ignoring the repeat. A repeat of a step that already
    // finished is answered with its result instead (a second StepFinished 0), which is another
    // test.
    Path gate = workDir.resolve("gate");
    List<String> logged = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean repeated = new AtomicBoolean();
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.send(new RunStep("c1", 0, "echo first; " + awaiting(gate), 30, Map.of()));
              } else if (message instanceof StepChunk chunk
                  && chunk.text().contains("first")
                  && repeated.compareAndSet(false, true)) {
                h.send(new RunStep("c1", 0, "echo first again", 30, Map.of()));
                h.send(new RunStep("c2", 1, "echo second", 30, Map.of()));
                openOnceLogged(logged, "ci-daemon ignored a repeated RunStep 0", gate);
              } else if (message instanceof StepFinished finished && finished.stepIndex() == 1) {
                h.send(new Close());
              }
            });
    host.closeAfterStep = false;

    int code =
        withTelemetryHandler(
            Telemetry.off(),
            logged,
            () -> runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(
        List.of(0, 1), host.all(StepFinished.class).stream().map(StepFinished::stepIndex).toList());
    assertEquals(2, stepsCreated.get());
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertEquals("first\nsecond\n", out.toString());
  }

  @Test
  void aRunStepRepeatedWhileItsStepRunsIsIgnoredAndTheStepReportsOnceWhenItEnds() throws Exception {
    Path gate = workDir.resolve("gate");
    List<String> logged = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean repeated = new AtomicBoolean();
    Host host =
        host(
            (h, message) -> {
              switch (message) {
                case Hello hello -> h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                case Initialized i ->
                    h.send(
                        new RunStep(
                            "c1",
                            0,
                            "echo started; " + awaiting(gate) + "; echo done",
                            30,
                            Map.of()));
                case StepChunk chunk
                    when chunk.text().contains("started")
                        && repeated.compareAndSet(false, true) -> {
                  h.send(new RunStep("c1", 0, "echo again", 30, Map.of()));
                  openOnceLogged(logged, "ci-daemon ignored a repeated RunStep 0", gate);
                }
                default -> {}
              }
            });

    int code =
        withTelemetryHandler(
            Telemetry.off(),
            logged,
            () -> runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(1, stepsCreated.get());
    assertEquals(
        List.of(0), host.all(StepFinished.class).stream().map(StepFinished::stepIndex).toList());
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertEquals("started\ndone\n", out.toString());
  }

  @Test
  void aStepFinishedLostWithItsSocketIsSentAgainWhenTheHostRepeatsTheRunStep() throws Exception {
    // Production: the StepFinished was accepted by the local socket, the connection went about a
    // second later and the frame never reached qits-ci. Re-admitted, the host asks again for the
    // step it still thinks is in flight; ignoring that left the run RUNNING, holding its lease.
    AtomicBoolean lost = new AtomicBoolean();
    Host host =
        host(
            (h, message) -> {
              switch (message) {
                case Hello hello -> {
                  h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                  if (h.upgrades.get() == 2) {
                    // CiDaemonRegistry.resume: the in-flight step, again. Its script differs so
                    // that running it a second time could not pass for the answer.
                    h.send(new RunStep("c1", 0, "echo again; exit 5", 30, Map.of()));
                  }
                }
                case Initialized i ->
                    h.send(new RunStep("c1", 0, "echo once; exit 2", 30, Map.of()));
                case StepFinished f -> h.send(new Close());
                default -> {}
              }
            });
    host.closeAfterStep = false;
    host.losesWithTheSocket = m -> m instanceof StepFinished && lost.compareAndSet(false, true);

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), 30, 10_000, 10_000)
            .get(20, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertTrue(lost.get(), "the first StepFinished was lost");
    assertEquals(2, host.upgrades.get(), "one re-dial");
    List<StepFinished> finished = host.all(StepFinished.class);
    assertEquals(1, finished.size(), finished::toString);
    assertEquals(0, finished.getFirst().stepIndex());
    assertEquals(2, finished.getFirst().exitCode());
    assertEquals(1, host.receivedOn(2).stream().filter(StepFinished.class::isInstance).count());
    assertEquals(1, stepsCreated.get(), "the repeat is answered, not run");
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertFalse(out.toString().contains("again"), out::toString);
  }

  /** A shell fragment that blocks until {@code gate} exists. */
  private static String awaiting(Path gate) {
    return "while [ ! -e '" + gate + "' ]; do sleep 0.05; done";
  }

  /**
   * Create {@code gate} once the daemon has logged a line containing {@code line} — or after ten
   * seconds regardless, so a daemon that never logs it fails an assertion instead of hanging.
   */
  private static void openOnceLogged(List<String> logged, String line, Path gate) {
    CompletableFuture.runAsync(
        () -> {
          long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
          try {
            while (System.nanoTime() < deadline) {
              synchronized (logged) {
                if (logged.stream().anyMatch(l -> l.contains(line))) {
                  break;
                }
              }
              Thread.sleep(20);
            }
            Files.createFile(gate);
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  @Test
  void aRunStepThatArrivesBeforeTheAckRunsOnceTheWorktreeIsReady() throws Exception {
    // qits-1893: the step used to reach the lane ahead of the initialization, find no worktree and
    // vanish — no StepFinished, its index spent, and the host waited out its backstop.
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new RunStep("c1", 0, "echo early", 30, Map.of()));
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              }
            });

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(1, stepsCreated.get());
    assertEquals(
        List.of(0), host.all(StepFinished.class).stream().map(StepFinished::stepIndex).toList());
    assertTrue(
        indexOfFirst(host.received, Initialized.class)
            < indexOfFirst(host.received, StepFinished.class),
        () -> "the step runs only once the worktree is ready: " + host.received);
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertEquals("early\n", out.toString());
  }

  @Test
  void aRunStepHeldForTheAckAndSentAgainAfterItStillRunsOnce() throws Exception {
    // What a re-admitting host does: send the step again once it reads Initialized. The held step
    // already owns index 0, so the re-send is the repeat it looks like.
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new RunStep("c1", 0, "echo early", 30, Map.of()));
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.send(new RunStep("c1", 0, "echo again", 30, Map.of()));
              }
            });

    int code = runDaemon(host.url("/ci/daemon"), ready(), 30).get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(1, stepsCreated.get());
    assertEquals(
        List.of(0), host.all(StepFinished.class).stream().map(StepFinished::stepIndex).toList());
    StringBuilder out = new StringBuilder();
    host.all(StepChunk.class).forEach(chunk -> out.append(chunk.text()));
    assertEquals("early\n", out.toString());
  }

  @Test
  void aRunStepHeldForTheAckDoesNotRunWhenTheInitializationFails() throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new RunStep("c1", 0, "echo early", 30, Map.of()));
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              }
            });

    int code =
        runDaemon(
                host.url("/ci/daemon"),
                worktree(
                    () ->
                        new MirrorWorktree.Preparation(
                            InitFailed.Reason.SHA_GONE, "fatal: reference is not a tree")),
                30)
            .get(30, TimeUnit.SECONDS);
    host.awaitDrained();

    // The InitFailed is the host's answer for the held step, as for any step behind a failed
    // initialization.
    assertEquals(ExitCode.INIT_FAILED_SENT, code);
    assertEquals(InitFailed.Reason.SHA_GONE, host.first(InitFailed.class).reason());
    assertNull(host.first(Initialized.class));
    assertNull(host.first(StepFinished.class));
    assertEquals(0, stepsCreated.get());
  }

  @Test
  void aCloseWhileAStepRunsKillsItStillReportsItAndThenRemovesTheWorktree() throws Exception {
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.send(new RunStep("c1", 0, "echo started; sleep 60", 300, Map.of()));
              } else if (message instanceof StepChunk) {
                h.send(new Close());
              }
            });
    host.closeAfterStep = false;
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);

    int code =
        runDaemon(tokenEnv(host.url("/ci/daemon")), worktree, 30, 10_000).get(60, TimeUnit.SECONDS);
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertNotNull(host.first(StepFinished.class), "the killed step still has a result");
    assertEquals(1, worktree.removals.get());
  }

  @Test
  void anInitFailedAndALostSocketBothRemoveWhatTheWorktreeMade() throws Exception {
    Host failing = host((h, message) -> h.reply(message));
    ScriptedWorktree broken =
        worktree(() -> new MirrorWorktree.Preparation(InitFailed.Reason.CLONE_FAILED, "no"));
    assertEquals(
        ExitCode.INIT_FAILED_SENT,
        runDaemon(tokenEnv(failing.url("/ci/daemon")), broken, 30, 10_000).get(30, TimeUnit.SECONDS));
    assertEquals(1, broken.removals.get());

    Host vanishing =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
              } else if (message instanceof Initialized) {
                h.closeServer();
              }
            });
    ScriptedWorktree orphaned = worktree(() -> MirrorWorktree.Preparation.READY);
    assertEquals(
        ExitCode.SOCKET_CLOSED_EARLY,
        runDaemon(tokenEnv(vanishing.url("/ci/daemon")), orphaned, 30, 10_000, 600)
            .get(30, TimeUnit.SECONDS));
    assertEquals(1, orphaned.removals.get());
  }

  // --- telemetry: flushed before the socket closes -----------------------------------------------

  @Test
  void aStepThatExitsRightAfterItsLastLineStillExportsItBeforeTheDaemonClosesTheLease()
      throws Exception {
    FakeCollector collector = collector();
    Host host = host((h, message) -> h.reply(message, "echo last words; echo complaint >&2; exit 3"));
    Telemetry telemetry = telemetry(collector.endpoint(), 3_000);

    int code =
        withTelemetryHandler(
            telemetry,
            () -> runDaemon(tokenEnv(host.url("/ci/daemon")), telemetry).get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(3, host.first(StepFinished.class).exitCode());
    assertTrue(
        collector.lastAnsweredAtNanos() < host.closedAtNanos,
        "every telemetry request must be answered before the daemon closes the socket");

    List<OtlpDecode.Line> lines = collector.lines();
    OtlpDecode.Line last = only(lines, "last words");
    assertEquals(Map.of(Telemetry.STREAM_ATTRIBUTE, "out"), last.attributes());
    assertEquals("INFO", last.severityText());
    OtlpDecode.Line complaint = only(lines, "complaint");
    assertEquals(Map.of(Telemetry.STREAM_ATTRIBUTE, "err"), complaint.attributes());
    assertEquals("WARN", complaint.severityText());

    List<OtlpDecode.Span> spans = collector.spans();
    assertEquals(
        List.of(Spans.ROOT, "dial", "checkout", "script"),
        spans.stream().map(OtlpDecode.Span::name).toList());
    OtlpDecode.Span script = spans.get(3);
    assertEquals(3L, script.attributes().get("qits.ci.exit_code"));
    assertEquals(false, script.attributes().get("qits.ci.timed_out"));
    assertFalse(script.attributes().containsKey("qits.ci.cancelled"));
    assertEquals(Otlp.STATUS_ERROR, script.statusCode());
    assertEquals("the script exited 3", script.statusMessage());
    assertEquals(Otlp.STATUS_ERROR, spans.getFirst().statusCode());
    assertEquals(Otlp.STATUS_OK, spans.get(1).statusCode());
    assertEquals(script.spanId(), last.spanId(), "output carries the script span's ids");
    assertEquals(script.traceId(), last.traceId());
    // The resource travels on every request, and names the run.
    assertEquals(
        "run-9", OtlpDecode.traces(collector.to(Telemetry.TRACES_PATH).getFirst().body()).resource().get("qits.ci.run_id"));
    assertTrue(
        lines.stream().anyMatch(l -> l.body().startsWith("ci-daemon registered as daemon-1")),
        "the daemon's own lines are exported too");
    assertTrue(telemetry.outcome().startsWith("telemetry: submitted "), telemetry::outcome);
  }

  /**
   * Reproduces qits-2572: the host ends the lease and deletes the run's token moments after this
   * daemon closes its socket, so a worktree removal placed in front of the flush can eat the whole
   * window before the flush ever starts. Here the worktree remove sleeps 2 s — a large checkout's
   * {@code git worktree remove --force} — and the collector starts refusing with 401 (as it would
   * once qits-ci has deleted the token) 500 ms after the host sends {@code Close}. With the flush
   * first, as {@link DaemonMain#teardown} now does it, the flush's requests land in that 500 ms
   * window and succeed; with the old order (worktree first) they would not start until 2 s had
   * passed, by when the collector is already refusing, and the spans would never arrive.
   */
  @Test
  void theFinalFlushRacesTheCollectorRefusingRatherThanASlowWorktreeRemoval() throws Exception {
    FakeCollector collector = collector();
    ScriptedWorktree worktree = worktree(() -> MirrorWorktree.Preparation.READY);
    worktree.removeDelayMillis = 2_000;
    Host host =
        host(
            (h, message) -> {
              h.reply(message, "echo lease root; exit 0");
              if (message instanceof StepFinished) {
                // Close follows right behind this, once the script above returns — see
                // Host.closeAfterStep. 500 ms is the window qits-ci's close-grace leaves for the
                // flush once the socket closes; the worktree removal above is deliberately longer.
                vertx.setTimer(500, id -> collector.status = 401);
              }
            });
    Telemetry telemetry = telemetry(collector.endpoint(), 5_000);
    List<String> logged = Collections.synchronizedList(new ArrayList<>());

    int code =
        withTelemetryHandler(
            telemetry,
            logged,
            () ->
                runDaemon(tokenEnv(host.url("/ci/daemon")), worktree, telemetry)
                    .get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(1, worktree.removals.get(), "the worktree was still removed, exactly once");
    assertTrue(
        logged.stream().anyMatch(l -> l.contains("ci-daemon received Close")),
        () -> "no 'received Close' line in " + logged);
    List<OtlpDecode.Span> spans = collector.spans();
    assertEquals(
        List.of(Spans.ROOT, "dial", "checkout", "script"),
        spans.stream().map(OtlpDecode.Span::name).toList(),
        () -> "the flush did not reach the collector before it started refusing: " + spans);
    assertTrue(telemetry.outcome().startsWith("telemetry: submitted "), telemetry::outcome);
  }

  @Test
  void aCollectorThatNeverAnswersDelaysTheExitByAtMostTheFlushBoundAndChangesNothing()
      throws Exception {
    FakeCollector collector = collector();
    collector.silent = true;
    Host host = host((h, message) -> h.reply(message, "echo hi; exit 5"));
    Telemetry telemetry = telemetry(collector.endpoint(), 500);
    List<String> logged = Collections.synchronizedList(new ArrayList<>());

    long startedAt = System.nanoTime();
    int code =
        withTelemetryHandler(
            telemetry,
            logged,
            () -> runDaemon(tokenEnv(host.url("/ci/daemon")), telemetry).get(30, TimeUnit.SECONDS));
    long elapsedMillis = (System.nanoTime() - startedAt) / 1_000_000L;
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(5, host.first(StepFinished.class).exitCode(), "the step's real exit code");
    assertTrue(elapsedMillis >= 500, () -> "the flush did not wait at all: " + elapsedMillis + "ms");
    assertTrue(elapsedMillis < 500 + 5_000, () -> "the flush bound did not hold: " + elapsedMillis + "ms");
    assertEquals(
        "telemetry: NOT submitted (timeout after 500 ms)", lineBeforeExit(logged, "ci-daemon exiting 0"));
  }

  @Test
  void aCollectorWithNoListenerIsNotSubmittedAndTheStepEndsAsIfThereWereNone() throws Exception {
    Host host = host((h, message) -> h.reply(message, "exit 0"));
    Telemetry telemetry = telemetry("http://127.0.0.1:1/otel", 3_000);
    List<String> logged = Collections.synchronizedList(new ArrayList<>());

    int code =
        withTelemetryHandler(
            telemetry,
            logged,
            () -> runDaemon(tokenEnv(host.url("/ci/daemon")), telemetry).get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(0, host.first(StepFinished.class).exitCode());
    String last = lineBeforeExit(logged, "ci-daemon exiting 0");
    assertTrue(last.startsWith("telemetry: NOT submitted ("), last);
  }

  @Test
  void aThousandLinesOfOutputExportOnlyTheLatestTwoHundredAndNoneOfTheDaemonsOwn()
      throws Exception {
    FakeCollector collector = collector();
    Host host =
        host((h, message) -> h.reply(message, "for i in $(seq 1 1000); do echo \"line $i\"; done"));
    Telemetry telemetry = telemetry(collector.endpoint(), 3_000);
    List<String> logged = Collections.synchronizedList(new ArrayList<>());

    int code =
        withTelemetryHandler(
            telemetry,
            logged,
            () -> runDaemon(tokenEnv(host.url("/ci/daemon")), telemetry).get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    List<OtlpDecode.Line> lines = collector.lines();
    List<String> output =
        lines.stream()
            .filter(l -> l.attributes().containsKey(Telemetry.STREAM_ATTRIBUTE))
            .map(OtlpDecode.Line::body)
            .toList();
    List<String> expected = new ArrayList<>();
    for (int i = 801; i <= 1000; i++) {
      expected.add("line " + i);
    }
    assertEquals(expected, output);
    assertEquals(
        1,
        lines.stream()
            .filter(l -> l.body().equals("step output: 1000 lines, 800 not exported"))
            .count());
    // Every line the daemon logged before the flush began is there — the output has a buffer of
    // its own and cannot displace one of them.
    List<String> exported = lines.stream().map(OtlpDecode.Line::body).toList();
    List<String> beforeFlush;
    synchronized (logged) {
      int flushLine = logged.indexOf(telemetry.outcome());
      beforeFlush = List.copyOf(logged.subList(0, flushLine));
    }
    assertFalse(beforeFlush.isEmpty());
    for (String own : beforeFlush) {
      assertTrue(exported.contains(own), () -> "not exported: " + own);
    }
  }

  @Test
  void anInitFailedIsFlushedBeforeItIsSentAndItsCheckoutSpanSaysWhy() throws Exception {
    FakeCollector collector = collector();
    Host host = host((h, message) -> h.reply(message));
    Telemetry telemetry = telemetry(collector.endpoint(), 3_000);

    int code =
        withTelemetryHandler(
            telemetry,
            () ->
                runDaemon(
                        tokenEnv(host.url("/ci/daemon")),
                        worktree(
                            () -> new MirrorWorktree.Preparation(InitFailed.Reason.SHA_GONE, "gone")),
                        telemetry)
                    .get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.INIT_FAILED_SENT, code);
    assertTrue(collector.lastAnsweredAtNanos() < host.initFailedAtNanos);
    OtlpDecode.Span checkout =
        collector.spans().stream().filter(s -> s.name().equals("checkout")).findFirst().orElseThrow();
    assertEquals(Otlp.STATUS_ERROR, checkout.statusCode());
    assertEquals("InitFailed SHA_GONE: gone", checkout.statusMessage());
  }

  @Test
  void aDialThatFailsStillFlushesWhatItHasBeforeExiting() throws Exception {
    FakeCollector collector = collector();
    Telemetry telemetry = telemetry(collector.endpoint(), 3_000);

    int code =
        withTelemetryHandler(
            telemetry,
            () ->
                runDaemon(tokenEnv("ws://127.0.0.1:1/ci/daemon"), ready(), telemetry, 300)
                    .get(30, TimeUnit.SECONDS));

    assertEquals(ExitCode.DIAL_FAILED, code);
    List<OtlpDecode.Span> spans = collector.spans();
    assertEquals(List.of(Spans.ROOT, "dial"), spans.stream().map(OtlpDecode.Span::name).toList());
    assertEquals(Otlp.STATUS_ERROR, spans.get(1).statusCode());
    assertTrue(spans.getFirst().statusMessage().startsWith("dial failed: "));
  }

  @Test
  void aMisconfiguredDaemonExportsNothing() throws Exception {
    FakeCollector collector = collector();
    Telemetry telemetry = telemetry(collector.endpoint(), 3_000);
    DaemonEnv env =
        new DaemonEnv(
            "ws://127.0.0.1:1/ci/daemon", "daemon-1", "file:///origin", "main", "abc123f", "", "", "run-9");

    int code =
        withTelemetryHandler(
            telemetry,
            () ->
                new DaemonMain(
                        vertx,
                        env,
                        new ControlSocket.Settings(10_000, 30_000, 500, 5_000, 90_000),
                        ready(),
                        this::step,
                        telemetry)
                    .run());
    // The shutdown hook's path: a flush after a misconfigured run sends nothing either.
    telemetry.shutdownHook().run();

    assertEquals(ExitCode.MISCONFIGURED, code);
    assertEquals(List.of(), collector.requests);
  }

  @Test
  void aTerminalFrameHeldThroughAnOutageIsNotFlushedTwice() throws Exception {
    FakeCollector collector = collector();
    Host host =
        host(
            (h, message) -> {
              if (message instanceof Hello) {
                if (h.upgrades.get() == 1) {
                  h.send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
                } else {
                  ServerWebSocket ws = h.socket;
                  vertx.setTimer(
                      1_000,
                      id ->
                          ws.writeTextMessage(
                              new JsonObject(
                                      CiDaemonCodec.encode(
                                          new Ack(CiDaemonProtocol.CAPABILITY_VERSION)))
                                  .encode()));
                }
              } else if (message instanceof Initialized) {
                h.send(
                    new RunStep(
                        "c1", 0, "echo before; sleep 0.3; echo during; exit 3", 300, Map.of()));
              } else if (message instanceof StepChunk && h.upgrades.get() == 1) {
                h.socket.close();
              }
            });
    Telemetry telemetry = telemetry(collector.endpoint(), 3_000);

    int code =
        withTelemetryHandler(
            telemetry,
            () ->
                runDaemon(tokenEnv(host.url("/ci/daemon")), ready(), telemetry, 30)
                    .get(30, TimeUnit.SECONDS));
    host.awaitDrained();

    assertEquals(ExitCode.OK, code);
    assertEquals(2, host.upgrades.get());
    assertEquals(3, host.first(StepFinished.class).exitCode());
    assertEquals(1, collector.to(Telemetry.TRACES_PATH).size(), "one flush, not one per socket");
    assertTrue(collector.lastAnsweredAtNanos() < host.closedAtNanos);
  }

  // --- harness ------------------------------------------------------------------------------------

  private final List<FakeCollector> collectors = Collections.synchronizedList(new ArrayList<>());

  private FakeCollector collector() throws Exception {
    FakeCollector collector = new FakeCollector(vertx);
    collectors.add(collector);
    return collector;
  }

  private Telemetry telemetry(String endpoint, long flushMillis) {
    return new Telemetry(
        vertx,
        endpoint,
        "run-t0ken",
        Telemetry.resource("run-9", "0", "repo-1", "r", "p", "main", "0123456789abcdef", null),
        "run-9",
        new Telemetry.Settings(4096, 512, 60_000, 200, flushMillis),
        Telemetry::nowNanos);
  }

  private interface Run<T> {
    T run() throws Exception;
  }

  private static <T> T withTelemetryHandler(Telemetry telemetry, Run<T> body) throws Exception {
    return withTelemetryHandler(telemetry, Collections.synchronizedList(new ArrayList<>()), body);
  }

  /**
   * The handler on the root logger, as {@link Main} installs it, plus one that keeps every message
   * this test's daemon logged — the {@code docker logs} a runner would tail. Both are removed after.
   */
  private static <T> T withTelemetryHandler(Telemetry telemetry, List<String> logged, Run<T> body)
      throws Exception {
    java.util.logging.Logger root = java.util.logging.Logger.getLogger("");
    Handler capture =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            if (record.getLoggerName() != null
                && record.getLoggerName().startsWith("eu.wohlben.qits.cidaemon")
                && record.getLevel().intValue() >= java.util.logging.Level.INFO.intValue()) {
              logged.add(new java.util.logging.SimpleFormatter().formatMessage(record));
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    root.addHandler(telemetry);
    root.addHandler(capture);
    try {
      return body.run();
    } finally {
      root.removeHandler(telemetry);
      root.removeHandler(capture);
    }
  }

  private static String lineBeforeExit(List<String> logged, String exitLine) {
    synchronized (logged) {
      int at = logged.indexOf(exitLine);
      assertTrue(at > 0, () -> "no '" + exitLine + "' in " + logged);
      return logged.get(at - 1);
    }
  }

  private static OtlpDecode.Line only(List<OtlpDecode.Line> lines, String body) {
    List<OtlpDecode.Line> found = lines.stream().filter(l -> l.body().equals(body)).toList();
    assertEquals(1, found.size(), () -> "'" + body + "' in " + lines);
    return found.getFirst();
  }

  private CompletableFuture<Integer> runDaemon(DaemonEnv env, Telemetry telemetry) {
    return runDaemon(env, ready(), telemetry);
  }

  private CompletableFuture<Integer> runDaemon(
      DaemonEnv env, DaemonMain.Worktree initializer, Telemetry telemetry) {
    return runDaemon(env, initializer, telemetry, 30);
  }

  private CompletableFuture<Integer> runDaemon(
      DaemonEnv env, DaemonMain.Worktree initializer, Telemetry telemetry, long dialBudgetMillis) {
    DaemonMain daemon =
        new DaemonMain(
            vertx,
            env,
            new ControlSocket.Settings(10_000, dialBudgetMillis, 50, 200, 10_000),
            initializer,
            this::step,
            telemetry);
    return CompletableFuture.supplyAsync(daemon::run);
  }

  private DaemonMain.Worktree ready() {
    return worktree(() -> MirrorWorktree.Preparation.READY);
  }

  /** Every worktree a test made, so a test can ask whether the ending removed it. */
  private final List<ScriptedWorktree> worktrees = Collections.synchronizedList(new ArrayList<>());

  private ScriptedWorktree worktree(java.util.function.Supplier<MirrorWorktree.Preparation> prepare) {
    ScriptedWorktree worktree = new ScriptedWorktree(prepare);
    worktrees.add(worktree);
    return worktree;
  }

  /** A worktree that is only its outcome, counting how often it was removed. */
  private static final class ScriptedWorktree implements DaemonMain.Worktree {
    private final java.util.function.Supplier<MirrorWorktree.Preparation> prepare;
    final AtomicInteger removals = new AtomicInteger();

    /** How long {@link #remove()} sleeps before returning — a large checkout's `git worktree
     * remove --force`, slow enough for a test to prove what races it. 0 unless a test sets it. */
    volatile long removeDelayMillis;

    ScriptedWorktree(java.util.function.Supplier<MirrorWorktree.Preparation> prepare) {
      this.prepare = prepare;
    }

    /** What the preparation hands its progress listener, 50 ms apart, before its outcome. */
    volatile List<InitProgress> reports = List.of();

    /** What a Continue hands its progress listener before its outcome. */
    volatile List<InitProgress> continueReports = List.of();

    /** How many snapshots the worktree handed over, whatever the daemon did with them. */
    final AtomicInteger reported = new AtomicInteger();

    @Override
    public MirrorWorktree.Preparation prepare(
        java.util.function.Consumer<InitProgress> progress) {
      report(reports, progress);
      return prepare.get();
    }

    private void report(
        List<InitProgress> snapshots, java.util.function.Consumer<InitProgress> to) {
      for (InitProgress snapshot : snapshots) {
        try {
          // Spaced out like the sampler's ticks, and late enough that the Ack has opened the gate
          // the way ten seconds always does in a lease.
          Thread.sleep(50);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
        reported.incrementAndGet();
        to.accept(snapshot);
      }
    }

    @Override
    public void remove() {
      long delay = removeDelayMillis;
      if (delay > 0) {
        try {
          Thread.sleep(delay);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      removals.incrementAndGet();
    }

    /** What a Continue does to this worktree; done unless a test says otherwise. */
    volatile MirrorWorktree.Continuation continuation = MirrorWorktree.Continuation.DONE;

    /** The (branch, sha, env) of every continueAt, in order. */
    final List<List<Object>> continuations = Collections.synchronizedList(new ArrayList<>());

    @Override
    public MirrorWorktree.Continuation continueAt(
        String branch,
        String sha,
        Map<String, String> env,
        java.util.function.Consumer<InitProgress> progress) {
      continuations.add(List.of(branch, sha, env));
      report(continueReports, progress);
      return continuation;
    }
  }

  private static int indexOfFirst(List<CiDaemonMessage> messages, Class<?> type) {
    for (int i = 0; i < messages.size(); i++) {
      if (type.isInstance(messages.get(i))) {
        return i;
      }
    }
    return -1;
  }

  private final java.util.concurrent.atomic.AtomicLong seq = new java.util.concurrent.atomic.AtomicLong();

  /** How many steps the daemon built, so a test can say a step ran once or not at all. */
  private final AtomicInteger stepsCreated = new AtomicInteger();

  private Step step(RunStep request, java.util.function.Consumer<CiDaemonMessage> emit) {
    stepsCreated.incrementAndGet();
    return new StepProcess(workDir, request, emit, seq, 8192, 100, 2000, "bash", true);
  }

  private CompletableFuture<Integer> runDaemon(
      String url, DaemonMain.Worktree initializer, long dialBudgetMillis) {
    return runDaemon(url, initializer, dialBudgetMillis, 10_000);
  }

  private CompletableFuture<Integer> runDaemon(
      String url,
      DaemonMain.Worktree initializer,
      long dialBudgetMillis,
      long heartbeatMillis) {
    return runDaemon(tokenEnv(url), initializer, dialBudgetMillis, heartbeatMillis);
  }

  /** Runs on the calling thread: for an environment that must end before anything is dialled. */
  private int runToExit(DaemonEnv env) {
    return new DaemonMain(
            vertx,
            env,
            new ControlSocket.Settings(10_000, 30_000, 500, 5_000, 90_000),
            ready(),
            (request, emit) -> step(request, emit))
        .run();
  }

  private CompletableFuture<Integer> runDaemon(DaemonEnv env, long dialBudgetMillis) {
    return runDaemon(env, ready(), dialBudgetMillis, 10_000);
  }

  private CompletableFuture<Integer> runDaemon(
      DaemonEnv env,
      DaemonMain.Worktree initializer,
      long dialBudgetMillis,
      long heartbeatMillis) {
    return runDaemon(env, initializer, dialBudgetMillis, heartbeatMillis, 2_000);
  }

  private CompletableFuture<Integer> runDaemon(
      DaemonEnv env,
      DaemonMain.Worktree initializer,
      long dialBudgetMillis,
      long heartbeatMillis,
      long reconnectBudgetMillis) {
    DaemonMain daemon =
        new DaemonMain(
            vertx,
            env,
            new ControlSocket.Settings(
                heartbeatMillis, dialBudgetMillis, 50, 200, reconnectBudgetMillis),
            initializer,
            this::step);
    return CompletableFuture.supplyAsync(daemon::run);
  }

  /** A satisfied environment: everything the launcher hands a step container. */
  private static DaemonEnv tokenEnv(String url) {
    return new DaemonEnv(
        url,
        "daemon-1",
        "file:///origin",
        "main",
        "0123456789abcdef",
        "run-t0ken",
        "run:42",
        "run-9");
  }

  private Host host(BiConsumer<Host, CiDaemonMessage> script) throws Exception {
    return host(script, null);
  }

  private Host host(BiConsumer<Host, CiDaemonMessage> script, TestTls tls) throws Exception {
    Host host = new Host(script, tls);
    hosts.add(host);
    return host;
  }

  /**
   * A self-signed certificate for 127.0.0.1 and a trust store holding it, minted by the JDK's own
   * {@code keytool} into a temp directory. A real process rather than a committed fixture: nothing
   * key-shaped lives in the tree, nothing expires under the suite, and no certificate library joins
   * the test classpath.
   */
  private record TestTls(Path keyStore, Path trustStore) {

    static final String PASSWORD = "changeit";

    static TestTls generate(Path dir) throws Exception {
      Files.createDirectories(dir);
      Path keyStore = dir.resolve("host.p12");
      Path cert = dir.resolve("host.crt");
      Path trustStore = dir.resolve("trust.p12");
      keytool(
          "-genkeypair", "-alias", "host", "-keyalg", "EC", "-groupname", "secp256r1",
          "-dname", "CN=127.0.0.1", "-ext", "SAN=ip:127.0.0.1,dns:localhost",
          "-validity", "2", "-storetype", "PKCS12", "-keystore", keyStore.toString(),
          "-storepass", PASSWORD, "-keypass", PASSWORD);
      keytool(
          "-exportcert", "-rfc", "-alias", "host", "-keystore", keyStore.toString(),
          "-storepass", PASSWORD, "-file", cert.toString());
      keytool(
          "-importcert", "-noprompt", "-alias", "host", "-file", cert.toString(),
          "-storetype", "PKCS12", "-keystore", trustStore.toString(), "-storepass", PASSWORD);
      return new TestTls(keyStore, trustStore);
    }

    private static void keytool(String... args) throws Exception {
      List<String> command = new ArrayList<>();
      command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
      command.addAll(List.of(args));
      Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
      String output = new String(process.getInputStream().readAllBytes());
      assertTrue(process.waitFor(60, TimeUnit.SECONDS), "keytool hung");
      assertEquals(0, process.exitValue(), () -> "keytool " + args[0] + ": " + output);
    }
  }

  /** qits-ci's side of the socket: a real server, with its half of the conversation scripted. */
  private final class Host implements AutoCloseable {

    private final HttpServer server;
    private final BiConsumer<Host, CiDaemonMessage> script;

    final List<CiDaemonMessage> received = Collections.synchronizedList(new ArrayList<>());
    /** Which upgrade (1-based) each entry of {@link #received} arrived on. */
    private final List<Integer> receivedOn = Collections.synchronizedList(new ArrayList<>());
    final AtomicInteger upgrades = new AtomicInteger();

    /** While set, every upgrade is refused 502 — an edge that is down (qits-2163). */
    volatile boolean rejecting;

    final AtomicInteger rejected = new AtomicInteger();
    volatile MultiMap headers;
    volatile String requestPath;
    volatile String requestUri;
    volatile ServerWebSocket socket;
    /** When this side read the terminal frame, to order it against the telemetry's requests. */
    volatile long stepFinishedAtNanos = Long.MIN_VALUE;

    volatile long initFailedAtNanos = Long.MIN_VALUE;

    /** When the daemon's socket closed here — after the flush, which precedes the close. */
    volatile long closedAtNanos = Long.MIN_VALUE;

    /**
     * Answer every StepFinished with Close, after the script has had its say — what qits-ci does
     * once a run's last step is done. A test that wants more steps turns it off.
     */
    volatile boolean closeAfterStep = true;

    /**
     * A frame this matches is lost with its socket: it is neither recorded nor scripted, and the
     * socket closes under it — a write the daemon's side accepted that never reached qits-ci.
     */
    volatile java.util.function.Predicate<CiDaemonMessage> losesWithTheSocket = message -> false;

    /** Completes when the daemon's latest socket closes; see {@link #awaitDrained()}. */
    private volatile CompletableFuture<Void> closed = new CompletableFuture<>();

    Host(BiConsumer<Host, CiDaemonMessage> script, TestTls tls) throws Exception {
      this.script = script;
      HttpServerOptions options = new HttpServerOptions();
      if (tls != null) {
        options
            .setSsl(true)
            .setKeyCertOptions(
                new PfxOptions().setPath(tls.keyStore().toString()).setPassword(TestTls.PASSWORD));
      }
      this.server =
          vertx
              .createHttpServer(options)
              .webSocketHandler(this::onUpgrade)
              .listen(0)
              .toCompletionStage()
              .toCompletableFuture()
              .get(10, TimeUnit.SECONDS);
    }

    private void onUpgrade(ServerWebSocket ws) {
      if (rejecting) {
        // What a dark edge answers: the upgrade fails, and nothing reaches the conversation.
        rejected.incrementAndGet();
        ws.reject(502);
        return;
      }
      headers = ws.headers();
      requestPath = ws.path();
      requestUri = ws.uri();
      int upgrade = upgrades.incrementAndGet();
      CompletableFuture<Void> thisClosed = upgrade == 1 ? closed : new CompletableFuture<>();
      closed = thisClosed;
      socket = ws;
      ws.closeHandler(
          v -> {
            closedAtNanos = System.nanoTime();
            thisClosed.complete(null);
          });
      ws.textMessageHandler(
          json -> {
            CiDaemonMessage message = CiDaemonCodec.decode(new JsonObject(json).getMap());
            if (losesWithTheSocket.test(message)) {
              ws.close();
              return;
            }
            if (message instanceof StepFinished && stepFinishedAtNanos == Long.MIN_VALUE) {
              stepFinishedAtNanos = System.nanoTime();
            } else if (message instanceof InitFailed && initFailedAtNanos == Long.MIN_VALUE) {
              initFailedAtNanos = System.nanoTime();
            }
            synchronized (received) {
              received.add(message);
              receivedOn.add(upgrade);
            }
            script.accept(this, message);
            if (message instanceof StepFinished && closeAfterStep) {
              send(new Close());
            }
          });
    }

    /**
     * Wait until the wire is drained before reading {@link #received}. The daemon's exit code only
     * proves its last frame was <em>written</em>; this side reads it on another event loop, so an
     * assertion made the instant {@code run()} returns can look at the list before the frame has
     * reached it. Vert.x delivers the close after the frames that preceded it on the same
     * connection, so the close is the signal that everything the daemon sent has been handled here.
     */
    void awaitDrained() throws Exception {
      closed.get(10, TimeUnit.SECONDS);
    }

    /** The default script: Ack the Hello, answer Initialized with a trivial step. */
    void reply(CiDaemonMessage message) {
      reply(message, "true");
    }

    void reply(CiDaemonMessage message, String script) {
      if (message instanceof Hello) {
        send(new Ack(CiDaemonProtocol.CAPABILITY_VERSION));
      } else if (message instanceof Initialized) {
        send(new RunStep("c1", 0, script, 300, Map.of()));
      }
    }

    void send(CiDaemonMessage message) {
      socket.writeTextMessage(new JsonObject(CiDaemonCodec.encode(message)).encode());
    }

    String url(String path) {
      return "ws://127.0.0.1:" + server.actualPort() + path;
    }

    String tlsUrl(String path) {
      return "wss://127.0.0.1:" + server.actualPort() + path;
    }

    <T extends CiDaemonMessage> T first(Class<T> type) {
      synchronized (received) {
        return received.stream().filter(type::isInstance).map(type::cast).findFirst().orElse(null);
      }
    }

    List<CiDaemonMessage> receivedOn(int upgrade) {
      synchronized (received) {
        List<CiDaemonMessage> on = new ArrayList<>();
        for (int i = 0; i < received.size(); i++) {
          if (receivedOn.get(i) == upgrade) {
            on.add(received.get(i));
          }
        }
        return on;
      }
    }

    /** Stop answering altogether: the open socket goes, and nothing accepts a re-dial. */
    void closeServer() {
      server.close();
    }

    <T extends CiDaemonMessage> List<T> all(Class<T> type) {
      synchronized (received) {
        return received.stream().filter(type::isInstance).map(type::cast).toList();
      }
    }

    @Override
    public void close() throws Exception {
      hosts.remove(this);
      server.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
  }
}
