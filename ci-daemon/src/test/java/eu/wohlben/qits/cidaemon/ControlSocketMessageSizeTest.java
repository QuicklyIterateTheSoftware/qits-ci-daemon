package eu.wohlben.qits.cidaemon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import eu.wohlben.qits.cidaemon.protocol.Cancel;
import eu.wohlben.qits.cidaemon.protocol.CiDaemonCodec;
import eu.wohlben.qits.cidaemon.protocol.CiDaemonMessage;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.ServerWebSocket;
import io.vertx.core.json.JsonObject;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Large messages from qits-ci (qits-3566, after the runner's qits-3371). Vert.x's default client
 * takes at most 256 KiB, dropped a larger message, kept the connection and logged only at DEBUG. A
 * real local server stands in for qits-ci, splitting its messages into frames as the host's Vert.x
 * does.
 */
class ControlSocketMessageSizeTest {

  private final Vertx vertx = Vertx.vertx();
  private final List<ServerWebSocket> sessions = new CopyOnWriteArrayList<>();
  private final List<CiDaemonMessage> received = new CopyOnWriteArrayList<>();
  private final AtomicInteger reconnects = new AtomicInteger();
  private final List<String> warnings = new CopyOnWriteArrayList<>();
  private final Handler warningLines =
      new Handler() {
        @Override
        public void publish(LogRecord record) {
          String line = formatted(record);
          if (record.getLevel().intValue() >= Level.WARNING.intValue()
              && line.contains("failed to receive")) {
            warnings.add(line);
          }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
      };

  private ControlSocket socket;

  @BeforeEach
  void dial() throws Exception {
    java.util.logging.Logger.getLogger(ControlSocket.class.getName()).addHandler(warningLines);
    HttpServer server =
        vertx
            .createHttpServer()
            .webSocketHandler(sessions::add)
            .listen(0)
            .toCompletionStage()
            .toCompletableFuture()
            .get(10, TimeUnit.SECONDS);
    socket =
        new ControlSocket(
            vertx,
            "ws://localhost:" + server.actualPort() + "/ci/daemon",
            "run-t0ken",
            new ControlSocket.Settings(0, 5_000, 10, 100, 30_000),
            new ControlSocket.Listener() {
              @Override
              public void onConnected() {}

              @Override
              public void onReconnected() {
                reconnects.incrementAndGet();
              }

              @Override
              public void onDisconnected() {}

              @Override
              public void onMessage(CiDaemonMessage message) {
                received.add(message);
              }

              @Override
              public void onClosed() {}

              @Override
              public void onDialFailed(String detail) {}
            });
    socket.start();
    awaitTrue(() -> sessions.size() == 1);
  }

  @AfterEach
  void close() throws Exception {
    java.util.logging.Logger.getLogger(ControlSocket.class.getName()).removeHandler(warningLines);
    socket.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    socket.shutdown();
    vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
  }

  @Test
  void messagesOf300KbAnd2MbArriveIntactOnTheSameConnection() throws Exception {
    String mid = "a".repeat(300 * 1024);
    String big = "b".repeat(2 * 1024 * 1024);

    send(sessions.get(0), mid);
    send(sessions.get(0), big);

    awaitTrue(() -> received.size() == 2);
    assertEquals(List.of(new Cancel(mid), new Cancel(big)), received);
    assertEquals(1, sessions.size(), "the connection was kept");
    assertEquals(List.of(), warnings);
  }

  @Test
  void aMessageOverTheLimitIsWarnedAndTheSocketReconnectsAndKeepsWorking() throws Exception {
    String tooBig = "c".repeat(ControlSocket.MAX_MESSAGE_BYTES);

    send(sessions.get(0), tooBig);

    awaitTrue(() -> sessions.size() == 2);
    awaitTrue(() -> sessions.get(0).isClosed());
    assertEquals(1, warnings.size(), warnings::toString);
    String line = warnings.get(0);
    assertTrue(line.contains("the message limit is " + ControlSocket.MAX_MESSAGE_BYTES), line);
    assertTrue(line.contains("closing it to reconnect"), line);

    send(sessions.get(1), "small");
    awaitTrue(() -> received.size() == 1);
    assertEquals(List.of(new Cancel("small")), received);
    assertEquals(1, reconnects.get());
  }

  /** A {@code cancel} frame as large as its correlation id. A write cut short by a close is fine. */
  private static void send(ServerWebSocket session, String correlationId) throws Exception {
    String json = new JsonObject(CiDaemonCodec.encode(new Cancel(correlationId))).encode();
    session
        .writeTextMessage(json)
        .otherwiseEmpty()
        .toCompletionStage()
        .toCompletableFuture()
        .get(10, TimeUnit.SECONDS);
  }

  private static String formatted(LogRecord record) {
    return record instanceof org.jboss.logmanager.ExtLogRecord ext
        ? ext.getFormattedMessage()
        : record.getMessage();
  }

  private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertTrue(condition.getAsBoolean(), "the condition never held");
  }
}
