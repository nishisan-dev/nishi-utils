/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>
 */
package dev.nishisan.utils.ngrid.replication;

import dev.nishisan.utils.ngrid.HandoverListener;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.cluster.coordination.LeaseExpiredException;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HandbackAbortPayload;
import dev.nishisan.utils.ngrid.common.HandbackCompletePayload;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HandbackRequestPayload;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * No começo e no fim de uma devolução normal, nenhuma escrita é confirmada acima da fronteira concedida (8.16.0). O
 * líder novo produz a partir dela: a mesma sequência iria para duas escritas, e uma sumiria sem aviso.
 *
 * <p>O interino é real; o candidato é roteirizado pelo {@link ScriptedTransport}, que também dá os pontos de parada.
 */
@Timeout(60)
class HandbackWriteWindowTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeInfo INTERIM = new NodeInfo(NodeId.of("window-interim"), "127.0.0.1", 1, Set.of(), 50);
    private static final NodeInfo CANDIDATE = new NodeInfo(NodeId.of("window-candidate"), "127.0.0.1", 2, Set.of(), 100);
    /** Dentro da primeira conferência de liderança e lease de uma escrita, com a liderança já lida. */
    private static final String[] LEASE_CHECK = {"isLeader", "hasValidLease"};
    /** Entre a publicação em {@code pending} e a numeração. */
    private static final String[] BEFORE_SEQUENCING = {"replicate"};
    private static final String[] STEPPING_DOWN = {"updateLeader", "acceptHandbackWinner"};

    @TempDir
    Path directory;

    private ScheduledExecutorService scheduler;
    private ScriptedTransport transport;
    private ClusterCoordinator coordinator;
    private ReplicationManager manager;
    private final List<StopPoint> stopPoints = new CopyOnWriteArrayList<>();
    private final List<String> events = new CopyOnWriteArrayList<>();
    private final List<String> errors = new CopyOnWriteArrayList<>();
    // Referência forte: o LogManager guarda os loggers por referência fraca.
    private final Logger managerLogger = Logger.getLogger(ReplicationManager.class.getName());
    private volatile LogStop logStop;
    private Handler logCapture;

    @AfterEach
    void tearDown() throws Exception {
        stopPoints.forEach(stop -> stop.release.countDown());
        if (logStop != null) {
            logStop.release.countDown();
        }
        managerLogger.removeHandler(logCapture);
        manager.close();
        coordinator.close();
        scheduler.shutdownNow();
    }

    // -------------------------------------------------------------- fim da devolução

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void escritaDuranteADescidaDoInterinoERecusada(boolean leaderLocalApply) throws Exception {
        long granted = startAndGrant(leaderLocalApply);
        // Outra thread segura a trava do coordenador: o COMPLETE para logo antes de trocar o líder.
        StopPoint lockHeld = stopAt(1);
        start("lock-holder", () -> {
            lockHeld.only = Thread.currentThread();
            coordinator.reevaluateLeadership();
        });
        lockHeld.awaitReached();
        Thread completing = start("complete", () -> manager.onMessage(complete(granted)));
        await(() -> isParkedIn(completing, "acceptHandbackWinner"), "o COMPLETE deve chegar à descida");

        assertTrue(coordinator.isLeader(), "ainda não desceu");
        assertInstanceOf(LeaderSyncingException.class, write("during-step-down").refusal());
        // Um pedido novo nesse intervalo não pode começar outra devolução.
        transport.clearSent();
        manager.onMessage(request());
        assertEquals("handback already in progress", awaitSent(MessageType.HANDBACK_ABORT)
                .payload(HandbackAbortPayload.class).reason());

        lockHeld.release.countDown();
        completing.join(10_000);
        assertDemoted(granted);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void escritaParadaDuranteADevolucaoInteiraERecusada(boolean leaderLocalApply) throws Exception {
        start(leaderLocalApply);
        long before = confirmWrite("before");
        int logged = manager.getOperationLogSize();
        StopPoint stalled = stopAt(1, LEASE_CHECK);
        CompletableFuture<WriteOutcome> write = writeStoppedAt(stalled);
        assertEquals(before, grant());
        manager.onMessage(complete(before));
        assertFalse(coordinator.isLeader());

        stalled.release.countDown();
        assertInstanceOf(LeaseExpiredException.class, write.get(10, TimeUnit.SECONDS).refusal());
        assertNothingLeft(logged);
        assertDemoted(before);
    }

    @Test
    void falhaAoRealinharNaoImpedeADescidaNemDeixaCongelado() throws Exception {
        long granted = startAndGrant(true);
        // A trava de sequência recusa uma thread interrompida: o realinhamento do tópico falha.
        logStop = new LogStop("completed cutover", Thread.currentThread()::interrupt);
        manager.onMessage(complete(granted));
        assertTrue(Thread.interrupted(), "o realinhamento devia ter sido interrompido");

        assertDemoted(granted);
        assertTrue(errors.stream().anyMatch(e -> e.contains(TOPIC) && e.contains("was not re-anchored")),
                "o tópico que ficou por realinhar: " + errors);
    }

    @Test
    void falhaAoDescerNaoDeixaCongelado() throws Exception {
        long granted = startAndGrant(true);
        StopPoint failing = stopAt(1, STEPPING_DOWN);
        failing.failure = new IllegalStateException("falha simulada");
        manager.onMessage(complete(granted));

        assertEquals(0L, failing.reached.getCount(), "a falha devia ter acontecido na descida");
        assertDemoted(granted);
        assertTrue(errors.stream().anyMatch(e -> e.contains("stepping down")), errors::toString);
    }

    @Test
    void abortoQueChegaDuranteOCompleteNaoTemEfeito() throws Exception {
        long granted = startAndGrant(true);
        logStop = new LogStop("completed cutover", null);
        Thread completing = start("complete", () -> manager.onMessage(complete(granted)));
        assertTrue(logStop.reached.await(10, TimeUnit.SECONDS));
        manager.onMessage(abort());
        logStop.release.countDown();
        completing.join(10_000);
        assertDemoted(granted);
    }

    @Test
    void completeQueChegaDuranteOAbortoDecideSozinho() throws Exception {
        long granted = startAndGrant(true);
        logStop = new LogStop("aborted by peer", null);
        Thread aborting = start("abort", () -> manager.onMessage(abort()));
        assertTrue(logStop.reached.await(10, TimeUnit.SECONDS));
        manager.onMessage(complete(granted));
        logStop.release.countDown();
        aborting.join(10_000);
        assertDemoted(granted);
    }

    // -------------------------------------------------------------- começo da devolução

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void escritaParadaAntesDePublicarNaoPassaDaFronteiraConcedida(boolean leaderLocalApply) throws Exception {
        start(leaderLocalApply);
        long before = confirmWrite("before");
        int logged = manager.getOperationLogSize();
        StopPoint stalled = stopAt(1, LEASE_CHECK);
        CompletableFuture<WriteOutcome> write = writeStoppedAt(stalled);
        assertEquals(before, grant());

        stalled.release.countDown();
        assertInstanceOf(LeaderSyncingException.class, write.get(10, TimeUnit.SECONDS).refusal());
        assertNothingLeft(logged);
        assertEquals(before, frontier(), "nada pode ser numerado acima da fronteira concedida");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void escritaJaPublicadaEntraNaFronteiraConcedida(boolean leaderLocalApply) throws Exception {
        start(leaderLocalApply);
        long before = confirmWrite("before");
        StopPoint stalled = stopAt(1, BEFORE_SEQUENCING);
        CompletableFuture<WriteOutcome> write = writeStoppedAt(stalled);
        requestHandback();
        Thread.sleep(400);
        assertTrue(transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "o GRANT espera a escrita publicada");

        stalled.release.countDown();
        write.get(10, TimeUnit.SECONDS).future().get(10, TimeUnit.SECONDS);
        assertEquals(before + 1L, awaitGrant(), "a fronteira concedida inclui a escrita");
    }

    // -------------------------------------------------------------- mandato de quem escreve

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void escritaParadaEnquantoONoDesceEVoltaALiderarERecusada(boolean leaderLocalApply) throws Exception {
        start(leaderLocalApply);
        long before = confirmWrite("before");
        int logged = manager.getOperationLogSize();
        StopPoint stalled = stopAt(1, LEASE_CHECK);
        CompletableFuture<WriteOutcome> write = writeStoppedAt(stalled);
        transport.connect(CANDIDATE);
        stepDown();
        long epoch = coordinator.getLeaderEpoch();
        assertTrue(coordinator.assumeLeadershipForHandback(epoch, CANDIDATE.nodeId(),
                coordinator.leaderMandateGeneration(CANDIDATE.nodeId())).isPresent());
        await(() -> coordinator.isLeader() && !manager.isLeaderSyncing(), "o nó deve voltar a liderar e servir");

        stalled.release.countDown();
        assertInstanceOf(LeaseExpiredException.class, write.get(10, TimeUnit.SECONDS).refusal());
        assertNothingLeft(logged);
        assertEquals(before, frontier());
    }

    @Test
    void epocaQueSobeSemPerdaDeLiderancaNaoRecusaAEscrita() throws Exception {
        start(true);
        long before = confirmWrite("before");
        StopPoint stalled = stopAt(1, LEASE_CHECK);
        CompletableFuture<WriteOutcome> write = writeStoppedAt(stalled);
        long epoch = coordinator.getLeaderEpoch();
        transport.connect(CANDIDATE);
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", CANDIDATE.nodeId(), null,
                HeartbeatPayload.now(0L, epoch + 5L, false)));
        assertTrue(coordinator.getLeaderEpoch() > epoch + 5L, "a época deve ter sido re-carimbada");
        assertTrue(coordinator.isLeader());

        stalled.release.countDown();
        write.get(10, TimeUnit.SECONDS).future().get(10, TimeUnit.SECONDS);
        assertEquals(before + 1L, frontier());
    }

    @Test
    void quedaDaLiderancaQueFalhaAEscritaAntesDaReleituraDaUmDesfechoSo() throws Exception {
        start(true);
        long before = confirmWrite("before");
        int logged = manager.getOperationLogSize();
        // Já publicada, dentro da releitura: a perda da liderança a retira de `pending` primeiro.
        StopPoint stalled = stopAt(2, LEASE_CHECK);
        CompletableFuture<WriteOutcome> write = writeStoppedAt(stalled);
        assertEquals(1, manager.getPendingOperationsCount());
        transport.connect(CANDIDATE);
        stepDown();
        assertEquals(0, manager.getPendingOperationsCount());

        stalled.release.countDown();
        assertInstanceOf(LeaseExpiredException.class, write.get(10, TimeUnit.SECONDS).refusal());
        assertNothingLeft(logged);
        assertEquals(before, frontier());
    }

    // ------------------------------------------------------------------ apoio

    private void start(boolean leaderLocalApply) throws Exception {
        scheduler = Executors.newScheduledThreadPool(2);
        logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                String message = String.valueOf(record.getMessage());
                if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    errors.add(message);
                }
                LogStop stop = logStop;
                if (stop != null && message.contains(stop.message)) {
                    stop.stop();
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        managerLogger.addHandler(logCapture);
        transport = new ScriptedTransport(INTERIM, List.of());
        coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(20), Duration.ofSeconds(60), 1, null)
                        .withPairMode(true), scheduler);
        manager = new ReplicationManager(transport, coordinator,
                ReplicationConfig.builder(1).strictConsistency(false).leaderLocalApply(leaderLocalApply)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(Duration.ofSeconds(20))
                        .affinityHandbackMode(true)
                        .handoverRequestTimeout(Duration.ofSeconds(30))
                        .handoverMaxDuration(Duration.ofSeconds(40))
                        .dataDirectory(directory).build());
        manager.registerHandler(TOPIC, new AcceptingHandler());
        manager.addHandoverListener(new HandoverListener() {
            @Override
            public void onDemotedAfterHandover(NodeId newLeader) {
                events.add("demoted");
            }

            @Override
            public void onHandoverAborted(String reason) {
                events.add("aborted");
            }
        });
        manager.start();
        coordinator.start();
        await(() -> coordinator.isLeader() && !manager.isLeaderSyncing(), "o interino deve liderar e servir");
        transport.onLocal = () -> stopPoints.forEach(StopPoint::pass);
    }

    /** O interino serve, escreve uma vez e concede a devolução; devolve a fronteira concedida. */
    private long startAndGrant(boolean leaderLocalApply) throws Exception {
        start(leaderLocalApply);
        long before = confirmWrite("before");
        assertEquals(before, grant());
        return before;
    }

    private long grant() throws Exception {
        requestHandback();
        return awaitGrant();
    }

    private void requestHandback() throws Exception {
        transport.connect(CANDIDATE);
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", CANDIDATE.nodeId(), null,
                HeartbeatPayload.now(-1L, 0L, false)));
        assertTrue(coordinator.isLeader(), "o candidato atrasado não toma a liderança");
        transport.clearSent();
        manager.onMessage(request());
        assertTrue(manager.isHandoverFreezing(), "o pedido congela a escrita");
    }

    private long awaitGrant() throws Exception {
        return awaitSent(MessageType.HANDBACK_GRANT).payload(HandbackGrantPayload.class).frozenByTopic().get(TOPIC);
    }

    private static ClusterMessage request() {
        return fromCandidate(MessageType.HANDBACK_REQUEST, new HandbackRequestPayload(CANDIDATE.nodeId(), 0L, 0L));
    }

    private ClusterMessage complete(long cutover) {
        return fromCandidate(MessageType.HANDBACK_COMPLETE,
                new HandbackCompletePayload(cutover, coordinator.getLeaderEpoch() + 1L, Map.of(TOPIC, cutover)));
    }

    private static ClusterMessage abort() {
        return fromCandidate(MessageType.HANDBACK_ABORT, new HandbackAbortPayload("candidate timed out"));
    }

    private static ClusterMessage fromCandidate(MessageType type, Object payload) {
        return ClusterMessage.request(type, "handback", CANDIDATE.nodeId(), INTERIM.nodeId(), payload);
    }

    /** Perde a liderança para o candidato fora de uma devolução. */
    private void stepDown() {
        coordinator.acceptHandbackWinner(CANDIDATE.nodeId(), coordinator.getLeaderEpoch() + 1L);
        assertFalse(coordinator.isLeader());
    }

    private long confirmWrite(String value) throws Exception {
        write(value).future().get(10, TimeUnit.SECONDS);
        return frontier();
    }

    private WriteOutcome write(String value) {
        try {
            return new WriteOutcome(manager.replicate(TOPIC, value.getBytes()), null);
        } catch (RuntimeException e) {
            return new WriteOutcome(null, e);
        }
    }

    /** Escreve em outra thread e espera ela chegar ao ponto de parada. */
    private CompletableFuture<WriteOutcome> writeStoppedAt(StopPoint stop) throws Exception {
        CompletableFuture<WriteOutcome> outcome = new CompletableFuture<>();
        Thread writer = new Thread(() -> {
            stop.only = Thread.currentThread();
            outcome.complete(write("stalled"));
        }, "stalled-writer");
        writer.setDaemon(true);
        writer.start();
        stop.awaitReached();
        return outcome;
    }

    private static Thread start(String name, Runnable action) {
        Thread thread = new Thread(action, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private StopPoint stopAt(int occurrence, String... callers) {
        StopPoint stop = new StopPoint(occurrence, callers);
        stopPoints.add(stop);
        return stop;
    }

    private static boolean isParkedIn(Thread thread, String method) {
        if (thread.getState() != Thread.State.WAITING) {
            return false;
        }
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getMethodName().equals(method)) {
                return true;
            }
        }
        return false;
    }

    private long frontier() {
        return manager.appliedFrontiers().frontier(TOPIC);
    }

    /** A devolução teve um desfecho só: o interino desceu, está liberado e não numerou nada acima da concessão. */
    private void assertDemoted(long granted) {
        assertFalse(coordinator.isLeader(), "o interino deve descer");
        assertFalse(manager.isHandoverFreezing(), "o interino não pode ficar congelado");
        assertFalse(manager.isHandbackInProgress());
        assertEquals(List.of("demoted"), events, "um desfecho só");
        assertEquals(granted, frontier(), "nada pode ser numerado acima da fronteira concedida");
    }

    private void assertNothingLeft(int loggedBefore) {
        assertEquals(0, manager.getPendingOperationsCount(), "nenhuma operação pendente");
        assertEquals(loggedBefore, manager.getOperationLogSize(), "nenhum registro da escrita recusada");
    }

    private ClusterMessage awaitSent(MessageType type) throws Exception {
        await(() -> !transport.sentOfType(type).isEmpty(), "o nó não enviou " + type);
        return transport.sentOfType(type).get(0);
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long limit = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < limit) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        fail(message);
    }

    /** O que a chamada de escrita deu: recusa na hora ou um futuro. */
    private record WriteOutcome(CompletableFuture<ReplicationResult> future, RuntimeException refusal) {
        public CompletableFuture<ReplicationResult> future() {
            assertNotNull(future, () -> "a escrita foi recusada: " + refusal);
            return future;
        }

        public RuntimeException refusal() {
            assertNotNull(refusal, "a escrita devia ter sido recusada na hora");
            return refusal;
        }
    }

    /** Para a thread {@link #only} na n-ésima vez que ela pede o nó local a partir dos métodos dados, de dentro para fora. */
    private static final class StopPoint {
        private final int occurrence;
        private final List<String> callers;
        private final AtomicInteger seen = new AtomicInteger();
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private volatile Thread only;
        private volatile RuntimeException failure;

        private StopPoint(int occurrence, String... callers) {
            this.occurrence = occurrence;
            this.callers = List.of(callers);
        }

        private void pass() {
            if (failure == null && Thread.currentThread() != only || !calledFrom() || seen.incrementAndGet() != occurrence) {
                return;
            }
            reached.countDown();
            if (failure != null) {
                throw failure;
            }
            awaitQuietly(release);
        }

        private boolean calledFrom() {
            return StackWalker.getInstance().walk(frames -> frames
                    .dropWhile(frame -> !frame.getClassName().equals(ScriptedTransport.class.getName()))
                    .dropWhile(frame -> frame.getClassName().equals(ScriptedTransport.class.getName()))
                    .limit(callers.size()).map(StackWalker.StackFrame::getMethodName).toList()).equals(callers);
        }

        private void awaitReached() throws InterruptedException {
            assertTrue(reached.await(10, TimeUnit.SECONDS), "a thread não chegou ao ponto de parada " + callers);
        }
    }

    /** Para na primeira mensagem de log que contém o texto, depois de rodar a ação; com ação, não espera. */
    private static final class LogStop {
        private final String message;
        private final Runnable action;
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private LogStop(String message, Runnable action) {
            this.message = message;
            this.action = action;
        }

        private void stop() {
            if (reached.getCount() == 0L) {
                return;
            }
            reached.countDown();
            if (action != null) {
                action.run();
            } else {
                awaitQuietly(release);
            }
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class AcceptingHandler implements ReplicationHandler {
        @Override
        public void apply(UUID operationId, Object payload) {
        }

        @Override
        public Object getSnapshot() {
            return new byte[] {1};
        }
    }
}
