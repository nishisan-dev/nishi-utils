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
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HandbackAbortPayload;
import dev.nishisan.utils.ngrid.common.HandbackCompletePayload;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HandbackRequestPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Devolução que estoura o prazo (8.16.0): cada tentativa congela a escrita e começa do zero, então a que não coube uma
 * vez, pela cópia ou pela fila de aplicação local, provavelmente não cabe na seguinte. O interino dobra a espera a cada
 * estouro seguido do mesmo candidato. Só o estouro conta, e a contagem não sobrevive à perda da liderança.
 */
@Timeout(60)
class HandbackOverrunBackoffTest {

    private static final String CATALOG = "map:catalog";
    private static final String NODES = "map:nodes";
    private static final NodeInfo INTERIM = new NodeInfo(NodeId.of("overrun-interim"), "127.0.0.1", 1, Set.of(), 50);
    private static final NodeInfo CANDIDATE = new NodeInfo(NodeId.of("overrun-candidate"), "127.0.0.1", 2, Set.of(), 100);
    private static final NodeInfo OTHER = new NodeInfo(NodeId.of("overrun-other"), "127.0.0.1", 3, Set.of(), 90);
    private static final long COOLDOWN_MS = 800L;
    /** O prazo para esvaziar a fila de aplicação e conceder é metade do prazo do pedido. */
    private static final long GRANT_DEADLINE_MS = 200L;
    /** A verificação periódica da devolução roda a cada 200 ms. */
    private static final long SEVERAL_CHECKS_MS = 700L;
    /** Folga da medição: a espera começa a contar antes de o teste ver o descongelamento. */
    private static final long SLACK_MS = 150L;

    @TempDir
    Path directory;

    private ScheduledExecutorService scheduler;
    private ScriptedTransport transport;
    private ClusterCoordinator coordinator;
    private ReplicationManager manager;
    private final AtomicInteger preparations = new AtomicInteger();
    private final List<Abortion> abortions = new CopyOnWriteArrayList<>();
    private final AcceptingHandler catalog = new AcceptingHandler();
    /** Roda na thread que prepara a concessão. */
    private volatile Runnable onPrepare = () -> { };
    private final List<LogRecord> overruns = new CopyOnWriteArrayList<>();
    // Referência forte: o LogManager guarda os loggers por referência fraca.
    private final Logger managerLogger = Logger.getLogger(ReplicationManager.class.getName());
    private Handler logCapture;

    @BeforeEach
    void setUp() throws Exception {
        logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (String.valueOf(record.getMessage()).contains(ReplicationManager.HANDBACK_OVERRUN_MARKER)) {
                    overruns.add(record);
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
        scheduler = Executors.newScheduledThreadPool(2);
        transport = new ScriptedTransport(INTERIM, List.of());
        coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(50), Duration.ofSeconds(60), 1, null)
                        .withPairMode(true), scheduler);
        manager = new ReplicationManager(transport, coordinator,
                ReplicationConfig.builder(1).strictConsistency(false)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(Duration.ofSeconds(40))
                        .affinityHandbackMode(true)
                        .handoverMaxDuration(Duration.ofSeconds(1))
                        .handoverSnapshotTimeout(Duration.ofSeconds(1))
                        .handoverRequestTimeout(Duration.ofMillis(2L * GRANT_DEADLINE_MS))
                        .handoverCooldown(Duration.ofMillis(COOLDOWN_MS))
                        .dataDirectory(directory).build());
        manager.registerHandler(CATALOG, catalog);
        manager.registerHandler(NODES, new AcceptingHandler());
        manager.addHandoverListener(new HandoverListener() {
            @Override
            public void onHandoverPrepare() {
                preparations.incrementAndGet();
                onPrepare.run();
            }

            @Override
            public void onHandoverAborted(String reason) {
                abortions.add(new Abortion(reason, Thread.currentThread()));
            }
        });
        manager.start();
        coordinator.start();
        await(this::isServing, "o interino deve liderar e servir");
        transport.connect(CANDIDATE);
        transport.connect(OTHER);
    }

    @AfterEach
    void tearDown() throws Exception {
        managerLogger.removeHandler(logCapture);
        catalog.hold.countDown();
        manager.close();
        coordinator.close();
        scheduler.shutdownNow();
    }

    @Test
    void estourosSeguidosDobramAEsperaEAvisamOQueFazer() throws Exception {
        assertTrue(tryStart(CANDIDATE));
        for (int streak = 1; streak <= 3; streak++) {
            await(() -> !transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "o interino deve conceder");
            transport.clearSent();
            manager.onMessage(fromPeer(CANDIDATE, MessageType.SYNC_REQUEST, new SyncRequestPayload(NODES, 0)));
            awaitOverrun(streak);
            long wait = COOLDOWN_MS << (streak - 1);
            LogRecord overrun = overruns.get(streak - 1);
            String message = overrun.getMessage();
            assertEquals(streak >= 3 ? Level.SEVERE : Level.WARNING, overrun.getLevel(), message);
            for (String expected : List.of("candidate=" + CANDIDATE.nodeId(), "consecutive=" + streak + " ", " spentMs=1",
                    " reason=copy ", " handoverMaxDurationMs=1000 ", " nextAttemptInMs=" + wait + " ", NODES + "=1 chunks (all)",
                    " notFullyServed=[" + CATALOG + "]", "Raise handoverMaxDuration and handoverSnapshotTimeout on EVERY node",
                    "lower the priority")) {
                assertTrue(message.contains(expected), expected + " em: " + message);
            }
            long waited = millisUntilAccepted(CANDIDATE);
            assertTrue(waited >= wait - SLACK_MS && waited < 2L * wait,
                    "depois de " + streak + " estouros a espera foi de " + waited + " ms");
        }
    }

    @Test
    void filaDeAplicacaoQueNaoEsvaziaTambemDobraAEsperaSemPerderEscrita() throws Exception {
        catalog.hold = new CountDownLatch(1);
        List<CompletableFuture<ReplicationResult>> writes = new ArrayList<>();
        writes.add(manager.replicate(CATALOG, "w0"));
        assertTrue(tryStart(CANDIDATE));
        for (int streak = 1; streak <= 3; streak++) {
            awaitOverrun(streak);
            assertEquals("pending local applies", awaitLastAbort());
            assertTrue(transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "nada foi concedido");
            long wait = COOLDOWN_MS << (streak - 1);
            LogRecord overrun = overruns.get(streak - 1);
            String message = overrun.getMessage();
            assertEquals(streak >= 3 ? Level.SEVERE : Level.WARNING, overrun.getLevel(), message);
            for (String expected : List.of("consecutive=" + streak + " ", " nextAttemptInMs=" + wait + " ",
                    " reason=local-applies ", " grantDeadlineMs=" + GRANT_DEADLINE_MS + " ",
                    " pendingByTopic={" + CATALOG + "=", "half of handoverRequestTimeout", "slow disk or handler")) {
                assertTrue(message.contains(expected), expected + " em: " + message);
            }
            assertFalse(message.contains("handoverMaxDuration"), "esse prazo não muda nada aqui: " + message);
            // Entre as tentativas a escrita é aceita, e a fila nunca esvazia. Poucas: cada uma ocupa uma thread.
            if (streak < 3) {
                writes.add(manager.replicate(CATALOG, "w" + writes.size()));
            }
            long waited = millisUntilAccepted(CANDIDATE);
            assertTrue(waited >= wait - SLACK_MS && waited < 2L * wait,
                    "depois de " + streak + " estouros a espera foi de " + waited + " ms");
            if (streak < 3) {
                transport.clearSent();
            }
        }
        awaitOverrun(4);
        catalog.hold.countDown();
        for (CompletableFuture<ReplicationResult> write : writes) {
            write.get(5, TimeUnit.SECONDS);
        }
        List<Object> expected = IntStream.range(0, writes.size()).<Object>mapToObj(i -> "w" + i).toList();
        assertEquals(Set.copyOf(expected), Set.copyOf(catalog.applied), "toda escrita confirmada foi aplicada");
        assertEquals(expected.size(), catalog.applied.size(), "uma vez cada");

        // A fila esvaziou: a tentativa seguinte concede e conclui, e a contagem recomeça.
        transport.clearSent();
        millisUntilAccepted(CANDIDATE);
        completeAsCandidate();
        leadAgainAndMissDeadline();
    }

    @Test
    void filaQueNaoDeixaNemComecarAPreparacaoNaoEApontadaComoCopia() throws Exception {
        catalog.hold = new CountDownLatch(1);
        List<CompletableFuture<ReplicationResult>> writes = new ArrayList<>();
        for (int write = 0; write < 8; write++) {
            writes.add(manager.replicate(CATALOG, "w" + write));
        }
        assertTrue(tryStart(CANDIDATE));
        awaitOverrun(1);
        String message = overruns.get(0).getMessage();
        assertTrue(message.contains(" reason=local-applies ") && message.contains(" pendingByTopic={" + CATALOG + "=8}"),
                message);
        assertEquals(0, preparations.get(), "as aplicações presas ocupam todas as threads");
        catalog.hold.countDown();
        for (CompletableFuture<ReplicationResult> write : writes) {
            write.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void filaPendenteComTentativaEncerradaPorOutraCausaNaoConta() throws Exception {
        catalog.hold = new CountDownLatch(1);
        CompletableFuture<ReplicationResult> write = manager.replicate(CATALOG, "w");
        assertTrue(tryStart(CANDIDATE));
        manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("no topics")));
        assertFalse(manager.isHandoverFreezing());

        onPrepare = () -> Thread.currentThread().interrupt();
        millisUntilAccepted(CANDIDATE, transport::clearSent);
        await(() -> !manager.isHandoverFreezing(), "a interrupção desfaz a devolução");
        assertEquals("pending local applies", awaitLastAbort());
        Thread.sleep(2L * GRANT_DEADLINE_MS);
        assertEquals(List.of(), overruns, "nenhuma das duas estourou o prazo");
        catalog.hold.countDown();
        write.get(5, TimeUnit.SECONDS);
    }

    @Test
    void esperaDobraAteOTetoDeUmaHora() {
        Duration cooldown = Duration.ofSeconds(60);
        assertEquals(Duration.ofSeconds(60), ReplicationManager.overrunWait(cooldown, 1));
        assertEquals(Duration.ofSeconds(120), ReplicationManager.overrunWait(cooldown, 2));
        assertEquals(Duration.ofSeconds(240), ReplicationManager.overrunWait(cooldown, 3));
        assertEquals(Duration.ofHours(1), ReplicationManager.overrunWait(cooldown, 7));
        assertEquals(Duration.ofHours(1), ReplicationManager.overrunWait(cooldown, Integer.MAX_VALUE));
        assertEquals(Duration.ofHours(2), ReplicationManager.overrunWait(Duration.ofHours(2), 5),
                "uma espera configurada acima do teto não encolhe");
    }

    @Test
    void pedidoRecusadoDuranteAEsperaNaoCongelaNemServeCopia() throws Exception {
        missDeadline(1);
        millisUntilAccepted(CANDIDATE);
        awaitOverrun(2);
        // Passada a espera comum, dentro da dobrada.
        Thread.sleep(COOLDOWN_MS + SLACK_MS);
        int prepared = preparations.get();
        transport.clearSent();
        assertFalse(tryStart(CANDIDATE), "a espera dobrada recusa o pedido");
        assertEquals("handback cooling down", transport.sentOfType(MessageType.HANDBACK_ABORT).get(0)
                .payload(HandbackAbortPayload.class).reason());
        manager.replicate(CATALOG, new byte[] {1}).get(5, TimeUnit.SECONDS);
        assertEquals(prepared, preparations.get(), "a aplicação não é parada");
        assertTrue(transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty());
        assertTrue(transport.sentOfType(MessageType.SYNC_RESPONSE).isEmpty());
    }

    @Test
    void prazoEstouradoNoCandidatoTambemConta() throws Exception {
        assertTrue(tryStart(CANDIDATE));
        manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("candidate timed out")));
        awaitOverrun(1);
    }

    @Test
    void outrosAbortosMantemAEsperaFixaENaoContam() throws Exception {
        missDeadline(1);
        for (int attempt = 0; attempt < 2; attempt++) {
            millisUntilAccepted(CANDIDATE);
            manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_ABORT,
                    new HandbackAbortPayload("grant of epoch 3 expired: the mandate that granted it ended")));
            assertFalse(manager.isHandoverFreezing());
            long waited = millisUntilAccepted(CANDIDATE);
            assertTrue(waited >= COOLDOWN_MS - SLACK_MS && waited < 2L * COOLDOWN_MS, "espera de " + waited + " ms");
            manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("no topics")));
        }
        assertEquals(1, overruns.size(), "só o estouro do prazo conta");
    }

    @Test
    void pedidoDuranteADevolucaoDeOutroERecusadoSemContar() throws Exception {
        assertTrue(tryStart(CANDIDATE));
        manager.onMessage(fromPeer(OTHER, MessageType.HANDBACK_REQUEST, new HandbackRequestPayload(OTHER.nodeId(), 0L, 0L)));
        assertEquals("handback already in progress", awaitLastAbort());
        assertTrue(manager.isHandoverFreezing(), "a devolução em curso continua");
        manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("no topics")));
        assertTrue(millisUntilAccepted(OTHER) < 2L * COOLDOWN_MS, "só a espera comum");
        assertEquals(List.of(), overruns);
    }

    @Test
    void devolucaoConcluidaZeraAContagem() throws Exception {
        missDeadline(1);
        transport.clearSent();
        millisUntilAccepted(CANDIDATE);
        completeAsCandidate();
        leadAgainAndMissDeadline();
    }

    @Test
    void perdaDaLiderancaZeraAContagem() throws Exception {
        missDeadline(1);
        coordinator.acceptHandbackWinner(CANDIDATE.nodeId(), coordinator.getLeaderEpoch() + 1L);
        assertFalse(coordinator.isLeader());
        leadAgainAndMissDeadline();
    }

    @Test
    void outroCandidatoNaoHerdaAEsperaEZeraAContagem() throws Exception {
        missDeadline(1);
        millisUntilAccepted(CANDIDATE);
        awaitOverrun(2);
        long waited = millisUntilAccepted(OTHER);
        assertTrue(waited < 2L * COOLDOWN_MS - SLACK_MS, "a espera dobrada é do outro: " + waited + " ms");
        manager.onMessage(fromPeer(OTHER, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("no topics")));
        millisUntilAccepted(CANDIDATE);
        awaitOverrun(3);
        assertTrue(overruns.get(2).getMessage().contains("consecutive=1 "), overruns.get(2).getMessage());
    }

    // --------------------------------------------- o aceite: papel, par, horário e congelamento

    @Test
    void verificacaoPeriodicaNoMeioDoAceiteNaoJulgaPeloHorarioDaTentativaAnterior() throws Exception {
        missDeadline(1);
        AtomicInteger accepting = whileAccepting(() -> Thread.sleep(SEVERAL_CHECKS_MS));
        transport.clearSent();
        millisUntilAccepted(CANDIDATE);
        assertEquals(1, accepting.get());
        assertGoesOnAndTheNextIsAccepted();
    }

    @Test
    void verificacaoPeriodicaNoMeioDoPrimeiroAceiteNaoAborta() throws Exception {
        AtomicInteger accepting = whileAccepting(() -> Thread.sleep(SEVERAL_CHECKS_MS));
        tryStart(CANDIDATE);
        assertEquals(1, accepting.get());
        assertGoesOnAndTheNextIsAccepted();
    }

    @Test
    void liderancaPerdidaNoMeioDoAceiteEncerraSemPararAAplicacao() throws Exception {
        AtomicInteger accepting = whileAccepting(() ->
                coordinator.acceptHandbackWinner(CANDIDATE.nodeId(), coordinator.getLeaderEpoch() + 1L));
        tryStart(CANDIDATE);
        assertEquals(1, accepting.get());
        assertFalse(coordinator.isLeader());
        assertFalse(manager.isHandoverFreezing(), "congelado sem devolução");
        assertFalse(manager.isHandbackInProgress());
        assertEquals("incumbent lost leadership", awaitLastAbort());
        assertEquals(0, preparations.get(), "a aplicação não é parada por quem já não lidera");
        leadAgainAndMissDeadline();
    }

    @Test
    void abortRecebidoNoMeioDoAceiteEIgnorado() throws Exception {
        AtomicInteger accepting = whileAccepting(() -> {
            field("handbackPeer").set(manager, CANDIDATE.nodeId()); // o que o aceite grava na linha seguinte
            manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("no topics")));
        });
        tryStart(CANDIDATE);
        assertEquals(1, accepting.get());
        assertGoesOnAndTheNextIsAccepted();
    }

    @Test
    void aceiteQuePerdeOPapelDesfazOCongelamento() throws Exception {
        AtomicInteger accepting = whileAccepting(() -> {
            @SuppressWarnings("unchecked")
            AtomicReference<Enum<?>> role = (AtomicReference<Enum<?>>) field("handbackRole").get(manager);
            role.set(role.get().getDeclaringClass().getEnumConstants()[0]); // NONE
        });
        tryStart(CANDIDATE);
        assertEquals(1, accepting.get());
        assertFalse(manager.isHandoverFreezing(), "congelado sem devolução");
        assertEquals("handback already in progress", awaitLastAbort());
    }

    @Test
    void perdaDaLiderancaNoMeioDaDevolucaoAvisaAAplicacaoUmaVezEForaDaThreadDoCoordenador() throws Exception {
        assertTrue(tryStart(CANDIDATE));
        await(() -> !transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "o interino deve conceder");
        assertEquals(1, preparations.get());
        coordinator.acceptHandbackWinner(OTHER.nodeId(), coordinator.getLeaderEpoch() + 1L); // avisa nesta thread
        assertFalse(coordinator.isLeader());
        await(() -> !abortions.isEmpty(), "a aplicação parada na preparação precisa saber que a devolução acabou");
        Thread.sleep(1_000L + SEVERAL_CHECKS_MS); // além do prazo da devolução
        assertEquals(1, abortions.size(), abortions::toString);
        assertTrue(abortions.get(0).reason().contains("leadership lost"), abortions::toString);
        assertNotEquals(Thread.currentThread(), abortions.get(0).thread(), "o aviso não pode segurar o coordenador");
        assertEquals("incumbent lost leadership", awaitLastAbort());
    }

    @Test
    void perdaDaLiderancaDuranteAPreparacaoEncerraSemEsperarAAplicacao() throws Exception {
        CountDownLatch prepared = new CountDownLatch(1);
        onPrepare = () -> awaitQuietly(prepared);
        try {
            assertTrue(tryStart(CANDIDATE));
            await(() -> preparations.get() == 1, "a preparação deve começar");
            coordinator.acceptHandbackWinner(OTHER.nodeId(), coordinator.getLeaderEpoch() + 1L);
            assertFalse(manager.isHandoverFreezing(), "congelado sem devolução");
            assertFalse(manager.isHandbackInProgress());
            assertEquals("incumbent lost leadership", awaitLastAbort());
        } finally {
            prepared.countDown();
        }
        Thread.sleep(SEVERAL_CHECKS_MS);
        assertTrue(transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "nada a conceder");
        assertFalse(manager.isHandbackInProgress());
    }

    @Test
    void abortRecebidoEnquantoAsFronteirasSaoLidasNaoDeixaConceder() throws Exception {
        AtomicInteger reads = new AtomicInteger();
        ConcurrentHashMap<String, ReplicationHandler> handlers = new ConcurrentHashMap<>() {
            @Override
            public KeySetView<String, ReplicationHandler> keySet() {
                // A leitura das fronteiras é a única que parte direto do método que concede.
                boolean granting = StackWalker.getInstance().walk(frames -> frames
                                .dropWhile(frame -> frame.getMethodName().equals("keySet")).findFirst())
                        .map(StackWalker.StackFrame::getMethodName).filter("prepareAndGrantHandback"::equals).isPresent();
                if (granting && reads.getAndIncrement() == 0) {
                    manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("no topics")));
                }
                return super.keySet();
            }
        };
        handlers.put(CATALOG, catalog);
        handlers.put(NODES, new AcceptingHandler());
        field("handlers").set(manager, handlers);
        tryStart(CANDIDATE);
        await(() -> reads.get() == 1, "a concessão deve ler as fronteiras");
        Thread.sleep(SEVERAL_CHECKS_MS);
        assertTrue(transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "abortada: nada a conceder");
        assertFalse(manager.isHandoverFreezing());
        assertFalse(manager.isHandbackInProgress(), "papel sem congelamento");
        millisUntilAccepted(CANDIDATE);
    }

    private record Abortion(String reason, Thread thread) {
    }

    /** A devolução aceita segue até conceder; encerrada, a escrita volta e o pedido seguinte é aceito. */
    private void assertGoesOnAndTheNextIsAccepted() throws Exception {
        assertTrue(manager.isHandoverFreezing() && manager.isHandbackInProgress(), "aceita, com papel e congelamento");
        await(() -> !transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "o interino deve conceder");
        manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("no topics")));
        assertFalse(manager.isHandoverFreezing() || manager.isHandbackInProgress(), "encerrada, sem papel nem congelamento");
        millisUntilAccepted(CANDIDATE);
    }

    /** Roda {@code action} uma vez dentro do aceite do próximo pedido, na thread dele; conta quantas vezes rodou. */
    private AtomicInteger whileAccepting(Action action) throws ReflectiveOperationException {
        AtomicInteger runs = new AtomicInteger();
        field("handoverServed").set(manager, new ConcurrentHashMap<String, Object>() {
            @Override
            public void clear() {
                super.clear();
                if (runs.getAndIncrement() == 0) {
                    try {
                        action.run();
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                }
            }
        });
        return runs;
    }

    @FunctionalInterface
    private interface Action {
        void run() throws Exception;
    }

    private static Field field(String name) throws ReflectiveOperationException {
        Field field = ReplicationManager.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    @Test
    void filaPresaEApontadaMesmoQuandoQuemDesisteEOCandidato() throws Exception {
        catalog.hold = new CountDownLatch(1);
        for (int write = 0; write < 8; write++) {
            manager.replicate(CATALOG, "w" + write);
        }
        assertTrue(tryStart(CANDIDATE));
        candidateGivesUp(CANDIDATE);
        assertOverrun(1, List.of(" reason=local-applies ", " candidateDeadline=handoverRequestTimeout ",
                " pendingByTopic={" + CATALOG + "=8}"), List.of("handoverMaxDuration", "handoverSnapshotTimeout", "grantDeadlineMs"));
        assertEquals(0, preparations.get(), "as aplicações presas ocupam todas as threads");
    }

    @Test
    void preparacaoDemoradaNaoEApontadaComoCopia() throws Exception {
        CountDownLatch prepared = new CountDownLatch(1);
        onPrepare = () -> awaitQuietly(prepared);
        try {
            assertTrue(tryStart(CANDIDATE));
            candidateGivesUp(CANDIDATE);
            assertOverrun(1, List.of(" reason=preparation ", " candidateDeadline=handoverRequestTimeout: ", "onHandoverPrepare"),
                    List.of("handoverMaxDuration", "handoverSnapshotTimeout", "copy"));
            millisUntilAccepted(CANDIDATE);
            awaitOverrun(2);
            assertOverrun(2, List.of(" reason=preparation ", " handoverMaxDurationMs=1000: ", "onHandoverPrepare"),
                    List.of("Raise", "copy", "candidateDeadline"));
            assertTrue(transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "nada foi concedido");
        } finally {
            prepared.countDown();
        }
    }

    @Test
    void copiaQueNaoComecouNaoEApontadaComoCopiaQueNaoCabe() throws Exception {
        startAndAwaitGrant();
        candidateGivesUp(CANDIDATE);
        assertOverrun(1, List.of(" reason=copy-not-started ",
                " candidateDeadline=handoverRequestTimeout|handoverSnapshotTimeout: ", "no chunk of the copy had been served",
                "slow to capture the first chunk", "GRANT", "network", "log of the candidate"),
                List.of("asked for no copy", "does not fit", "Raise", "handoverMaxDuration"));
    }

    @Test
    void copiaEmCursoDizOsPrazosPossiveisESeOUltimoBlocoJaSaiu() throws Exception {
        startAndAwaitGrant();
        askForCopy(CANDIDATE, NODES);
        candidateGivesUp(CANDIDATE);
        assertOverrun(1, List.of(" reason=copy ", " candidateDeadline=handoverRequestTimeout|handoverSnapshotTimeout ",
                NODES + "=1 chunks (all)", " notFullyServed=[" + CATALOG + "]: the copy does not fit"),
                List.of("handoverMaxDurationMs", "still writing"));

        millisUntilAccepted(CANDIDATE, transport::clearSent);
        await(() -> !transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "o interino deve conceder");
        askForCopy(CANDIDATE, NODES);
        askForCopy(CANDIDATE, CATALOG);
        candidateGivesUp(CANDIDATE);
        assertOverrun(2, List.of(" reason=copy ", " notFullyServed=[]: every chunk had been sent",
                "the candidate was still writing its copy", "Raise handoverMaxDuration and handoverSnapshotTimeout"), List.of());
    }

    @Test
    void desistenciaAtrasadaDeOutroNoNaoTocaADevolucaoEmCurso() throws Exception {
        startAndAwaitGrant();
        candidateGivesUp(OTHER);
        assertTrue(manager.isHandoverFreezing(), "a devolução do candidato continua");
        assertEquals(List.of(), overruns);
        completeAsCandidate();
    }

    @Test
    void candidatoQueSaiuNaoConta() throws Exception {
        startAndAwaitGrant();
        transport.leave(CANDIDATE.nodeId());
        transport.disconnect(CANDIDATE.nodeId());
        assertEquals("candidate left", awaitLastAbort());
        assertFalse(manager.isHandoverFreezing());
        assertEquals(List.of(), overruns);
    }

    @Test
    void falhaNaPreparacaoNaoConta() throws Exception {
        onPrepare = () -> {
            throw new IllegalStateException("flush falhou");
        };
        assertTrue(tryStart(CANDIDATE) || preparations.get() == 1);
        assertEquals("prep flush failed", awaitLastAbort());
        assertFalse(manager.isHandoverFreezing());
        assertEquals(List.of(), overruns);
        onPrepare = () -> { };
        assertTrue(millisUntilAccepted(CANDIDATE) < 2L * COOLDOWN_MS, "só a espera comum");
    }

    @Test
    void copiaServidaNaTentativaAnteriorNaoEntraNoAviso() throws Exception {
        startAndAwaitGrant();
        askForCopy(CANDIDATE, NODES);
        awaitOverrun(1);
        millisUntilAccepted(CANDIDATE);
        awaitOverrun(2);
        assertOverrun(2, List.of(" reason=copy-not-started "), List.of(NODES));
    }

    @Test
    void copiaServidaAOutroNoNaoEntraNoAviso() throws Exception {
        startAndAwaitGrant();
        askForCopy(OTHER, NODES);
        awaitOverrun(1);
        assertOverrun(1, List.of(" reason=copy-not-started "), List.of(NODES));
    }

    @Test
    void aplicacaoQueSobrouDeUmaEscritaJaEncerradaApareceNoAviso() throws Exception {
        catalog.hold = new CountDownLatch(1);
        CompletableFuture<ReplicationResult> write = manager.replicate(CATALOG, "w");
        // O que o prazo da operação faz: a escrita falha para quem chamou e a aplicação dela continua presa.
        invoke("failAllPending", new Class<?>[] {String.class}, "operation timed out");
        assertTrue(write.isCompletedExceptionally());
        assertTrue(tryStart(CANDIDATE));
        awaitOverrun(1);
        assertOverrun(1, List.of(" reason=local-applies ", " pendingByTopic={" + CATALOG + "=1}"), List.of());
    }

    @Test
    void estouroApuradoDepoisDePerderALiderancaNaoFicaParaOProximoMandato() throws Exception {
        // Entre encerrar a devolução e contar o estouro, a liderança pode sair, e o aviso dela já ter passado.
        coordinator.acceptHandbackWinner(CANDIDATE.nodeId(), coordinator.getLeaderEpoch() + 1L);
        assertFalse(coordinator.isLeader());
        invoke("backOffAfterOverrun", new Class<?>[] {NodeId.class, long.class, String.class}, CANDIDATE.nodeId(), 1L, "");
        overruns.clear();
        leadAgainAndMissDeadline();
    }

    // ------------------------------------------------------------------ apoio

    private void invoke(String method, Class<?>[] types, Object... arguments) throws ReflectiveOperationException {
        Method target = ReplicationManager.class.getDeclaredMethod(method, types);
        target.setAccessible(true);
        target.invoke(manager, arguments);
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void startAndAwaitGrant() throws Exception {
        assertTrue(tryStart(CANDIDATE));
        await(() -> !transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), "o interino deve conceder");
    }

    private void askForCopy(NodeInfo node, String topic) {
        manager.onMessage(fromPeer(node, MessageType.SYNC_REQUEST, new SyncRequestPayload(topic, 0)));
    }

    private void candidateGivesUp(NodeInfo node) {
        manager.onMessage(fromPeer(node, MessageType.HANDBACK_ABORT, new HandbackAbortPayload("candidate timed out")));
    }

    private void assertOverrun(int consecutive, List<String> present, List<String> absent) {
        assertEquals(consecutive, overruns.size());
        String message = overruns.get(consecutive - 1).getMessage();
        assertTrue(message.contains("consecutive=" + consecutive + " "), message);
        present.forEach(text -> assertTrue(message.contains(text), text + " em: " + message));
        absent.forEach(text -> assertFalse(message.contains(text), text + " não devia estar em: " + message));
    }

    private void missDeadline(int total) throws Exception {
        assertTrue(tryStart(CANDIDATE));
        awaitOverrun(total);
    }

    private void awaitOverrun(int total) throws Exception {
        await(() -> overruns.size() == total && !manager.isHandoverFreezing(), "o prazo deve estourar e descongelar");
    }

    /** O interino descongela antes de avisar: espera o aviso sair. */
    private String awaitLastAbort() throws Exception {
        await(() -> !transport.sentOfType(MessageType.HANDBACK_ABORT).isEmpty(), "o candidato deve ser avisado");
        List<ClusterMessage> aborts = transport.sentOfType(MessageType.HANDBACK_ABORT);
        return aborts.get(aborts.size() - 1).payload(HandbackAbortPayload.class).reason();
    }

    /** O candidato termina a cópia do que foi concedido e assume. */
    private void completeAsCandidate() throws Exception {
        await(() -> manager.isHandoverFreezing() && !transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(),
                "o interino deve conceder");
        HandbackGrantPayload grant = transport.sentOfType(MessageType.HANDBACK_GRANT).get(0)
                .payload(HandbackGrantPayload.class);
        manager.onMessage(fromPeer(CANDIDATE, MessageType.HANDBACK_COMPLETE, new HandbackCompletePayload(
                grant.frozenByTopic().values().stream().mapToLong(Long::longValue).sum(),
                coordinator.getLeaderEpoch() + 1L, grant.frozenByTopic())));
        assertFalse(coordinator.isLeader());
    }

    /** O interino volta a liderar; o estouro seguinte tem de ser o primeiro da contagem. */
    private void leadAgainAndMissDeadline() throws Exception {
        int before = overruns.size();
        NodeId adopted = coordinator.leaderInfo().orElseThrow().nodeId();
        if (!coordinator.isLeader()) {
            coordinator.assumeLeadershipForHandback(coordinator.getLeaderEpoch(), adopted,
                    coordinator.leaderMandateGeneration(adopted));
        }
        await(this::isServing, "o interino deve voltar a servir");
        millisUntilAccepted(CANDIDATE);
        awaitOverrun(before + 1);
        assertTrue(overruns.get(before).getMessage().contains("consecutive=1 "), overruns.get(before).getMessage());
    }

    /** Pede até ser aceito, como o candidato que insiste; devolve quanto demorou. */
    private long millisUntilAccepted(NodeInfo candidate) throws Exception {
        return millisUntilAccepted(candidate, () -> { });
    }

    private long millisUntilAccepted(NodeInfo candidate, Runnable beforeEachTry) throws Exception {
        long since = System.nanoTime();
        await(() -> {
            beforeEachTry.run();
            return tryStart(candidate);
        }, "o pedido deve voltar a ser aceito");
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - since);
    }

    /** Um pedido; diz se congelou a escrita. */
    private boolean tryStart(NodeInfo candidate) {
        manager.onMessage(fromPeer(candidate, MessageType.HANDBACK_REQUEST,
                new HandbackRequestPayload(candidate.nodeId(), 0L, 0L)));
        return manager.isHandoverFreezing();
    }

    private static ClusterMessage fromPeer(NodeInfo peer, MessageType type, Object payload) {
        return ClusterMessage.request(type, "handback", peer.nodeId(), INTERIM.nodeId(), payload);
    }

    private boolean isServing() {
        return coordinator.isLeader() && !manager.isLeaderSyncing();
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long limit = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < limit) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20);
        }
        fail(message);
    }

    private static final class AcceptingHandler implements ReplicationHandler {
        private final List<Object> applied = new CopyOnWriteArrayList<>();
        /** Segura a aplicação de tudo o que chegar, em paralelo ou em fila, até ser solta. */
        private volatile CountDownLatch hold = new CountDownLatch(0);

        @Override
        public void apply(UUID operationId, Object payload) throws InterruptedException {
            hold.await();
            applied.add(payload);
        }

        @Override
        public byte[] encodePayload(Object payload) {
            return payload instanceof byte[] bytes ? bytes : payload.toString().getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Object getSnapshot() {
            return new byte[] {1};
        }

        @Override
        public SnapshotChunk getSnapshotChunk(int chunkIndex) {
            return chunkIndex == 0 ? new SnapshotChunk(new byte[] {1}, false) : null;
        }
    }
}
