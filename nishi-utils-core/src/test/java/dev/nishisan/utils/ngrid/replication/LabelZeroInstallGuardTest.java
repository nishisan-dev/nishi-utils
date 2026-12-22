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

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.ListHandler;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitSnapshotInstalled;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frames;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.payloads;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.serveSyncRequest;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.syncRequests;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.writeSequenceState;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 (F1, I-R8a): um snapshot de rótulo 0 nunca substitui um tópico que o nó tem, qualquer que seja o
 * motivo do bootstrap. Com estado local confiável (yield, handback, seguidor à frente), três respostas de
 * rótulo 0 seguidas do mesmo líder desarmam o bootstrap e o nó fica com o que tem; com estado não confiável
 * (restart sujo, handler sem estado, instalação já iniciada), o tópico segue armado até um líder que o tenha.
 */
class LabelZeroInstallGuardTest {

    private static final String TOPIC = "map:catalog";
    private static final String OTHER = "map:nodes";
    private static final NodeId LOCAL = NodeId.of("aaa-local");
    private static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final NodeId LEADER2 = NodeId.of("yyy-leader");
    private static final long LEADER_EPOCH = 7L;
    private static final long COOLDOWN_MS = 400L;

    private Path tempDir;
    private ScheduledExecutorService scheduler;
    private long savedCooldown;
    private long savedStuck;
    private int savedDeadLetter;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("label-zero-guard");
        scheduler = Executors.newScheduledThreadPool(3);
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        savedStuck = ReplicationManager.SYNC_STUCK_TIMEOUT_MS;
        // G (vigia de sync parado) curto: o bootstrap parado aparece no status depois de G.
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = 1_500L;
        savedDeadLetter = ReplicationManager.RELAY_DEAD_LETTER_THRESHOLD;
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = COOLDOWN_MS;
    }

    @AfterEach
    void tearDown() {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = savedStuck;
        ReplicationManager.RELAY_DEAD_LETTER_THRESHOLD = savedDeadLetter;
        scheduler.shutdownNow();
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void rotuloZeroComBootstrapArmadoPorYieldNaoInstala() throws Exception {
        NodeId rival = NodeId.of("zzz-rival");
        writeSequenceState(tempDir, Map.of(TOPIC, 10L));
        try (LogCapture log = LogCapture.attach();
             Node n = new Node(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), 50), List.of(),
                     ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofMillis(800),
                             Duration.ofSeconds(60), 1, null).withPairMode(true),
                     false, Map.of(TOPIC, new ListHandler()))) {
            awaitCondition(n.coordinator::isLeader, 10_000, "o nó deve assumir sozinho");

            // O rival de maior afinidade afirma liderança com estado abaixo do local: o gate retém o local
            // como líder, a resolução determinística o faz ceder (D10c) e o tópico arma por YIELD.
            n.transport.connect(new NodeInfo(rival, "127.0.0.1", 2, Set.of(), 100));
            ScheduledFuture<?> hb = scheduler.scheduleAtFixedRate(() -> n.transport.deliver(
                    ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", rival, null,
                            HeartbeatPayload.now(5L, 0L, true))), 0, 50, TimeUnit.MILLISECONDS);
            try {
                awaitCondition(() -> !n.coordinator.isLeader()
                        && rival.equals(n.coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null)),
                        10_000, "o local deve ceder ao rival");
                assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "o yield arma o tópico");

                serveSyncRequest(n.transport, rival, TOPIC, 1, 0L, List.of());
                awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC
                        + " leader=" + rival + " local=10 action=hold reason=YIELD labelZeroAnswers=1"), 10_000,
                        "a recusa do rótulo 0 loga o marcador");
                assertLocalKept(n, log, TOPIC, 10L);
                assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(),
                        "uma resposta de rótulo 0 só não desarma o bootstrap");
                assertFalse(n.manager.isLeadershipEligible(), "armado, o nó continua inelegível");
            } finally {
                hb.cancel(true);
            }
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void tresRotulosZeroDoYieldEncerramOYieldPendente() throws Exception {
        NodeId rival = NodeId.of("zzz-rival");
        writeSequenceState(tempDir, Map.of(TOPIC, 10L));
        try (LogCapture log = LogCapture.attach();
             Node n = new Node(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), 50), List.of(),
                     ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofMillis(800),
                             Duration.ofSeconds(60), 1, null).withPairMode(true),
                     false, Map.of(TOPIC, new ListHandler()))) {
            awaitCondition(n.coordinator::isLeader, 10_000, "o nó deve assumir sozinho");
            n.transport.connect(new NodeInfo(rival, "127.0.0.1", 2, Set.of(), 100));
            ScheduledFuture<?> hb = scheduler.scheduleAtFixedRate(() -> n.transport.deliver(
                    ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", rival, null,
                            HeartbeatPayload.now(5L, 0L, true))), 0, 50, TimeUnit.MILLISECONDS);
            try {
                awaitCondition(() -> !n.coordinator.isLeader() && status(n.manager, TOPIC).relayPendingBootstrap(),
                        10_000, "o local deve ceder ao rival e armar o tópico");
                assertTrue(n.manager.isDualLeaderYieldPending(), "o yield fica pendente enquanto o tópico está armado");
                for (int i = 1; i <= 3; i++) {
                    serveSyncRequest(n.transport, rival, TOPIC, i, 0L, List.of());
                }
                // O marcador keep-local sai depois que o desarme terminou (inclusive a limpeza da marca do yield).
                awaitCondition(() -> log.contains(Level.SEVERE, "action=keep-local reason=YIELD labelZeroAnswers=3"),
                        10_000, "três rótulos 0 desarmam o tópico do yield");
                assertFalse(status(n.manager, TOPIC).relayPendingBootstrap());
                // O rival (maior afinidade) segue liderando: nenhuma promoção local zera a marca no lugar do desarme.
                assertFalse(n.manager.isDualLeaderYieldPending(),
                        "desarmado o último tópico, o yield não fica pendente");
                assertFalse(n.coordinator.isLeader());
                assertLocalKept(n, log, TOPIC, 10L);
            } finally {
                hb.cancel(true);
            }
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void rotuloZeroComBootstrapArmadoPorHandbackNaoInstala() throws Exception {
        NodeId interim = NodeId.of("bbb-interim");
        long interimEpoch = 26L;
        writeSequenceState(tempDir, Map.of(TOPIC, 10L, OTHER, 5L));
        Map<String, ListHandler> handlers = new LinkedHashMap<>();
        handlers.put(TOPIC, new ListHandler());
        handlers.put(OTHER, new ListHandler());
        try (LogCapture log = LogCapture.attach();
             Node n = new Node(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), 100),
                     List.of(new NodeInfo(interim, "127.0.0.1", 2, Set.of(), 50)),
                     ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(5),
                             Duration.ofSeconds(60), 2, null),
                     true, handlers)) {
            ScheduledFuture<?> hb = scheduler.scheduleAtFixedRate(() -> n.transport.deliver(
                    ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", interim, null,
                            HeartbeatPayload.now(5L, interimEpoch, true, Map.of(OTHER, 5L)))),
                    0, 50, TimeUnit.MILLISECONDS);
            try {
                awaitCondition(() -> !n.transport.sentOfType(MessageType.HANDBACK_REQUEST).isEmpty(), 15_000,
                        "a candidata deve pedir o handback");
                // GRANT sem vetor congelado (incumbente anterior à 8.8.0): exige todos os handlers locais. Com o
                // vetor e T = 0, a candidata aborta antes de armar (A1-b) e a F1 nem é exercitada.
                n.transport.deliver(ClusterMessage.request(MessageType.HANDBACK_GRANT, "handback", interim, LOCAL,
                        new HandbackGrantPayload(OTHER, 5L, interimEpoch)));

                serveSyncRequest(n.transport, interim, OTHER, 1, 5L, payloads(1, 5, "u-"));
                serveSyncRequest(n.transport, interim, TOPIC, 1, 0L, List.of());
                awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC
                        + " leader=" + interim + " local=10 action=hold reason=HANDBACK labelZeroAnswers=1"), 10_000,
                        "a recusa do rótulo 0 loga o marcador");
                assertLocalKept(n, log, TOPIC, 10L);
                assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "o tópico segue armado");
                awaitCondition(() -> frontier(n.manager, OTHER) == 5L, 10_000, "o tópico servido instala");
            } finally {
                hb.cancel(true);
            }
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void rotuloZeroComBootstrapArmadoPorFollowerAheadNaoInstala() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = follower(new ListHandler())) {
            n.adoptLeader();
            n.applyStream(TOPIC, 1, 10);
            n.armFollowerAhead();

            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC
                    + " leader=" + LEADER + " local=10 action=hold reason=FOLLOWER_AHEAD labelZeroAnswers=1"), 10_000,
                    "a recusa do rótulo 0 loga o marcador");
            assertLocalKept(n, log, TOPIC, 10L);
            assertEquals(payloads(1, 10, "old-"), n.handler(TOPIC).entries, "o conteúdo local fica intacto");
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "o tópico segue armado");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void tresRotulosZeroDesarmamEstadoConfiavel() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = follower(new ListHandler())) {
            n.adoptLeader();
            n.applyStream(TOPIC, 1, 10);
            n.armFollowerAhead();

            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            // O pedido seguinte espera o cooldown: as três respostas não chegam no mesmo instante.
            Thread.sleep(COOLDOWN_MS / 4);
            assertEquals(1, syncRequests(n.transport, TOPIC), "o novo pedido respeita o cooldown");
            serveSyncRequest(n.transport, LEADER, TOPIC, 2, 0L, List.of());
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "duas respostas não desarmam");
            serveSyncRequest(n.transport, LEADER, TOPIC, 3, 0L, List.of());

            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000,
                    "três rótulos 0 do mesmo líder desarmam o bootstrap de estado confiável");
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader="
                    + LEADER + " local=10 action=keep-local reason=FOLLOWER_AHEAD labelZeroAnswers=3"), 10_000,
                    "o desarme loga o marcador keep-local");
            assertLocalKept(n, log, TOPIC, 10L);
            assertEquals(payloads(1, 10, "old-"), n.handler(TOPIC).entries, "o conteúdo local fica intacto");
            assertTrue(n.manager.isLeadershipEligible(), "desarmado, o nó volta a ser elegível");
            assertEquals(10L, n.manager.getAdvertisedHighWatermark(), "e volta a anunciar a própria fronteira");
            awaitCondition(() -> n.transport.sentOfType(MessageType.RELAY_STREAM_FETCH).stream()
                    .anyMatch(m -> m.payload(dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload.class)
                            .fromSequence() == 11L), 10_000, "o stream volta a ser pedido a partir do cursor");
            Thread.sleep(3 * COOLDOWN_MS);
            assertEquals(3, syncRequests(n.transport, TOPIC), "desarmado, nenhum SYNC_REQUEST novo");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"UNCLEAN", "MISSING_STATE", "INSTALL_STARTED"})
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void estadoNaoConfiavelFicaArmadoSemInstalar(String reason) throws Exception {
        ListHandler handler = new ListHandler();
        int firstLabelZero = 1;
        if ("UNCLEAN".equals(reason)) {
            writeSequenceState(tempDir, Map.of(TOPIC, 10L));
            Files.createDirectories(tempDir.resolve("relay").resolve(RelayStore.dirName(TOPIC)));
        } else if ("MISSING_STATE".equals(reason)) {
            writeSequenceState(tempDir, Map.of(TOPIC, 10L));
            RelayStore.writeCleanMarker(tempDir.resolve("relay"));
            handler.restoredState = false;
        }
        try (LogCapture log = LogCapture.attach(); Node n = follower(handler)) {
            n.adoptLeader();
            if ("INSTALL_STARTED".equals(reason)) {
                n.applyStream(TOPIC, 1, 10);
                n.armFollowerAhead();
                // A instalação começa (resetState) e falha no meio: o estado local deixa de ser confiável.
                handler.failNextInstall.set(true);
                serveSyncRequest(n.transport, LEADER, TOPIC, 1, 4L, List.of());
                awaitCondition(() -> handler.resets.get() == 1 && syncRequests(n.transport, TOPIC) >= 2, 10_000,
                        "a instalação falha depois do resetState e o tópico é pedido de novo");
                firstLabelZero = 2;
            }
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "o tópico está armado");
            int resetsBefore = handler.resets.get();
            for (int i = 0; i < 4; i++) {
                serveSyncRequest(n.transport, LEADER, TOPIC, firstLabelZero + i, 0L, List.of());
            }
            int last = firstLabelZero + 3;
            awaitCondition(() -> syncRequests(n.transport, TOPIC) > last, 10_000,
                    "armado, o nó refaz o pedido no cooldown");
            assertTrue(log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader=" + LEADER
                    + " local=10 action=hold reason=" + reason + " labelZeroAnswers=1"));
            assertFalse(log.contains(Level.SEVERE, "action=keep-local"), "estado não confiável nunca é mantido");
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "quatro rótulos 0 não desarmam");
            awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000,
                    "sem progresso desde a primeira recusa, aparece depois de G");
            ReplicationManager.TopicHoldStatus pending = n.manager.getTopicHoldStatuses().get(TOPIC);
            assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING, pending.state(),
                    "o nó inelegível pelo bootstrap não confiável fica visível no status");
            assertEquals(reason, pending.bootstrapReason());
            assertFalse(n.manager.isLeadershipEligible(), "armado, o nó continua inelegível");
            assertEquals(resetsBefore, handler.resets.get(), "nenhum rótulo 0 chega ao resetState");
            assertEquals(10L, frontier(n.manager, TOPIC), "a fronteira local fica");

            // Um líder que tem o tópico serve rótulo positivo: instala.
            serveSyncRequest(n.transport, LEADER, TOPIC, last + 1, 7L, payloads(1, 7, "new-"));
            awaitSnapshotInstalled(n.manager, TOPIC, 10_000,
                    "o rótulo positivo instala e desarma");
            assertEquals(7L, frontier(n.manager, TOPIC));
            assertFalse(n.manager.getTopicHoldStatuses().containsKey(TOPIC), "instalado, sai do status");
            assertEquals(payloads(1, 7, "new-"), handler.entries);
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void rotuloZeroTransitorioSeguidoDeRotuloPositivoInstala() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = follower(new ListHandler())) {
            n.adoptLeader();
            n.applyStream(TOPIC, 1, 10);
            n.armFollowerAhead();

            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            serveSyncRequest(n.transport, LEADER, TOPIC, 2, 4L, payloads(1, 4, "new-"));
            awaitSnapshotInstalled(n.manager, TOPIC, 10_000,
                    "o rótulo positivo seguinte instala");
            assertEquals(4L, frontier(n.manager, TOPIC));
            assertEquals(payloads(1, 4, "new-"), n.handler(TOPIC).entries);
            assertEquals(1, n.handler(TOPIC).resets.get(), "a instalação substitui o estado local uma vez");
            assertTrue(log.contains(Level.INFO, "Starting sync for " + TOPIC + " at sequence 4"));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void noSemOTopicoInstalaRotuloZeroNormalmente() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = follower(new ListHandler())) {
            n.adoptLeader();
            // Nó novo, abaixo da janela retida: snapshot simples.
            n.deliverNeedSnapshot(1L, 50L, 30L);
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            awaitCondition(() -> n.handler(TOPIC).resets.get() == 1 && !status(n.manager, TOPIC).syncing(), 10_000,
                    "sem o tópico, o rótulo 0 instala");
            assertTrue(log.contains(Level.INFO, "Starting sync for " + TOPIC + " at sequence 0"));
            assertFalse(log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC"));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void fronteiraZeroComCursorPositivoNaoInstala() throws Exception {
        ReplicationManager.RELAY_DEAD_LETTER_THRESHOLD = 1_000_000;
        ListHandler handler = new ListHandler();
        handler.failApply.set(true);
        try (LogCapture log = LogCapture.attach(); Node n = follower(handler)) {
            n.adoptLeader();
            // O relay recebeu 1..5, mas nada foi aplicado: fronteira 0, cursor 5.
            n.transport.deliver(batch(1L, frames(TOPIC, LEADER_EPOCH, LEADER, 1, 5, "old-"), 5L, false));
            awaitCondition(() -> n.manager.getRelayStreamCursor(TOPIC) == 5L, 10_000, "o relay recebe 1..5");
            assertEquals(0L, frontier(n.manager, TOPIC));

            n.deliverNeedSnapshot(6L, 50L, 30L);
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC
                    + " leader=" + LEADER + " local=5 action=keep-local reason=sync"), 10_000,
                    "o cursor conta como tópico local");
            assertEquals(0, handler.resets.get(), "o rótulo 0 não reseta o tópico com relay recebido");
            assertEquals(5L, n.manager.getRelayStreamCursor(TOPIC), "o cursor fica");
            assertFalse(log.contains(Level.INFO, "Starting sync for " + TOPIC + " at sequence 0"));
        } finally {
            handler.failApply.set(false);
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void rotulosZeroDeLideresDiferentesNaoSomamParaODesarme() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = follower(new ListHandler())) {
            n.adoptLeader();
            n.applyStream(TOPIC, 1, 10);
            n.armFollowerAhead();
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            serveSyncRequest(n.transport, LEADER, TOPIC, 2, 0L, List.of());
            awaitCondition(() -> syncRequests(n.transport, TOPIC) >= 3, 10_000, "o nó deve pedir de novo a X");

            // O líder adotado passa a Y (época maior): a contagem de X não vale para Y.
            awaitCondition(() -> {
                n.transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER2, null,
                        HeartbeatPayload.now(10L, LEADER_EPOCH + 10L, true, Map.of(TOPIC, 10L))));
                return LEADER2.equals(n.coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "o nó deve adotar Y");
            // O pedido em voo para X só é liberado pelo vigia de sync parado (15 s); depois o nó pede a Y.
            awaitCondition(() -> n.transport.sentOfType(MessageType.SYNC_REQUEST).stream()
                    .anyMatch(m -> LEADER2.equals(m.destination())), 25_000, "o nó deve pedir T a Y");
            int toY = syncRequests(n.transport, TOPIC);
            serveSyncRequest(n.transport, LEADER2, TOPIC, toY, 0L, List.of());
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader="
                    + LEADER2 + " local=10 action=hold reason=FOLLOWER_AHEAD labelZeroAnswers=1"), 10_000,
                    "a primeira recusa de Y conta 1");
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(),
                    "duas recusas de X e uma de Y não desarmam");
            assertFalse(log.contains(Level.SEVERE, "action=keep-local"));
            assertLocalKept(n, log, TOPIC, 10L);
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void desarmeNaoRemoveBootstrapRearmadoComMotivoNaoConfiavel() throws Exception {
        try (Node n = follower(new ListHandler())) {
            n.adoptLeader();
            n.applyStream(TOPIC, 1, 10);
            assertTrue(n.manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.HANDBACK));
            assertFalse(n.manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.INSTALL_STARTED));
            assertFalse(n.manager.disarmBootstrapIfReason(TOPIC, ReplicationManager.BootstrapReason.HANDBACK),
                    "o desarme pelo motivo antigo não vale para o tópico rearmado por motivo não confiável");
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "o tópico segue armado");
            assertTrue(n.manager.disarmBootstrapIfReason(TOPIC, ReplicationManager.BootstrapReason.INSTALL_STARTED),
                    "com o motivo corrente o desarme vale");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void novoArmeZeraAContagemDeRotulosZero() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = follower(new ListHandler())) {
            n.adoptLeader();
            n.applyStream(TOPIC, 1, 10);
            n.armFollowerAhead();
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            serveSyncRequest(n.transport, LEADER, TOPIC, 2, 0L, List.of());
            serveSyncRequest(n.transport, LEADER, TOPIC, 3, 4L, payloads(1, 4, "new-"));
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000, "o rótulo 4 instala");

            // Novo arme: uma recusa só não pode somar com as duas do arme anterior.
            n.armFollowerAhead();
            serveSyncRequest(n.transport, LEADER, TOPIC, 4, 0L, List.of());
            Thread.sleep(3 * COOLDOWN_MS);
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "uma recusa do arme novo não desarma");
            assertFalse(log.contains(Level.SEVERE, "action=keep-local"));
            assertEquals(4L, frontier(n.manager, TOPIC));
        }
    }

    // ---- apoio ----

    private static void assertLocalKept(Node n, LogCapture log, String topic, long expectedFrontier) {
        assertEquals(0, n.handler(topic).resets.get(), "o rótulo 0 não chega ao resetState");
        assertEquals(expectedFrontier, frontier(n.manager, topic), "a fronteira local fica");
        assertFalse(log.contains(Level.INFO, "Starting sync for " + topic + " at sequence 0"),
                "nenhuma instalação de rótulo 0 começa");
    }

    private static ClusterMessage batch(long from, List<byte[]> frames, long hwm, boolean needSnapshot) {
        return ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                new RelayStreamBatchPayload(TOPIC, from, frames, hwm, needSnapshot ? 30L : 1L, needSnapshot));
    }

    private Node follower(ListHandler handler) throws Exception {
        return new Node(new NodeInfo(LOCAL, "127.0.0.1", 1),
                List.of(new NodeInfo(LEADER, "127.0.0.1", 2), new NodeInfo(LEADER2, "127.0.0.1", 3, Set.of(), 10)),
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(60),
                        Duration.ofSeconds(60), 2, null),
                false, Map.of(TOPIC, handler));
    }

    /** Nó local real (coordenador e {@link ReplicationManager}) sobre {@link ScriptedTransport}. */
    private final class Node implements AutoCloseable {
        final ScriptedTransport transport;
        final ClusterCoordinator coordinator;
        final ReplicationManager manager;
        private final Map<String, ListHandler> handlers;

        Node(NodeInfo local, List<NodeInfo> peers, ClusterCoordinatorConfig coordinatorConfig, boolean handback,
             Map<String, ListHandler> handlers) {
            this.handlers = handlers;
            transport = new ScriptedTransport(local, peers);
            coordinator = new ClusterCoordinator(transport, coordinatorConfig, scheduler);
            ReplicationConfig.Builder builder = ReplicationConfig.builder(1)
                    .strictConsistency(false)
                    .leaderLocalApply(false)
                    .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                    .operationTimeout(Duration.ofSeconds(5))
                    .dataDirectory(tempDir);
            if (handback) {
                builder.affinityHandbackMode(true)
                        .handoverRequestTimeout(Duration.ofSeconds(20))
                        .handoverSnapshotTimeout(Duration.ofSeconds(20))
                        .handoverCooldown(Duration.ofSeconds(60));
            }
            manager = new ReplicationManager(transport, coordinator, builder.build());
            handlers.forEach(manager::registerHandler);
            manager.start();
            coordinator.start();
        }

        ListHandler handler(String topic) {
            return handlers.get(topic);
        }

        void adoptLeader() throws InterruptedException {
            awaitCondition(() -> {
                transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                        HeartbeatPayload.now(10L, LEADER_EPOCH, true, Map.of(TOPIC, 10L))));
                return LEADER.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "o nó deve adotar o líder");
        }

        void applyStream(String topic, int first, int last) throws InterruptedException {
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                    new RelayStreamBatchPayload(topic, first, frames(topic, LEADER_EPOCH, LEADER, first, last, "old-"),
                            last, 1L, false)));
            awaitCondition(() -> frontier(manager, topic) == last, 10_000, "o nó deve aplicar até " + last);
        }

        /** O líder (que já produziu no mandato) acusa o nó à frente: o tópico arma por FOLLOWER_AHEAD. */
        void armFollowerAhead() throws InterruptedException {
            deliverNeedSnapshot(11L, 4L, 1L);
            awaitCondition(() -> status(manager, TOPIC).relayPendingBootstrap(), 10_000,
                    "o needSnapshot de seguidor à frente arma o bootstrap");
        }

        void deliverNeedSnapshot(long from, long hwm, long oldest) {
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                    new RelayStreamBatchPayload(TOPIC, from, List.of(), hwm, oldest, true)));
        }

        @Override
        public void close() {
            try {
                manager.close();
            } catch (Exception ignored) {
                // teardown best-effort
            }
            try {
                coordinator.close();
            } catch (Exception ignored) {
                // teardown best-effort
            }
        }
    }
}
