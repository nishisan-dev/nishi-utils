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
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.replication.ReplicationManager.LineageAcceptResult;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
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
 * 8.16.0 (condição da D2): o comando {@code acceptLeaderLineage} é a única forma de um tópico segurado contra o líder
 * adotar a linhagem dele, descartando o estado local. Confere todas as pré-condições, recusa sem efeito, vale uma
 * vez, é revogado na troca de líder e é a única exceção à guarda de rótulo 0 (I-R8a).
 */
class TopicLineageAcceptTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeId LOCAL = NodeId.of("aaa-local");
    private static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final NodeId LEADER2 = NodeId.of("yyy-leader");
    private static final long LEADER_EPOCH = 7L;
    private static final String ACCEPTED_LINE = "NGRID_TOPIC_LINEAGE_ACCEPTED";
    private static final String INSTALLED_LINE = "NGRID_TOPIC_LINEAGE_INSTALLED";

    private Path tempDir;
    private ScheduledExecutorService scheduler;
    private long savedCooldown;
    private long savedStuck;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("topic-lineage-accept");
        scheduler = Executors.newScheduledThreadPool(3);
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        savedStuck = ReplicationManager.SYNC_STUCK_TIMEOUT_MS;
        // G (vigia de sync parado) curto: o bootstrap parado aparece no status depois de G.
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = 1_500L;
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 200L;
    }

    @AfterEach
    void tearDown() {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = savedStuck;
        scheduler.shutdownNow();
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void aceitarALinhagemInstalaOSnapshotDoLiderEDescartaOLocal() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.applyAndHold();
            n.deliver(LEADER, 9L, frames(TOPIC, LEADER_EPOCH, LEADER, 9, 12, "d-"), 12L, false);
            awaitCondition(() -> n.manager.getTopicHoldStatuses().get(TOPIC).state()
                    == ReplicationManager.TopicHoldState.DIVERGED, 10_000, "hold divergente");

            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops-1"));
            assertTrue(log.contains(Level.SEVERE, ACCEPTED_LINE + " topic=" + TOPIC + " leader=" + LEADER
                    + " localDiscarded=8 leaderHwm=12 requestedBy=ops-1"));
            assertFalse(n.manager.isLeadershipEligible(), "durante o bootstrap o nó fica inelegível");
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 12L, payloads(1, 12, "d-"));
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000, "o snapshot instala");

            assertEquals(payloads(1, 12, "d-"), n.handler.entries, "o conteúdo passa a ser o do líder");
            assertEquals(12L, frontier(n.manager, TOPIC));
            assertTrue(n.manager.getTopicHoldStatuses().isEmpty(), "marca e estado limpos");
            assertTrue(n.manager.isLeadershipEligible(), "o nó volta a ser elegível");
            assertTrue(log.contains(Level.SEVERE, INSTALLED_LINE + " topic=" + TOPIC + " leader=" + LEADER
                    + " label=12 requestedBy=ops-1"));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void aceitarComLiderAindaVazioInstalaRotuloZero() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000,
                    "o rótulo 0 instala com a autorização");
            assertEquals(1, n.handler.resets.get());
            assertTrue(n.handler.entries.isEmpty(), "o tópico local fica vazio, como o do líder");
            assertEquals(0L, frontier(n.manager, TOPIC));
            assertTrue(log.contains(Level.SEVERE, INSTALLED_LINE + " topic=" + TOPIC + " leader=" + LEADER
                    + " label=0"));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void semAutorizacaoORotuloZeroContinuaRecusado() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.applyAndHold();
            // O mesmo roteiro, sem o comando: um bootstrap armado por motivo não confiável recebe o rótulo 0.
            n.manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.UNCLEAN);
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            // A recusa é vista pelo novo pedido, depois do cooldown (o marcador está no limite de taxa do hold).
            awaitCondition(() -> syncRequests(n.transport, TOPIC) >= 2, 10_000, "o rótulo 0 é recusado e o nó pede de novo");
            assertEquals(0, n.handler.resets.get());
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "segue armado");
            assertEquals(payloads(1, 8, "t-"), n.handler.entries);
            assertFalse(log.contains(Level.SEVERE, INSTALLED_LINE));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"LEADER_MISMATCH", "LOCAL_POSITION_MISMATCH", "NOT_HELD", "UNKNOWN_TOPIC"})
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void recusaSemEfeito(String expected) throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            boolean hold = !"NOT_HELD".equals(expected);
            n.adoptAndApply();
            if (hold) {
                n.hold();
            }
            LineageAcceptResult result = switch (expected) {
                case "LEADER_MISMATCH" -> n.manager.acceptLeaderLineage(TOPIC, LEADER2, 8L, "ops");
                case "LOCAL_POSITION_MISMATCH" -> n.manager.acceptLeaderLineage(TOPIC, LEADER, 7L, "ops");
                case "UNKNOWN_TOPIC" -> n.manager.acceptLeaderLineage("map:nope", LEADER, 8L, "ops");
                default -> n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops");
            };
            assertEquals(LineageAcceptResult.valueOf(expected), result);
            n.assertNothingDone(log, hold);
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void noLiderRecusaSemEfeito() throws Exception {
        writeSequenceState(tempDir, Map.of(TOPIC, 8L));
        try (LogCapture log = LogCapture.attach();
             // Sem pares configurados: com votantes conhecidos e inativos o nó nunca teria quórum para se eleger.
             Node n = new Node(List.of(), ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(60),
                     Duration.ofSeconds(60), 1, null))) {
            awaitCondition(n.coordinator::isLeader, 10_000, "o nó assume sozinho");
            assertEquals(LineageAcceptResult.NOT_A_FOLLOWER, n.manager.acceptLeaderLineage(TOPIC, LOCAL, 8L, "ops"));
            assertFalse(log.contains(Level.SEVERE, ACCEPTED_LINE));
        }
    }

    /**
     * Sonda Q4 do Refuter: a marca vinda só de lotes ociosos com fronteira 0 é ambígua (a líder pode nem servir o
     * mapa). O comando é recusado sem efeito, o nó segue elegível e o hold continua visível como ambíguo.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void comandoSobreHoldAmbiguoERecusadoSemDeixarONoInelegivel() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.adoptAndApply();
            n.deliver(LEADER, 9L, List.of(), 0L, false); // lote ocioso: hwm 0, sem needSnapshot
            awaitCondition(() -> n.manager.hasEmptyLeaderHold(TOPIC), 10_000, "hold ambíguo");
            assertTrue(n.manager.getTopicHoldStatuses().get(TOPIC).ambiguous(), "exposto como ambíguo");

            assertEquals(LineageAcceptResult.AMBIGUOUS_HOLD, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            n.assertNothingDone(log, true);
            assertTrue(n.manager.isLeadershipEligible(), "o nó segue elegível");

            // Um needSnapshot com fronteira 0 confirma que a líder serve o tópico vazio: o comando passa a valer.
            n.deliver(LEADER, 9L, List.of(), 0L, true);
            awaitCondition(() -> !n.manager.getTopicHoldStatuses().get(TOPIC).ambiguous(), 10_000, "hold confirmado");
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
        }
    }

    /** A autorização vale só para a líder nomeada no comando: um snapshot de outra origem não a usa. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void autorizacaoValeSoParaALiderNomeada() throws Exception {
        try (Node n = new Node()) {
            n.applyAndHold();
            assertFalse(n.manager.operatorDiscardAuthorized(TOPIC, LEADER), "sem comando, nada autorizado");
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            assertTrue(n.manager.operatorDiscardAuthorized(TOPIC, LEADER));
            assertFalse(n.manager.operatorDiscardAuthorized(TOPIC, LEADER2), "outra origem não usa a autorização");
            assertFalse(n.manager.operatorDiscardAuthorized("map:other", LEADER), "outro tópico também não");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void comandoAceitoFicaVisivelAteInstalar() throws Exception {
        try (Node n = new Node()) {
            n.applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            ReplicationManager.TopicHoldStatus pending = n.manager.getTopicHoldStatuses().get(TOPIC);
            assertEquals(ReplicationManager.TopicHoldState.ACCEPT_PENDING, pending.state(),
                    "armado e inelegível, o tópico segue visível");
            assertEquals(8L, pending.localAtMark());
            assertEquals(LEADER.value(), pending.leaderId());
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000, "instala");
            assertTrue(n.manager.getTopicHoldStatuses().isEmpty(), "instalado, nada mais a expor");
        }
    }

    /**
     * A revogação não espera o I/O do {@code resetState} (ressalva R1): o gancho antes do reset, agora fora do lock,
     * troca a líder e a revogação conclui antes do reset. Como a fila já passou do ponto sem volta, a revogação não
     * desarma: o nó fica armado e inelegível, como no teste da revogação tardia. Mata o mutante sem a troca de razão.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void revogacaoConcluiSemEsperarOResetEMantemAFilaArmada() throws Exception {
        java.util.concurrent.atomic.AtomicBoolean revokedBeforeReset = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicBoolean resetSeen = new java.util.concurrent.atomic.AtomicBoolean();
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.handler.beforeReset = () -> {
                resetSeen.set(true);
                revokedBeforeReset.set(log.countAny("NGRID_TOPIC_LINEAGE_REVOKED") > 0);
            };
            n.applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            java.util.concurrent.atomic.AtomicBoolean fired = new java.util.concurrent.atomic.AtomicBoolean();
            ReplicationManager.BEFORE_SNAPSHOT_RESET_FOR_TEST = () -> {
                if (!fired.compareAndSet(false, true)) {
                    return;
                }
                Thread switcher = new Thread(() -> {
                    try {
                        n.adoptLeader2();
                    } catch (Throwable e) {
                        // a asserção abaixo acusa
                    }
                }, "leader-switch");
                switcher.start();
                long deadline = System.currentTimeMillis() + 10_000L;
                while (System.currentTimeMillis() < deadline && log.countAny("NGRID_TOPIC_LINEAGE_REVOKED") == 0) {
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            };
            try {
                n.serveChunk(0, 0L, false, List.of());
                awaitCondition(resetSeen::get, 15_000, "a instalação autorizada chega ao resetState");
            } finally {
                ReplicationManager.BEFORE_SNAPSHOT_RESET_FOR_TEST = null;
            }
            assertTrue(revokedBeforeReset.get(), "a revogação concluiu antes do reset, sem esperar o I/O dele");
            assertTrue(log.contains(Level.WARNING, "NGRID_TOPIC_LINEAGE_REVOKED topic=" + TOPIC + " leader=" + LEADER
                    + " newLeader=" + LEADER2 + " disarmed=false"), "passado o ponto sem volta, não desarma");
            Thread.sleep(500);
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "segue armado, como instalação interrompida");
            assertFalse(n.manager.isLeadershipEligible(), "e inelegível");
            assertEquals(1, n.handler.resets.get());
        }
    }

    /**
     * Mata o mutante W5 (sem a reconferência sob o lock): a revogação acontece entre a guarda de rótulo 0 e o lock,
     * chamada direto, sem trocar a líder. A instalação vê a autorização revogada e não reseta.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void revogacaoEntreAGuardaEOLockNaoReseta() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            java.util.concurrent.atomic.AtomicBoolean fired = new java.util.concurrent.atomic.AtomicBoolean();
            ReplicationManager.AFTER_LABEL_ZERO_GUARD_FOR_TEST = () -> {
                if (fired.compareAndSet(false, true)) {
                    n.manager.revokeOperatorDiscards(LEADER2);
                }
            };
            try {
                n.serveChunk(0, 0L, false, List.of());
                awaitCondition(fired::get, 10_000, "a instalação passa pela guarda");
                awaitCondition(() -> log.countAny("NGRID_TOPIC_LINEAGE_REVOKED") > 0, 10_000, "a revogação ocorre");
            } finally {
                ReplicationManager.AFTER_LABEL_ZERO_GUARD_FOR_TEST = null;
            }
            Thread.sleep(500);
            assertEquals(0, n.handler.resets.get(), "a autorização revogada não chega ao reset");
            assertEquals(payloads(1, 8, "t-"), n.handler.entries, "o conteúdo local fica intacto");
            assertFalse(status(n.manager, TOPIC).relayPendingBootstrap(), "a revogação desarmou o bootstrap");
        }
    }

    /**
     * Mapa (instalação transacional): revogada depois do reset, a autorização é removida e o bootstrap desarmado; o
     * rollback devolve o conteúdo local e o nó volta a ser elegível.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void revogacaoDepoisDoResetDeMapaRestauraODadoLocal() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.handler.transactional = true;
            n.applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            n.serveChunk(0, 0L, true, List.of());
            awaitCondition(() -> n.chunkRequests(1) >= 1, 10_000, "o chunk 0 instala e o chunk 1 é pedido");
            assertEquals(1, n.handler.resets.get());

            n.adoptLeader2();
            awaitCondition(() -> log.contains(Level.WARNING, "NGRID_TOPIC_LINEAGE_REVOKED topic=" + TOPIC
                    + " leader=" + LEADER + " newLeader=" + LEADER2 + " disarmed=true"), 10_000,
                    "no mapa a revogação desarma");
            awaitCondition(() -> payloads(1, 8, "t-").equals(n.handler.entries), 10_000,
                    "o rollback devolve o conteúdo local");
            assertFalse(status(n.manager, TOPIC).relayPendingBootstrap(), "desarmado");
            awaitCondition(n.manager::isLeadershipEligible, 10_000, "e elegível");
        }
    }

    /**
     * Handler sem restauração transacional (fila): a instalação autorizada reseta o estado no chunk 0 e a líder troca
     * antes do chunk 1. A revogação tardia tira a autorização mas não pode desarmar o bootstrap: o estado local já foi
     * descartado, então o nó segue armado e inelegível, como uma instalação interrompida.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void revogacaoDepoisDoResetDeFilaMantemONoArmado() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            n.serveChunk(0, 0L, true, List.of());
            awaitCondition(() -> n.chunkRequests(1) >= 1, 10_000, "o chunk 0 instala e o chunk 1 é pedido");
            assertEquals(1, n.handler.resets.get(), "o chunk 0 resetou o estado local");

            n.adoptLeader2();
            awaitCondition(() -> log.countAny("NGRID_TOPIC_LINEAGE_REVOKED") > 0, 10_000, "a troca de líder revoga");
            assertTrue(log.contains(Level.WARNING, "NGRID_TOPIC_LINEAGE_REVOKED topic=" + TOPIC + " leader=" + LEADER
                    + " newLeader=" + LEADER2 + " disarmed=false"), "estado já descartado: a revogação não desarma");
            Thread.sleep(500);
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "segue armado, como instalação interrompida");
            assertFalse(n.manager.isLeadershipEligible(), "e inelegível, anunciando -1");
            assertEquals(1, n.handler.resets.get());
            assertFalse(n.manager.getTopicHoldStatuses().containsKey(TOPIC), "antes de G (progresso recente) não aparece");
            awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000,
                    "depois de G, parada, a fila inelegível aparece no status, e não só no log");
            ReplicationManager.TopicHoldStatus pending = n.manager.getTopicHoldStatuses().get(TOPIC);
            assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING, pending.state());
            assertEquals("INSTALL_STARTED", pending.bootstrapReason());
            assertEquals(LEADER2.value(), pending.leaderId());
        }
    }

    /** A fila armada pela revogação tardia sai do status quando o snapshot da líder nova instala. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void filaArmadaPelaRevogacaoSaiDoStatusAoInstalarDaLiderNova() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.resetQueueThenRevoke(log);
            n.serveFromLeader2(5L, payloads(1, 5, "x-"));
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 30_000,
                    "o rótulo 5 da líder nova instala");
            assertEquals(payloads(1, 5, "x-"), n.handler.entries);
            assertFalse(n.manager.getTopicHoldStatuses().containsKey(TOPIC), "instalado, sai do status");
            awaitCondition(n.manager::isLeadershipEligible, 10_000, "e volta a ser elegível");
        }
    }

    /** Se a líder nova também está vazia, o rótulo 0 é recusado e o operador pode aceitar de novo. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void filaArmadaPelaRevogacaoPodeSerAceitaDeNovo() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.resetQueueThenRevoke(log);
            n.serveFromLeader2(0L, List.of());
            awaitCondition(() -> n.syncRequestsTo(LEADER2) >= 2, 30_000, "o rótulo 0 é recusado e o nó pede de novo");
            awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000, "parado, aparece depois de G");
            assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING,
                    n.manager.getTopicHoldStatuses().get(TOPIC).state());
            long local = n.manager.getTopicHoldStatuses().get(TOPIC).localPosition();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER2, local, "ops-2"));
            assertEquals(ReplicationManager.TopicHoldState.ACCEPT_PENDING,
                    n.manager.getTopicHoldStatuses().get(TOPIC).state());
            n.serveFromLeader2(0L, List.of());
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000,
                    "com a autorização nova o rótulo 0 instala");
            assertTrue(n.manager.getTopicHoldStatuses().isEmpty(), "instalado, sai do status");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void trocaDeLiderRevogaAAutorizacaoEMantemOLocal() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap());
            // Antes de o SYNC ser respondido, outro líder assume.
            awaitCondition(() -> {
                n.transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER2, null,
                        HeartbeatPayload.now(8L, LEADER_EPOCH + 10L, true, Map.of(TOPIC, 8L))));
                return LEADER2.equals(n.coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "o nó adota o líder novo");
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000,
                    "a revogação desarma o bootstrap da autorização");
            assertEquals(payloads(1, 8, "t-"), n.handler.entries, "o conteúdo local fica");
            assertEquals(0, n.handler.resets.get());
            awaitCondition(n.manager::isLeadershipEligible, 10_000, "o nó volta a ser elegível");
            assertTrue(log.contains(Level.WARNING, "NGRID_TOPIC_LINEAGE_REVOKED topic=" + TOPIC));
            assertFalse(log.contains(Level.SEVERE, INSTALLED_LINE));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void autorizacaoValeUmaVez() throws Exception {
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            assertEquals(LineageAcceptResult.ALREADY_PENDING, n.manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"),
                    "um segundo pedido antes da instalação é recusado");
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 4L, payloads(1, 4, "d-"));
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000, "o rótulo 4 instala");
            assertEquals(1, n.handler.resets.get());

            // Consumida a autorização, um rótulo 0 sobre o tópico (agora com dados) volta a ser recusado.
            n.manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.UNCLEAN);
            int before = syncRequests(n.transport, TOPIC);
            serveSyncRequest(n.transport, LEADER, TOPIC, before + 1, 0L, List.of());
            awaitCondition(() -> syncRequests(n.transport, TOPIC) >= before + 2, 10_000,
                    "o rótulo 0 é recusado de novo e o nó pede outra vez");
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "segue armado");
            assertEquals(1, n.handler.resets.get());
            assertEquals(payloads(1, 4, "d-"), n.handler.entries);
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void resolveOHoldNaoConfiavel() throws Exception {
        writeSequenceState(tempDir, Map.of(TOPIC, 10L));
        Files.createDirectories(tempDir.resolve("relay").resolve(RelayStore.dirName(TOPIC)));
        try (LogCapture log = LogCapture.attach(); Node n = new Node()) {
            n.adoptLeader();
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "restart sujo arma o tópico");
            serveSyncRequest(n.transport, LEADER, TOPIC, 1, 0L, List.of());
            awaitCondition(() -> log.contains(Level.SEVERE, "action=hold reason=UNCLEAN labelZeroAnswers=1"), 10_000,
                    "o rótulo 0 é recusado (hold não confiável)");
            awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000,
                    "o restart sujo em hold, parado, aparece no status depois de G");
            assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING,
                    n.manager.getTopicHoldStatuses().get(TOPIC).state());
            assertEquals("UNCLEAN", n.manager.getTopicHoldStatuses().get(TOPIC).bootstrapReason());
            assertEquals(LineageAcceptResult.ACCEPTED, n.manager.acceptLeaderLineage(TOPIC, LEADER, 10L, "ops"));
            assertEquals(ReplicationManager.TopicHoldState.ACCEPT_PENDING,
                    n.manager.getTopicHoldStatuses().get(TOPIC).state());
            int before = syncRequests(n.transport, TOPIC);
            serveSyncRequest(n.transport, LEADER, TOPIC, before + 1, 0L, List.of());
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000,
                    "com a autorização o rótulo 0 instala");
            assertEquals(0L, frontier(n.manager, TOPIC));
            assertTrue(log.contains(Level.SEVERE, INSTALLED_LINE + " topic=" + TOPIC));
            assertTrue(n.manager.getTopicHoldStatuses().isEmpty(), "instalado, sai do status");
        }
    }

    /** Seguidor real sobre {@link ScriptedTransport}, seguindo {@link #LEADER}. */
    private final class Node implements AutoCloseable {
        final ScriptedTransport transport;
        final ClusterCoordinator coordinator;
        final ReplicationManager manager;
        final ListHandler handler = new ListHandler();

        Node() {
            this(List.of(new NodeInfo(LEADER, "127.0.0.1", 2), new NodeInfo(LEADER2, "127.0.0.1", 3, Set.of(), 10)),
                    ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(60), Duration.ofSeconds(60),
                            2, null));
        }

        Node(List<NodeInfo> peers, ClusterCoordinatorConfig coordinatorConfig) {
            transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1), peers);
            coordinator = new ClusterCoordinator(transport, coordinatorConfig, scheduler);
            manager = new ReplicationManager(transport, coordinator, ReplicationConfig.builder(1)
                    .strictConsistency(false)
                    .leaderLocalApply(false)
                    .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                    .operationTimeout(Duration.ofSeconds(5))
                    .dataDirectory(tempDir)
                    .build());
            manager.registerHandler(TOPIC, handler);
            manager.start();
            coordinator.start();
        }

        void adoptLeader() throws InterruptedException {
            awaitCondition(() -> {
                transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                        HeartbeatPayload.now(8L, LEADER_EPOCH, true, Map.of(TOPIC, 8L))));
                return LEADER.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "o nó deve adotar o líder");
        }

        void adoptAndApply() throws InterruptedException {
            adoptLeader();
            deliver(LEADER, 1L, frames(TOPIC, LEADER_EPOCH, LEADER, 1, 8, "t-"), 8L, false);
            awaitCondition(() -> frontier(manager, TOPIC) == 8L, 10_000, "aplica 1..8");
        }

        void hold() throws InterruptedException {
            deliver(LEADER, 9L, List.of(), 0L, true);
            awaitCondition(() -> manager.hasEmptyLeaderHold(TOPIC), 10_000, "hold contra o líder vazio");
        }

        void applyAndHold() throws InterruptedException {
            adoptAndApply();
            hold();
        }

        /** Responde o último SYNC_REQUEST do chunk dado com um chunk de snapshot da líder. */
        void serveChunk(int chunk, long label, boolean hasMore, Object data) throws InterruptedException {
            awaitCondition(() -> chunkRequests(chunk) >= 1, 10_000, "o nó deve pedir o chunk " + chunk);
            transport.deliver(ScriptedTransport.syncResponse(transport.sentOfType(MessageType.SYNC_REQUEST), LEADER,
                    new dev.nishisan.utils.ngrid.common.SyncResponsePayload(TOPIC, label, chunk, hasMore, data)));
        }

        /** {@code SYNC_REQUEST} do tópico para o chunk dado. */
        int chunkRequests(int chunk) {
            return (int) transport.sentOfType(MessageType.SYNC_REQUEST).stream()
                    .map(m -> m.payload(dev.nishisan.utils.ngrid.common.SyncRequestPayload.class))
                    .filter(p -> p.topic().equals(TOPIC) && p.chunkIndex() == chunk).count();
        }

        /** Aceita, instala o chunk 0 (reseta a fila) e troca a líder antes do chunk 1: a revogação chega tarde. */
        void resetQueueThenRevoke(LogCapture log) throws InterruptedException {
            applyAndHold();
            assertEquals(LineageAcceptResult.ACCEPTED, manager.acceptLeaderLineage(TOPIC, LEADER, 8L, "ops"));
            serveChunk(0, 0L, true, List.of());
            awaitCondition(() -> chunkRequests(1) >= 1, 10_000, "o chunk 0 instala e o chunk 1 é pedido");
            adoptLeader2();
            awaitCondition(() -> log.countAny("NGRID_TOPIC_LINEAGE_REVOKED") > 0, 10_000, "a troca de líder revoga");
        }

        /** {@code SYNC_REQUEST} chunk 0 do tópico enviados para {@code leader}. */
        int syncRequestsTo(NodeId leader) {
            return (int) transport.sentOfType(MessageType.SYNC_REQUEST).stream()
                    .filter(m -> leader.equals(m.destination()))
                    .map(m -> m.payload(dev.nishisan.utils.ngrid.common.SyncRequestPayload.class))
                    .filter(p -> p.topic().equals(TOPIC) && p.chunkIndex() == 0).count();
        }

        /** Espera um novo {@code SYNC_REQUEST} chunk 0 para {@link #LEADER2} e o responde com o rótulo dado. */
        void serveFromLeader2(long label, Object data) throws InterruptedException {
            int served = servedToLeader2;
            // O pedido em voo para a líder antiga só é liberado pelo vigia de sync parado (15 s).
            awaitCondition(() -> syncRequestsTo(LEADER2) > served, 25_000, "o nó pede o snapshot à líder nova");
            servedToLeader2 = syncRequestsTo(LEADER2);
            transport.deliver(ScriptedTransport.syncResponse(transport.sentOfType(MessageType.SYNC_REQUEST), LEADER2,
                    new dev.nishisan.utils.ngrid.common.SyncResponsePayload(TOPIC, label, data)));
        }

        private volatile int servedToLeader2;

        /** O nó adota {@link #LEADER2}, de época maior. */
        void adoptLeader2() throws InterruptedException {
            awaitCondition(() -> {
                transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER2, null,
                        HeartbeatPayload.now(8L, LEADER_EPOCH + 10L, true, Map.of(TOPIC, 8L))));
                return LEADER2.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "o nó adota o líder novo");
        }

        void deliver(NodeId leader, long from, List<byte[]> frames, long hwm, boolean needSnapshot) {
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", leader, LOCAL,
                    new RelayStreamBatchPayload(TOPIC, from, frames, hwm, hwm > 0 ? 1L : -1L, needSnapshot)));
        }

        /** Recusa sem efeito: nada armado, nenhum SYNC, nenhuma linha de auditoria, estado e marca intactos. */
        void assertNothingDone(LogCapture log, boolean held) throws InterruptedException {
            Thread.sleep(300);
            assertFalse(status(manager, TOPIC).relayPendingBootstrap(), "nada armado");
            assertEquals(0, syncRequests(transport, TOPIC), "nenhum SYNC_REQUEST");
            assertFalse(log.contains(Level.SEVERE, ACCEPTED_LINE), "nenhuma linha de auditoria");
            assertEquals(payloads(1, 8, "t-"), handler.entries);
            assertEquals(held, manager.hasEmptyLeaderHold(TOPIC), "a marca fica como estava");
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
