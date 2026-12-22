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
import dev.nishisan.utils.ngrid.common.HandbackAbortPayload;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.ListHandler;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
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
 * 8.16.0 (A1, I-HB0): a candidata de handback nunca mantém a incumbente congelada à espera de um tópico que a
 * incumbente congelou em 0 e a candidata tem, e não pede handback a um líder contra o qual tem tópico em hold.
 * O handback fica bloqueado com {@code NGRID_HANDBACK_BLOCKED} até o líder mudar.
 */
class HandbackEmptyIncumbentTest {

    private static final String TOPIC = "map:catalog";
    private static final String OTHER = "map:nodes";
    private static final NodeId LOCAL = NodeId.of("aaa-local");
    private static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final NodeId LEADER2 = NodeId.of("yyy-leader");
    private static final long LEADER_EPOCH = 7L;

    private Path tempDir;
    private ScheduledExecutorService scheduler;
    private long savedCooldown;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("handback-empty-incumbent");
        scheduler = Executors.newScheduledThreadPool(4);
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 200L;
        writeSequenceState(tempDir, Map.of(TOPIC, 10L, OTHER, 5L));
    }

    @AfterEach
    void tearDown() {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        scheduler.shutdownNow();
    }

    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void handbackComTopicoVazioNaIncumbenteNaoEntraEmCiclo() throws Exception {
        try (LogCapture log = LogCapture.attach();
             Candidate c = new Candidate(Duration.ofSeconds(3), Duration.ofSeconds(2), false)) {
            c.grantWith(Map.of(TOPIC, 0L, OTHER, 5L));
            c.serve(LEADER, emptyLeaderFetch(true), emptyLeaderSync());
            Thread.sleep(25_000);
            assertEquals(1, c.transport.sentOfType(MessageType.HANDBACK_REQUEST).size(),
                    "handback em ciclo contra incumbente sem T: "
                            + c.transport.sentOfType(MessageType.HANDBACK_REQUEST).size() + " pedidos");
            assertEquals(10L, frontier(c.manager, TOPIC), "T local fica");
            assertEquals(0, c.handlers.get(TOPIC).resets.get());
            assertTrue(log.contains(Level.SEVERE, "NGRID_HANDBACK_BLOCKED leader=" + LEADER + " topics=[" + TOPIC
                    + "] reason=leader-missing-topic"));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void grantComTopicoZeradoAbortaNaHoraSemArmarNada() throws Exception {
        try (LogCapture log = LogCapture.attach();
             Candidate c = new Candidate(Duration.ofSeconds(20), Duration.ofSeconds(60), false)) {
            AtomicLong grantAt = new AtomicLong();
            c.grantWith(Map.of(TOPIC, 0L, OTHER, 5L), grantAt);
            // As buscas de T ficam sem resposta até o GRANT: a marca só pode vir do próprio GRANT.
            c.serve(LEADER, fetch -> OTHER.equals(fetch.topic()) ? otherBatch(fetch) : null, emptyLeaderSync());
            awaitCondition(() -> !c.transport.sentOfType(MessageType.HANDBACK_ABORT).isEmpty(), 15_000,
                    "a candidata deve abortar o handback");
            long abortSeenAt = System.currentTimeMillis();
            assertTrue(grantAt.get() > 0 && abortSeenAt - grantAt.get() < 1_000L,
                    "o ABORT sai em menos de 1 s do GRANT: " + (abortSeenAt - grantAt.get()) + " ms");
            Thread.sleep(2_000);
            assertEquals(1, c.transport.sentOfType(MessageType.HANDBACK_REQUEST).size(), "um único pedido");
            assertEquals(1, c.transport.sentOfType(MessageType.HANDBACK_ABORT).size(), "um único ABORT");
            ClusterMessage abort = c.transport.sentOfType(MessageType.HANDBACK_ABORT).get(0);
            assertEquals(LEADER, abort.destination());
            assertTrue(abort.payload(HandbackAbortPayload.class).reason().contains(TOPIC));
            assertEquals(0, c.transport.sentOfType(MessageType.SYNC_REQUEST).size(), "nada é pedido");
            assertFalse(status(c.manager, TOPIC).relayPendingBootstrap(), "nenhum tópico armado");
            assertFalse(status(c.manager, OTHER).relayPendingBootstrap(), "nenhum tópico armado");
            assertTrue(c.manager.isLeadershipEligible(), "a candidata segue elegível");
            assertTrue(c.manager.getAdvertisedHighWatermark() >= 0L, "e anunciando a própria fronteira");
            assertTrue(c.manager.hasEmptyLeaderHold(TOPIC), "o GRANT põe a marca contra a incumbente");
            assertEquals(10L, frontier(c.manager, TOPIC));
            assertTrue(log.contains(Level.SEVERE, "NGRID_HANDBACK_BLOCKED leader=" + LEADER));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void holdContraALiderPedeUmaVezEOGrantBloqueia() throws Exception {
        try (LogCapture log = LogCapture.attach();
             Candidate c = new Candidate(Duration.ofSeconds(20), Duration.ofSeconds(2), true)) {
            c.grantWith(Map.of(TOPIC, 0L, OTHER, 5L));
            c.serve(LEADER, emptyLeaderFetch(true), emptyLeaderSync());
            awaitCondition(() -> c.manager.hasEmptyLeaderHold(TOPIC), 15_000,
                    "o lote com hwm 0 põe a marca de stream antes do primeiro tick do handback");
            c.manager.markHandlersReady();
            // A marca de stream não bloqueia (r3.1): a candidata pede uma vez, o GRANT congela T em 0 e ela aborta.
            awaitCondition(() -> !c.transport.sentOfType(MessageType.HANDBACK_ABORT).isEmpty(), 15_000,
                    "o GRANT com T = 0 aborta o handback");
            // Cooldown de 2 s: sem a marca do GRANT haveria um segundo pedido nesta janela.
            Thread.sleep(4_000);
            assertEquals(1, c.transport.sentOfType(MessageType.HANDBACK_REQUEST).size(),
                    "exatamente um pedido de handback a esta líder");
            assertEquals(1, c.transport.sentOfType(MessageType.HANDBACK_ABORT).size());
            assertTrue(log.contains(Level.SEVERE, "NGRID_HANDBACK_BLOCKED leader=" + LEADER + " topics=[" + TOPIC
                    + "] reason=leader-missing-topic"));
            assertEquals(10L, frontier(c.manager, TOPIC));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void marcaDeStreamNaoImpedeOPedidoDeHandback() throws Exception {
        try (LogCapture log = LogCapture.attach();
             Candidate c = new Candidate(Duration.ofSeconds(20), Duration.ofSeconds(60), true)) {
            // T é um mapa que a líder não serve: as buscas voltam vazias com hwm 0 e T recebe marca de stream.
            c.grantWith(Map.of(OTHER, 5L)); // o GRANT só nomeia o que a líder serve
            c.serve(LEADER, emptyLeaderFetch(false), emptyLeaderSync());
            awaitCondition(() -> c.manager.hasEmptyLeaderHold(TOPIC), 15_000, "a marca de stream em T");
            c.manager.markHandlersReady();
            awaitCondition(() -> !c.transport.sentOfType(MessageType.HANDBACK_COMPLETE).isEmpty(), 20_000,
                    "o handback conclui: a marca de stream não o bloqueia");
            assertEquals(1, c.transport.sentOfType(MessageType.HANDBACK_REQUEST).size());
            assertTrue(c.transport.sentOfType(MessageType.HANDBACK_ABORT).isEmpty(), "nenhum ABORT");
            assertFalse(log.contains(Level.SEVERE, "NGRID_HANDBACK_BLOCKED"), "nenhum bloqueio");
            assertEquals(10L, frontier(c.manager, TOPIC), "o tópico que a líder não serve fica intocado");
            assertEquals(5L, frontier(c.manager, OTHER));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void aceitarALinhagemDaLiderDestravaOHandback() throws Exception {
        try (LogCapture log = LogCapture.attach();
             Candidate c = new Candidate(Duration.ofSeconds(20), Duration.ofSeconds(2), false)) {
            c.grantWith(Map.of(TOPIC, 0L, OTHER, 5L));
            c.serve(LEADER, emptyLeaderFetch(true), emptyLeaderSync());
            // O bloqueio é publicado antes de o handback em andamento terminar; nesse intervalo o aceite da
            // linhagem é recusado com HANDBACK_IN_PROGRESS. Por isso a espera cobre os dois.
            awaitCondition(() -> c.manager.isHandbackBlocked() && !c.manager.isHandbackInProgress(), 15_000,
                    "o GRANT com T = 0 bloqueia o handback");
            assertEquals(1, c.transport.sentOfType(MessageType.HANDBACK_REQUEST).size());

            // O operador aceita a linhagem da líder em T: T instala o rótulo 0 e o handback volta a ser pedido.
            assertEquals(ReplicationManager.LineageAcceptResult.ACCEPTED,
                    c.manager.acceptLeaderLineage(TOPIC, LEADER, 10L, "ops"));
            awaitCondition(() -> !c.transport.sentOfType(MessageType.HANDBACK_COMPLETE).isEmpty(), 30_000,
                    "o handback conclui depois de aceita a linhagem");
            assertEquals(2, c.transport.sentOfType(MessageType.HANDBACK_REQUEST).size(), "um pedido novo");
            assertFalse(c.manager.isHandbackBlocked());
            assertEquals(0L, frontier(c.manager, TOPIC), "T ficou com a linhagem (vazia) da líder");
            assertTrue(log.contains(Level.SEVERE, "NGRID_TOPIC_LINEAGE_INSTALLED topic=" + TOPIC));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void aceitarDuranteHandbackEmCursoERecusado() throws Exception {
        try (LogCapture log = LogCapture.attach();
             Candidate c = new Candidate(Duration.ofSeconds(20), Duration.ofSeconds(60), true)) {
            // Marca de stream em T (não bloqueia o pedido) e nenhum GRANT: o handback fica em curso.
            c.serve(LEADER, emptyLeaderFetch(false), emptyLeaderSync());
            awaitCondition(() -> c.manager.hasEmptyLeaderHold(TOPIC), 15_000, "a marca de stream em T");
            c.manager.markHandlersReady();
            awaitCondition(() -> c.manager.isHandbackInProgress(), 15_000, "o pedido de handback sai");
            assertEquals(ReplicationManager.LineageAcceptResult.HANDBACK_IN_PROGRESS,
                    c.manager.acceptLeaderLineage(TOPIC, LEADER, 10L, "ops"));
            assertFalse(status(c.manager, TOPIC).relayPendingBootstrap(), "nada armado");
            assertTrue(c.manager.hasEmptyLeaderHold(TOPIC), "a marca fica");
            assertFalse(log.contains(Level.SEVERE, "NGRID_TOPIC_LINEAGE_ACCEPTED"));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void handbackVoltaQuandoALiderMuda() throws Exception {
        try (LogCapture log = LogCapture.attach();
             Candidate c = new Candidate(Duration.ofSeconds(20), Duration.ofSeconds(2), false)) {
            c.grantWith(Map.of(TOPIC, 0L, OTHER, 5L));
            c.serve(LEADER, emptyLeaderFetch(true), emptyLeaderSync());
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_HANDBACK_BLOCKED leader=" + LEADER), 15_000,
                    "o GRANT de D bloqueia");
            Thread.sleep(3_000);
            assertEquals(1, c.transport.sentOfType(MessageType.HANDBACK_REQUEST).size(), "um pedido só a D");

            // Um líder com T assume: a marca de D não vale e o handback volta a ser pedido, a ele.
            c.heartbeatsFrom(LEADER2, LEADER_EPOCH + 10L, Map.of(TOPIC, 10L, OTHER, 5L));
            awaitCondition(() -> LEADER2.equals(c.coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null)),
                    15_000, "a candidata deve seguir o líder novo");
            awaitCondition(() -> c.transport.sentOfType(MessageType.HANDBACK_REQUEST).stream()
                    .anyMatch(m -> LEADER2.equals(m.destination())), 15_000, "um pedido novo sai para o líder novo");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void rotuloZeroDeTopicoObrigatorioSemVetorNoGrantAbortaNaPrimeiraRecusa() throws Exception {
        try (LogCapture log = LogCapture.attach();
             Candidate c = new Candidate(Duration.ofSeconds(20), Duration.ofSeconds(60), false)) {
            // Incumbente anterior à 8.8.0: GRANT sem o vetor congelado; T exigido por ser handler local.
            c.grantWith(null);
            c.serve(LEADER, fetch -> OTHER.equals(fetch.topic()) ? otherBatch(fetch) : null, topic -> null);
            serveSyncRequest(c.transport, LEADER, OTHER, 1, 5L, payloads(1, 5, "u-"));
            long refusedAt = System.currentTimeMillis();
            serveSyncRequest(c.transport, LEADER, TOPIC, 1, 0L, List.of());
            awaitCondition(() -> !c.transport.sentOfType(MessageType.HANDBACK_ABORT).isEmpty(), 10_000,
                    "a primeira recusa do rótulo 0 de T aborta o handback");
            assertTrue(System.currentTimeMillis() - refusedAt < 20_000L, "antes do handoverSnapshotTimeout");
            assertTrue(c.transport.sentOfType(MessageType.HANDBACK_ABORT).get(0)
                    .payload(HandbackAbortPayload.class).reason().contains(TOPIC));
            assertEquals(10L, frontier(c.manager, TOPIC), "T intacto");
            assertEquals(0, c.handlers.get(TOPIC).resets.get(), "T intacto");
            // O ABORT sai antes de o papel ser liberado e do marcador: espera os dois, em vez de ler logo depois do ABORT.
            awaitCondition(() -> !c.manager.isHandbackInProgress(), 10_000, "o papel de candidata é liberado");
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_HANDBACK_BLOCKED leader=" + LEADER + " topics=["
                    + TOPIC + "]"), 10_000, "o bloqueio é logado");
            assertFalse(c.manager.hasEmptyLeaderHold(TOPIC), "rótulo 0 não é prova forte: sem marca");
        }
    }

    // ---- apoio ----

    /** Busca de T respondida como líder sem T (hwm 0); {@code needSnapshot} quando o líder já produziu. */
    private static Function<RelayStreamFetchPayload, RelayStreamBatchPayload> emptyLeaderFetch(boolean produced) {
        return fetch -> {
            if (OTHER.equals(fetch.topic())) {
                return otherBatch(fetch);
            }
            long from = Math.max(1L, fetch.fromSequence());
            return new RelayStreamBatchPayload(fetch.topic(), from, List.of(), 0L, -1L, produced && from - 1L > 0L);
        };
    }

    private static Function<String, SyncResponsePayload> emptyLeaderSync() {
        return topic -> OTHER.equals(topic) ? new SyncResponsePayload(OTHER, 5L, payloads(1, 5, "u-"))
                : new SyncResponsePayload(topic, 0L, List.of());
    }

    private static RelayStreamBatchPayload otherBatch(RelayStreamFetchPayload fetch) {
        long from = Math.max(1L, fetch.fromSequence());
        return from <= 5L
                ? new RelayStreamBatchPayload(OTHER, from, frames(OTHER, LEADER_EPOCH, LEADER, (int) from, 5, "u-"), 5L,
                1L, false)
                : new RelayStreamBatchPayload(OTHER, from, List.of(), 5L, 1L, false);
    }

    /** Candidata de maior afinidade, com T = 10 e U = 5 em disco, seguindo {@link #LEADER}. */
    private final class Candidate implements AutoCloseable {
        final ScriptedTransport transport;
        final ClusterCoordinator coordinator;
        final ReplicationManager manager;
        final Map<String, ListHandler> handlers = new LinkedHashMap<>();
        private final Map<MessageType, Integer> served = new ConcurrentHashMap<>();
        private final Set<NodeId> heartbeating = ConcurrentHashMap.newKeySet();

        Candidate(Duration snapshotTimeout, Duration cooldown, boolean deferReady) {
            transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), 100),
                    List.of(new NodeInfo(LEADER, "127.0.0.1", 2, Set.of(), 50),
                            new NodeInfo(LEADER2, "127.0.0.1", 3, Set.of(), 40)));
            coordinator = new ClusterCoordinator(transport,
                    ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(1), Duration.ofSeconds(60),
                            2, null), scheduler);
            manager = new ReplicationManager(transport, coordinator, ReplicationConfig.builder(1)
                    .strictConsistency(false)
                    .leaderLocalApply(false)
                    .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                    .operationTimeout(Duration.ofSeconds(5))
                    .affinityHandbackMode(true)
                    .handoverRequestTimeout(Duration.ofSeconds(20))
                    .handoverSnapshotTimeout(snapshotTimeout)
                    .handoverCooldown(cooldown)
                    .dataDirectory(tempDir)
                    .build());
            if (deferReady) {
                manager.deferHandlersReady();
            }
            handlers.put(TOPIC, new ListHandler());
            handlers.put(OTHER, new ListHandler());
            handlers.forEach(manager::registerHandler);
            manager.start();
            coordinator.start();
            heartbeatsFrom(LEADER, LEADER_EPOCH, Map.of(OTHER, 5L));
        }

        /** Passa a mandar batimentos de líder de {@code leader}; os de qualquer outro param. */
        void heartbeatsFrom(NodeId leader, long epoch, Map<String, Long> vector) {
            heartbeating.clear();
            heartbeating.add(leader);
            long total = vector.values().stream().mapToLong(Long::longValue).sum();
            scheduler.scheduleAtFixedRate(() -> {
                if (heartbeating.contains(leader)) {
                    transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", leader, null,
                            HeartbeatPayload.now(total, epoch, true, vector)));
                }
            }, 0, 50, TimeUnit.MILLISECONDS);
        }

        /** Responde cada {@code HANDBACK_REQUEST} com um GRANT de {@code frozen} ({@code null} = sem vetor). */
        void grantWith(Map<String, Long> frozen) {
            grantWith(frozen, new AtomicLong());
        }

        void grantWith(Map<String, Long> frozen, AtomicLong grantAt) {
            scheduler.scheduleWithFixedDelay(() -> {
                for (ClusterMessage m : pending(MessageType.HANDBACK_REQUEST)) {
                    HandbackGrantPayload grant = frozen == null
                            ? new HandbackGrantPayload(OTHER, 5L, LEADER_EPOCH)
                            : new HandbackGrantPayload(OTHER, 5L, LEADER_EPOCH, new LinkedHashMap<>(frozen));
                    grantAt.set(System.currentTimeMillis());
                    transport.deliver(ClusterMessage.request(MessageType.HANDBACK_GRANT, "handback", m.destination(),
                            LOCAL, grant));
                }
            }, 0, 20, TimeUnit.MILLISECONDS);
        }

        /** Responde buscas e pedidos de snapshot dirigidos a {@code leader}; {@code null} = sem resposta. */
        void serve(NodeId leader, Function<RelayStreamFetchPayload, RelayStreamBatchPayload> fetchAnswer,
                   Function<String, SyncResponsePayload> syncAnswer) {
            scheduler.scheduleWithFixedDelay(() -> {
                for (ClusterMessage m : pending(MessageType.RELAY_STREAM_FETCH)) {
                    RelayStreamBatchPayload batch = leader.equals(m.destination())
                            ? fetchAnswer.apply(m.payload(RelayStreamFetchPayload.class)) : null;
                    if (batch != null) {
                        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", leader,
                                LOCAL, batch));
                    }
                }
                for (ClusterMessage m : pending(MessageType.SYNC_REQUEST)) {
                    SyncRequestPayload sync = m.payload(SyncRequestPayload.class);
                    SyncResponsePayload answer = leader.equals(m.destination()) && sync.chunkIndex() == 0
                            ? syncAnswer.apply(sync.topic()) : null;
                    if (answer != null) {
                        transport.deliver(new ClusterMessage(null, m.messageId(), MessageType.SYNC_RESPONSE,
                                m.qualifier(), leader, LOCAL, answer, 5));
                    }
                }
            }, 0, 20, TimeUnit.MILLISECONDS);
        }

        private List<ClusterMessage> pending(MessageType type) {
            synchronized (served) {
                List<ClusterMessage> all = transport.sentOfType(type);
                int from = served.getOrDefault(type, 0);
                served.put(type, all.size());
                return all.subList(Math.min(from, all.size()), all.size());
            }
        }

        @Override
        public void close() {
            heartbeating.clear();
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
