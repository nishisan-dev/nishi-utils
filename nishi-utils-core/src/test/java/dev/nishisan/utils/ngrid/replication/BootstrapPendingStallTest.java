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
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.ListHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitSnapshotInstalled;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frames;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.payloads;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.writeSequenceState;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 (r5): um bootstrap pendente, de qualquer motivo, aparece como {@code BOOTSTRAP_PENDING} só quando está
 * parado: armado há mais que G e sem progresso de instalação nos últimos G (G = o prazo do vigia de sync parado).
 * Progresso é um chunk além do maior já recebido desde o arme, então uma instalação que recomeça do zero em laço não
 * conta como progresso.
 */
class BootstrapPendingStallTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeId LOCAL = NodeId.of("aaa-local");
    private static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final long EPOCH = 7L;
    private static final long G_MS = 1_500L;
    private static final int PRIOR_LAST_CHUNK = 8;

    private Path tempDir;
    private ScheduledExecutorService scheduler;
    private long savedCooldown;
    private long savedStuck;
    private long savedFaMin;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("bootstrap-pending-stall");
        scheduler = Executors.newScheduledThreadPool(3);
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        savedStuck = ReplicationManager.SYNC_STUCK_TIMEOUT_MS;
        savedFaMin = ReplicationManager.FOLLOWER_AHEAD_MIN_DURATION_MS;
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 200L;
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = G_MS;
    }

    @AfterEach
    void tearDown() {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = savedStuck;
        ReplicationManager.FOLLOWER_AHEAD_MIN_DURATION_MS = savedFaMin;
        scheduler.shutdownNow();
    }

    /** Sonda Q10 do Refuter: a instalação rotineira de um seguidor novo nunca aparece como hold. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void instalacaoRotineiraComProgressoNaoAparece() throws Exception {
        AtomicReference<String> seen = new AtomicReference<>("none");
        try (Node n = new Node()) {
            n.adopt(Map.of(TOPIC, 50L));
            ReplicationManager.BEFORE_SNAPSHOT_RESET_FOR_TEST = () -> {
                ReplicationManager.TopicHoldStatus s = n.manager.getTopicHoldStatuses().get(TOPIC);
                seen.set(s == null ? "none" : s.state() + "/" + s.bootstrapReason());
            };
            try {
                n.deliver(1L, List.of(), 50L, true); // abaixo da janela: snapshot simples
                n.serve(0, 50L, false, payloads(1, 50, "d-"));
                awaitCondition(() -> frontier(n.manager, TOPIC) == 50L, 10_000, "instala");
            } finally {
                ReplicationManager.BEFORE_SNAPSHOT_RESET_FOR_TEST = null;
            }
            assertEquals("none", seen.get(), "instalação rotineira exposta como hold durante o reset");
            assertTrue(n.manager.getTopicHoldStatuses().isEmpty());
        }
    }

    /**
     * Sonda Q9 do Refuter: seguidor à frente (motivo confiável) de um líder que não serve o tópico e descarta o SYNC.
     * Não aparece antes de G; depois de G aparece com o motivo FOLLOWER_AHEAD.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void followerAheadComSyncDescartadoApareceDepoisDeG() throws Exception {
        ReplicationManager.FOLLOWER_AHEAD_MIN_DURATION_MS = 0L;
        try (Node n = new Node()) {
            n.adopt(Map.of(TOPIC, 8L));
            n.deliver(1L, frames(TOPIC, EPOCH, LEADER, 1, 8, "t-"), 8L, false);
            awaitCondition(() -> frontier(n.manager, TOPIC) == 8L, 10_000, "aplica 1..8");
            n.heartbeat(Map.of("map:other", 3L));
            for (int i = 0; i < 5 && !status(n.manager, TOPIC).relayPendingBootstrap(); i++) {
                n.deliver(9L, List.of(), 4L, false);
                Thread.sleep(100);
            }
            awaitCondition(() -> status(n.manager, TOPIC).relayPendingBootstrap(), 10_000, "o detector arma");
            long armedAt = System.currentTimeMillis();
            assertNull(n.manager.getTopicHoldStatuses().get(TOPIC), "antes de G não aparece");
            assertFalse(n.manager.isLeadershipEligible());
            awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000,
                    "o bootstrap parado aparece depois de G");
            assertTrue(System.currentTimeMillis() - armedAt >= G_MS - 200L, "não aparece antes de G");
            ReplicationManager.TopicHoldStatus pending = n.manager.getTopicHoldStatuses().get(TOPIC);
            assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING, pending.state());
            assertEquals("FOLLOWER_AHEAD", pending.bootstrapReason());
        }
    }

    /** Uma instalação que trava no meio (chunk 1 nunca chega) aparece depois de G. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void instalacaoQueTravaNoMeioApareceDepoisDeG() throws Exception {
        try (Node n = new Node()) {
            n.adopt(Map.of(TOPIC, 50L));
            n.deliver(1L, List.of(), 50L, true);
            n.serve(0, 50L, true, payloads(1, 25, "d-"));
            awaitCondition(() -> n.chunkRequests(1) >= 1, 10_000, "o chunk 1 é pedido e nunca chega");
            assertNull(n.manager.getTopicHoldStatuses().get(TOPIC), "logo depois do chunk 0 não aparece");
            awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000,
                    "a instalação parada aparece depois de G");
            assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING,
                    n.manager.getTopicHoldStatuses().get(TOPIC).state());
            assertEquals("INSTALL_STARTED", n.manager.getTopicHoldStatuses().get(TOPIC).bootstrapReason());
        }
    }

    /**
     * Uma instalação que recomeça do zero em laço (o chunk 1 falha toda vez e a cadeia é refeita desde o chunk 0) não
     * faz progresso: aparece depois de G, mesmo recebendo chunks o tempo todo. Mata o mutante "todo chunk é progresso".
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void instalacaoQueRecomecaDoZeroEmLacoAparece() throws Exception {
        try (Node n = new Node()) {
            n.adopt(Map.of(TOPIC, 50L));
            n.deliver(1L, List.of(), 50L, true);
            ScheduledFuture<?> leader = n.serveInLoop();
            try {
                awaitCondition(() -> n.cycles() >= 3, 15_000, "a instalação recomeça várias vezes");
                long start = System.currentTimeMillis();
                awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 4 * G_MS + 5_000L,
                        "o laço que recomeça do zero aparece, mesmo recebendo chunks");
                assertTrue(n.cycles() >= 3);
                assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING,
                        n.manager.getTopicHoldStatuses().get(TOPIC).state());
                assertTrue(System.currentTimeMillis() - start < 4 * G_MS + 5_000L);
            } finally {
                leader.cancel(true);
            }
        }
    }

    /**
     * Armado há muito tempo (restart sujo sem resposta), mas com a instalação avançando agora: enquanto há progresso nos
     * últimos G, não aparece. Mata o mutante "ignorar o progresso".
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void bootstrapAntigoComInstalacaoAvancandoNaoAparece() throws Exception {
        writeSequenceState(tempDir, Map.of(TOPIC, 10L));
        Files.createDirectories(tempDir.resolve("relay").resolve(RelayStore.dirName(TOPIC)));
        try (Node n = new Node()) {
            n.adopt(Map.of(TOPIC, 10L));
            assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "restart sujo arma o tópico");
            awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000,
                    "sem resposta, o bootstrap antigo aparece depois de G");
            n.serve(0, 5L, true, payloads(1, 3, "d-"));
            awaitCondition(() -> n.chunkRequests(1) >= 1, 10_000, "o chunk 1 é pedido");
            assertNull(n.manager.getTopicHoldStatuses().get(TOPIC), "com progresso recente, não aparece");
            n.serve(1, 5L, false, payloads(4, 5, "d-"));
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000, "instala");
            assertTrue(n.manager.getTopicHoldStatuses().isEmpty());
        }
    }

    /**
     * E1 (r6): o checkpoint final de um mapa transacional que dura mais que G é progresso, como já é para o vigia de
     * sync parado. Enquanto ele roda, o tópico não aparece; terminado, o bootstrap desarma. Mata o mutante "checkpoint
     * não conta".
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void checkpointFinalMaisLongoQueGNaoAparece() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Node n = new Node()) {
            n.handler.transactional = true;
            n.handler.onInstalled = () -> {
                entered.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };
            n.adopt(Map.of(TOPIC, 50L));
            n.deliver(1L, List.of(), 50L, true);
            n.serve(0, 50L, true, payloads(1, 25, "d-"));
            n.serve(1, 50L, false, payloads(26, 50, "d-"));
            assertTrue(entered.await(10, TimeUnit.SECONDS), "o checkpoint final começa");
            try {
                long deadline = System.currentTimeMillis() + 2 * G_MS + 500L;
                while (System.currentTimeMillis() < deadline) {
                    assertNull(n.manager.getTopicHoldStatuses().get(TOPIC),
                            "checkpoint final em curso exposto como bootstrap parado");
                    Thread.sleep(50);
                }
                assertTrue(status(n.manager, TOPIC).relayPendingBootstrap(), "o checkpoint ainda segura o bootstrap");
            } finally {
                release.countDown();
            }
            awaitSnapshotInstalled(n.manager, TOPIC, 10_000, "o checkpoint conclui");
            assertEquals(50L, frontier(n.manager, TOPIC));
            assertTrue(n.manager.getTopicHoldStatuses().isEmpty());
        }
    }

    /**
     * E2 (r6): o progresso é contado por arme. Uma instalação anterior chegou ao chunk {@link #PRIOR_LAST_CHUNK} e
     * concluiu; a nova, num arme novo, avança chunk a chunk abaixo desse máximo, com intervalos menores que G e duração
     * total maior que 2G: não pode aparecer como parada por causa do máximo do arme antigo. Mata o mutante "o arme novo
     * não zera o progresso".
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void novoArmeQueAvancaAbaixoDoMaximoAntigoNaoAparece() throws Exception {
        try (Node n = new Node()) {
            n.adopt(Map.of(TOPIC, 50L));
            n.installPrior();
            n.requestNewSnapshot();
            n.serveNew(0, 100L, true, payloads(1, 10, "e-"), 2);
            awaitCondition(() -> status(n.manager, TOPIC).relayPendingBootstrap(), 10_000, "a nova instalação arma");
            for (int chunk = 1; chunk <= 5; chunk++) {
                long until = System.currentTimeMillis() + G_MS * 2 / 5;
                while (System.currentTimeMillis() < until) {
                    assertNull(n.manager.getTopicHoldStatuses().get(TOPIC),
                            "instalação avançando abaixo do máximo antigo exposta como parada");
                    Thread.sleep(50);
                }
                n.serveNew(chunk, 100L, chunk < 5, payloads(chunk * 10 + 1, chunk * 10 + 10, "e-"), 2);
            }
            awaitCondition(() -> !status(n.manager, TOPIC).relayPendingBootstrap(), 10_000, "a nova instalação conclui");
            assertTrue(n.manager.getTopicHoldStatuses().isEmpty());
        }
    }

    /**
     * E2 (r6): num arme novo, depois de uma instalação que chegou ao chunk {@link #PRIOR_LAST_CHUNK} e concluiu, a nova
     * instalação que trava num chunk abaixo desse máximo aparece depois de G, e não antes.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void novoArmeQueTravaAbaixoDoMaximoAntigoApareceDepoisDeG() throws Exception {
        try (Node n = new Node()) {
            n.adopt(Map.of(TOPIC, 50L));
            n.installPrior();
            n.requestNewSnapshot();
            n.serveNew(0, 100L, true, payloads(1, 10, "e-"), 2);
            n.serveNew(1, 100L, true, payloads(11, 20, "e-"), 2);
            awaitCondition(() -> n.chunkRequests(2) >= 2, 10_000, "o chunk 2 é pedido e nunca chega");
            long stalledAt = System.currentTimeMillis();
            assertNull(n.manager.getTopicHoldStatuses().get(TOPIC), "logo depois do chunk 1 não aparece");
            awaitCondition(() -> n.manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000,
                    "a nova instalação parada aparece depois de G");
            assertTrue(System.currentTimeMillis() - stalledAt >= G_MS - 300L, "não aparece antes de G");
            ReplicationManager.TopicHoldStatus pending = n.manager.getTopicHoldStatuses().get(TOPIC);
            assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING, pending.state());
            assertEquals("INSTALL_STARTED", pending.bootstrapReason());
        }
    }

    /** Seguidor real sobre {@link ScriptedTransport}, seguindo {@link #LEADER}. */
    private final class Node implements AutoCloseable {
        final ScriptedTransport transport;
        final ClusterCoordinator coordinator;
        final ReplicationManager manager;
        final ListHandler handler = new ListHandler();
        private final java.util.concurrent.atomic.AtomicInteger cycles = new java.util.concurrent.atomic.AtomicInteger();

        Node() {
            transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1),
                    List.of(new NodeInfo(LEADER, "127.0.0.1", 2)));
            coordinator = new ClusterCoordinator(transport, ClusterCoordinatorConfig.of(Duration.ofMillis(100),
                    Duration.ofSeconds(60), Duration.ofSeconds(60), 2, null), scheduler);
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

        void heartbeat(Map<String, Long> vector) {
            transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                    HeartbeatPayload.now(8L, EPOCH, true, vector)));
        }

        void adopt(Map<String, Long> vector) throws InterruptedException {
            awaitCondition(() -> {
                heartbeat(vector);
                return LEADER.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "adota o líder");
        }

        void deliver(long from, List<byte[]> frames, long hwm, boolean needSnapshot) {
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                    new RelayStreamBatchPayload(TOPIC, from, frames, hwm, needSnapshot ? 30L : 1L, needSnapshot)));
        }

        int chunkRequests(int chunk) {
            return (int) transport.sentOfType(MessageType.SYNC_REQUEST).stream()
                    .map(m -> m.payload(SyncRequestPayload.class))
                    .filter(p -> p.topic().equals(TOPIC) && p.chunkIndex() == chunk).count();
        }

        /** Espera um pedido do chunk e responde o último pedido dele. */
        void serve(int chunk, long label, boolean hasMore, Object data) throws InterruptedException {
            int before = chunkRequests(chunk);
            awaitCondition(() -> chunkRequests(chunk) >= Math.max(1, before), 10_000, "o nó pede o chunk " + chunk);
            transport.deliver(ScriptedTransport.syncResponse(transport.sentOfType(MessageType.SYNC_REQUEST), LEADER,
                    new SyncResponsePayload(TOPIC, label, chunk, hasMore, data)));
        }

        /** Espera o pedido número {@code nth} do chunk e responde o último pedido dele. */
        void serveNew(int chunk, long label, boolean hasMore, Object data, int nth) throws InterruptedException {
            awaitCondition(() -> chunkRequests(chunk) >= nth, 10_000, "o nó pede de novo o chunk " + chunk);
            transport.deliver(ScriptedTransport.syncResponse(transport.sentOfType(MessageType.SYNC_REQUEST), LEADER,
                    new SyncResponsePayload(TOPIC, label, chunk, hasMore, data)));
        }

        /** Anuncia um rótulo novo (100) com pedido de snapshot até o nó pedir de novo o chunk 0. */
        void requestNewSnapshot() throws InterruptedException {
            long deadline = System.currentTimeMillis() + 10_000L;
            while (chunkRequests(0) < 2 && System.currentTimeMillis() < deadline) {
                deliver(51L, List.of(), 100L, true);
                Thread.sleep(300);
            }
            assertTrue(chunkRequests(0) >= 2, "o nó pede o snapshot novo");
        }

        /** Instalação anterior completa, do chunk 0 ao {@link #PRIOR_LAST_CHUNK}, com rótulo 50; o bootstrap desarma. */
        void installPrior() throws InterruptedException {
            deliver(1L, List.of(), 50L, true);
            for (int chunk = 0; chunk <= PRIOR_LAST_CHUNK; chunk++) {
                serve(chunk, 50L, chunk < PRIOR_LAST_CHUNK, List.of("p-" + chunk));
            }
            awaitCondition(() -> frontier(manager, TOPIC) == 50L && !status(manager, TOPIC).relayPendingBootstrap(),
                    10_000, "a instalação anterior conclui");
        }

        int cycles() {
            return cycles.get();
        }

        /** Responde todo chunk 0 com hasMore e faz todo chunk 1 falhar na instalação: a cadeia recomeça do zero. */
        ScheduledFuture<?> serveInLoop() {
            int[] served = {0};
            return scheduler.scheduleWithFixedDelay(() -> {
                List<ClusterMessage> syncs = transport.sentOfType(MessageType.SYNC_REQUEST);
                for (int i = served[0]; i < syncs.size(); i++) {
                    ClusterMessage m = syncs.get(i);
                    int chunk = m.payload(SyncRequestPayload.class).chunkIndex();
                    if (chunk == 1) {
                        handler.failNextInstall.set(true);
                        cycles.incrementAndGet();
                    }
                    transport.deliver(new ClusterMessage(null, m.messageId(), MessageType.SYNC_RESPONSE, m.qualifier(),
                            LEADER, LOCAL, new SyncResponsePayload(TOPIC, 50L, chunk, chunk == 0, payloads(1, 2, "d-")),
                            5));
                }
                served[0] = syncs.size();
            }, 0, 50, TimeUnit.MILLISECONDS);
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
