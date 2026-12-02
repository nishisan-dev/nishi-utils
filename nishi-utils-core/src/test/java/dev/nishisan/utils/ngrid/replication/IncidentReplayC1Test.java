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
import java.util.logging.Level;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frames;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.payloads;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.syncRequests;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.writeSequenceState;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — replay reduzido do incidente de perda de tópico inteiro, só com a C1 mínima (F1 e F7).
 *
 * <p>Não há arnês de barramento com coordenador e {@link ReplicationManager} reais para quatro nós. O replay
 * roda no nível que existe: o nó observado é real (coordenador e {@link ReplicationManager}) sobre
 * {@link ScriptedTransport}, e os pares são roteirizados (batimentos, respostas de busca, de snapshot e de
 * handback). Papéis: B é a incumbente interina (maior afinidade entre os vivos), D nunca recebeu o tópico T
 * e passa a liderar com fronteira 0 nele, depois de ter produzido em U.
 *
 * <ul>
 *   <li>Caminho de C: tem T inteiro, assume quando B some, cede (D10c) a um batimento de B que fica surda,
 *   segue D e pede o snapshot de T a ela. Antes da correção instalava o rótulo 0 e perdia T.</li>
 *   <li>Caminho de A: candidata do handback, instala T de B no rótulo 8, U nunca chega, B some e D lidera. D
 *   acusa A de estar à frente em T ({@code needSnapshot} com fronteira 0). Antes da correção A armava o
 *   bootstrap, pedia o snapshot de T a D e instalava o rótulo 0.</li>
 * </ul>
 */
class IncidentReplayC1Test {

    private static final String T = "map:catalog";
    private static final String U = "map:nodes";
    private static final NodeId A = NodeId.of("node-a");
    private static final NodeId B = NodeId.of("node-b");
    private static final NodeId C = NodeId.of("node-c");
    private static final NodeId D = NodeId.of("node-d");
    private static final long B_EPOCH = 5L;
    private static final long D_EPOCH = 50L;
    private static final List<String> T_CONTENT = payloads(1, 8, "t-");
    private static final List<String> U_CONTENT = payloads(1, 3, "u-");

    private Path tempDir;
    private ScheduledExecutorService scheduler;
    private long savedCooldown;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("incident-replay-c1");
        scheduler = Executors.newScheduledThreadPool(4);
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 200L;
    }

    @AfterEach
    void tearDown() {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        scheduler.shutdownNow();
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void noQueCedeuPorYieldMantemOTopicoQueOLiderNovoNaoTem() throws Exception {
        try (LogCapture log = LogCapture.attach();
             World w = new World(new NodeInfo(C, "127.0.0.1", 3, Set.of(), 50), false)) {
            // 1. B lidera e serve T (8) e U (3); C aplica tudo.
            w.awaitLeader(B);
            awaitCondition(() -> frontier(w.manager, T) == 8L && frontier(w.manager, U) == 3L, 15_000,
                    "C deve aplicar T e U de B");
            assertEquals(T_CONTENT, w.handlers.get(T).entries);

            // 2. B some: C assume (D anuncia menos estado e afinidade menor).
            w.bHeartbeats = false;
            w.bServes = false;
            awaitCondition(w.coordinator::isLeader, 15_000, "C deve assumir quando B some");

            // 3. Batimentos velhos de B (estado abaixo do de C) afirmando liderança chegam, mas B segue surda:
            // C cede (D10c) e arma tudo.
            w.bStale = true;
            w.bHeartbeats = true;
            awaitCondition(() -> !w.coordinator.isLeader() && status(w.manager, T).relayPendingBootstrap(), 15_000,
                    "C deve ceder a B e armar o bootstrap dos tópicos");

            // 4. B volta a sumir e D, que nunca teve T, passa a liderar.
            w.bHeartbeats = false;
            w.dLeads = true;
            w.awaitLeader(D);

            // 5. C pede T a D (rótulo 0) e U (rótulo 3).
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + T)
                            || w.handlers.get(T).resets.get() > 0, 60_000,
                    "C deve receber o snapshot de T de D");
            awaitCondition(() -> log.contains(Level.SEVERE, "action=keep-local reason=YIELD labelZeroAnswers=3")
                            || w.handlers.get(T).resets.get() > 0, 15_000,
                    "três rótulos 0 de D decidem T");

            assertEquals(0, w.handlers.get(T).resets.get(), "T não é substituído pelo snapshot vazio de D");
            assertEquals(T_CONTENT, w.handlers.get(T).entries, "o conteúdo de T fica em C");
            assertEquals(8L, frontier(w.manager, T), "a fronteira de T continua 8");
            assertFalse(log.contains(Level.INFO, "Starting sync for " + T + " at sequence 0"),
                    "nenhuma instalação de T com rótulo menor que a fronteira inicial");
            assertTrue(log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + T + " leader=" + D
                    + " local=8 action=keep-local reason=YIELD labelZeroAnswers=3"));
            // U instalou de D e T foi mantido: não resta bootstrap do yield, e a marca do yield sai junto. (Aqui C
            // ainda reassume logo depois e a promoção também zera a marca; o desarme isolado é provado em
            // LabelZeroInstallGuardTest.tresRotulosZeroDoYieldEncerramOYieldPendente.)
            awaitCondition(() -> !status(w.manager, U).relayPendingBootstrap(), 30_000, "U instala de D");
            // O cutover tira U dos pendentes antes de concluir a promoção do bootstrap, que zera a marca: espera.
            awaitCondition(() -> !w.manager.isDualLeaderYieldPending(), 10_000,
                    "sem bootstrap pendente, o yield está resolvido");
            int syncs = syncRequests(w.transport, T);
            Thread.sleep(2_000);
            assertEquals(syncs, syncRequests(w.transport, T), "decidido T, nenhum SYNC_REQUEST novo");
        }
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void candidataComHandbackAbortadoMantemOTopicoQueOLiderNovoNaoTem() throws Exception {
        writeSequenceState(tempDir, Map.of(T, 8L, U, 3L));
        try (LogCapture log = LogCapture.attach();
             World w = new World(new NodeInfo(A, "127.0.0.1", 1, Set.of(), 200), true)) {
            // 1. A volta, segue B e pede o handback; B concede com T e U.
            w.awaitLeader(B);
            w.dropSyncResponses.add(U); // U nunca chega a A durante o handback
            awaitCondition(() -> !w.transport.sentOfType(MessageType.HANDBACK_REQUEST).isEmpty(), 15_000,
                    "A deve pedir o handback");
            awaitCondition(() -> w.handlers.get(T).resets.get() == 1 && !status(w.manager, T).relayPendingBootstrap(),
                    15_000, "A deve instalar T de B no rótulo 8");
            assertEquals(T_CONTENT, w.handlers.get(T).entries);
            assertEquals(8L, frontier(w.manager, T));
            assertTrue(status(w.manager, U).relayPendingBootstrap(), "U segue armado (handback)");

            // 2. B some e D, sem T, lidera.
            w.bHeartbeats = false;
            w.bServes = false;
            w.dLeads = true;
            w.awaitLeader(D);

            // 3. A busca T em D a partir de 9; D (já produziu em U) responde needSnapshot com fronteira 0.
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + T)
                            || w.handlers.get(T).resets.get() > 1, 30_000,
                    "A deve receber de D a resposta sobre T");
            Thread.sleep(1_000);

            assertEquals(1, w.handlers.get(T).resets.get(), "T só foi substituído pelo snapshot de B");
            assertEquals(T_CONTENT, w.handlers.get(T).entries, "o conteúdo de T fica em A");
            assertEquals(8L, frontier(w.manager, T), "a fronteira de T continua 8");
            assertFalse(log.contains(Level.INFO, "Starting sync for " + T + " at sequence 0"),
                    "nenhuma instalação de T com rótulo menor que a fronteira inicial");
            assertEquals(1, syncRequests(w.transport, T), "nenhum SYNC_REQUEST de T a D");
            assertTrue(log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + T + " leader=" + D
                    + " local=8 action=hold reason=needSnapshot"));
        }
    }

    /**
     * O nó observado (real) e os pares roteirizados B e D. B serve T e U; D tem só U e, quando lidera, já
     * produziu em U, então acusa de "à frente" quem busca T acima de 0.
     */
    private final class World implements AutoCloseable {
        final ScriptedTransport transport;
        final ClusterCoordinator coordinator;
        final ReplicationManager manager;
        final Map<String, ListHandler> handlers = new LinkedHashMap<>();
        final Set<String> dropSyncResponses = ConcurrentHashMap.newKeySet();
        volatile boolean bHeartbeats = true;
        volatile boolean bServes = true;
        volatile boolean dLeads;
        volatile boolean bStale;
        private final NodeId local;
        private final Map<MessageType, Integer> served = new ConcurrentHashMap<>();

        World(NodeInfo localInfo, boolean handback) {
            local = localInfo.nodeId();
            transport = new ScriptedTransport(localInfo, List.of(
                    new NodeInfo(B, "127.0.0.1", 2, Set.of(), 100),
                    new NodeInfo(D, "127.0.0.1", 4, Set.of(), 10)));
            coordinator = new ClusterCoordinator(transport,
                    ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofMillis(800),
                            Duration.ofSeconds(60), 2, null),
                    scheduler);
            ReplicationConfig.Builder builder = ReplicationConfig.builder(1)
                    .strictConsistency(false)
                    .leaderLocalApply(false)
                    .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                    .operationTimeout(Duration.ofSeconds(5))
                    .dataDirectory(tempDir);
            if (handback) {
                builder.affinityHandbackMode(true)
                        .handoverRequestTimeout(Duration.ofSeconds(20))
                        .handoverSnapshotTimeout(Duration.ofSeconds(3))
                        .handoverCooldown(Duration.ofSeconds(60));
            }
            manager = new ReplicationManager(transport, coordinator, builder.build());
            handlers.put(T, new ListHandler());
            handlers.put(U, new ListHandler());
            handlers.forEach(manager::registerHandler);
            manager.start();
            coordinator.start();
            scheduler.scheduleAtFixedRate(this::heartbeats, 0, 50, TimeUnit.MILLISECONDS);
            scheduler.scheduleWithFixedDelay(this::serve, 0, 20, TimeUnit.MILLISECONDS);
        }

        void awaitLeader(NodeId leader) throws InterruptedException {
            awaitCondition(() -> leader.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null)), 15_000,
                    local + " deve seguir " + leader);
        }

        private void heartbeats() {
            if (bHeartbeats) {
                transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", B, null, bStale
                        ? HeartbeatPayload.now(9L, B_EPOCH, true, Map.of(T, 6L, U, 3L))
                        : HeartbeatPayload.now(11L, B_EPOCH, true, Map.of(T, 8L, U, 3L))));
            }
            transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", D, null,
                    HeartbeatPayload.now(3L, dLeads ? D_EPOCH : B_EPOCH, dLeads, Map.of(U, 3L))));
        }

        /** Conteúdo de um tópico no par; vazio quando o par não o tem. */
        private List<String> content(NodeId peer, String topic) {
            if (peer.equals(B)) {
                return T.equals(topic) ? T_CONTENT : U_CONTENT;
            }
            return U.equals(topic) ? U_CONTENT : List.of();
        }

        private boolean answers(NodeId peer) {
            return peer.equals(D) || (peer.equals(B) && bServes);
        }

        private void serve() {
            for (ClusterMessage m : pending(MessageType.RELAY_STREAM_FETCH)) {
                if (!answers(m.destination())) {
                    continue;
                }
                RelayStreamFetchPayload fetch = m.payload(RelayStreamFetchPayload.class);
                List<String> content = content(m.destination(), fetch.topic());
                long from = Math.max(1L, fetch.fromSequence());
                long hwm = content.size();
                RelayStreamBatchPayload batch;
                if (from <= hwm) {
                    batch = new RelayStreamBatchPayload(fetch.topic(), from,
                            frames(fetch.topic(), B_EPOCH, B, (int) from, (int) hwm, prefix(fetch.topic())), hwm, 1L,
                            false);
                } else {
                    // Líder que já produziu no mandato: from - 1 > hwm é seguidor à frente (needSnapshot).
                    boolean ahead = m.destination().equals(D) && dLeads && from - 1L > hwm;
                    batch = new RelayStreamBatchPayload(fetch.topic(), from, List.of(), hwm, hwm > 0 ? 1L : -1L, ahead);
                }
                transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", m.destination(),
                        local, batch));
            }
            for (ClusterMessage m : pending(MessageType.SYNC_REQUEST)) {
                SyncRequestPayload sync = m.payload(SyncRequestPayload.class);
                if (!answers(m.destination()) || sync.chunkIndex() != 0
                        || (m.destination().equals(B) && dropSyncResponses.contains(sync.topic()))) {
                    continue;
                }
                List<String> content = content(m.destination(), sync.topic());
                transport.deliver(new ClusterMessage(null, m.messageId(), MessageType.SYNC_RESPONSE, m.qualifier(),
                        m.destination(), local, new SyncResponsePayload(sync.topic(), content.size(), List.copyOf(content)),
                        5));
            }
            for (ClusterMessage m : pending(MessageType.HANDBACK_REQUEST)) {
                if (m.destination().equals(B) && bServes) {
                    transport.deliver(ClusterMessage.request(MessageType.HANDBACK_GRANT, "handback", B, local,
                            new HandbackGrantPayload(T, 11L, B_EPOCH, Map.of(T, 8L, U, 3L))));
                }
            }
        }

        private List<ClusterMessage> pending(MessageType type) {
            List<ClusterMessage> all = transport.sentOfType(type);
            int from = served.getOrDefault(type, 0);
            served.put(type, all.size());
            return all.subList(Math.min(from, all.size()), all.size());
        }

        private String prefix(String topic) {
            return T.equals(topic) ? "t-" : "u-";
        }

        @Override
        public void close() {
            scheduler.shutdownNow();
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
