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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frames;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.payloads;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 (B1, sondas P4 e P5 do Refuter): a marca de líder vazio sobrevive a um instante sem líder. O coordenador
 * avisa {@code onLeaderChanged(null)} na perda de quórum e no step-down; se a marca caísse aí, o mesmo líder vazio,
 * readotado logo depois, teria a produção dele ingerida (mistura) ou instalada (descarte do tópico local).
 */
class EmptyLeaderHoldBlipTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeId LOCAL = NodeId.of("aaa-local");
    private static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final long EPOCH = 7L;

    private Path tempDir;
    private ScheduledExecutorService scheduler;
    private long savedCooldown;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("empty-leader-hold-blip");
        scheduler = Executors.newScheduledThreadPool(3);
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 200L;
    }

    @AfterEach
    void tearDown() {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        scheduler.shutdownNow();
    }

    /** P4: marca, instante sem líder, o mesmo líder volta já tendo produzido k > cursor: os quadros não entram. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void semLiderPorUmInstanteNaoReabreAMistura() throws Exception {
        try (Node n = new Node()) {
            n.markThenBlip();
            assertTrue(n.manager.hasEmptyLeaderHold(TOPIC), "a marca sobrevive ao instante sem líder");
            n.deliver(9L, frames(TOPIC, EPOCH, LEADER, 9, 12, "d-"), 12L, false);
            Thread.sleep(1_500);
            assertEquals(payloads(1, 8, "t-"), n.handler.entries, "nenhum quadro do líder vazio entra");
            assertEquals(8L, n.manager.getRelayStreamCursor(TOPIC));
            assertTrue(n.manager.hasEmptyLeaderHold(TOPIC));
        }
    }

    /** P5: idem, o líder volta com 0 < k < cursor ({@code needSnapshot}): o seguidor não instala o T do líder vazio. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void semLiderPorUmInstanteNaoReabreODescarte() throws Exception {
        try (Node n = new Node()) {
            n.markThenBlip();
            n.answerSyncs(4L, payloads(1, 4, "d-"));
            n.deliver(9L, List.of(), 4L, true);
            Thread.sleep(3_000);
            assertEquals(0, n.handler.resets.get(), "o T local não é substituído pelo do líder vazio");
            assertEquals(payloads(1, 8, "t-"), n.handler.entries);
            assertEquals(8L, frontier(n.manager, TOPIC));
        }
    }

    /** Seguidor real com transporte roteirizado e batimentos do líder que podem parar (perda de quórum). */
    private final class Node implements AutoCloseable {
        final ScriptedTransport transport;
        final ClusterCoordinator coordinator;
        final ReplicationManager manager;
        final ListHandler handler = new ListHandler();
        volatile boolean heartbeats = true;
        volatile Map<String, Long> vector = Map.of(TOPIC, 8L);

        Node() {
            transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1),
                    List.of(new NodeInfo(LEADER, "127.0.0.1", 2)));
            coordinator = new ClusterCoordinator(transport,
                    ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofMillis(800),
                            Duration.ofSeconds(60), 2, null), scheduler);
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
            scheduler.scheduleAtFixedRate(() -> {
                if (heartbeats) {
                    transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                            HeartbeatPayload.now(10L, EPOCH, true, vector)));
                }
            }, 0, 50, TimeUnit.MILLISECONDS);
        }

        NodeId leader() {
            return coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
        }

        /** Aplica 1..8, põe a marca contra o líder vazio e provoca um instante sem líder; o mesmo líder volta. */
        void markThenBlip() throws InterruptedException {
            awaitCondition(() -> LEADER.equals(leader()), 10_000, "adota o líder");
            deliver(1L, frames(TOPIC, EPOCH, LEADER, 1, 8, "t-"), 8L, false);
            awaitCondition(() -> frontier(manager, TOPIC) == 8L, 10_000, "aplica 1..8");
            vector = Map.of("map:other", 3L);
            deliver(9L, List.of(), 0L, true);
            awaitCondition(() -> manager.hasEmptyLeaderHold(TOPIC), 10_000, "marca contra o líder vazio");
            heartbeats = false;
            awaitCondition(() -> leader() == null, 10_000, "instante sem líder (quórum perdido)");
            heartbeats = true;
            awaitCondition(() -> LEADER.equals(leader()), 10_000, "o mesmo líder volta");
        }

        void deliver(long from, List<byte[]> frames, long hwm, boolean needSnapshot) {
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                    new RelayStreamBatchPayload(TOPIC, from, frames, hwm, 1L, needSnapshot)));
        }

        /** Responde todo {@code SYNC_REQUEST} chunk 0 com o rótulo e os dados dados. */
        void answerSyncs(long label, Object data) {
            int[] served = {0};
            scheduler.scheduleWithFixedDelay(() -> {
                List<ClusterMessage> syncs = transport.sentOfType(MessageType.SYNC_REQUEST);
                for (int i = served[0]; i < syncs.size(); i++) {
                    ClusterMessage m = syncs.get(i);
                    if (m.payload(SyncRequestPayload.class).chunkIndex() != 0) {
                        continue;
                    }
                    transport.deliver(new ClusterMessage(null, m.messageId(), MessageType.SYNC_RESPONSE, m.qualifier(),
                            LEADER, LOCAL, new SyncResponsePayload(TOPIC, label, data), 5));
                }
                served[0] = syncs.size();
            }, 0, 20, TimeUnit.MILLISECONDS);
        }

        @Override
        public void close() {
            heartbeats = false;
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
