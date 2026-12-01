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
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frames;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.payloads;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.syncRequests;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 (F7): um líder com fronteira 0 no tópico (8.15, ou 8.16 sem a semente) responde a busca de um
 * seguidor que tem o tópico com {@code needSnapshot} e {@code leaderHighWatermark == 0}. O seguidor fica em
 * "hold": não pede {@code SYNC_REQUEST} (o snapshot só poderia ter rótulo 0, que não se instala sobre tópico
 * local), não arma bootstrap, espaça as buscas pelo backoff de recusa e loga o marcador com limite de taxa.
 */
class EmptyLeaderHoldTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeId LOCAL = NodeId.of("aaa-follower");
    private static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final long LEADER_EPOCH = 7L;
    private static final String HOLD_MARKER = "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader=" + LEADER
            + " local=8 action=hold reason=needSnapshot";

    private Path tempDir;
    private ScheduledExecutorService scheduler;
    private long savedCooldown;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("empty-leader-hold");
        scheduler = Executors.newScheduledThreadPool(3);
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        // Cooldown curto: se houvesse laço de SYNC, ele apareceria várias vezes na janela do teste.
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 200L;
    }

    @AfterEach
    void tearDown() {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        scheduler.shutdownNow();
    }

    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void needSnapshotDeLider815ComFronteiraZeroNaoGeraLacoDeSync() throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            int fetchesBefore = f.transport.sentOfType(MessageType.RELAY_STREAM_FETCH).size();
            ScheduledFuture<?> leader = f.startEmptyLeader();
            try {
                Thread.sleep(30_000);
            } finally {
                leader.cancel(true);
            }
            assertEquals(0, syncRequests(f.transport, TOPIC), "nenhum SYNC_REQUEST em 30 s contra o líder vazio");
            assertTrue(f.answered.get() > 0, "o líder vazio respondeu às buscas");
            assertFalse(status(f.manager, TOPIC).relayPendingBootstrap(), "o hold não arma bootstrap");
            assertEquals(0, f.handler.resets.get(), "o tópico local não é resetado");
            assertEquals(8L, frontier(f.manager, TOPIC), "a fronteira local fica");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries, "o conteúdo local fica");
            assertTrue(f.manager.isLeadershipEligible(), "em hold o nó segue elegível e anunciando");
            int fetches = f.transport.sentOfType(MessageType.RELAY_STREAM_FETCH).size() - fetchesBefore;
            // Sem backoff o laço de busca rodaria a cada 50 ms (~600 em 30 s); com ele, cerca de 1 por segundo.
            assertTrue(fetches > 0 && fetches <= 100, "buscas espaçadas pelo backoff de recusa: " + fetches);
            assertTrue(log.contains(Level.SEVERE, HOLD_MARKER), "o hold loga o marcador");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void marcadorELimitadoPorTaxa() throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            ScheduledFuture<?> leader = f.startEmptyLeader();
            try {
                awaitCondition(() -> f.answered.get() >= 4, 15_000, "o líder vazio deve responder várias buscas");
            } finally {
                leader.cancel(true);
            }
            assertEquals(1, log.count(Level.SEVERE, HOLD_MARKER),
                    "várias respostas em menos de 10 s geram um marcador só");
        }
    }

    /** Seguidor com o tópico aplicado (1..8), diante de um líder sem o tópico. */
    private final class Follower implements AutoCloseable {
        final ScriptedTransport transport;
        final ClusterCoordinator coordinator;
        final ReplicationManager manager;
        final ListHandler handler = new ListHandler();
        final AtomicInteger answered = new AtomicInteger();
        private final AtomicInteger servedFetches = new AtomicInteger();
        private final AtomicInteger servedSyncs = new AtomicInteger();

        Follower() {
            transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1),
                    List.of(new NodeInfo(LEADER, "127.0.0.1", 2)));
            coordinator = new ClusterCoordinator(transport,
                    ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(60),
                            Duration.ofSeconds(60), 2, null),
                    scheduler);
            manager = new ReplicationManager(transport, coordinator,
                    ReplicationConfig.builder(1)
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

        void adoptLeaderAndApply() throws InterruptedException {
            awaitCondition(() -> {
                transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                        HeartbeatPayload.now(8L, LEADER_EPOCH, true, Map.of(TOPIC, 8L))));
                return LEADER.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "o seguidor deve adotar o líder");
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                    new RelayStreamBatchPayload(TOPIC, 1L, frames(TOPIC, LEADER_EPOCH, LEADER, 1, 8, "t-"), 8L, 1L,
                            false)));
            awaitCondition(() -> frontier(manager, TOPIC) == 8L, 10_000, "o seguidor deve aplicar 1..8");
            servedFetches.set(transport.sentOfType(MessageType.RELAY_STREAM_FETCH).size());
        }

        /**
         * Passa a responder como o líder 8.15 sem o tópico (fronteira 0, op-log vazio, já produziu em outro
         * tópico): toda busca com {@code from - 1 > 0} recebe {@code needSnapshot} com {@code hwm = 0}, e todo
         * {@code SYNC_REQUEST} recebe um snapshot de rótulo 0.
         */
        ScheduledFuture<?> startEmptyLeader() {
            // Um heartbeat com outro tópico mantém o vetor anunciado: o líder é 8.8.0+ para o seguidor.
            transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                    HeartbeatPayload.now(3L, LEADER_EPOCH, true, Map.of("map:other", 3L))));
            return scheduler.scheduleWithFixedDelay(() -> {
                List<ClusterMessage> fetches = transport.sentOfType(MessageType.RELAY_STREAM_FETCH);
                for (int i = servedFetches.get(); i < fetches.size(); i++) {
                    RelayStreamFetchPayload fetch = fetches.get(i).payload(RelayStreamFetchPayload.class);
                    long from = Math.max(1L, fetch.fromSequence());
                    boolean ahead = from - 1L > 0L;
                    transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                            new RelayStreamBatchPayload(fetch.topic(), from, List.of(), 0L, -1L, ahead)));
                    answered.incrementAndGet();
                }
                servedFetches.set(fetches.size());
                List<ClusterMessage> syncs = transport.sentOfType(MessageType.SYNC_REQUEST);
                for (int i = servedSyncs.get(); i < syncs.size(); i++) {
                    ClusterMessage request = syncs.get(i);
                    SyncRequestPayload sync = request.payload(SyncRequestPayload.class);
                    transport.deliver(new ClusterMessage(null, request.messageId(), MessageType.SYNC_RESPONSE,
                            request.qualifier(), LEADER, LOCAL, new SyncResponsePayload(sync.topic(), 0L, List.of()),
                            5));
                }
                servedSyncs.set(syncs.size());
            }, 0, 20, TimeUnit.MILLISECONDS);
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
