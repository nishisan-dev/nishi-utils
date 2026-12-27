/*
 *  Copyright (C) 2020-2025 Lucas Nishimura <lucas.nishimura at gmail.com>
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
import dev.nishisan.utils.ngrid.common.HandbackCompletePayload;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HandbackRequestPayload;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.syncRequests;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Nó real (coordenador e replicação) sobre transporte em memória, na ordem de subida de produção, com dois tópicos
 * que já têm {@link #APPLIED} operações. O teste faz o papel dos outros nós.
 */
final class LeaderTermTestNode implements AutoCloseable {

    static final String ORDERS = "map:orders";
    static final String EVENTS = "queue:events";
    static final NodeId LOCAL = NodeId.of("mmm-local");
    /** Maior afinidade que o nó local: numa disputa de dois líderes, vence. */
    static final NodeId RIVAL = NodeId.of("aaa-rival");
    /** Posição dos dois tópicos antes do teste, acima do que o rival anuncia: o nó retém até ceder. */
    static final long APPLIED = 10_000L;
    private static final long RIVAL_WATERMARK = 900L;
    private static final int LOCAL_PRIORITY = 50;

    final AtomicReference<Runnable> beforeManagerOnDemotion = new AtomicReference<>();
    final AtomicReference<CountDownLatch> applyGate = new AtomicReference<>();
    final AtomicBoolean failEncoding = new AtomicBoolean();
    final ScriptedTransport transport =
            new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), LOCAL_PRIORITY), List.of());
    final ClusterCoordinator coordinator;
    final ReplicationManager manager;

    LeaderTermTestNode(Path dataDir, ScheduledExecutorService scheduler, boolean leaderLocalApply) throws IOException {
        this(dataDir, scheduler, leaderLocalApply, false);
    }

    LeaderTermTestNode(Path dataDir, ScheduledExecutorService scheduler, boolean leaderLocalApply, boolean handbackMode)
            throws IOException {
        this(dataDir, scheduler, leaderLocalApply, handbackMode, 512);
    }

    LeaderTermTestNode(Path dataDir, ScheduledExecutorService scheduler, boolean leaderLocalApply, boolean handbackMode,
            int fetchBatch) throws IOException {
        TopicHoldTestSupport.writeSequenceState(dataDir, Map.of(ORDERS, APPLIED, EVENTS, APPLIED));
        // Heartbeat de 30 s: um par só some quando o teste manda.
        coordinator = new ClusterCoordinator(transport, ClusterCoordinatorConfig.of(Duration.ofMillis(100),
                Duration.ofSeconds(30), Duration.ofSeconds(60), 1, null).withPairMode(true), scheduler);
        coordinator.addLeadershipListener(newLeader -> {
            Runnable action = beforeManagerOnDemotion.get();
            if (action != null && !LOCAL.equals(newLeader)) {
                action.run();
            }
        });
        manager = new ReplicationManager(transport, coordinator, ReplicationConfig.builder(1)
                .strictConsistency(false)
                .leaderLocalApply(leaderLocalApply)
                .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                .operationTimeout(Duration.ofSeconds(30))
                .affinityHandbackMode(handbackMode)
                .relayStreamFetchBatch(fetchBatch)
                .handoverRequestTimeout(Duration.ofSeconds(20))
                .handoverSnapshotTimeout(Duration.ofSeconds(20))
                .dataDirectory(dataDir)
                .build());
        ReplicationHandler handler = new TopicHandler();
        manager.registerHandler(ORDERS, handler);
        manager.registerHandler(EVENTS, handler);
        manager.start();
        coordinator.start();
    }

    CompletableFuture<ReplicationResult> replicate(String topic) {
        return manager.replicate(topic, "v".getBytes(StandardCharsets.UTF_8));
    }

    /** Escreve e espera cada confirmação, depois que o portão da promoção abre. */
    void write(String topic, int operations) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        for (int written = 0; written < operations; ) {
            try {
                replicate(topic).get(10, TimeUnit.SECONDS);
                written++;
            } catch (LeaderSyncingException e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(20);
            }
        }
    }

    /**
     * Uma escrita que já passou pela checagem de admissão e só agora é numerada, como a que perde a corrida com o
     * congelamento. {@code onConfirmed} roda no instante da confirmação, na thread que confirma.
     */
    CompletableFuture<ReplicationResult> emitAdmittedWrite(String topic, TestStep onConfirmed) throws Exception {
        Class<?> type = Class.forName(ReplicationManager.class.getName() + "$PendingOperation");
        Constructor<?> constructor = type.getDeclaredConstructor(UUID.class, String.class, Object.class, long.class,
                int.class);
        constructor.setAccessible(true);
        Object operation = constructor.newInstance(UUID.randomUUID(), topic, "v".getBytes(StandardCharsets.UTF_8),
                coordinator.getLeaderEpoch(), 1);
        invoke(operation, "ack", NodeId.class, LOCAL);
        Method future = type.getDeclaredMethod("future");
        future.setAccessible(true);
        @SuppressWarnings("unchecked")
        CompletableFuture<ReplicationResult> confirmed = ((CompletableFuture<ReplicationResult>) future
                .invoke(operation)).thenApply(result -> {
                    try {
                        onConfirmed.run();
                        return result;
                    } catch (Exception e) {
                        throw new CompletionException(e);
                    }
                });
        invoke(manager, "replicateToFollowers", type, operation);
        return confirmed;
    }

    private static void invoke(Object target, String method, Class<?> parameterType, Object argument) throws Exception {
        Method declared = target.getClass().getDeclaredMethod(method, parameterType);
        declared.setAccessible(true);
        declared.invoke(target, argument);
    }

    /** Um passo de teste que pode falhar. */
    @FunctionalInterface
    interface TestStep {
        void run() throws Exception;
    }

    void awaitLeadership() throws InterruptedException {
        awaitCondition(coordinator::isLeader, 20_000, "o nó não assumiu a liderança no prazo");
    }

    void connectRival() {
        connect(RIVAL, 100);
    }

    void connect(NodeId peer, int priority) {
        transport.connect(new NodeInfo(peer, "127.0.0.1", 2, Set.of(), priority));
    }

    /** O rival de maior afinidade se afirma líder a cada heartbeat, até o nó ceder. */
    void yieldToRival(long rivalEpoch) throws InterruptedException {
        connectRival();
        awaitCondition(() -> {
            if (coordinator.isLeader()) {
                leaderHeartbeat(RIVAL, RIVAL_WATERMARK, rivalEpoch);
            }
            return !coordinator.isLeader();
        }, 20_000, "o nó não cedeu ao rival no prazo");
        assertEquals(RIVAL, leader());
    }

    /** O rival some: o nó volta a liderar com o que tem. */
    void loseRivalAndLeadAgain() throws InterruptedException {
        coordinator.onPeerLeft(RIVAL);
        awaitLeadership();
    }

    NodeId leader() {
        return coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
    }

    /** O nó passa a seguir {@code peer}, que já se afirma líder, sem ceder por dois líderes. */
    void follow(NodeId peer) {
        follow(peer, RIVAL_WATERMARK);
    }

    /** O mesmo, com um líder que anuncia a posição total {@code watermark}. */
    void follow(NodeId peer, long watermark) {
        leaderHeartbeat(peer, watermark, 0L);
        coordinator.acceptHandbackWinner(peer, coordinator.getLeaderEpoch() + 1);
        assertEquals(peer, leader());
    }

    void leaderHeartbeat(NodeId peer, long watermark, long epoch) {
        heartbeat(peer, watermark, epoch, true);
    }

    void followerHeartbeat(NodeId peer, long watermark) {
        heartbeat(peer, watermark, 0L, false);
    }

    private void heartbeat(NodeId peer, long watermark, long epoch, boolean leader) {
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", peer, null,
                HeartbeatPayload.now(watermark, epoch, leader)));
    }

    /** O seguidor pede o stream a partir de {@code from}; devolve quantas operações este nó lhe mandou. */
    int fetch(NodeId follower, String topic, long from, int maxBatch) {
        int alreadySent = transport.sentOfType(MessageType.RELAY_STREAM_BATCH).size();
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_FETCH, "stream", follower, LOCAL,
                new RelayStreamFetchPayload(topic, from, maxBatch)));
        List<ClusterMessage> sent = transport.sentOfType(MessageType.RELAY_STREAM_BATCH);
        assertEquals(alreadySent + 1, sent.size(), "todo pedido de stream tem resposta");
        return sent.get(sent.size() - 1).payload(RelayStreamBatchPayload.class).frames().size();
    }

    /** O líder {@code source} manda pelo stream as operações {@code first..last}, que são dele. */
    void stream(NodeId source, String topic, int first, int last) {
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", source, LOCAL,
                new RelayStreamBatchPayload(topic, first,
                        TopicHoldTestSupport.frames(topic, 1L, source, first, last, "r"), last, 1L, false)));
        assertEquals(last, manager.getRelayStreamCursor(topic), "as operações do líder deveriam ter entrado");
    }

    /** O nó pede a cópia do tópico a {@code source} e a instala, por estar abaixo da janela retida. */
    void installCopyBecauseBehind(NodeId source, String topic, long label) throws InterruptedException {
        int alreadyRequested = syncRequests(transport, topic);
        // Repetido como numa busca real: entre duas cópias do mesmo tópico há um intervalo mínimo.
        awaitCondition(() -> {
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", source, LOCAL,
                    new RelayStreamBatchPayload(topic, manager.getRelayStreamCursor(topic) + 1L, List.of(), label,
                            label - 1L, true)));
            return syncRequests(transport, topic) > alreadyRequested;
        }, 30_000, "o nó deveria pedir a cópia de " + topic);
        serveSnapshot(source, topic, alreadyRequested + 1, label);
    }

    /** Responde o {@code n}-ésimo pedido de cópia do tópico e espera a instalação terminar. */
    void serveSnapshot(NodeId source, String topic, int n, long label) throws InterruptedException {
        TopicHoldTestSupport.serveSyncRequest(transport, source, topic, n, label, new byte[0]);
        awaitCondition(() -> frontier(manager, topic) >= label && !status(manager, topic).syncing(), 10_000,
                "a cópia de " + topic + " não terminou de instalar");
    }

    /** Um seguidor pede a cópia que este nó serve, sem ainda retomar o stream. */
    void serveCopyTo(NodeId follower, String topic) {
        int alreadyServed = transport.sentOfType(MessageType.SYNC_RESPONSE).size();
        transport.deliver(ClusterMessage.request(MessageType.SYNC_REQUEST, "sync", follower, LOCAL,
                new SyncRequestPayload(topic, 0)));
        assertEquals(alreadyServed + 1, transport.sentOfType(MessageType.SYNC_RESPONSE).size());
    }

    /** O nó, de volta como seguidor preferido, pede a devolução e recebe o GRANT de {@code interim}. */
    void beGrantedHandback(NodeId interim, Map<String, Long> frozen) throws InterruptedException {
        long total = frozen.values().stream().mapToLong(Long::longValue).sum();
        awaitCondition(() -> {
            leaderHeartbeat(interim, total, coordinator.getLeaderEpoch());
            return !transport.sentOfType(MessageType.HANDBACK_REQUEST).isEmpty();
        }, 20_000, "o nó deveria pedir a devolução");
        transport.deliver(ClusterMessage.request(MessageType.HANDBACK_GRANT, "handback", interim, LOCAL,
                new HandbackGrantPayload(ORDERS, total, coordinator.getLeaderEpoch(), frozen)));
    }

    /** {@code candidate}, preferido, pede a devolução, instala a cópia que este nó serve e assume. */
    void handBackTo(NodeId candidate) throws Exception {
        handBackTo(candidate, () -> { });
    }

    /** Como {@link #handBackTo(NodeId)}, com uma ação entre as cópias servidas e a posse do candidato. */
    void handBackTo(NodeId candidate, TestStep beforeCutover) throws Exception {
        transport.deliver(ClusterMessage.request(MessageType.HANDBACK_REQUEST, "handback", candidate, LOCAL,
                new HandbackRequestPayload(candidate, APPLIED, coordinator.getLeaderEpoch())));
        awaitCondition(() -> !transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), 10_000,
                "o nó deveria conceder a devolução");
        HandbackGrantPayload grant = transport.sentOfType(MessageType.HANDBACK_GRANT).get(0)
                .payload(HandbackGrantPayload.class);
        for (String topic : grant.frozenByTopic().keySet()) {
            serveCopyTo(candidate, topic);
        }
        beforeCutover.run();
        transport.deliver(ClusterMessage.request(MessageType.HANDBACK_COMPLETE, "handback", candidate, LOCAL,
                new HandbackCompletePayload(grant.frozenWatermark(), coordinator.getLeaderEpoch() + 1,
                        grant.frozenByTopic())));
        assertEquals(candidate, leader());
    }

    @Override
    public void close() throws Exception {
        manager.close();
        coordinator.close();
    }

    /** Handler sem estado: o que importa aqui é a numeração. */
    private final class TopicHandler implements ReplicationHandler {
        @Override
        public void apply(UUID operationId, Object payload) throws Exception {
            CountDownLatch gate = applyGate.get();
            if (gate != null) {
                gate.await();
            }
        }

        @Override
        public byte[] encodePayload(Object payload) {
            if (failEncoding.get()) {
                throw new IllegalStateException("falha de codificação pedida pelo teste");
            }
            return (byte[]) payload;
        }

        @Override
        public SnapshotChunk getSnapshotChunk(int chunkIndex) {
            return new SnapshotChunk(new byte[0], false);
        }
    }
}
