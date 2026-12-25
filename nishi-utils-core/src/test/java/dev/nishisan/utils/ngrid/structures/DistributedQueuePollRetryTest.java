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
package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.queue.DistributedOffsetStore;
import dev.nishisan.utils.ngrid.queue.QueueClusterService;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Repetição automática das chamadas de um seguidor ao líder. Um poll que executou já avançou o grupo: repetir sem
 * certeza de que ele não executou pula mais um item. Cada caso vale para {@code poll()} ({@code false}) e para
 * {@code openConsumer().poll()} ({@code true}).
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class DistributedQueuePollRetryTest {

    private static final NodeId FOLLOWER = NodeId.of("aaa-follower");
    private static final NodeId LEADER = NodeId.of("zzz-leader");

    @TempDir
    Path tempDir;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final List<AutoCloseable> resources = new ArrayList<>();

    @AfterEach
    void closeResources() throws Exception {
        for (int i = resources.size() - 1; i >= 0; i--) {
            resources.get(i).close();
        }
        scheduler.shutdownNow();
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void recusaDeQuemNaoEOLiderRepete(boolean group) throws Exception {
        FollowerTransport transport = new FollowerTransport();
        transport.answers.add(refusal("Not the leader"));
        transport.answers.add(item(0, "a"));
        assertEquals(Optional.of("a"), poller(transport, group).get());
        assertEquals(2, transport.requests.size());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void recusaDeLiderSincronizandoRepete(boolean group) throws Exception {
        FollowerTransport transport = new FollowerTransport();
        transport.answers.add(refusal("Leader sync in progress"));
        transport.answers.add(item(0, "a"));
        assertEquals(Optional.of("a"), poller(transport, group).get());
        assertEquals(2, transport.requests.size());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void recusasSeguidasParamNaTerceira(boolean group) throws Exception {
        FollowerTransport transport = new FollowerTransport();
        for (int i = 0; i < 4; i++) {
            transport.answers.add(refusal("Not the leader"));
        }
        assertThrows(IllegalStateException.class, poller(transport, group)::get);
        assertEquals(3, transport.requests.size());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void prazoEstouradoNaoRepete(boolean group) throws Exception {
        assertNotRepeated(group, request -> CompletableFuture.failedFuture(new TimeoutException("prazo simulado")),
                CompletionException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void conexaoPerdidaNaoRepete(boolean group) throws Exception {
        assertNotRepeated(group, request -> CompletableFuture.failedFuture(new IOException("conexão simulada")),
                CompletionException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void erroDoLiderNaoReconhecidoNaoRepete(boolean group) throws Exception {
        assertNotRepeated(group, refusal("Replication operation timed out"), IllegalStateException.class);
    }

    /** Um líder 8.15 deposto no meio do poll responde o mesmo texto, mas só depois de 3 s. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void recusaDemoradaDeLiderAntigoNaoRepete(boolean group) throws Exception {
        assertNotRepeated(group, request -> {
            sleep(2_200);
            return refusal("Not the leader").apply(request);
        }, IllegalStateException.class);
    }

    @Test
    void offerEPeekContinuamRepetindo() throws Exception {
        FollowerTransport transport = new FollowerTransport();
        DistributedQueue<String> queue = follower(transport);
        Function<ClusterMessage, CompletableFuture<ClusterMessage>> lost = request -> CompletableFuture
                .failedFuture(new TimeoutException("prazo simulado"));
        transport.answers.addAll(List.of(lost, lost, success(Boolean.TRUE)));
        queue.offer("a");
        assertEquals(3, transport.requests.size());
        transport.requests.clear();
        transport.answers.addAll(List.of(lost, lost, success(SerializableOptional.of("a"))));
        assertEquals(Optional.of("a"), queue.peek());
        assertEquals(3, transport.requests.size());
    }

    /**
     * O líder perde a liderança com o poll em andamento, e a gravação do offset é recusada com "Not the leader". O
     * chamador não pode receber esse texto, que para ele quer dizer que nada executou. A demora sustenta o limite
     * usado contra líderes 8.15.
     */
    @Test
    void recusaVindaDeDentroDoPollNaoSaiComoRecusaDoLider() throws Exception {
        FollowerTransport deposed = new FollowerTransport();
        ClusterCoordinator deposedView = followerCoordinator(deposed);
        ReplicationManager replication = new ReplicationManager() {
            @Override
            public Duration operationTimeout() {
                return Duration.ofSeconds(2);
            }
        };
        DistributedMap<String, Long> offsets = new DistributedMap<>(deposed, deposedView,
                new MapClusterService<>(replication, "map:offsets", null), "offsets");
        for (int i = 0; i < 10; i++) {
            deposed.answers.add(refusal("Not the leader"));
        }
        LeaderTransport transport = new LeaderTransport();
        ClusterCoordinator coordinator = new ClusterCoordinator(transport, ClusterCoordinatorConfig.defaults(),
                scheduler);
        resources.add(coordinator);
        coordinator.start();
        QueueClusterService<String> service = new QueueClusterService<>(tempDir, "q", replication, timeBased(), 1,
                new DistributedOffsetStore(offsets, "q"));
        DistributedQueue<String> queue = new DistributedQueue<>(transport, coordinator, service, "q");
        resources.add(queue);
        service.queue().offer("a");

        long start = System.nanoTime();
        queue.onMessage(ClusterMessage.request(MessageType.CLIENT_REQUEST, "queue.poll:q", FOLLOWER, LEADER,
                new ClientRequestPayload(UUID.randomUUID(), "queue.poll:q",
                        new QueueReadRequestPayload("group:c", 0L))));
        long elapsed = System.nanoTime() - start;

        ClientResponsePayload response = transport.sent.getLast().payload(ClientResponsePayload.class);
        assertFalse(response.success());
        assertNotEquals("Not the leader", response.error());
        assertTrue(response.error().startsWith("Leadership lost"), response.error());
        assertTrue(elapsed >= TimeUnit.MILLISECONDS.toNanos(2_900), "demorou " + elapsed + " ns");
    }

    private void assertNotRepeated(boolean group, Function<ClusterMessage, CompletableFuture<ClusterMessage>> answer,
            Class<? extends Exception> expected) throws Exception {
        FollowerTransport transport = new FollowerTransport();
        transport.answers.add(answer);
        transport.answers.add(item(1, "b"));
        assertThrows(expected, poller(transport, group)::get);
        assertEquals(1, transport.requests.size(), "o segundo pedido consumiria o item seguinte");
    }

    private Supplier<Optional<String>> poller(FollowerTransport transport, boolean group) throws Exception {
        DistributedQueue<String> queue = follower(transport);
        return group ? queue.openConsumer("group", "c")::poll : queue::poll;
    }

    private DistributedQueue<String> follower(FollowerTransport transport) throws Exception {
        ClusterCoordinator coordinator = followerCoordinator(transport);
        QueueClusterService<String> service = new QueueClusterService<>(tempDir, "q", new ReplicationManager() {
        }, timeBased());
        DistributedQueue<String> queue = new DistributedQueue<>(transport, coordinator, service, "q");
        resources.add(queue);
        return queue;
    }

    /** Coordenador que segue {@link #LEADER}, anunciado por heartbeat. */
    private ClusterCoordinator followerCoordinator(FollowerTransport transport) throws Exception {
        ClusterCoordinator coordinator = new ClusterCoordinator(transport, ClusterCoordinatorConfig.of(
                Duration.ofMillis(100), Duration.ofSeconds(60), Duration.ofSeconds(60), 2, null), scheduler);
        resources.add(coordinator);
        coordinator.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!LEADER.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null))) {
            assertTrue(System.nanoTime() < deadline, "o seguidor deve adotar o líder");
            coordinator.onMessage(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                    HeartbeatPayload.now(10L, 7L, true)));
            Thread.sleep(20);
        }
        return coordinator;
    }

    private static NQueue.Options timeBased() {
        return NQueue.Options.defaults().withFsync(false)
                .withRetentionPolicy(NQueue.Options.RetentionPolicy.TIME_BASED)
                .withRetentionTime(Duration.ofHours(1));
    }

    private static Function<ClusterMessage, CompletableFuture<ClusterMessage>> item(long offset, String value) {
        return success(SerializableOptional.of(new QueueClusterService.QueueRecord<>(offset, value)));
    }

    private static Function<ClusterMessage, CompletableFuture<ClusterMessage>> success(Object body) {
        return request -> answer(request, true, body, null);
    }

    private static Function<ClusterMessage, CompletableFuture<ClusterMessage>> refusal(String error) {
        return request -> answer(request, false, null, error);
    }

    private static CompletableFuture<ClusterMessage> answer(ClusterMessage request, boolean success, Object body,
            String error) {
        UUID requestId = request.payload(ClientRequestPayload.class).requestId();
        return CompletableFuture.completedFuture(ClusterMessage.response(request,
                new ClientResponsePayload(requestId, success, body, error)));
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    /** Transporte em memória; guarda o que o nó envia. */
    private static class MemoryTransport implements Transport {
        final List<ClusterMessage> sent = new CopyOnWriteArrayList<>();
        private final NodeInfo local;
        private final List<NodeInfo> peers;

        MemoryTransport(NodeInfo local, NodeInfo... others) {
            this.local = local;
            this.peers = new ArrayList<>(List.of(others));
            this.peers.add(local);
        }

        @Override
        public void start() {
        }

        @Override
        public NodeInfo local() {
            return local;
        }

        @Override
        public Collection<NodeInfo> peers() {
            return peers;
        }

        @Override
        public void addListener(TransportListener listener) {
        }

        @Override
        public void removeListener(TransportListener listener) {
        }

        @Override
        public void broadcast(ClusterMessage message) {
        }

        @Override
        public void send(ClusterMessage message) {
            sent.add(message);
        }

        @Override
        public CompletableFuture<ClusterMessage> sendAndAwait(ClusterMessage message) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }

        @Override
        public boolean isConnected(NodeId nodeId) {
            return true;
        }

        @Override
        public boolean isReachable(NodeId nodeId) {
            return true;
        }

        @Override
        public void addPeer(NodeInfo peer) {
        }

        @Override
        public void close() {
        }
    }

    private static final class LeaderTransport extends MemoryTransport {
        LeaderTransport() {
            super(new NodeInfo(LEADER, "127.0.0.1", 0));
        }
    }

    /** Responde a cada pedido com a próxima resposta programada. */
    private static final class FollowerTransport extends MemoryTransport {
        final Deque<Function<ClusterMessage, CompletableFuture<ClusterMessage>>> answers = new ArrayDeque<>();
        final List<ClusterMessage> requests = new CopyOnWriteArrayList<>();

        FollowerTransport() {
            super(new NodeInfo(FOLLOWER, "127.0.0.1", 1), new NodeInfo(LEADER, "127.0.0.1", 2));
        }

        @Override
        public CompletableFuture<ClusterMessage> sendAndAwait(ClusterMessage message) {
            requests.add(message);
            return answers.remove().apply(message);
        }
    }
}
