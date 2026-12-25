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
package dev.nishisan.utils.ngrid.queue;

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.replication.ReplicationConfig;
import dev.nishisan.utils.ngrid.replication.ReplicationHandler;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.structures.DistributedMap;
import dev.nishisan.utils.ngrid.structures.DistributedQueue;
import dev.nishisan.utils.queue.NQueue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Fila distribuída num nó só, com replicação e mapa de offsets reais, em que o teste controla a aplicação dos
 * offsets e a dos comandos da fila.
 */
final class QueueLeaderHarness implements AutoCloseable {

    /** Envolve a aplicação de um comando replicado; pode atrasar, falhar ou chamar {@code apply} e lançar. */
    interface ApplyHook {
        void around(ThrowingRunnable apply) throws Exception;
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    static final Duration OPERATION_TIMEOUT = Duration.ofSeconds(2);
    private static final String OFFSETS_TOPIC = "map:_ngrid-queue-offsets";

    volatile ApplyHook offsetHook = ThrowingRunnable::run;
    volatile ApplyHook queueHook = ThrowingRunnable::run;
    /** Roda na thread que consulta se este nó lidera, como fazem as leituras e as gravações de offset. */
    volatile Runnable leaderCheckHook = () -> { };

    final QueueClusterService<String> service;
    final DistributedQueue<String> queue;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    final Transport transport = new LocalTransport();
    final ClusterCoordinator coordinator;
    final ReplicationManager replicationManager;

    QueueLeaderHarness(Path dir, NQueue.Options options) throws IOException {
        coordinator = new ClusterCoordinator(transport, ClusterCoordinatorConfig.defaults(), scheduler);
        coordinator.start();
        replicationManager = new ReplicationManager(transport, coordinator, ReplicationConfig.builder(1)
                .operationTimeout(OPERATION_TIMEOUT)
                .dataDirectory(Files.createDirectories(dir.resolve("replication")))
                .build());
        replicationManager.start();
        MapClusterService<String, Long> offsets = new MapClusterService<>(replicationManager, OFFSETS_TOPIC, null);
        replicationManager.registerHandler(OFFSETS_TOPIC, hooked(offsets, true));
        DistributedMap<String, Long> offsetMap = new DistributedMap<>(transport, coordinator, offsets,
                "_ngrid-queue-offsets");
        service = new QueueClusterService<>(Files.createDirectories(dir.resolve("queues")), "q", replicationManager,
                options, 1, new DistributedOffsetStore(offsetMap, "q"));
        replicationManager.registerHandler("queue:q", hooked(service, false));
        queue = new DistributedQueue<>(transport, coordinator, service, "q");
    }

    /** Fila de log, a que os grupos leem. */
    static NQueue.Options timeBased() {
        return NQueue.Options.defaults().withFsync(false)
                .withRetentionPolicy(NQueue.Options.RetentionPolicy.TIME_BASED)
                .withRetentionTime(Duration.ofHours(1));
    }

    private ReplicationHandler hooked(ReplicationHandler target, boolean offsets) {
        return new ReplicationHandler() {
            @Override
            public void apply(UUID operationId, Object payload) throws Exception {
                (offsets ? offsetHook : queueHook).around(() -> target.apply(operationId, payload));
            }

            @Override
            public byte[] encodePayload(Object payload) {
                return target.encodePayload(payload);
            }

            @Override
            public Object decodePayload(byte[] payloadBytes) {
                return target.decodePayload(payloadBytes);
            }
        };
    }

    @Override
    public void close() throws IOException {
        offsetHook = ThrowingRunnable::run;
        queueHook = ThrowingRunnable::run;
        queue.close();
        replicationManager.close();
        coordinator.close();
        transport.close();
        scheduler.shutdownNow();
    }

    private final class LocalTransport implements Transport {
        private final NodeInfo local = new NodeInfo(NodeId.of("leader"), "127.0.0.1", 0);

        @Override
        public void start() {
        }

        @Override
        public NodeInfo local() {
            leaderCheckHook.run();
            return local;
        }

        @Override
        public Collection<NodeInfo> peers() {
            return List.of(local);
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
}
