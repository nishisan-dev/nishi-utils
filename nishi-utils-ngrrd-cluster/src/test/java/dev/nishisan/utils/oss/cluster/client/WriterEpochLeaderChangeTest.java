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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.node.PlacementRequestHandler;
import dev.nishisan.utils.oss.cluster.node.WriterEpochAllocator;
import dev.nishisan.utils.oss.cluster.node.WriterEpochRequestHandler;
import dev.nishisan.utils.oss.cluster.node.WriterEpochState;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Troca de líder para um nó que ainda faz o bootstrap do teto de época (8.16.0): o {@code acquireWriterEpoch} do
 * cliente segue a dica {@code NOT_LEADER}, recebe a recusa retentável do líder em bootstrap e completa sem
 * {@code UNSUPPORTED_BY_NODE} quando o líder fica pronto. Handlers reais de três nós, com o teto em arquivo.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriterEpochLeaderChangeTest {

    private static final List<String> IDS = List.of("old-leader", "new-leader", "peer");

    private final Map<String, WriterEpochRequestHandler> handlers = new ConcurrentHashMap<>();
    private final Map<String, WriterEpochState> states = new ConcurrentHashMap<>();

    @AfterEach
    void tearDown() {
        handlers.values().forEach(WriterEpochRequestHandler::close);
    }

    @Test
    void trocaDeLiderParaNoEmBootstrapCompletaSemUnsupported(@TempDir Path base) throws IOException {
        Router router = new Router(NodeId.of("client"));
        for (String id : IDS) {
            states.put(id, WriterEpochState.open(base.resolve(id)));
        }
        for (String id : IDS) {
            handlers.put(id, new WriterEpochRequestHandler(new FakeTransport(NodeId.of(id)), NodeId.of(id), states.get(id),
                    router, new Leadership(id.equals("new-leader")), membership(id), bootstrapView(),
                    Duration.ofSeconds(1)));
        }
        // O cliente ainda aponta para o líder antigo, que devolve a dica do novo; o novo está sem arquivo.
        router.leader = NodeId.of("old-leader");
        handlers.values().forEach(WriterEpochRequestHandler::start);

        long epoch = DefaultNgrrdClusterClient.acquireWriterEpoch(router,
                CapabilityFixtures.advertising(StorageCapabilities.ALL),
                new RetryPolicy(Duration.ofSeconds(30), Duration.ofMillis(20), Duration.ofMillis(200)),
                Clock.systemUTC(), "partição");

        assertTrue(epoch > 0);
        assertTrue(router.sawRetryableRefusal, "o líder em bootstrap respondeu recusa retentável antes de alocar");
    }

    private WriterEpochAllocator.Membership membership(String self) {
        return new WriterEpochAllocator.Membership() {
            @Override
            public Set<String> registered() {
                return Set.copyOf(IDS);
            }

            @Override
            public boolean votes(String nodeId) {
                return states.get(nodeId).isReady();
            }

            @Override
            public boolean caughtUp() {
                return true;
            }

            @Override
            public boolean corrupt(String nodeId) {
                return states.get(nodeId).kind() == WriterEpochState.Kind.CORRUPT;
            }

            @Override
            public boolean bootstrapPending(String nodeId) {
                return states.get(nodeId).kind() == WriterEpochState.Kind.ABSENT;
            }
        };
    }

    private static WriterEpochRequestHandler.BootstrapView bootstrapView() {
        return new WriterEpochRequestHandler.BootstrapView() {
            @Override
            public Set<String> registered() {
                return Set.copyOf(IDS);
            }

            @Override
            public Set<String> activeStorageMembers() {
                return Set.of();
            }

            @Override
            public boolean caughtUp() {
                return true;
            }

            @Override
            public boolean leaderKnown() {
                return true;
            }
        };
    }

    private static final class Leadership implements PlacementRequestHandler.LeaderView {
        private final boolean leader;

        Leadership(boolean leader) {
            this.leader = leader;
        }

        @Override
        public boolean isLeader() {
            return leader;
        }

        @Override
        public Optional<String> leaderId() {
            return Optional.of("new-leader");
        }

        @Override
        public Set<String> reachableNodeIds() {
            return Set.copyOf(IDS);
        }
    }

    /** Entrega cada comando ao handler do nó alvo, como o despacho local do {@code TransportClusterRpc}. */
    private final class Router implements ClusterRpc {
        private final NodeId local;
        volatile NodeId leader;
        volatile boolean sawRetryableRefusal;

        Router(NodeId local) {
            this.local = local;
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            WriterEpochRequestHandler handler = handlers.get(target.value());
            if (handler == null) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "sem rota para " + target);
            }
            Object response = handler.handleLocal(command, body);
            if (response instanceof dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireResponse acquire
                    && acquire.errorCode() == ErrorCode.TIMEOUT) {
                sawRetryableRefusal = true;
            }
            return responseType.cast(response);
        }

        @Override
        public NodeId localId() {
            return local;
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.ofNullable(leader);
        }
    }

    private static final class FakeTransport implements Transport {
        private final NodeInfo local;

        FakeTransport(NodeId id) {
            this.local = new NodeInfo(id, "127.0.0.1", 0, Set.of("storage"));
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
            return new ArrayList<>();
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
            return new CompletableFuture<>();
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
