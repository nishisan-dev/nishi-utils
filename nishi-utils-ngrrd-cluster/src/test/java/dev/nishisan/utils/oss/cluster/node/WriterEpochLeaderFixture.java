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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.admin.AdminService;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.placement.PlacementRules;
import dev.nishisan.utils.oss.cluster.protocol.AdminForgetResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.RebalanceSettings;
import dev.nishisan.utils.oss.cluster.rebalance.Rebalancer;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Líder real do registrador de época para os testes de admissão (8.16.0): {@link AdminRequestHandler} sobre o
 * catálogo de um NGrid local e o alocador, com votantes em memória e relógio parado. Só usa a API que já existia
 * antes da admissão de votantes (contra a 2a2c108, a membership sem a malha alcançável). Não é uma classe de
 * teste.
 */
abstract class WriterEpochLeaderFixture {

    static final Clock FROZEN = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
    static final Duration TIMEOUT = Duration.ofSeconds(2);
    static final String A = "storage-a";
    static final String B = "storage-b";
    static final String C = "storage-c";
    static final String T = "storage-t";

    NGridCluster cluster;
    CatalogService catalog;
    Leadership leadership;
    ForwardingRpc rpc;
    MigrationCoordinator coordinator;
    Rebalancer rebalancer;
    AdminService adminService;
    Voters voters;
    final List<WriterEpochAllocator> allocators = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        cluster = NGrid.local(1)
                .map(CatalogService.CATALOG_MAP)
                .map(CatalogService.NODES_MAP)
                .map(CatalogService.GEOMETRIES_MAP)
                .start();
        NGridNode node = cluster.node(0);
        catalog = CatalogService.from(node);
        leadership = new Leadership();
        rpc = new ForwardingRpc();
        coordinator = new MigrationCoordinator(catalog, rpc, leadership, 2, Duration.ofMillis(10),
                Duration.ofSeconds(5), Clock.systemUTC());
        rebalancer = new Rebalancer(catalog, leadership, coordinator, new RebalanceSettings(50L, 0.10, 50), false,
                Duration.ofSeconds(60), Duration.ofSeconds(5), Clock.systemUTC());
        adminService = new AdminService(catalog, rebalancer, Clock.systemUTC());
        voters = new Voters();
        for (String id : List.of(A, B, C, T)) {
            voters.states.put(id, WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, 0));
            leadership.reachable.add(id);
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        allocators.forEach(WriterEpochAllocator::close);
        rebalancer.close();
        coordinator.close();
        cluster.close();
    }

    /** Líder {@code self}: o handler de admin com o alocador dele. */
    record Node(AdminRequestHandler handler, WriterEpochAllocator allocator) {
    }

    Node leader(String self) {
        return leader(self, () -> true, FROZEN, UnaryOperator.identity());
    }

    /**
     * Líder {@code self} com o fence de {@code ngrrd.nodes} ({@code nodesCaughtUp}, no handler de admin e no
     * alocador), o relógio do alocador e um decorador da membership.
     */
    Node leader(String self, BooleanSupplier nodesCaughtUp, Clock clock,
            UnaryOperator<WriterEpochAllocator.Membership> decorate) {
        WriterEpochAllocator allocator = new WriterEpochAllocator(voters,
                decorate.apply(WriterEpochRequestHandler.membership(catalog, NodeId.of(self), voters.states.get(self),
                        nodesCaughtUp, leadership::reachableNodeIds)),
                clock, TIMEOUT);
        allocators.add(allocator);
        AdminRequestHandler handler = new AdminRequestHandler(cluster.node(0).transport(), NodeId.of(self),
                leadership, catalog, () -> null, rpc, rebalancer, adminService, coordinator, PlacementRules.NONE,
                peer -> true);
        handler.nodesCatchUp(nodesCaughtUp);
        handler.writerEpochAllocator(allocator, TIMEOUT);
        return new Node(handler, allocator);
    }

    void registerAll(Node leader) {
        for (String id : List.of(A, B, C, T)) {
            report(leader, id);
        }
        // Reports seguidos: cada um registra o nó (e, com a admissão, admite os candidatos).
        for (String id : List.of(A, B, C, T)) {
            report(leader, id);
        }
    }

    void report(Node leader, String nodeId) {
        Set<String> capabilities = new HashSet<>(StorageCapabilities.ALL);
        capabilities.add(StorageCapabilities.WRITER_EPOCH_PROVIDER);
        AdminNodeStatusResponse response = (AdminNodeStatusResponse) leader.handler().handle(
                Commands.NODE_STATUS_REPORT, new NodeStatusReport(nodeId, 0, 0, 0, 1_000L, DistributionMode.COUNT,
                        1.0, 0, capabilities, null, 0, 0, null), NodeId.of(nodeId));
        assertEquals(SeriesStatus.OK, response.status(), response.message());
    }

    void forget(Node leader, String target) {
        AdminForgetResponse response = (AdminForgetResponse) leader.handler().handle(Commands.ADMIN_FORGET,
                new AdminNodeRequest(target, false), NodeId.of("client"));
        assertEquals(SeriesStatus.OK, response.status(), response.message());
        assertTrue(catalog.nodeStatusLocal(target).isEmpty());
    }

    void acquire(Node leader, WriterEpochFixtures.History history, int calls) {
        for (int i = 0; i < calls; i++) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            for (;;) {
                try {
                    history.record(() -> leader.allocator().acquire("p", TIMEOUT));
                    break;
                } catch (RuntimeException e) {
                    if (System.nanoTime() > deadline) {
                        fail("acquire sem sucesso: " + e.getMessage(), e);
                    }
                }
            }
        }
    }

    void crash(String nodeId) {
        voters.down.add(nodeId);
        leadership.reachable.remove(nodeId);
    }

    void restart(String nodeId, long ceiling) {
        voters.states.put(nodeId, WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, ceiling));
        voters.down.remove(nodeId);
        leadership.reachable.add(nodeId);
    }

    /** Votantes em memória: fora do ar ({@code down}) ou lentos ({@code slowMillis}) por nó. */
    static final class Voters implements WriterEpochAllocator.Peers {
        final Map<String, WriterEpochState> states = new ConcurrentHashMap<>();
        final Set<String> down = ConcurrentHashMap.newKeySet();
        final Map<String, Long> slowMillis = new ConcurrentHashMap<>();

        @Override
        public WriterEpochVote promise(String nodeId, long rangeStart, long rangeEnd, Duration timeout) {
            return deliver(nodeId, state -> state.promise(rangeStart, rangeEnd));
        }

        @Override
        public WriterEpochVote read(String nodeId, Duration timeout) {
            return deliver(nodeId, WriterEpochState::read);
        }

        @Override
        public WriterEpochVote sync(String nodeId, long value, Duration timeout) {
            return deliver(nodeId, state -> state.sync(value));
        }

        WriterEpochVote deliver(String nodeId, Function<WriterEpochState, WriterEpochVote> call) {
            if (down.contains(nodeId)) {
                throw new IllegalStateException("sem resposta de " + nodeId);
            }
            WriterEpochState state = states.get(nodeId);
            WriterEpochVote vote = call.apply(state);
            long slow = slowMillis.getOrDefault(nodeId, 0L);
            if (slow > 0) {
                try {
                    Thread.sleep(slow);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrompido", e);
                }
            }
            if (down.contains(nodeId)) {
                throw new IllegalStateException("resposta de " + nodeId + " perdida");
            }
            return vote;
        }
    }

    static final class Leadership implements PlacementRequestHandler.LeaderView {
        final Set<String> reachable = ConcurrentHashMap.newKeySet();

        @Override
        public boolean isLeader() {
            return true;
        }

        @Override
        public Optional<String> leaderId() {
            return Optional.empty();
        }

        @Override
        public Set<String> reachableNodeIds() {
            return Set.copyOf(reachable);
        }
    }

    /** Peers que confirmam o forget propagado; nenhum outro comando é esperado. */
    static final class ForwardingRpc implements ClusterRpc {
        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            if (Commands.ADMIN_FORGET.equals(command)) {
                AdminNodeRequest request = (AdminNodeRequest) body;
                return responseType.cast(new AdminForgetResponse(SeriesStatus.OK, null, request.nodeId(),
                        List.of(target.value()), List.of(), null));
            }
            throw new IllegalStateException("comando inesperado: " + command);
        }

        @Override
        public NodeId localId() {
            return NodeId.of(A);
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.empty();
        }
    }
}
