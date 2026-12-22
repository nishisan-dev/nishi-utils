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
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.NgrrdClusterTestHarness;
import dev.nishisan.utils.oss.cluster.admin.AdminService;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.RebalanceSettings;
import dev.nishisan.utils.oss.cluster.rebalance.Rebalancer;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import dev.nishisan.utils.oss.cluster.rpc.TransportClusterRpc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Registro dos nós em {@code ngrrd.nodes} com o NGrid real: todo caminho termina em registro, e o que o admin gravou
 * permanece. A corrida exata do drain com a queda do líder está em {@code NodeStatusReporterTest}, com barreiras.
 */
@Timeout(value = 300, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class NodeStatusReportClusterTest {

    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(60);

    /** O intervalo é maior que o prazo do teste: o registro não pode depender do segundo tick. */
    @Test
    void clusterNovoComUmNoSeRegistraSemEsperarOTickSeguinte(@TempDir Path base) throws Exception {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 1,
                builder -> builder.rebalanceEnabled(false).statusReportInterval(Duration.ofMinutes(10)))) {
            harness.awaitNodeStatuses(1);
            assertRegistered(harness);
        }
    }

    @Test
    void clusterNovoComTresNosRegistraTodos(@TempDir Path base) throws Exception {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 3,
                builder -> builder.rebalanceEnabled(false))) {
            harness.awaitNodeStatuses(3);
            assertRegistered(harness);
        }
    }

    private static void assertRegistered(NgrrdClusterTestHarness harness) {
        CatalogService catalog = harness.nodes().getFirst().catalog();
        assertEquals(harness.nodes().stream().map(NgrrdStorageNode::nodeId).collect(Collectors.toSet()),
                catalog.nodesLocal().stream().map(StorageNodeStatus::nodeId).collect(Collectors.toSet()));
        for (StorageNodeStatus status : catalog.nodesLocal()) {
            assertEquals(NodeState.ACTIVE, status.state(), status.nodeId());
            assertTrue(status.advertises(StorageCapabilities.NODE_STATUS_REPORT), status.nodeId());
        }
    }

    /**
     * Com três nós, o líder cai logo depois de o drain chegar aos sobreviventes; o relatório seguinte do nó drenado,
     * já ao líder novo, preserva o estado.
     */
    @Test
    void drainPermaneceDepoisDaQuedaDoLider(@TempDir Path base) throws Exception {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 3,
                builder -> builder.rebalanceEnabled(false).statusReportInterval(Duration.ofSeconds(1)))) {
            harness.awaitNodeStatuses(3);
            NgrrdStorageNode leader = harness.leaderNode();
            List<NgrrdStorageNode> survivors = harness.nodes().stream().filter(node -> node != leader).toList();
            String target = survivors.getFirst().nodeId();
            // Sob o lock do nó, como o AdminService: a mescla de um relatório não se intercala com o drain.
            try (var guard = CoordinationLocks.acquire(leader.catalog().nodeStatusLock(target))) {
                leader.catalog().putNodeStatus(leader.catalog().nodeStatusLocal(target).orElseThrow()
                        .withState(NodeState.DRAINING, System.currentTimeMillis()));
            }
            awaitTrue("o drain chega aos sobreviventes", () -> survivors.stream()
                    .allMatch(node -> drained(node.catalog(), target)));
            leader.close();
            long closedAtMs = System.currentTimeMillis();

            awaitTrue("o nó drenado relata ao líder novo", () -> survivors.stream()
                    .filter(NgrrdStorageNode::isLeader)
                    .anyMatch(node -> node.catalog().nodeStatusLocal(target)
                            .filter(status -> status.reportedAtEpochMs() > closedAtMs).isPresent()));
            for (NgrrdStorageNode node : survivors) {
                assertTrue(drained(node.catalog(), target), node.nodeId() + ": "
                        + node.catalog().nodeStatusLocal(target));
            }
        }
    }

    private static boolean drained(CatalogService catalog, String nodeId) {
        return catalog.nodeStatusLocal(nodeId).map(StorageNodeStatus::state)
                .filter(state -> state != NodeState.ACTIVE).isPresent();
    }

    /**
     * Atualização nó a nó vista de um nó 8.16. O líder começa como um 8.15: só os mapas, sem handler do relatório, que
     * fica sem resposta. Sem status dele no catálogo, o nó repete sem gravar; com ele, registra-se pelo caminho antigo;
     * depois da passagem do líder para a 8.16, relata pela mescla, e o drain permanece.
     */
    @Test
    void rollingComLider815EDepois816(@TempDir Path base) throws Exception {
        try (NGridCluster cluster = NGrid.local(2)
                .map(CatalogService.CATALOG_MAP)
                .map(CatalogService.NODES_MAP)
                .map(CatalogService.GEOMETRIES_MAP)
                .start();
                BlobVolumeRegistry volumes = NgrrdBlob.registry().basePath(base).volume("ngrrd").build()) {
            NGridNode leader = cluster.leader().orElseThrow();
            NGridNode follower = cluster.nodes().stream().filter(node -> node != leader).findFirst().orElseThrow();
            String leaderId = leader.transport().local().nodeId().value();
            String followerId = follower.transport().local().nodeId().value();
            CatalogService leaderCatalog = CatalogService.from(leader);
            awaitTrue("o líder aceita gravações e o seguidor o conhece", () -> leader.coordinator().hasValidLease()
                    && !leader.replicationManager().isLeaderSyncing()
                    && follower.coordinator().leaderInfo().map(NodeInfo::nodeId).map(NodeId::value)
                            .equals(Optional.of(leaderId)));
            RecordingRpc rpc = new RecordingRpc(new TransportClusterRpc(follower.transport(), follower.coordinator(),
                    REQUEST_TIMEOUT));
            BlobVolume volume = volumes.require("ngrrd");
            try (SeriesHandleRegistry registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 100,
                    Clock.systemUTC());
                    NodeStatusReporter reporter = reporter(CatalogService.from(follower), volume, registry,
                            followerId)) {
                reporter.leaderReporting(rpc);
                reporter.start();
                awaitTrue("o líder 8.15 não responde ao relatório", () -> rpc.unanswered.get() >= 1);
                assertTrue(leaderCatalog.nodeStatusLocal(followerId).isEmpty(), "o silêncio não vira gravação");

                leaderCatalog.putNodeStatus(status(leaderId, false));
                awaitTrue("o nó se registra com o líder 8.15",
                        () -> leaderCatalog.nodeStatusLocal(followerId).isPresent());
                assertEquals(0, rpc.answered.get(), "pelo caminho antigo");

                StorageNodeStatus drained = leaderCatalog.nodeStatusLocal(followerId).orElseThrow()
                        .withState(NodeState.DRAINING, 1L);
                leaderCatalog.putNodeStatus(drained);
                MigrationCoordinator migrations = new MigrationCoordinator(leaderCatalog,
                        new MigrationCommitDurabilityTest.NoRpc(), new NodeLeaderView(leader), 1, Duration.ofMillis(10),
                        REQUEST_TIMEOUT, Clock.systemUTC());
                try (Rebalancer rebalancer = new Rebalancer(leaderCatalog, new NodeLeaderView(leader), migrations,
                        new RebalanceSettings(50L, 0.10, 50), false, Duration.ofSeconds(60), REQUEST_TIMEOUT,
                        Clock.systemUTC())) {
                    upgrade(leader, leaderCatalog, rebalancer, migrations);
                    reporter.onLeaderChanged(NodeId.of(leaderId));
                    awaitTrue("o líder 8.16 mescla o relatório", () -> rpc.answered.get() >= 1
                            && leaderCatalog.nodeStatusLocal(followerId).orElseThrow().reportedAtEpochMs() > 1L);
                    StorageNodeStatus merged = leaderCatalog.nodeStatusLocal(followerId).orElseThrow();
                    assertEquals(NodeState.DRAINING, merged.state());
                } finally {
                    migrations.close();
                }
            }
        }
    }

    /** O líder passa para a 8.16: atende o relatório e anuncia a capacidade no próprio status. */
    private static void upgrade(NGridNode leader, CatalogService catalog, Rebalancer rebalancer,
            MigrationCoordinator migrations) {
        NodeId self = leader.transport().local().nodeId();
        AdminRequestHandler handler = new AdminRequestHandler(leader.transport(), self, new NodeLeaderView(leader),
                catalog, () -> null, new MigrationCommitDurabilityTest.NoRpc(), rebalancer,
                new AdminService(catalog, rebalancer, Clock.systemUTC()), migrations);
        handler.leaderStatusWriter(LeaderStatusWriter.of(leader));
        leader.transport().addListener(handler);
        catalog.putNodeStatus(status(self.value(), true));
    }

    private static StorageNodeStatus status(String nodeId, boolean current) {
        return new StorageNodeStatus(nodeId, NodeState.ACTIVE, 0L, 0L, 0L, 500L, DistributionMode.COUNT, 1, 0L,
                current ? StorageCapabilities.ALL : Set.of(StorageCapabilities.CATALOG_LOOKUP));
    }

    private static NodeStatusReporter reporter(CatalogService catalog, BlobVolume volume,
            SeriesHandleRegistry registry, String nodeId) {
        StorageRequestHandler.StorageHandlerMetrics metrics = new StorageRequestHandler.StorageHandlerMetrics(
                0L, 0L, 0L, 0L, 0L, 0L, Map.of(), LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, LatencySnapshot.EMPTY);
        return new NodeStatusReporter(catalog, volume, registry, nodeId, 1_000_000L, Duration.ofMinutes(10),
                Clock.systemUTC(), () -> metrics, () -> false, null);
    }

    private record NodeLeaderView(NGridNode node) implements PlacementRequestHandler.LeaderView {
        @Override
        public boolean isLeader() {
            return node.coordinator().isLeader();
        }

        @Override
        public Optional<String> leaderId() {
            return node.coordinator().leaderInfo().map(info -> info.nodeId().value());
        }

        @Override
        public Set<String> reachableNodeIds() {
            return Set.of();
        }
    }

    /** Conta os relatórios com e sem resposta. */
    private static final class RecordingRpc implements ClusterRpc {
        private final ClusterRpc delegate;
        private final AtomicInteger answered = new AtomicInteger();
        private final AtomicInteger unanswered = new AtomicInteger();

        RecordingRpc(ClusterRpc delegate) {
            this.delegate = delegate;
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            return call(target, command, body, responseType, REQUEST_TIMEOUT);
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType, Duration timeout) {
            try {
                R response = delegate.call(target, command, body, responseType, timeout);
                answered.incrementAndGet();
                return response;
            } catch (RuntimeException e) {
                unanswered.incrementAndGet();
                throw e;
            }
        }

        @Override
        public NodeId localId() {
            return delegate.localId();
        }

        @Override
        public Optional<NodeId> leaderId() {
            return delegate.leaderId();
        }
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, description);
            Thread.sleep(20);
        }
    }
}
