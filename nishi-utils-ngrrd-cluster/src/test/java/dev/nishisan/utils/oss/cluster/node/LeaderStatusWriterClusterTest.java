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

import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.admin.AdminService;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.RebalanceSettings;
import dev.nishisan.utils.oss.cluster.rebalance.Rebalancer;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Gravação de status só como líder, com dois nós reais. O seguidor faz o papel do líder deposto: a conferência da
 * liderança dele responde "líder", como a de quem conferiu logo antes de perder a liderança, e a gravação fica presa
 * numa barreira enquanto o operador muda o status no líder de verdade.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class LeaderStatusWriterClusterTest {

    private static final String TARGET = "storage-a";
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final StorageNodeStatus SEED =
            new StorageNodeStatus(TARGET, NodeState.ACTIVE, 1L, 10L, 100L, 1_000L);

    private NGridCluster cluster;
    private NGridNode deposed;
    private CatalogService deposedCatalog;
    private CatalogService leaderCatalog;

    @BeforeEach
    void setUp() throws Exception {
        cluster = NGrid.local(2)
                .map(CatalogService.CATALOG_MAP)
                .map(CatalogService.NODES_MAP)
                .map(CatalogService.GEOMETRIES_MAP)
                .start();
        NGridNode leader = cluster.leader().orElseThrow();
        deposed = cluster.nodes().stream().filter(node -> node != leader).findFirst().orElseThrow();
        leaderCatalog = CatalogService.from(leader);
        deposedCatalog = CatalogService.from(deposed);
        awaitTrue("o líder terminou a sincronização", () -> leader.coordinator().hasValidLease()
                && !leader.replicationManager().isLeaderSyncing());
        leaderCatalog.putNodeStatus(SEED);
        awaitTrue("a réplica do seguidor recebeu o status",
                () -> deposedCatalog.nodeStatusLocal(TARGET).equals(Optional.of(SEED)));
    }

    @AfterEach
    void tearDown() throws Exception {
        cluster.close();
    }

    @Test
    void foraDoLiderRecusaENaoEncaminha() {
        LeaderStatusWriter writer = LeaderStatusWriter.of(deposed);
        assertThrows(LeaderStatusWriter.NotLeaderException.class,
                () -> writer.putNodeStatusAsLeader(SEED.withState(NodeState.DRAINING, 2_000L)));
        assertEquals(SEED, leaderCatalog.nodeStatusLocal(TARGET).orElseThrow(), "nada chegou ao líder");
        assertEquals(SEED, deposedCatalog.nodeStatusLocal(TARGET).orElseThrow(), "nem à réplica local");
    }

    @Test
    void drainNoLiderNovoPermaneceComOEspelhoDoLiderDepostoEmCurso() throws Exception {
        GatedWriter writer = new GatedWriter(LeaderStatusWriter.of(deposed));
        WriterEpochLeader.Environment environment = staleMirror(writer);
        environment.mirror(Map.of(TARGET, 1L));
        writer.awaitReached();
        leaderCatalog.putNodeStatus(SEED.withState(NodeState.DRAINING, 2_000L));
        writer.proceed.countDown();
        // Barreira: o reset só obtém o lock quando a gravação em curso termina.
        environment.clearMirror(Set.of());
        StorageNodeStatus status = leaderCatalog.nodeStatusLocal(TARGET).orElseThrow();
        assertEquals(NodeState.DRAINING, status.state(), "o drain do operador permanece");
        assertFalse(status.writerEpochVoter(), "a marca do líder deposto não chegou");
    }

    @Test
    void noEsquecidoNoLiderNovoNaoReapareceComOEspelhoDoLiderDepostoEmCurso() throws Exception {
        GatedWriter writer = new GatedWriter(LeaderStatusWriter.of(deposed));
        WriterEpochLeader.Environment environment = staleMirror(writer);
        environment.mirror(Map.of(TARGET, 1L));
        writer.awaitReached();
        leaderCatalog.removeNodeStatus(TARGET);
        writer.proceed.countDown();
        environment.clearMirror(Set.of());
        assertTrue(leaderCatalog.nodeStatusLocal(TARGET).isEmpty(), "o nó esquecido não reaparece");
    }

    /** A mescla do relatório periódico, pelo handler do nó deposto. */
    @Test
    void drainNoLiderNovoPermaneceComORelatorioEmMesclaNoLiderDeposto() throws Exception {
        GatedWriter writer = new GatedWriter(LeaderStatusWriter.of(deposed));
        StaleLeaderView view = new StaleLeaderView(deposed.transport().local().nodeId().value());
        ClusterRpc rpc = new MigrationCommitDurabilityTest.NoRpc();
        MigrationCoordinator coordinator = new MigrationCoordinator(deposedCatalog, rpc, view, 1,
                Duration.ofMillis(10), REQUEST_TIMEOUT, Clock.systemUTC());
        try (Rebalancer rebalancer = new Rebalancer(deposedCatalog, view, coordinator,
                new RebalanceSettings(50L, 0.10, 50), false, Duration.ofSeconds(60), REQUEST_TIMEOUT,
                Clock.systemUTC())) {
            AdminRequestHandler handler = new AdminRequestHandler(deposed.transport(),
                    deposed.transport().local().nodeId(), view, deposedCatalog, () -> null, rpc, rebalancer,
                    new AdminService(deposedCatalog, rebalancer, Clock.systemUTC()), coordinator);
            handler.leaderStatusWriter(writer);
            NodeStatusReport report = NodeStatusReport.from(SEED.withLoad(9L, 90L, 100L, 3_000L));
            CompletableFuture<AdminNodeStatusResponse> response = CompletableFuture.supplyAsync(() ->
                    (AdminNodeStatusResponse) handler.handle(Commands.NODE_STATUS_REPORT, report,
                            deposed.transport().local().nodeId()));
            writer.awaitReached();
            StorageNodeStatus drained = SEED.withState(NodeState.DRAINING, 2_000L);
            leaderCatalog.putNodeStatus(drained);
            writer.proceed.countDown();
            assertEquals(SeriesStatus.NOT_LEADER, response.get(60, TimeUnit.SECONDS).status());
            assertEquals(drained, leaderCatalog.nodeStatusLocal(TARGET).orElseThrow(), "o drain do operador permanece");
        } finally {
            coordinator.close();
        }
    }

    /** O espelho de produção no nó deposto, com a conferência da liderança ainda respondendo "líder". */
    private WriterEpochLeader.Environment staleMirror(LeaderStatusWriter writer) {
        StaleLeaderView view = new StaleLeaderView(deposed.transport().local().nodeId().value());
        return WriterEpochRequestHandler.environment(view.self(), deposedCatalog, writer, view::reachableNodeIds, view,
                () -> true, Clock.systemUTC(), REQUEST_TIMEOUT);
    }

    /** Visão de liderança de quem ainda se considera líder. */
    private record StaleLeaderView(String self) implements PlacementRequestHandler.LeaderView {
        @Override
        public boolean isLeader() {
            return true;
        }

        @Override
        public Optional<String> leaderId() {
            return Optional.of(self);
        }

        @Override
        public Set<String> reachableNodeIds() {
            return Set.of(self, TARGET);
        }
    }

    /** Segura a gravação entre a leitura do status e a entrega ao NGrid, até {@link #proceed}. */
    private static final class GatedWriter implements LeaderStatusWriter {
        private final LeaderStatusWriter delegate;
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch proceed = new CountDownLatch(1);

        GatedWriter(LeaderStatusWriter delegate) {
            this.delegate = delegate;
        }

        @Override
        public void putNodeStatusAsLeader(StorageNodeStatus status) {
            reached.countDown();
            try {
                if (!proceed.await(60, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("barreira não liberada");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            delegate.putNodeStatusAsLeader(status);
        }

        void awaitReached() throws InterruptedException {
            assertTrue(reached.await(30, TimeUnit.SECONDS), "a gravação passou da conferência da liderança");
        }
    }

    /** Espera a montagem do cluster convergir; a corrida testada usa só as barreiras. */
    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, description);
            Thread.sleep(20);
        }
    }
}
