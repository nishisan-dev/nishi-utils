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

package dev.nishisan.utils.oss.cluster.admin;

import java.nio.file.Path;
import java.nio.file.Files;
import dev.nishisan.utils.oss.config.NgrrdYamlLoader;
import dev.nishisan.utils.oss.format.SeriesGeometry;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.PlacementRequestHandler;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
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
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Cobre {@link AdminService} sem cluster real: {@link CatalogService} continua real sobre
 * {@link NGrid#local(int)} (mesmo padrão de {@code AdminRequestHandlerTest}/{@code RebalancerTest}), e
 * um {@link ClusterRpc} fake resolve o protocolo de migração instantaneamente — o suficiente para
 * observar que {@code drain()} de fato dispara um ciclo do {@link Rebalancer} que move a série para
 * outro nó {@code ACTIVE}.
 */
@Timeout(30)
class AdminServiceTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(10);

    private NGridCluster cluster;
    private CatalogService catalog;
    private String geometryId;
    private LeaderViewFake leaderView;
    private MigrationCoordinator coordinator;
    private Rebalancer rebalancer;
    private AdminService adminService;

    @BeforeEach
    void setUp() throws Exception {
        cluster = NGrid.local(1)
                .map(CatalogService.CATALOG_MAP)
                .map(CatalogService.NODES_MAP)
                .map(CatalogService.GEOMETRIES_MAP)
                .start();
        NGridNode node = cluster.node(0);
        catalog = CatalogService.from(node);
        var geometry = GeometryDescriptor.from(
                new SeriesGeometry(NgrrdYamlLoader.parse(
                        Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml")),
                        ignored -> null)));
        catalog.putGeometry(geometry);
        geometryId = geometry.id();
        leaderView = new LeaderViewFake();
        leaderView.leader = true;
        leaderView.reachable.add("storage-a");
        leaderView.reachable.add("storage-b");
        coordinator = new MigrationCoordinator(catalog, new AutoResolvingMigrationRpc(), leaderView, 2,
                Duration.ofMillis(10), Duration.ofSeconds(5), Clock.systemUTC());
        rebalancer = new Rebalancer(catalog, leaderView, coordinator, new RebalanceSettings(1L, 0.0, 50), false,
                Duration.ofSeconds(60), Duration.ofSeconds(5), Clock.systemUTC());
        adminService = new AdminService(catalog, rebalancer, Clock.systemUTC());
    }

    @AfterEach
    void tearDown() throws Exception {
        rebalancer.close();
        coordinator.close();
        cluster.close();
    }

    @Test
    void drainDeNoDesconhecidoLancaIllegalArgumentException() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> adminService.drain("storage-fantasma"));
        assertTrue(e.getMessage().contains("storage-fantasma"));
    }

    @Test
    void activateDeNoDesconhecidoLancaIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> adminService.activate("storage-fantasma"));
    }

    @Test
    void drainMarcaNoComoDraining() {
        // Sem série alguma no nó, o ciclo de rebalanceamento disparado pelo drain() já o promoveria
        // direto a DRAINED (nada a esvaziar) — este teste cobre especificamente a transição para
        // DRAINING em si, então mantém ao menos uma série ACTIVE nele.
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 1, 0, 0, 1_000L));
        catalog.putPlacement("series-0", SeriesPlacement.active("storage-a", 1_000L).withGeometry(geometryId, true, 1_000L));

        StorageNodeStatus result = adminService.drain("storage-a");

        assertEquals(NodeState.DRAINING, result.state());
        assertEquals(NodeState.DRAINING, catalog.nodeStatusLocal("storage-a").orElseThrow().state());
    }

    @Test
    void activateMarcaNoComoActive() {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.DRAINING, 0, 0, 0, 1_000L));

        StorageNodeStatus result = adminService.activate("storage-a");

        assertEquals(NodeState.ACTIVE, result.state());
        assertEquals(NodeState.ACTIVE, catalog.nodeStatusLocal("storage-a").orElseThrow().state());
    }

    @Test
    void drainEIdempotenteSobreUmNoJaDraining() {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.DRAINING, 0, 0, 0, 1_000L));

        StorageNodeStatus first = adminService.drain("storage-a");
        StorageNodeStatus second = adminService.drain("storage-a");

        assertEquals(NodeState.DRAINING, first.state());
        assertEquals(NodeState.DRAINING, second.state());
    }

    @Test
    void activateEIdempotenteSobreUmNoJaActive() {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 0, 0, 0, 1_000L));

        StorageNodeStatus first = adminService.activate("storage-a");
        StorageNodeStatus second = adminService.activate("storage-a");

        assertEquals(NodeState.ACTIVE, first.state());
        assertEquals(NodeState.ACTIVE, second.state());
    }

    @Test
    void drainDisparaUmCicloDeRebalanceamentoQueEsvaziaONo() throws InterruptedException {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 1, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-b", NodeState.ACTIVE, 0, 0, 0, 1_000L));
        catalog.putPlacement("series-0", SeriesPlacement.active("storage-a", 1_000L).withGeometry(geometryId, true, 1_000L));

        adminService.drain("storage-a");

        awaitTrue("série migrada para storage-b e storage-a promovido a DRAINED", () -> {
            Optional<SeriesPlacement> placement = catalog.placementLocal("series-0");
            Optional<StorageNodeStatus> statusA = catalog.nodeStatusLocal("storage-a");
            return placement.isPresent() && "storage-b".equals(placement.get().ownerNodeId())
                    && statusA.isPresent() && statusA.get().state() == NodeState.DRAINED;
        });
    }

    @Test
    void maintenanceMarcaONoSemMudarOStateERegistraQuemEPorQue() {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 0, 0, 0, 1_000L));

        StorageNodeStatus result = adminService.maintenance("storage-a", true, "admin-cli", "troca de disco");

        assertEquals(NodeState.ACTIVE, result.state());
        assertTrue(result.inMaintenance());
        var info = catalog.nodeStatusLocal("storage-a").orElseThrow().maintenance().orElseThrow();
        assertEquals("admin-cli", info.requestedBy());
        assertEquals("troca de disco", info.reason());
        assertTrue(info.sinceEpochMs() > 0);
    }

    @Test
    void maintenanceOffPreservaODrainingDoNo() {
        // Com uma série no nó o ciclo disparado pela manutenção não o promove a DRAINED (sem destino).
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.DRAINING, 1, 0, 0, 1_000L));
        catalog.putPlacement("series-0", SeriesPlacement.active("storage-a", 1_000L).withGeometry(geometryId, true, 1_000L));
        adminService.maintenance("storage-a", true, "admin-cli", null);

        StorageNodeStatus result = adminService.maintenance("storage-a", false, "admin-cli", null);

        assertEquals(NodeState.DRAINING, result.state());
        assertFalse(result.inMaintenance());
        assertEquals(NodeState.DRAINING, catalog.nodeStatusLocal("storage-a").orElseThrow().state());
    }

    @Test
    void maintenanceEIdempotentePreservandoOInstanteOriginal() throws InterruptedException {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 0, 0, 0, 1_000L));
        long first = adminService.maintenance("storage-a", true, "a", "um").maintenance().orElseThrow().sinceEpochMs();
        Thread.sleep(5L);

        var again = adminService.maintenance("storage-a", true, "b", "dois").maintenance().orElseThrow();

        assertEquals(first, again.sinceEpochMs());
        assertEquals("b", again.requestedBy());
        assertEquals("dois", again.reason());
    }

    @Test
    void maintenanceDeNoDesconhecidoLancaIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> adminService.maintenance("storage-fantasma", true, "x", null));
    }

    @Test
    void drainDeNoEmManutencaoERecusado() {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 1, 0, 0, 1_000L));
        adminService.maintenance("storage-a", true, "admin-cli", null);

        IllegalStateException e = assertThrows(IllegalStateException.class, () -> adminService.drain("storage-a"));

        assertTrue(e.getMessage().contains("maintenance storage-a --off"), e.getMessage());
        assertEquals(NodeState.ACTIVE, catalog.nodeStatusLocal("storage-a").orElseThrow().state());
    }

    @Test
    void activateLimpaAManutencaoEVoltaAActive() {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.DRAINING, 1, 0, 0, 1_000L));
        adminService.maintenance("storage-a", true, "admin-cli", "reboot");

        StorageNodeStatus result = adminService.activate("storage-a");

        assertEquals(NodeState.ACTIVE, result.state());
        assertFalse(result.inMaintenance());
        assertFalse(catalog.nodeStatusLocal("storage-a").orElseThrow().inMaintenance());
    }

    @Test
    void promocaoADrainedPreservaAManutencaoMarcada() throws InterruptedException {
        // Nó DRAINING já vazio e em manutenção: a promoção a DRAINED não pode apagar a manutenção.
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.DRAINING, 0, 0, 0, 1_000L));
        adminService.maintenance("storage-a", true, "admin-cli", "reboot");

        rebalancer.triggerNow();

        awaitTrue("storage-a promovido a DRAINED", () -> catalog.nodeStatusLocal("storage-a")
                .map(status -> status.state() == NodeState.DRAINED).orElse(false));
        assertTrue(catalog.nodeStatusLocal("storage-a").orElseThrow().inMaintenance());
    }

    @Test
    void promocaoADrainedNaoReverteUmActivateFeitoDuranteOCiclo() throws Exception {
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.DRAINING, 0, 0, 0, 1_000L));
        Thread cycle;
        try (var guard = dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks.acquire(catalog.nodeStatusLock("storage-a"))) {
            // O ciclo varre o catálogo (DRAINING, vazio) e bloqueia no lock do nó; o admin segura o lock,
            // reativa o nó e só então libera. A promoção relê sob o lock e não pode reverter o activate.
            cycle = new Thread(rebalancer::triggerNow);
            cycle.start();
            Thread.sleep(300L);
            catalog.putNodeStatus(catalog.nodeStatusLocal("storage-a").orElseThrow().withState(NodeState.ACTIVE, 2_000L));
        }
        cycle.join(10_000L);

        assertEquals(NodeState.ACTIVE, catalog.nodeStatusLocal("storage-a").orElseThrow().state());
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20L);
        }
        if (!condition.getAsBoolean()) {
            fail("Condição não satisfeita a tempo: " + description);
        }
    }

    /** {@link PlacementRequestHandler.LeaderView} fake, sem {@code ClusterCoordinator}/{@code Transport} reais. */
    private static final class LeaderViewFake implements PlacementRequestHandler.LeaderView {
        private boolean leader;
        private final Set<String> reachable = ConcurrentHashMap.newKeySet();

        @Override
        public boolean isLeader() {
            return leader;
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

    /**
     * {@link ClusterRpc} fake: resolve {@code MIGRATE_START}/{@code MIGRATE_STATUS}/{@code MIGRATE_FINISH}/
     * {@code MIGRATE_ABORT} imediatamente com sucesso — não move bytes de verdade (não há storage nodes
     * reais neste teste), só permite observar que {@link MigrationCoordinator} completa o fluxo e flipa o
     * catálogo, que é o que {@link AdminServiceTest#drainDisparaUmCicloDeRebalanceamentoQueEsvaziaONo}
     * observa.
     */
    private static final class AutoResolvingMigrationRpc implements ClusterRpc {

        @Override
        @SuppressWarnings("unchecked")
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            return (R) switch (command) {
                case Commands.MIGRATE_START -> MigrateResponse.of(MigrateStatus.OK, null);
                case Commands.MIGRATE_STATUS -> new MigrateResponse(MigrateStatus.COMMITTED, null, 1L);
                case Commands.MIGRATE_FINISH, Commands.MIGRATE_ABORT -> MigrateResponse.of(MigrateStatus.OK, null);
                default -> throw new IllegalStateException("comando inesperado: " + command
                        + " (body=" + describe(body) + ")");
            };
        }

        private static String describe(Object body) {
            return body instanceof MigrateControlRequest request ? request.seriesKey() : String.valueOf(body);
        }

        @Override
        public NodeId localId() {
            return NodeId.of("test-admin-service");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.empty();
        }
    }
}
