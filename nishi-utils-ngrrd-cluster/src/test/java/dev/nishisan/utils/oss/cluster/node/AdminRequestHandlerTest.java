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

import java.nio.file.Path;
import java.nio.file.Files;
import dev.nishisan.utils.oss.config.NgrrdYamlLoader;
import dev.nishisan.utils.oss.format.SeriesGeometry;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.admin.AdminService;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.metrics.BlobVolumeSummary;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.placement.PlacementRule;
import dev.nishisan.utils.oss.cluster.placement.PlacementRules;
import dev.nishisan.utils.oss.cluster.protocol.AdminForgetResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminMaintenanceRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminRebalanceResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusView;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.RebalanceSettings;
import dev.nishisan.utils.oss.cluster.rebalance.Rebalancer;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre {@link AdminRequestHandler} sem cluster real: {@link LeaderViewFake} substitui
 * {@code ClusterCoordinator}/{@code Transport} (mesmo padrão de {@code PlacementRequestHandlerTest}),
 * {@link CatalogService} continua real sobre {@link NGrid#local(int)}, e {@link RecordingRpc} grava/
 * simula o encaminhamento de {@code ngrrd.admin.metrics} para outro nó.
 */
class AdminRequestHandlerTest {

    private static final NodeId SELF = NodeId.of("storage-self");
    private static final NodeId CLIENT = NodeId.of("client-1");

    private NGridCluster cluster;
    private NGridNode node;
    private CatalogService catalog;
    private String geometryId;
    private LeaderViewFake leaderView;
    private RecordingRpc rpc;
    private NodeMetricsSnapshot localSnapshot;
    private AdminRequestHandler handler;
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
        node = cluster.node(0);
        catalog = CatalogService.from(node);
        var geometry = GeometryDescriptor.from(
                new SeriesGeometry(NgrrdYamlLoader.parse(
                        Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml")),
                        ignored -> null)));
        catalog.putGeometry(geometry);
        geometryId = geometry.id();
        leaderView = new LeaderViewFake();
        rpc = new RecordingRpc();
        localSnapshot = fixedSnapshot(SELF.value());
        coordinator = new MigrationCoordinator(catalog, rpc, leaderView, 2, Duration.ofMillis(10),
                Duration.ofSeconds(5), Clock.systemUTC());
        rebalancer = new Rebalancer(catalog, leaderView, coordinator, new RebalanceSettings(50L, 0.10, 50), false,
                Duration.ofSeconds(60), Duration.ofSeconds(5), Clock.systemUTC());
        adminService = new AdminService(catalog, rebalancer, Clock.systemUTC());
        handler = new AdminRequestHandler(node.transport(), SELF, leaderView, catalog, () -> localSnapshot, rpc,
                rebalancer, adminService, coordinator);
    }

    @AfterEach
    void tearDown() throws Exception {
        rebalancer.close();
        coordinator.close();
        cluster.close();
    }

    private static NodeMetricsSnapshot fixedSnapshot(String nodeId) {
        return new NodeMetricsSnapshot(nodeId, 1_000L, true, 5L, 100L, 1_000L, 2, 3L, 30L, 0L, 1L, 0L, 4L,
                LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, Map.of(),
                new BlobVolumeSummary(1, 100L, 1_000L, 0.1, 5, 0L), 0L, 0L, 0L, 0L, 0L, 0L, 0L);
    }

    @Test
    void statusForaDoLiderRespondeNotLeaderComOIdDoLiderConhecido() {
        leaderView.leader = false;
        leaderView.leaderId = Optional.of("storage-b");

        AdminStatusResponse response = (AdminStatusResponse) handler.handle(Commands.ADMIN_STATUS, null, CLIENT);

        assertEquals(SeriesStatus.NOT_LEADER, response.status());
        assertEquals("storage-b", response.leaderNodeId());
        assertTrue(response.nodes().isEmpty());
    }

    @Test
    void statusNoLiderMarcaNoInalcancavelEAgregaContagemDeSeries() {
        leaderView.leader = true;
        leaderView.reachable.add("storage-a");
        // "storage-b" não entra em reachable -> visto como caído.
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 2, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-b", NodeState.ACTIVE, 1, 0, 0, 1_000L));
        catalog.putPlacement("series-1", SeriesPlacement.active("storage-a", 1_000L));
        catalog.putPlacement("series-2", SeriesPlacement.active("storage-a", 1_000L));
        catalog.putPlacement("series-3", SeriesPlacement.active("storage-b", 1_000L));

        AdminStatusResponse response = (AdminStatusResponse) handler.handle(Commands.ADMIN_STATUS, null, CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(SELF.value(), response.leaderNodeId());
        Map<String, NodeStatusView> byNode = response.nodes().stream()
                .collect(Collectors.toMap(view -> view.status().nodeId(), view -> view));
        assertTrue(byNode.get("storage-a").reachable());
        assertFalse(byNode.get("storage-b").reachable());
        assertEquals(Map.of("storage-a", 2L, "storage-b", 1L), response.seriesCountByNode());
        assertEquals(3, response.geometriesPending());
        assertEquals(0, response.migrationsInFlight(), "MÉDIO-5: em repouso, nenhuma migração ativa no coordenador");
    }

    /** Issue #167 (item 3): o status leva o fingerprint e a contagem das regras do líder. */
    @Test
    void statusNoLiderLevaOFingerprintEAContagemDasRegrasDoLider() {
        leaderView.leader = true;
        PlacementRules rules = PlacementRules.of(List.of(
                new PlacementRule("core", "ifaceStats", null, Set.of("storage-a"), null),
                new PlacementRule("no-lab", null, "lab/", null, Set.of("storage-b"))));
        AdminRequestHandler ruled = new AdminRequestHandler(node.transport(), SELF, leaderView, catalog,
                () -> localSnapshot, rpc, rebalancer, adminService, coordinator, rules);

        AdminStatusResponse response = (AdminStatusResponse) ruled.handle(Commands.ADMIN_STATUS, null, CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(rules.fingerprint(), response.placementRulesHash());
        assertEquals(2, response.placementRulesCount());

        AdminStatusResponse unruled = (AdminStatusResponse) handler.handle(Commands.ADMIN_STATUS, null, CLIENT);
        assertNull(unruled.placementRulesHash());
        assertEquals(0, unruled.placementRulesCount());
    }

    @Test
    void statusReportaMigracoesEmCursoSegundoOCoordinatorReal() throws Exception {
        // MÉDIO-5 do Refuter: migrationsInFlight vem de coordinator.activeMigrationCount(), não mais
        // hardcoded — prende 2 migrações reais em MIGRATE_START (via BlockingMigrationRpc) e confirma
        // que o status as reporta enquanto estão em curso.
        leaderView.leader = true;
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 2, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-b", NodeState.ACTIVE, 0, 0, 0, 1_000L));
        catalog.putPlacement("series-x", SeriesPlacement.active("storage-a", 1_000L)
                .withGeometry(geometryId, true, 1_000L));
        catalog.putPlacement("series-y", SeriesPlacement.active("storage-a", 1_000L)
                .withGeometry(geometryId, true, 1_000L));

        CountDownLatch releaseStart = new CountDownLatch(1);
        BlockingMigrationRpc migrationRpc = new BlockingMigrationRpc(releaseStart);
        MigrationCoordinator busyCoordinator = new MigrationCoordinator(catalog, migrationRpc, leaderView, 2,
                Duration.ofMillis(20), Duration.ofSeconds(10), Clock.systemUTC());
        AdminRequestHandler busyHandler = new AdminRequestHandler(node.transport(), SELF, leaderView, catalog,
                () -> localSnapshot, rpc, rebalancer, adminService, busyCoordinator);
        try {
            busyCoordinator.migrate("series-x", "storage-a", "storage-b");
            busyCoordinator.migrate("series-y", "storage-a", "storage-b");
            awaitTrue("as duas migrações deveriam ter chamado MIGRATE_START", () -> migrationRpc.startCalls.get() >= 2);

            AdminStatusResponse response = (AdminStatusResponse) busyHandler.handle(Commands.ADMIN_STATUS, null, CLIENT);
            assertEquals(2, response.migrationsInFlight());
        } finally {
            releaseStart.countDown();
            awaitTrue("as migrações deveriam resolver após liberar o latch", () -> busyCoordinator.activeMigrationCount() == 0);
            busyCoordinator.close();
        }
    }

    private static void awaitTrue(String description, BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000L;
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

    @Test
    void metricsSemNodeIdDevolveSnapshotLocal() {
        NodeMetricsSnapshot response = (NodeMetricsSnapshot) handler.handle(Commands.ADMIN_METRICS,
                new AdminNodeRequest(null, false), CLIENT);

        assertSame(localSnapshot, response);
        assertTrue(rpc.calls.isEmpty(), "não deveria encaminhar quando o pedido já é para este nó");
    }

    @Test
    void metricsComNodeIdIgualASelfDevolveSnapshotLocal() {
        NodeMetricsSnapshot response = (NodeMetricsSnapshot) handler.handle(Commands.ADMIN_METRICS,
                new AdminNodeRequest(SELF.value(), false), CLIENT);

        assertSame(localSnapshot, response);
        assertTrue(rpc.calls.isEmpty());
    }

    @Test
    void metricsDeOutroNoEncaminhaUmaVezMarcandoForwarded() {
        NodeMetricsSnapshot remote = fixedSnapshot("storage-b");
        rpc.responseFor("storage-b", remote);

        NodeMetricsSnapshot response = (NodeMetricsSnapshot) handler.handle(Commands.ADMIN_METRICS,
                new AdminNodeRequest("storage-b", false), CLIENT);

        assertSame(remote, response);
        assertEquals(1, rpc.calls.size());
        RecordingRpc.Call call = rpc.calls.get(0);
        assertEquals(NodeId.of("storage-b"), call.target());
        assertEquals(Commands.ADMIN_METRICS, call.command());
        AdminNodeRequest forwardedRequest = (AdminNodeRequest) call.body();
        assertEquals("storage-b", forwardedRequest.nodeId());
        assertTrue(forwardedRequest.forwarded(), "o encaminhamento deve marcar forwarded=true");
    }

    @Test
    void metricsJaEncaminhadoNaoEncadeiaOutroSalto() {
        assertThrows(IllegalStateException.class, () -> handler.handle(Commands.ADMIN_METRICS,
                new AdminNodeRequest("storage-c", true), CLIENT));
        assertTrue(rpc.calls.isEmpty(), "não deveria nem tentar um segundo encaminhamento");
    }

    @Test
    void rebalanceForaDoLiderRespondeNotLeaderComOIdDoLiderConhecido() {
        leaderView.leader = false;
        leaderView.leaderId = Optional.of("storage-b");

        AdminRebalanceResponse response =
                (AdminRebalanceResponse) handler.handle(Commands.ADMIN_REBALANCE, null, CLIENT);

        assertEquals(SeriesStatus.NOT_LEADER, response.status());
        assertEquals("storage-b", response.leaderNodeId());
    }

    @Test
    void rebalanceNoLiderDisparaCicloEDevolvePlanejadoEIniciado() {
        leaderView.leader = true;

        AdminRebalanceResponse response =
                (AdminRebalanceResponse) handler.handle(Commands.ADMIN_REBALANCE, null, CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(SELF.value(), response.leaderNodeId());
        // Catálogo vazio (nenhum StorageNodeStatus/placement registrado neste teste) -> nada a mover.
        assertEquals(0, response.planned());
        assertEquals(0, response.started());
    }

    @Test
    void rebalanceNoLiderDevolveOsDestinosExcluidosPelaReplicaDoCatalogo() {
        leaderView.leader = true;
        leaderView.reachable.add("storage-lag");
        catalog.putNodeStatus(new StorageNodeStatus("storage-lag", NodeState.ACTIVE, 0, 0, 0, 1_000L,
                DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL,
                new CatalogReplicaStatus(false, 5_000L, 9_000L, 4_001L, false, false, true)));

        AdminRebalanceResponse response =
                (AdminRebalanceResponse) handler.handle(Commands.ADMIN_REBALANCE, null, CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(Map.of("storage-lag", "lag=5000>1000"), response.excludedDestinations());
    }

    @Test
    void drainForaDoLiderRespondeNotLeaderComOIdDoLiderConhecido() {
        leaderView.leader = false;
        leaderView.leaderId = Optional.of("storage-b");

        AdminNodeStatusResponse response =
                (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_DRAIN, new AdminNodeRequest("storage-a", false), CLIENT);

        assertEquals(SeriesStatus.NOT_LEADER, response.status());
        assertEquals("storage-b", response.leaderNodeId());
        assertNull(response.nodeStatus());
    }

    @Test
    void drainNoLiderMarcaNoComoDrainingEDisparaRebalance() {
        leaderView.leader = true;
        // Nenhum outro nó ACTIVE alcançável para receber as séries: o ciclo de rebalanceamento
        // disparado pelo drain() não consegue mover nada (RebalancePlanner desiste sem destino), então
        // o nó permanece DRAINING — a promoção a DRAINED só acontece quando ele fica sem série alguma.
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 3, 0, 0, 1_000L));
        catalog.putPlacement("series-1", SeriesPlacement.active("storage-a", 1_000L));

        AdminNodeStatusResponse response =
                (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_DRAIN, new AdminNodeRequest("storage-a", false), CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(NodeState.DRAINING, response.nodeStatus().state());
        assertEquals(NodeState.DRAINING, catalog.nodeStatusLocal("storage-a").orElseThrow().state());
    }

    @Test
    void drainDeNoDesconhecidoRespondeError() {
        leaderView.leader = true;

        AdminNodeStatusResponse response =
                (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_DRAIN, new AdminNodeRequest("storage-x", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("storage-x"));
    }

    @Test
    void activateNoLiderMarcaNoComoActive() {
        leaderView.leader = true;
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.DRAINING, 0, 0, 0, 1_000L));

        AdminNodeStatusResponse response =
                (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_ACTIVATE, new AdminNodeRequest("storage-a", false), CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(NodeState.ACTIVE, response.nodeStatus().state());
        assertEquals(NodeState.ACTIVE, catalog.nodeStatusLocal("storage-a").orElseThrow().state());
    }

    @Test
    void drainEIdempotenteSobreUmNoJaDraining() {
        leaderView.leader = true;
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.DRAINING, 0, 0, 0, 1_000L));

        AdminNodeStatusResponse response =
                (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_DRAIN, new AdminNodeRequest("storage-a", false), CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(NodeState.DRAINING, response.nodeStatus().state());
    }

    // ---- 8.16.0: manutenção e merge de status (T8) ----

    private static StorageNodeStatus capable(NodeState state, long seriesCount) {
        return new StorageNodeStatus("storage-a", state, seriesCount, 0, 0, 1_000L, DistributionMode.COUNT, 1, 0,
                StorageCapabilities.ALL);
    }

    private static NodeStatusReport report(String nodeId, long seriesCount) {
        return NodeStatusReport.from(new StorageNodeStatus(nodeId, NodeState.ACTIVE, seriesCount, 10, 1_000, 5_000L,
                DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL));
    }

    @Test
    void statusReportMesclaPreservandoStateEManutencaoDoAdmin() {
        leaderView.leader = true;
        catalog.putNodeStatus(capable(NodeState.DRAINING, 1)
                .withMaintenance(new MaintenanceInfo(7_000L, "admin", "reboot"), 1_000L));

        AdminNodeStatusResponse response = (AdminNodeStatusResponse) handler.handle(Commands.NODE_STATUS_REPORT,
                report("storage-a", 9), CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        StorageNodeStatus stored = catalog.nodeStatusLocal("storage-a").orElseThrow();
        assertEquals(NodeState.DRAINING, stored.state());
        assertEquals(new MaintenanceInfo(7_000L, "admin", "reboot"), stored.maintenance().orElseThrow());
        assertEquals(9, stored.seriesCount());
        assertEquals(StorageCapabilities.ALL, stored.capabilities());
        assertEquals(response.nodeStatus(), stored);
    }

    @Test
    void statusReportDeNoSemHistoricoEntraActiveForaDeManutencao() {
        leaderView.leader = true;

        handler.handle(Commands.NODE_STATUS_REPORT, report("storage-new", 0), CLIENT);

        StorageNodeStatus stored = catalog.nodeStatusLocal("storage-new").orElseThrow();
        assertEquals(NodeState.ACTIVE, stored.state());
        assertFalse(stored.inMaintenance());
    }

    @Test
    void statusReportForaDoLiderRespondeNotLeader() {
        leaderView.leader = false;
        leaderView.leaderId = Optional.of("storage-b");

        AdminNodeStatusResponse response = (AdminNodeStatusResponse) handler.handle(Commands.NODE_STATUS_REPORT,
                report("storage-a", 1), CLIENT);

        assertEquals(SeriesStatus.NOT_LEADER, response.status());
        assertEquals("storage-b", response.leaderNodeId());
        assertTrue(catalog.nodeStatusLocal("storage-a").isEmpty());
    }

    @Test
    void liderComNodesAtrasadoNaoAtendeMergeNemAdminNemForget() {
        leaderView.leader = true;
        AdminRequestHandler fenced = forgetHandler(new CopyOnWriteArrayList<>());
        fenced.nodesCatchUp(() -> false);
        catalog.putNodeStatus(capable(NodeState.ACTIVE, 0));

        for (var call : List.<Map.Entry<String, Object>>of(
                Map.entry(Commands.NODE_STATUS_REPORT, report("storage-a", 5)),
                Map.entry(Commands.ADMIN_DRAIN, new AdminNodeRequest("storage-a", false)),
                Map.entry(Commands.ADMIN_ACTIVATE, new AdminNodeRequest("storage-a", false)),
                Map.entry(Commands.ADMIN_MAINTENANCE, new AdminMaintenanceRequest("storage-a", true, null)))) {
            AdminNodeStatusResponse response = (AdminNodeStatusResponse) fenced.handle(call.getKey(), call.getValue(), CLIENT);
            assertEquals(SeriesStatus.ERROR, response.status(), call.getKey());
            assertTrue(response.message().contains("ngrrd.nodes"), call.getKey());
        }
        AdminForgetResponse forgetResponse = (AdminForgetResponse) fenced.handle(Commands.ADMIN_FORGET,
                forget("storage-a", false), CLIENT);
        assertEquals(SeriesStatus.ERROR, forgetResponse.status());
        StorageNodeStatus untouched = catalog.nodeStatusLocal("storage-a").orElseThrow();
        assertEquals(0, untouched.seriesCount());
        assertEquals(NodeState.ACTIVE, untouched.state());
        assertFalse(untouched.inMaintenance());

        fenced.nodesCatchUp(() -> true);
        AdminNodeStatusResponse ok = (AdminNodeStatusResponse) fenced.handle(Commands.NODE_STATUS_REPORT,
                report("storage-a", 5), CLIENT);
        assertEquals(SeriesStatus.OK, ok.status());
    }

    @Test
    void maintenanceNoLiderMarcaEDesmarcaSemMudarOState() {
        leaderView.leader = true;
        catalog.putNodeStatus(capable(NodeState.DRAINING, 1));
        catalog.putPlacement("series-1", SeriesPlacement.active("storage-a", 1_000L));

        AdminNodeStatusResponse on = (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_MAINTENANCE,
                new AdminMaintenanceRequest("storage-a", true, "troca de disco"), CLIENT);

        assertEquals(SeriesStatus.OK, on.status());
        assertEquals(NodeState.DRAINING, on.nodeStatus().state());
        var info = on.nodeStatus().maintenance().orElseThrow();
        assertEquals(CLIENT.value(), info.requestedBy());
        assertEquals("troca de disco", info.reason());

        AdminNodeStatusResponse off = (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_MAINTENANCE,
                new AdminMaintenanceRequest("storage-a", false, null), CLIENT);

        assertEquals(SeriesStatus.OK, off.status());
        assertEquals(NodeState.DRAINING, off.nodeStatus().state());
        assertFalse(off.nodeStatus().inMaintenance());
    }

    @Test
    void maintenanceForaDoLiderRespondeNotLeader() {
        leaderView.leader = false;
        leaderView.leaderId = Optional.of("storage-b");

        AdminNodeStatusResponse response = (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_MAINTENANCE,
                new AdminMaintenanceRequest("storage-a", true, null), CLIENT);

        assertEquals(SeriesStatus.NOT_LEADER, response.status());
        assertEquals("storage-b", response.leaderNodeId());
    }

    @Test
    void maintenanceDeNoDesconhecidoRespondeError() {
        leaderView.leader = true;

        AdminNodeStatusResponse response = (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_MAINTENANCE,
                new AdminMaintenanceRequest("storage-x", true, null), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("storage-x"));
    }

    @Test
    void drainDeNoEmManutencaoRespondeErrorComAOrientacao() {
        leaderView.leader = true;
        catalog.putNodeStatus(capable(NodeState.ACTIVE, 0));
        handler.handle(Commands.ADMIN_MAINTENANCE, new AdminMaintenanceRequest("storage-a", true, null), CLIENT);

        AdminNodeStatusResponse response = (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_DRAIN,
                new AdminNodeRequest("storage-a", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("--off"), response.message());
    }

    @Test
    void reportsConcorrentesAoAdminNuncaApagamAManutencao() throws Exception {
        leaderView.leader = true;
        catalog.putNodeStatus(capable(NodeState.ACTIVE, 0));
        var pool = java.util.concurrent.Executors.newFixedThreadPool(4);
        try {
            var reports = new java.util.ArrayList<java.util.concurrent.Future<?>>();
            for (int i = 0; i < 200; i++) {
                int n = i;
                reports.add(pool.submit(() -> handler.handle(Commands.NODE_STATUS_REPORT, report("storage-a", n), CLIENT)));
            }
            pool.submit(() -> handler.handle(Commands.ADMIN_MAINTENANCE,
                    new AdminMaintenanceRequest("storage-a", true, "rolling"), CLIENT)).get(10, TimeUnit.SECONDS);
            for (var future : reports) {
                future.get(10, TimeUnit.SECONDS);
            }
            // Depois de marcada, nenhum report (anterior ou posterior) pode ter apagado a manutenção.
            for (int i = 0; i < 50; i++) {
                handler.handle(Commands.NODE_STATUS_REPORT, report("storage-a", i), CLIENT);
            }
        } finally {
            pool.shutdownNow();
        }

        assertTrue(catalog.nodeStatusLocal("storage-a").orElseThrow().inMaintenance());
    }

    @Test
    void maintenanceEmNoSemNodeStatusReportRespondeErrorComAMensagemExata() {
        leaderView.leader = true;
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 0, 0, 0, 1_000L));

        AdminNodeStatusResponse response = (AdminNodeStatusResponse) handler.handle(Commands.ADMIN_MAINTENANCE,
                new AdminMaintenanceRequest("storage-a", true, null), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertEquals("nó storage-a sem suporte a manutenção (versão anterior à 8.16)", response.message());
        assertFalse(catalog.nodeStatusLocal("storage-a").orElseThrow().inMaintenance());
    }

    @Test
    void recusasPorCatchUpGeramNoMaximoUmWarnPorJanela() {
        leaderView.leader = true;
        handler.nodesCatchUp(() -> false);
        java.util.List<String> warnings = new CopyOnWriteArrayList<>();
        java.util.logging.Logger logger = java.util.logging.Logger.getLogger(AdminRequestHandler.class.getName());
        java.util.logging.Handler capture = new java.util.logging.Handler() {
            @Override
            public void publish(java.util.logging.LogRecord record) {
                if (record.getMessage() != null && record.getMessage().startsWith("NGRRD_NODES_CATCHUP_PENDING")) {
                    warnings.add(record.getMessage());
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        logger.addHandler(capture);
        try {
            for (int i = 0; i < 5; i++) {
                handler.handle(Commands.NODE_STATUS_REPORT, report("storage-a", i), CLIENT);
            }
        } finally {
            logger.removeHandler(capture);
        }

        assertEquals(1, warnings.size(), warnings.toString());
        assertTrue(warnings.get(0).contains("recusados=1"), warnings.get(0));
    }

    // ---- ngrrd.admin.forget (revisão #178, B9) ----

    private AdminRequestHandler forgetHandler(List<String> decommissioned) {
        Predicate<String> decommissioner = nodeId -> decommissioned.add(nodeId);
        return new AdminRequestHandler(node.transport(), SELF, leaderView, catalog, () -> localSnapshot, rpc,
                rebalancer, adminService, coordinator, PlacementRules.NONE, decommissioner);
    }

    private static AdminNodeRequest forget(String nodeId, boolean forwarded) {
        return new AdminNodeRequest(nodeId, forwarded);
    }

    @Test
    void forgetForaDoLiderRespondeNotLeaderComOIdDoLiderConhecido() {
        leaderView.leader = false;
        leaderView.leaderId = Optional.of("storage-b");
        List<String> decommissioned = new CopyOnWriteArrayList<>();

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.NOT_LEADER, response.status());
        assertEquals("storage-b", response.leaderNodeId());
        assertTrue(decommissioned.isEmpty(), "fora do líder nada é esquecido");
    }

    @Test
    void forgetSemDecommissionerRespondeError() {
        leaderView.leader = true;

        AdminForgetResponse response =
                (AdminForgetResponse) handler.handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("não suportado"), response.message());
    }

    @Test
    void forgetRecusaNoAindaAlcancavel() {
        leaderView.leader = true;
        leaderView.reachable.add("storage-old");
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("alcançável"), response.message());
        assertTrue(decommissioned.isEmpty());
        assertTrue(catalog.nodeStatusLocal("storage-old").isPresent(), "o catálogo não é tocado numa recusa");
    }

    @Test
    void forgetRecusaNoComSeriesOuMigracoesDeEntradaNoCatalogo() {
        leaderView.leader = true;
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINING, 1, 0, 0, 1_000L));
        catalog.putPlacement("series-1", SeriesPlacement.active("storage-old", 1_000L));

        AdminForgetResponse owned = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);
        assertEquals(SeriesStatus.ERROR, owned.status());
        assertTrue(owned.message().contains("1 série(s)"), owned.message());

        catalog.removePlacement("series-1");
        catalog.putPlacement("series-2", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-a", 1_000L), "storage-old", "m-1", 1_000L));
        AdminForgetResponse inbound = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);
        assertEquals(SeriesStatus.ERROR, inbound.status());
        assertTrue(inbound.message().contains("1 migração(ões) de entrada"), inbound.message());
        assertTrue(decommissioned.isEmpty());
    }

    @Test
    void forgetRecusaOProprioLider() {
        leaderView.leader = true;
        List<String> decommissioned = new CopyOnWriteArrayList<>();

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget(SELF.value(), false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(decommissioned.isEmpty());
    }

    @Test
    void forgetNoLiderPropagaAosStoragesAlcancaveisEsqueceLocalmenteERemoveDoCatalogo() {
        leaderView.leader = true;
        leaderView.reachable.add("storage-a");
        // "storage-c" está no catálogo mas caído: não recebe a ordem e volta em failedOn.
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putNodeStatus(new StorageNodeStatus(SELF.value(), NodeState.ACTIVE, 2, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 2, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-c", NodeState.ACTIVE, 2, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        catalog.putPlacement("series-1", SeriesPlacement.active("storage-a", 1_000L));
        rpc.responseFor("storage-a", new AdminForgetResponse(SeriesStatus.OK, null, "storage-old",
                List.of("storage-a"), List.of(), null));

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(SELF.value(), response.leaderNodeId());
        assertEquals("storage-old", response.nodeId());
        assertEquals(List.of("storage-a", SELF.value()), response.forgottenOn());
        assertEquals(List.of("storage-c"), response.failedOn());
        assertTrue(response.message().contains("storage-c"), response.message());
        assertEquals(List.of("storage-old"), decommissioned, "o líder esquece o peer no seu próprio transporte");
        assertTrue(catalog.nodeStatusLocal("storage-old").isEmpty(), "o nó sai do catálogo");
        assertTrue(catalog.placementsLocal().containsKey("series-1"), "placements de outros nós ficam");
        List<RecordingRpc.Call> forwarded = rpc.calls.stream()
                .filter(call -> Commands.ADMIN_FORGET.equals(call.command())).toList();
        assertEquals(1, forwarded.size(), "só o storage alcançável recebe a ordem: " + rpc.calls);
        assertEquals(NodeId.of("storage-a"), forwarded.get(0).target());
        assertEquals(new AdminNodeRequest("storage-old", true), forwarded.get(0).body());
    }

    @Test
    void forgetPropagadoPeloLiderSoEsqueceNoTransporteLocal() {
        leaderView.leader = false;
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", true), CLIENT);

        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(List.of(SELF.value()), response.forgottenOn());
        assertEquals(List.of("storage-old"), decommissioned);
        assertTrue(rpc.calls.stream().noneMatch(call -> Commands.ADMIN_FORGET.equals(call.command())),
                "um seguidor nunca re-propaga");
        assertTrue(catalog.nodeStatusLocal("storage-old").isPresent(), "só o líder mexe no catálogo");
    }

    @Test
    void forgetComAlocadorDeEpocaPropagaOTetoAntesDeTirarONoDoCatalogo() {
        leaderView.leader = true;
        leaderView.reachable.add("storage-a");
        catalog.putNodeStatus(new StorageNodeStatus(SELF.value(), NodeState.ACTIVE, 0, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 0, 0, 0, 1_000L));
        // O alvo foi admitido como votante: o campo só sai com o forget.
        catalog.putNodeStatus(voterReport("storage-old", withProvider()).mergeInto(
                Optional.of(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L)))
                .withWriterEpochVoterSince(1_000L));
        assertTrue(catalog.nodeStatusLocal("storage-old").orElseThrow().writerEpochVoter());
        rpc.responseFor("storage-a", new AdminForgetResponse(SeriesStatus.OK, null, "storage-old",
                List.of("storage-a"), List.of(), null));
        WriterEpochFixtures.FakeVoters voters = WriterEpochFixtures.FakeVoters.ready(SELF.value(), "storage-a",
                "storage-old");
        voters.state("storage-old").sync(700);
        voters.down.add("storage-old");
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        AdminRequestHandler forgetter = forgetHandler(decommissioned);
        try (WriterEpochAllocator allocator = epochAllocator(voters)) {
            forgetter.writerEpochAllocator(allocator, Duration.ofSeconds(2));

            AdminForgetResponse response = (AdminForgetResponse) forgetter.handle(Commands.ADMIN_FORGET,
                    forget("storage-old", false), CLIENT);

            assertEquals(SeriesStatus.OK, response.status(), response.message());
            assertTrue(catalog.nodeStatusLocal("storage-old").isEmpty());
            assertEquals(List.of("storage-old"), decommissioned);
            assertTrue(voters.syncs.get() >= 2, "SYNC à maioria de V menos o alvo antes da remoção");
            assertTrue(voters.state("storage-a").isReady() && voters.state(SELF.value()).isReady());
        }
    }

    @Test
    void forgetSemMaioriaParaOTetoDeEpocaFalhaSemEfeito() {
        leaderView.leader = true;
        catalog.putNodeStatus(new StorageNodeStatus(SELF.value(), NodeState.ACTIVE, 0, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 0, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        WriterEpochFixtures.FakeVoters voters = WriterEpochFixtures.FakeVoters.ready(SELF.value(), "storage-a",
                "storage-old");
        voters.down.addAll(Set.of("storage-a", "storage-old"));
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        AdminRequestHandler forgetter = forgetHandler(decommissioned);
        try (WriterEpochAllocator allocator = epochAllocator(voters)) {
            forgetter.writerEpochAllocator(allocator, Duration.ofSeconds(2));

            AdminForgetResponse response = (AdminForgetResponse) forgetter.handle(Commands.ADMIN_FORGET,
                    forget("storage-old", false), CLIENT);

            assertEquals(SeriesStatus.ERROR, response.status());
            assertTrue(response.message().contains("teto de época não propagado"), response.message());
            assertTrue(catalog.nodeStatusLocal("storage-old").isPresent(), "o nó fica no catálogo");
            assertTrue(decommissioned.isEmpty(), "nenhum transporte esqueceu o peer");
            assertTrue(rpc.calls.stream().noneMatch(call -> Commands.ADMIN_FORGET.equals(call.command())));
        }
    }

    @Test
    void votanteDeEpocaVemDaAdmissaoNoCatalogoInclusiveParaOLider() {
        WriterEpochState ready = WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, 0);
        // Líder com teto pronto, mas o status com a capacidade ainda não foi mesclado: não vota nem "já votou".
        catalog.putNodeStatus(voterReport(SELF.value(), StorageCapabilities.ALL).mergeInto(Optional.empty()));
        // Par admitido que reiniciou com o teto corrompido.
        StorageNodeStatus announced = voterReport("storage-a", withProvider()).mergeInto(Optional.empty())
                .withWriterEpochVoterSince(1_000L);
        catalog.putNodeStatus(voterReport("storage-a", Set.of(StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT,
                StorageCapabilities.WRITER_EPOCH_ACQUIRE)).mergeInto(Optional.of(announced)));
        WriterEpochAllocator.Membership membership = WriterEpochRequestHandler.membership(catalog, SELF, ready,
                () -> true);

        assertFalse(membership.votes(SELF.value()), "o teto local pronto sozinho não faz o líder votar");
        assertFalse(membership.everVoted(SELF.value()));
        assertTrue(membership.everVoted("storage-a"), "campo pegajoso sobrevive ao reinício corrompido");
        assertFalse(membership.votes("storage-a"));
        assertTrue(membership.corrupt("storage-a"));
        assertFalse(membership.bootstrapPending("storage-a"));

        // Anunciar o provider não basta: o líder é candidato até a admissão.
        catalog.putNodeStatus(voterReport(SELF.value(), withProvider())
                .mergeInto(catalog.nodeStatusLocal(SELF.value())));
        assertFalse(membership.votes(SELF.value()));
        assertTrue(membership.candidate(SELF.value()));
        assertTrue(membership.bootstrapPending(SELF.value()));

        catalog.putNodeStatus(catalog.nodeStatusLocal(SELF.value()).orElseThrow().withWriterEpochVoterSince(2_000L));
        assertTrue(membership.votes(SELF.value()));
        assertTrue(membership.everVoted(SELF.value()));
        assertFalse(membership.candidate(SELF.value()));
    }

    @Test
    void mergeDoLiderNuncaApagaOVotanteDeEpocaNemComReportSemOCampo() {
        leaderView.leader = true;
        catalog.putNodeStatus(voterReport("storage-a", withProvider()).mergeInto(Optional.empty())
                .withWriterEpochVoterSince(1_000L));
        long since = catalog.nodeStatusLocal("storage-a").orElseThrow().writerEpochVoterSince();

        // Report de um nó 8.15 em rollback: sem a capacidade e sem o campo.
        AdminNodeStatusResponse response = (AdminNodeStatusResponse) handler.handle(Commands.NODE_STATUS_REPORT,
                voterReport("storage-a", Set.of(StorageCapabilities.CATALOG_LOOKUP)), SELF);

        assertEquals(SeriesStatus.OK, response.status(), response.message());
        assertEquals(since, catalog.nodeStatusLocal("storage-a").orElseThrow().writerEpochVoterSince());
    }

    private static Set<String> withProvider() {
        Set<String> capabilities = new java.util.HashSet<>(StorageCapabilities.ALL);
        capabilities.add(StorageCapabilities.WRITER_EPOCH_PROVIDER);
        return capabilities;
    }

    private static NodeStatusReport voterReport(String nodeId, Set<String> capabilities) {
        return new NodeStatusReport(nodeId, 0, 0, 0, 1_000L, DistributionMode.COUNT, 1.0, 0, capabilities, null, 0, 0,
                null);
    }

    @Test
    void registroDeNoNovoSoAconteceSobOLockDoAlocadorEOJaRegistradoNaoEspera() throws Exception {
        leaderView.leader = true;
        catalog.putNodeStatus(voterReport("storage-a", StorageCapabilities.ALL).mergeInto(Optional.empty()));
        WriterEpochFixtures.FakeVoters voters = WriterEpochFixtures.FakeVoters.ready("storage-a");
        try (WriterEpochAllocator allocator = epochAllocator(voters)) {
            handler.writerEpochAllocator(allocator, Duration.ofMillis(200));
            CountDownLatch held = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread holder = Thread.ofVirtual().start(() -> allocator.serialized(() -> {
                held.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return null;
            }, Duration.ofSeconds(5)));
            assertTrue(held.await(5, TimeUnit.SECONDS));

            // Nó já registrado: mescla só sob o lock do nó, sem esperar o alocador.
            AdminNodeStatusResponse known = (AdminNodeStatusResponse) handler.handle(Commands.NODE_STATUS_REPORT,
                    voterReport("storage-a", StorageCapabilities.ALL), SELF);
            assertEquals(SeriesStatus.OK, known.status(), known.message());
            // Nó novo: o registro exige o lock do alocador, ocupado aqui.
            AdminNodeStatusResponse blocked = (AdminNodeStatusResponse) handler.handle(Commands.NODE_STATUS_REPORT,
                    voterReport("storage-new", StorageCapabilities.ALL), SELF);
            assertEquals(SeriesStatus.ERROR, blocked.status());
            assertTrue(catalog.nodeStatusLocal("storage-new").isEmpty(), "sem o lock do alocador, nada é registrado");

            release.countDown();
            holder.join(5_000L);
            AdminNodeStatusResponse registered = (AdminNodeStatusResponse) handler.handle(
                    Commands.NODE_STATUS_REPORT, voterReport("storage-new", StorageCapabilities.ALL), SELF);
            assertEquals(SeriesStatus.OK, registered.status(), registered.message());
            assertTrue(catalog.nodeStatusLocal("storage-new").isPresent());
        }
    }

    @Test
    void reportDeNoEsquecidoNaoORegistraDeNovoForaDoLockDoAlocador() throws Exception {
        // O forget roda sob o lock do alocador e tira o nó do catálogo; um report que chega nesse meio-tempo não
        // encontra o nó sob o lock dele e precisa do lock do alocador para registrá-lo de novo.
        leaderView.leader = true;
        catalog.putNodeStatus(voterReport("storage-gone", StorageCapabilities.ALL).mergeInto(Optional.empty()));
        WriterEpochFixtures.FakeVoters voters = WriterEpochFixtures.FakeVoters.ready("storage-gone");
        try (WriterEpochAllocator allocator = epochAllocator(voters)) {
            handler.writerEpochAllocator(allocator, Duration.ofMillis(200));
            CountDownLatch removed = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread forget = Thread.ofVirtual().start(() -> allocator.serialized(() -> {
                catalog.removeNodeStatus("storage-gone");
                removed.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return null;
            }, Duration.ofSeconds(5)));
            assertTrue(removed.await(5, TimeUnit.SECONDS));

            AdminNodeStatusResponse late = (AdminNodeStatusResponse) handler.handle(Commands.NODE_STATUS_REPORT,
                    voterReport("storage-gone", StorageCapabilities.ALL), SELF);

            assertEquals(SeriesStatus.ERROR, late.status(), "o novo registro espera o forget terminar");
            assertTrue(catalog.nodeStatusLocal("storage-gone").isEmpty(), "o nó esquecido não volta por fora do lock");
            release.countDown();
            forget.join(5_000L);
        }
    }

    /** Alocador de época sobre {@code voters}, com {@code V} lido do catálogo deste teste. */
    private WriterEpochAllocator epochAllocator(WriterEpochFixtures.FakeVoters voters) {
        return new WriterEpochAllocator(voters, WriterEpochFixtures.membership(() -> catalog.nodesLocal().stream()
                .map(StorageNodeStatus::nodeId).collect(Collectors.toUnmodifiableSet()), voters), Clock.systemUTC(),
                Duration.ofSeconds(1));
    }

    /** {@link PlacementRequestHandler.LeaderView} fake, sem {@code ClusterCoordinator}/{@code Transport} reais. */
    private static final class LeaderViewFake implements PlacementRequestHandler.LeaderView {
        private boolean leader;
        private Optional<String> leaderId = Optional.empty();
        private final Set<String> reachable = ConcurrentHashMap.newKeySet();

        @Override
        public boolean isLeader() {
            return leader;
        }

        @Override
        public Optional<String> leaderId() {
            return leaderId;
        }

        @Override
        public Set<String> reachableNodeIds() {
            return Set.copyOf(reachable);
        }
    }

    /** {@link ClusterRpc} fake: grava toda chamada e devolve a resposta programada por {@link #responseFor}. */
    private static final class RecordingRpc implements ClusterRpc {
        record Call(NodeId target, String command, Object body) {
        }

        private final List<Call> calls = new CopyOnWriteArrayList<>();
        private final Map<String, Object> responsesByTargetId = new ConcurrentHashMap<>();

        void responseFor(String targetNodeId, Object response) {
            responsesByTargetId.put(targetNodeId, response);
        }

        @Override
        @SuppressWarnings("unchecked")
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            calls.add(new Call(target, command, body));
            Object response = responsesByTargetId.get(target.value());
            if (response == null) {
                throw new IllegalStateException("nenhuma resposta programada para " + target);
            }
            return (R) response;
        }

        @Override
        public NodeId localId() {
            return SELF;
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.empty();
        }
    }

    /**
     * {@link ClusterRpc} fake: {@code MIGRATE_START} bloqueia em {@code releaseStart} até ser liberado
     * (contando cada chamada em {@code startCalls}); {@code MIGRATE_STATUS} confirma
     * {@code COMMITTED} de cara; {@code MIGRATE_FINISH}/{@code MIGRATE_ABORT} respondem OK — mesmo
     * padrão de {@code RebalancerTest.BlockingMigrationRpc}, usado aqui só para manter 2 migrações
     * reais em curso tempo suficiente para observar {@code activeMigrationCount()}.
     */
    private static final class BlockingMigrationRpc implements ClusterRpc {
        private final CountDownLatch releaseStart;
        private final AtomicInteger startCalls = new AtomicInteger();

        BlockingMigrationRpc(CountDownLatch releaseStart) {
            this.releaseStart = releaseStart;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            return (R) switch (command) {
                case Commands.MIGRATE_START -> {
                    startCalls.incrementAndGet();
                    try {
                        if (!releaseStart.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("releaseStart nunca veio");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    yield MigrateResponse.of(MigrateStatus.OK, null);
                }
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
            return NodeId.of("test-admin-migrations");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.empty();
        }
    }
}
