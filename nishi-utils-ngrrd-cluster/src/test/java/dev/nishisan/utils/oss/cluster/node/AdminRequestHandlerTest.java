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
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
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
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminMaintenanceRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminRebalanceResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochAdmitRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochInitRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochResetRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochResponse;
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
import java.util.HashSet;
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
        assertFalse(inbound.message().contains("drene-o"), "drenar não tira migração de entrada: " + inbound.message());
        assertTrue(inbound.message().contains("reinicie o líder")
                && inbound.message().contains("\"Migração parada em MIGRATING\""), inbound.message());
        assertFalse(inbound.message().contains("não há comando"), "tem saída, mesmo com o nó perdido: " + inbound.message());
        assertTrue(decommissioned.isEmpty());
    }

    @Test
    void forgetRecusaNoQueAindaEDonoDeSerieMigrando() {
        leaderView.leader = true;
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        // Registros parados: nenhuma condução em curso neste líder. A série de outro dono não conta.
        catalog.putPlacement("series-2", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-old", 1_000L), "storage-b", "m-2", 1_000L));
        catalog.putPlacement("series-1", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-old", 1_000L), "storage-a", "m-1", 1_000L));
        catalog.putPlacement("series-0", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-a", 1_000L), "storage-b", "m-0", 1_000L));

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("2 série(s) em MIGRATING (ex.: series-1 -> storage-a)"),
                response.message());
        assertTrue(response.message().contains("reinicie o líder"), response.message());
        // Origem perdida, destinos em outros nós: trocar o líder resolve, desde que o destino responda.
        assertTrue(response.message().contains("Se o nó não volta mais, reinicie só o líder")
                && response.message().contains("destino em REACHABLE=true"), response.message());
        assertFalse(response.message().contains("não reinicie o líder"), response.message());
        assertTrue(decommissioned.isEmpty());
        assertTrue(catalog.nodeStatusLocal("storage-old").isPresent(), "o catálogo não é tocado numa recusa");
    }

    @Test
    void forgetNaoMandaReiniciarOLiderQueEDestinoDaMigracaoDeUmNoPerdido() {
        leaderView.leader = true;
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        // O exemplo da mensagem (menor chave) vai para outro nó: basta uma série com destino no líder.
        catalog.putPlacement("series-1", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-old", 1_000L), "storage-a", "m-1", 1_000L));
        catalog.putPlacement("series-2", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-old", 1_000L), SELF.value(), "m-2", 1_000L));

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("Se o nó não volta mais, não reinicie o líder")
                && response.message().contains("Não há procedimento testado"), response.message());
        assertFalse(response.message().contains("reinicie só o líder"), response.message());
        assertTrue(decommissioned.isEmpty());
        assertTrue(catalog.nodeStatusLocal("storage-old").isPresent(), "o catálogo não é tocado numa recusa");
    }

    @Test
    void forgetIgnoraMigracaoDeOutroDonoParaOLiderAoOrientarOReinicio() {
        leaderView.leader = true;
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        catalog.putPlacement("series-1", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-old", 1_000L), "storage-a", "m-1", 1_000L));
        catalog.putPlacement("series-2", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-b", 1_000L), SELF.value(), "m-2", 1_000L));

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(new CopyOnWriteArrayList<>())
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertTrue(response.message().contains("reinicie só o líder"), response.message());
    }

    @Test
    void forgetRecusaMandaAguardarQuandoOLiderConduzAMigracao() throws Exception {
        leaderView.leader = true;
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINING, 1, 0, 0, 1_000L));
        catalog.putNodeStatus(new StorageNodeStatus("storage-b", NodeState.ACTIVE, 0, 0, 0, 1_000L));
        catalog.putPlacement("series-x", SeriesPlacement.active("storage-old", 1_000L)
                .withGeometry(geometryId, true, 1_000L));
        CountDownLatch releaseStart = new CountDownLatch(1);
        BlockingMigrationRpc migrationRpc = new BlockingMigrationRpc(releaseStart);
        MigrationCoordinator busyCoordinator = new MigrationCoordinator(catalog, migrationRpc, leaderView, 2,
                Duration.ofMillis(20), Duration.ofSeconds(10), Clock.systemUTC());
        Predicate<String> decommissioner = nodeId -> decommissioned.add(nodeId);
        AdminRequestHandler busyHandler = new AdminRequestHandler(node.transport(), SELF, leaderView, catalog,
                () -> localSnapshot, rpc, rebalancer, adminService, busyCoordinator, PlacementRules.NONE, decommissioner);
        try {
            busyCoordinator.migrate("series-x", "storage-old", "storage-b");
            awaitTrue("a migração deveria ter chamado MIGRATE_START", () -> migrationRpc.startCalls.get() >= 1);

            AdminForgetResponse response = (AdminForgetResponse) busyHandler.handle(Commands.ADMIN_FORGET,
                    forget("storage-old", false), CLIENT);

            assertEquals(SeriesStatus.ERROR, response.status());
            assertTrue(response.message().contains("1 série(s) em MIGRATING (ex.: series-x -> storage-b)"),
                    response.message());
            assertTrue(response.message().contains("o líder está conduzindo") && response.message().contains("aguarde"),
                    response.message());
            assertFalse(response.message().contains("reinicie"), "nada parado: " + response.message());
            assertFalse(response.message().contains("não há comando"), response.message());
            assertTrue(decommissioned.isEmpty());
            assertTrue(catalog.nodeStatusLocal("storage-old").isPresent(), "o catálogo não é tocado numa recusa");
        } finally {
            releaseStart.countDown();
            awaitTrue("a migração deveria resolver após liberar o latch",
                    () -> busyCoordinator.activeMigrationCount() == 0);
            busyCoordinator.close();
        }
    }

    @Test
    void forgetDeNoPerdidoComSerieDevolvidaAEleERecusadoEDizQueNaoHaComando() {
        leaderView.leader = true;
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        // O nó não volta e o destino não confirmou a cópia: o líder novo desfez a migração (o mesmo registro do abort).
        SeriesPlacement migrating = SeriesPlacement.migrating(
                SeriesPlacement.active("storage-old", 1_000L), "storage-b", "m-1", 1_000L);
        SeriesPlacement returned = SeriesPlacement.aborted(migrating, 2_000L);
        catalog.putPlacement("series-1", returned);

        for (int attempt = 0; attempt < 2; attempt++) {
            AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                    .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

            assertEquals(SeriesStatus.ERROR, response.status(), "repetir não muda a recusa");
            assertTrue(response.message().contains("nó ainda tem 1 série(s)"), response.message());
            assertTrue(response.message().contains("Nesta versão não há comando")
                    && response.message().contains("repetir não resolve")
                    && response.message().contains("\"Nó que não volta mais\""), response.message());
            assertFalse(response.message().contains("reinicie o líder"), "trocar o líder não muda mais nada: "
                    + response.message());
        }
        assertTrue(decommissioned.isEmpty());
        assertTrue(catalog.nodeStatusLocal("storage-old").isPresent());
        assertEquals(returned, catalog.placementStrong("series-1").orElseThrow());
    }

    @Test
    void forgetDizSeriesAtivasEMigrandoNaMesmaRecusa() {
        leaderView.leader = true;
        List<String> decommissioned = new CopyOnWriteArrayList<>();
        catalog.putPlacement("series-1", SeriesPlacement.active("storage-old", 1_000L));
        catalog.putPlacement("series-2", SeriesPlacement.migrating(
                SeriesPlacement.active("storage-old", 1_000L), "storage-a", "m-2", 1_000L));

        AdminForgetResponse response = (AdminForgetResponse) forgetHandler(decommissioned)
                .handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("nó ainda tem 1 série(s) e 0 migração(ões) de entrada"), response.message());
        assertTrue(response.message().contains("1 série(s) em MIGRATING (ex.: series-2 -> storage-a)"),
                response.message());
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

    /** {@link PlacementRequestHandler.LeaderView} fake, sem {@code ClusterCoordinator}/{@code Transport} reais. */
    // ---- 8.16.0: registrador de época do escritor (T14) ----

    /** Registrador em memória com os nós {@code ids}, líder hospedado em {@code SELF}. */
    private static WriterEpochTestCluster.LeaderView epochLeader(WriterEpochTestCluster cluster) {
        return cluster.leader("L", SELF.value(), cluster.ids());
    }

    private AdminRequestHandler epochHandler(WriterEpochAllocator allocator, List<String> decommissioned) {
        AdminRequestHandler epoch = forgetHandler(decommissioned);
        epoch.writerEpochAllocator(allocator, Duration.ofSeconds(5));
        return epoch;
    }

    @Test
    void forgetDeMembroDoRegistradorDecideSemEleAntesDeTirarODoCatalogo() {
        leaderView.leader = true;
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(SELF.value(), "storage-a", "storage-old");
        WriterEpochTestCluster.LeaderView view = epochLeader(cluster);
        view.leader().init(cluster.ids(), Set.of());
        cluster.kill("storage-old");
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        List<String> decommissioned = new CopyOnWriteArrayList<>();

        AdminForgetResponse response = (AdminForgetResponse) epochHandler(new WriterEpochAllocator(view.leader()),
                decommissioned).handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.OK, response.status(), response.message());
        assertEquals(Set.of(SELF.value(), "storage-a"), cluster.reg("storage-a").voters().keySet());
        assertEquals(2, cluster.reg("storage-a").mv());
        assertTrue(catalog.nodeStatusLocal("storage-old").isEmpty());
    }

    @Test
    void forgetDeMembroForaDoCatalogoEAceitoPeloId() {
        // Forget perdido ou rollback: o votante já saiu do catálogo, mas continua em C_s.
        leaderView.leader = true;
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(SELF.value(), "storage-a", "storage-old");
        WriterEpochTestCluster.LeaderView view = epochLeader(cluster);
        view.leader().init(cluster.ids(), Set.of());
        cluster.kill("storage-old");
        assertTrue(catalog.nodeStatusLocal("storage-old").isEmpty());

        AdminForgetResponse response = (AdminForgetResponse) epochHandler(new WriterEpochAllocator(view.leader()),
                new CopyOnWriteArrayList<>()).handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.OK, response.status(), response.message());
        assertEquals(Set.of(SELF.value(), "storage-a"), cluster.reg("storage-a").voters().keySet());
    }

    /**
     * M-1 do Refuter: um líder novo (sem configuração em cache) que não ouve os votantes não pode concluir "não
     * inicializado" e tirar o votante do catálogo sem decidir C_s sem ele.
     */
    @Test
    void forgetComVotantesSilenciososNaoRemoveNadaDoCatalogo() {
        leaderView.leader = true;
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(SELF.value(), "storage-a", "storage-b",
                "storage-old");
        cluster.leader("L0", "storage-a", cluster.ids()).leader()
                .init(Set.of("storage-a", "storage-b", "storage-old"), Set.of());
        cluster.kill("storage-old");
        WriterEpochTestCluster.LeaderView fresh = epochLeader(cluster);
        fresh.unreachable.addAll(Set.of("storage-a", "storage-b"));
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        List<String> decommissioned = new CopyOnWriteArrayList<>();

        AdminForgetResponse response = (AdminForgetResponse) epochHandler(new WriterEpochAllocator(fresh.leader()),
                decommissioned).handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().startsWith("teto de época não propagado: ")
                && response.message().contains("sem resposta de")
                && response.message().contains("writer-epoch-init --expect <nós vivos> --absent"), response.message());
        assertTrue(decommissioned.isEmpty());
        assertTrue(catalog.nodeStatusLocal("storage-old").isPresent(), "nada é removido");
        assertTrue(cluster.reg("storage-a").voters().containsKey("storage-old"));
    }

    /**
     * B-a: o forget de um nó parado antes do init, com nó em silêncio, é recusado sem a flag e segue com
     * {@code assumeUninitialized} no pedido (só o catálogo).
     */
    @Test
    void forgetAntesDoInitComNoSilenciosoSoSegueComAssumeUninitialized() {
        leaderView.leader = true;
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(SELF.value(), "storage-a", "storage-old");
        cluster.kill("storage-old");
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        AdminRequestHandler epoch = epochHandler(new WriterEpochAllocator(epochLeader(cluster).leader()),
                new CopyOnWriteArrayList<>());

        AdminForgetResponse refused = (AdminForgetResponse) epoch.handle(Commands.ADMIN_FORGET,
                new AdminNodeRequest("storage-old", false), CLIENT);
        assertEquals(SeriesStatus.ERROR, refused.status());
        assertTrue(refused.message().contains("--absent storage-old")
                && refused.message().contains("forget-node storage-old --assume-uninitialized"), refused.message());
        assertTrue(catalog.nodeStatusLocal("storage-old").isPresent());

        AdminForgetResponse assumed = (AdminForgetResponse) epoch.handle(Commands.ADMIN_FORGET,
                new AdminNodeRequest("storage-old", false, true), CLIENT);
        assertEquals(SeriesStatus.OK, assumed.status(), assumed.message());
        assertTrue(catalog.nodeStatusLocal("storage-old").isEmpty());
    }

    /** B-7: o prazo total do comando do registrador no líder fica abaixo do requestTimeout (espera do lock). */
    @Test
    void prazoTotalDoComandoDoRegistradorFicaAbaixoDoRequestTimeout() {
        AdminRequestHandler epoch = epochHandler(new WriterEpochAllocator(epochLeader(
                new WriterEpochTestCluster(SELF.value())).leader()), new CopyOnWriteArrayList<>());
        assertEquals(Duration.ofMillis(4_500), epoch.writerEpochBudget());
    }

    @Test
    void forgetComDecideSemMaioriaRespondeErroENaoRemoveNada() {
        leaderView.leader = true;
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(SELF.value(), "storage-a", "storage-old");
        WriterEpochTestCluster.LeaderView view = epochLeader(cluster);
        view.leader().init(cluster.ids(), Set.of());
        cluster.kill("storage-old");
        cluster.kill("storage-a");
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        List<String> decommissioned = new CopyOnWriteArrayList<>();

        AdminForgetResponse response = (AdminForgetResponse) epochHandler(new WriterEpochAllocator(view.leader()),
                decommissioned).handle(Commands.ADMIN_FORGET, forget("storage-old", false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().startsWith("teto de época não propagado: "), response.message());
        assertTrue(decommissioned.isEmpty());
        assertTrue(catalog.nodeStatusLocal("storage-old").isPresent(), "nada é removido");
        assertEquals(1, cluster.reg(SELF.value()).mv());
    }

    @Test
    void forgetForaDaConfiguracaoOuSemRegistradorSoMexeNoCatalogo() {
        leaderView.leader = true;
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(SELF.value(), "storage-a");
        WriterEpochTestCluster.LeaderView view = epochLeader(cluster);
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        AdminRequestHandler epoch = epochHandler(new WriterEpochAllocator(view.leader()), new CopyOnWriteArrayList<>());
        assertEquals(SeriesStatus.OK, ((AdminForgetResponse) epoch.handle(Commands.ADMIN_FORGET,
                forget("storage-old", false), CLIENT)).status(), "sem registrador inicializado");
        view.leader().init(cluster.ids(), Set.of());
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.DRAINED, 0, 0, 0, 1_000L));
        assertEquals(SeriesStatus.OK, ((AdminForgetResponse) epoch.handle(Commands.ADMIN_FORGET,
                forget("storage-old", false), CLIENT)).status(), "fora de C_s");
        assertEquals(1, cluster.reg("storage-a").mv(), "nenhum decide");
    }

    @Test
    void comandosWriterEpochRespondemOkNotLeaderEErroComAMensagemDoLider() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(SELF.value(), "storage-a", "storage-b");
        WriterEpochTestCluster.LeaderView view = epochLeader(cluster);
        AdminRequestHandler epoch = epochHandler(new WriterEpochAllocator(view.leader()), new CopyOnWriteArrayList<>());
        leaderView.leader = false;
        leaderView.leaderId = Optional.of("storage-a");
        AdminWriterEpochResponse notLeader = (AdminWriterEpochResponse) epoch.handle(Commands.ADMIN_WRITER_EPOCH_INIT,
                new AdminWriterEpochInitRequest(List.of(SELF.value()), List.of()), CLIENT);
        assertEquals(SeriesStatus.NOT_LEADER, notLeader.status());
        assertEquals("storage-a", notLeader.leaderNodeId());

        leaderView.leader = true;
        AdminWriterEpochResponse formed = (AdminWriterEpochResponse) epoch.handle(Commands.ADMIN_WRITER_EPOCH_INIT,
                new AdminWriterEpochInitRequest(List.of(SELF.value(), "storage-a", "storage-b"), List.of()), CLIENT);
        assertEquals(SeriesStatus.OK, formed.status(), formed.message());
        assertEquals("formado", formed.action());
        assertEquals(1, formed.mv());
        assertEquals(Set.of(SELF.value(), "storage-a", "storage-b"), formed.voters().keySet());

        AdminWriterEpochResponse again = (AdminWriterEpochResponse) epoch.handle(Commands.ADMIN_WRITER_EPOCH_INIT,
                new AdminWriterEpochInitRequest(List.of(SELF.value()), List.of()), CLIENT);
        assertEquals(SeriesStatus.ERROR, again.status());
        assertEquals(dev.nishisan.utils.oss.cluster.api.ErrorCode.UNSUPPORTED_BY_NODE, again.errorCode());
        assertTrue(again.message().contains("rode writer-epoch-reset --expect"), again.message());

        AdminWriterEpochResponse member = (AdminWriterEpochResponse) epoch.handle(Commands.ADMIN_WRITER_EPOCH_ADMIT,
                new AdminWriterEpochAdmitRequest("storage-a", false), CLIENT);
        assertEquals("jaMembro", member.action());

        AdminWriterEpochResponse reset = (AdminWriterEpochResponse) epoch.handle(Commands.ADMIN_WRITER_EPOCH_RESET,
                new AdminWriterEpochResetRequest(List.of(SELF.value(), "storage-a", "storage-b")), CLIENT);
        assertEquals(SeriesStatus.OK, reset.status(), reset.message());
        assertEquals("reset", reset.action());
        assertEquals(Set.of(SELF.value(), "storage-a", "storage-b"), Set.copyOf(reset.nodes()));
    }

    @Test
    void statusDoAdminLevaOsPendentesDeAdmit() {
        leaderView.leader = true;
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(SELF.value(), "storage-a", "storage-b");
        WriterEpochTestCluster.LeaderView view = epochLeader(cluster);
        WriterEpochAllocator allocator = new WriterEpochAllocator(view.leader());
        AdminRequestHandler epoch = epochHandler(allocator, new CopyOnWriteArrayList<>());
        epoch.handle(Commands.ADMIN_WRITER_EPOCH_INIT, new AdminWriterEpochInitRequest(
                List.of(SELF.value(), "storage-a", "storage-b"), List.of()), CLIENT);
        cluster.loseFile("storage-b");
        allocator.acquire("t", Duration.ofSeconds(5));
        AdminStatusResponse status = (AdminStatusResponse) epoch.handle(Commands.ADMIN_STATUS, null, CLIENT);
        assertEquals(List.of("storage-b"), status.writerEpochPendingAdmit());
    }

    // ---- 8.16.0: hold de tópico do NGrid (ngrrd.admin.ngridLineage) ----

    private static final String TOPIC = "map:ngrrd.catalog";

    private static AdminLineageRequest lineageRequest(String nodeId, boolean confirm, boolean forwarded) {
        return new AdminLineageRequest(nodeId, TOPIC, "storage-lead", 12L, "operador", confirm, forwarded);
    }

    /** Porta do NGrid fake: retrato fixo de um tópico divergente e gravação de cada aceitação. */
    private static final class LineagePortFake implements NgridLineagePort {
        private final List<String> accepted = new CopyOnWriteArrayList<>();
        private volatile ReplicationManager.LineageAcceptResult result = ReplicationManager.LineageAcceptResult.ACCEPTED;
        private volatile boolean ambiguous;
        private volatile String bootstrapReason;

        @Override
        public TopicView view(String topic) {
            return new TopicView(false, "storage-lead", true, 12L, 3L,
                    new ReplicationManager.TopicHoldStatus(topic, "storage-lead",
                            ReplicationManager.TopicHoldState.DIVERGED, 12L, 10L, 3L, 1_000L, true, ambiguous, bootstrapReason), false);
        }

        @Override
        public long frontier(String topic) {
            return 7L;
        }

        @Override
        public ReplicationManager.LineageAcceptResult accept(String topic, NodeId expectedLeader,
                long expectedLocalPosition, String requestedBy) {
            accepted.add(topic + "|" + expectedLeader + "|" + expectedLocalPosition + "|" + requestedBy);
            return result;
        }

        @Override
        public Map<String, Long> holdMetrics() {
            return Map.of();
        }
    }

    @Test
    void lineageSemPortaDoNgridRespondeError() {
        leaderView.leader = true;

        AdminLineageResponse response = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest("storage-b", true, false), CLIENT);

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(rpc.calls.isEmpty());
    }

    @Test
    void lineageForaDoLiderRespondeNotLeaderSemEncaminhar() {
        handler.ngridLineage(new LineagePortFake());
        leaderView.leader = false;
        leaderView.leaderId = Optional.of("storage-lead");

        AdminLineageResponse response = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest("storage-b", true, false), CLIENT);

        assertEquals(SeriesStatus.NOT_LEADER, response.status());
        assertEquals("storage-lead", response.leaderNodeId());
        assertTrue(rpc.calls.isEmpty());
    }

    @Test
    void lineageNoLiderEncaminhaAoNoAlvoComOSolicitanteEAFronteiraDoLider() {
        LineagePortFake port = new LineagePortFake();
        handler.ngridLineage(port);
        leaderView.leader = true;
        catalog.putNodeStatus(new StorageNodeStatus("storage-b", NodeState.ACTIVE, 0, 0, 0, 1_000L,
                DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL));
        AdminLineageResponse fromTarget = new AdminLineageResponse(SeriesStatus.OK, null, null, "storage-b", TOPIC,
                false, "storage-lead", true, "DIVERGED", "storage-lead", 12L, 10L, 3L, 1_000L, false, false, -1L,
                "ACCEPTED", false, null);
        rpc.responseFor("storage-b", fromTarget);

        AdminLineageResponse response = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest("storage-b", true, false), CLIENT);

        assertEquals(1, rpc.calls.size());
        RecordingRpc.Call call = rpc.calls.get(0);
        assertEquals(NodeId.of("storage-b"), call.target());
        assertEquals(Commands.ADMIN_NGRID_LINEAGE, call.command());
        AdminLineageRequest forwarded = (AdminLineageRequest) call.body();
        assertTrue(forwarded.forwarded(), "o encaminhamento marca forwarded=true");
        assertTrue(forwarded.confirm());
        assertEquals("operador via " + CLIENT.value(), forwarded.requestedBy());
        assertEquals(SeriesStatus.OK, response.status());
        assertEquals(SELF.value(), response.leaderNodeId());
        assertEquals(7L, response.leaderTopicFrontier(), "o líder acrescenta a fronteira do tópico nele");
        assertEquals("ACCEPTED", response.result());
        assertTrue(port.accepted.isEmpty(), "o líder não aceita nada por conta própria");
    }

    @Test
    void lineageParaNoDeVersaoAnteriorOuDesconhecidoRespondeErrorSemEncaminhar() {
        handler.ngridLineage(new LineagePortFake());
        leaderView.leader = true;
        Set<String> previous = new HashSet<>(StorageCapabilities.ALL);
        previous.remove(StorageCapabilities.NGRID_LINEAGE);
        catalog.putNodeStatus(new StorageNodeStatus("storage-old", NodeState.ACTIVE, 0, 0, 0, 1_000L,
                DistributionMode.COUNT, 1, 0, previous));

        AdminLineageResponse old = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest("storage-old", true, false), CLIENT);
        AdminLineageResponse unknown = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest("storage-x", true, false), CLIENT);

        assertEquals(SeriesStatus.ERROR, old.status());
        assertTrue(old.message().contains("versão anterior à 8.16.0"), old.message());
        assertEquals(SeriesStatus.ERROR, unknown.status());
        assertTrue(unknown.message().contains("storage-x"), unknown.message());
        assertTrue(rpc.calls.isEmpty());
    }

    @Test
    void lineageEncaminhadoParaOutroNoERecusadoSemAceitar() {
        LineagePortFake port = new LineagePortFake();
        handler.ngridLineage(port);

        AdminLineageResponse response = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest("storage-other", true, true), NodeId.of("storage-lead"));

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("storage-other") && response.message().contains(SELF.value()),
                response.message());
        assertTrue(port.accepted.isEmpty(), "um nó nunca aceita a linhagem pedida para outro");
        assertTrue(rpc.calls.isEmpty(), "nem encaminha de novo");
    }

    @Test
    void lineageRetratoLevaAMarcaAmbigua() {
        LineagePortFake port = new LineagePortFake();
        port.ambiguous = true;
        port.bootstrapReason = "INSTALL_STARTED";
        handler.ngridLineage(port);

        AdminLineageResponse preview = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest(SELF.value(), false, true), NodeId.of("storage-lead"));

        assertEquals(SeriesStatus.OK, preview.status());
        assertTrue(preview.holdAmbiguous(), "o retrato repassa a marca ambígua do core");
        assertEquals("INSTALL_STARTED", preview.bootstrapReason(), "e o motivo do bootstrap armado");
    }

    @Test
    void lineageNoNoAlvoSoAceitaComConfirmEDevolveORetratoDeAntes() {
        LineagePortFake port = new LineagePortFake();
        handler.ngridLineage(port);

        AdminLineageResponse preview = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest(SELF.value(), false, true), NodeId.of("storage-lead"));

        assertTrue(port.accepted.isEmpty(), "a prévia não executa nada");
        assertEquals(SeriesStatus.OK, preview.status());
        assertNull(preview.result());
        assertEquals("DIVERGED", preview.holdState());
        assertEquals("storage-lead", preview.holdLeaderId());
        assertEquals(12L, preview.localPosition());
        assertEquals(10L, preview.localAtMark());
        assertEquals(3L, preview.leaderHwmSeenByNode());
        assertTrue(preview.holdBlocksHandback());
        assertFalse(preview.holdAmbiguous());

        port.result = ReplicationManager.LineageAcceptResult.LOCAL_POSITION_MISMATCH;
        AdminLineageResponse refused = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest(SELF.value(), true, true), NodeId.of("storage-lead"));

        assertEquals(List.of(TOPIC + "|storage-lead|12|operador"), port.accepted);
        assertEquals("LOCAL_POSITION_MISMATCH", refused.result());
    }

    @Test
    void lineageComOProprioLiderComoAlvoRespondeSemRpc() {
        LineagePortFake port = new LineagePortFake();
        handler.ngridLineage(port);
        leaderView.leader = true;

        AdminLineageResponse response = (AdminLineageResponse) handler.handle(Commands.ADMIN_NGRID_LINEAGE,
                lineageRequest(SELF.value(), false, false), CLIENT);

        assertTrue(rpc.calls.isEmpty());
        assertEquals(SELF.value(), response.leaderNodeId());
        assertEquals(7L, response.leaderTopicFrontier());
        assertTrue(port.accepted.isEmpty());
    }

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
