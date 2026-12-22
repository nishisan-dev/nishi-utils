package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.PlacementRequestHandler;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import dev.nishisan.utils.oss.config.NgrrdYamlLoader;
import dev.nishisan.utils.oss.format.SeriesGeometry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Promoção a {@code DRAINED} enquanto o nó líder fecha. O sinal de parada tira a condução do ar com a série ainda
 * {@code MIGRATING} no nó em drain: promovê-lo ali diria ao operador que pode parar um nó que ainda tem a única cópia.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RebalancerCloseTest {
    private static final String SERIES = "series-0";

    private final CountDownLatch startReached = new CountDownLatch(1);
    private final CountDownLatch startReleased = new CountDownLatch(1);
    private NGridCluster cluster;
    private CatalogService catalog;
    private MigrationCoordinator coordinator;
    private Rebalancer rebalancer;
    /** Passagens completas ou em curso por {@code promoteDrainedNodes}: a fonte do catch-up é lida no começo de cada uma. */
    private final AtomicInteger promotionPasses = new AtomicInteger();

    /** Roda a cada leitura dos nós alcançáveis, uma por plano de ciclo. */
    private volatile Runnable readsOfReachable = () -> { };

    @BeforeEach
    void setUp() throws Exception {
        cluster = NGrid.local(1).map(CatalogService.CATALOG_MAP).map(CatalogService.NODES_MAP)
                .map(CatalogService.GEOMETRIES_MAP).start();
        catalog = CatalogService.from(cluster.node(0));
        GeometryDescriptor geometry = GeometryDescriptor.from(new SeriesGeometry(NgrrdYamlLoader.parse(
                Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml")), ignored -> null)));
        catalog.putGeometry(geometry);
        catalog.putNodeStatus(status("storage-a", 1).withState(NodeState.DRAINING, 1_000L));
        catalog.putNodeStatus(status("storage-b", 0));
        catalog.putPlacement(SERIES, SeriesPlacement.active("storage-a", 1_000L)
                .withGeometry(geometry.id(), true, 1_000L));
        PlacementRequestHandler.LeaderView leader = new PlacementRequestHandler.LeaderView() {
            @Override public boolean isLeader() { return true; }
            @Override public Optional<String> leaderId() { return Optional.empty(); }
            @Override public Set<String> reachableNodeIds() {
                readsOfReachable.run();
                return Set.of("storage-a", "storage-b");
            }
        };
        coordinator = new MigrationCoordinator(catalog, new HeldStartRpc(), leader, 2, Duration.ofMillis(20),
                Duration.ofSeconds(30), Clock.systemUTC());
        rebalancer = new Rebalancer(catalog, leader, coordinator, new RebalanceSettings(1L, 0.0, 50), true,
                Duration.ofMillis(20), Duration.ofSeconds(30), Clock.systemUTC());
        rebalancer.nodesCatchUp(() -> {
            promotionPasses.incrementAndGet();
            return true;
        });
    }

    @AfterEach
    void tearDown() throws Exception {
        startReleased.countDown();
        rebalancer.close();
        coordinator.close();
        cluster.close();
    }

    private static StorageNodeStatus status(String nodeId, long seriesCount) {
        return new StorageNodeStatus(nodeId, NodeState.ACTIVE, seriesCount, 0, 0, 1_000L, DistributionMode.COUNT, 1, 0,
                StorageCapabilities.ALL, CatalogReplicaStatus.ofLeader());
    }

    private void awaitMigrationHeld() throws InterruptedException {
        assertTrue(startReached.await(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS), "MIGRATE_START não enviado");
        assertEquals(PlacementState.MIGRATING, catalog.placementStrong(SERIES).orElseThrow().state());
    }

    /** Espera uma passagem de promoção que começou depois desta chamada terminar (a seguinte já começou). */
    private void awaitFullPromotionPass() throws InterruptedException {
        int before = promotionPasses.get();
        CustodyHarness.awaitTrue("uma passagem de promoção completa", () -> promotionPasses.get() >= before + 2);
    }

    private void assertNotPromoted() {
        SeriesPlacement placement = catalog.placementStrong(SERIES).orElseThrow();
        assertEquals(PlacementState.MIGRATING, placement.state(), "a condução parada não resolve a migração");
        assertEquals("storage-a", placement.ownerNodeId());
        assertEquals(NodeState.DRAINING, state("storage-a"), "nó promovido com série MIGRATING nele");
    }

    private NodeState state(String nodeId) {
        return catalog.nodeStatusLocal(nodeId).orElseThrow().state();
    }

    @Test
    void fecharOCoordenadorDuranteADrenagemPedidaPeloAdminNaoPromoveONo() throws Exception {
        assertEquals(1, rebalancer.triggerNow().started());
        awaitMigrationHeld();
        coordinator.signalClose();
        CustodyHarness.awaitTrue("a condução saiu", () -> coordinator.activeMigrationCount() == 0);
        CustodyHarness.awaitTrue("o callback do disparo rodou", () -> promotionPasses.get() >= 1);
        coordinator.close(); // espera a thread da condução, onde o callback roda
        assertNotPromoted();
    }

    @Test
    void fecharOCoordenadorDuranteUmCicloAgendadoNaoPromoveONo() throws Exception {
        rebalancer.onLeaderChanged(NodeId.of("storage-a"));
        awaitMigrationHeld();
        coordinator.signalClose();
        CustodyHarness.awaitTrue("a condução saiu", () -> coordinator.activeMigrationCount() == 0);
        awaitFullPromotionPass();
        assertNotPromoted();
    }

    @Test
    void promocaoQueEsperavaOLockDoNoDesisteSeOCoordenadorFechar() throws Exception {
        // Nenhuma série no nó: ele seria promovido. O fechamento começa com a promoção já parada no lock.
        catalog.putPlacement(SERIES, SeriesPlacement.active("storage-b", 2_000L));
        Thread trigger = new Thread(rebalancer::triggerNow, "test-trigger");
        trigger.setDaemon(true);
        try (var guard = CoordinationLocks.acquire(catalog.nodeStatusLock("storage-a"))) {
            trigger.start();
            CustodyHarness.awaitTrue("a promoção chegou ao lock", () -> promotionPasses.get() == 1
                    && trigger.getState() == Thread.State.WAITING);
            coordinator.signalClose();
        }
        ThreadGate.join(trigger);
        assertEquals(NodeState.DRAINING, state("storage-a"));
    }

    @Test
    void cicloQuePlanejaDepoisDoFechamentoNaoLogaFalhaInesperada() throws Exception {
        coordinator.close(); // a série segue ACTIVE no nó em drain: todo ciclo planeja e é recusado pelo pool
        List<LogRecord> severe = new CopyOnWriteArrayList<>();
        Handler capture = capture(Level.SEVERE, severe);
        AtomicInteger cycles = new AtomicInteger();
        readsOfReachable = cycles::incrementAndGet;
        Logger logger = Logger.getLogger(Rebalancer.class.getName());
        logger.addHandler(capture);
        try {
            rebalancer.onLeaderChanged(NodeId.of("storage-a"));
            CustodyHarness.awaitTrue("três ciclos planejados", () -> cycles.get() >= 3);
        } finally {
            logger.removeHandler(capture);
        }
        assertEquals(List.of(), severe.stream().map(LogRecord::getMessage).toList());
    }

    private static Handler capture(Level level, List<LogRecord> records) {
        return new Handler() {
            @Override public void publish(LogRecord record) {
                if (record.getLevel() == level) records.add(record);
            }
            @Override public void flush() { }
            @Override public void close() { }
        };
    }

    @Test
    void promocaoDeNoDonoDeMigracaoParadaAvisaUmaVez() {
        // Registro que nenhuma condução deste líder conhece: a promoção não espera por ele, mas avisa.
        SeriesPlacement active = catalog.placementStrong(SERIES).orElseThrow();
        catalog.putPlacement(SERIES, SeriesPlacement.migrating(active, "storage-b", "m-parada", 2_000L));
        List<LogRecord> warnings = new CopyOnWriteArrayList<>();
        Handler capture = capture(Level.WARNING, warnings);
        Logger logger = Logger.getLogger(Rebalancer.class.getName());
        logger.addHandler(capture);
        try {
            rebalancer.triggerNow(); // plano vazio: a promoção roda antes de a chamada voltar
            assertEquals(NodeState.DRAINED, state("storage-a"));
            rebalancer.triggerNow();
        } finally {
            logger.removeHandler(capture);
        }
        List<String> stranded = warnings.stream().map(LogRecord::getMessage)
                .filter(message -> message.startsWith("NGRRD_NODE_DRAINED_MIGRATING ")).toList();
        assertEquals(1, stranded.size(), "um aviso por promoção: " + stranded);
        assertTrue(stranded.get(0).contains("nodeId=storage-a series=1 exemplo=" + SERIES + " destino=storage-b"),
                stranded.get(0));
    }

    @Test
    void avisoDeMigracaoParadaSaiComOLockDeStatusDoNoLivre() {
        SeriesPlacement active = catalog.placementStrong(SERIES).orElseThrow();
        catalog.putPlacement(SERIES, SeriesPlacement.migrating(active, "storage-b", "m-parada", 2_000L));
        List<Boolean> lockWasFree = new CopyOnWriteArrayList<>();
        Handler probe = new Handler() {
            @Override public void publish(LogRecord record) {
                if (record.getMessage().startsWith("NGRRD_NODE_DRAINED_MIGRATING ")) {
                    lockWasFree.add(statusLockIsFree("storage-a"));
                }
            }
            @Override public void flush() { }
            @Override public void close() { }
        };
        Logger logger = Logger.getLogger(Rebalancer.class.getName());
        logger.addHandler(probe);
        try {
            rebalancer.triggerNow();
        } finally {
            logger.removeHandler(probe);
        }
        assertEquals(List.of(true), lockWasFree, "o aviso copia o catálogo inteiro: fora do lock de status do nó");
    }

    /** Se outra thread consegue o lock de status do nó enquanto quem chama está parado aqui. */
    private boolean statusLockIsFree(String nodeId) {
        CountDownLatch acquired = new CountDownLatch(1);
        Thread contender = new Thread(() -> {
            try (var guard = CoordinationLocks.acquire(catalog.nodeStatusLock(nodeId))) {
                acquired.countDown();
            }
        }, "test-status-lock");
        contender.setDaemon(true);
        contender.start();
        try {
            return acquired.await(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Test
    void semFechamentoONoEsvaziadoEPromovido() throws Exception {
        assertEquals(1, rebalancer.triggerNow().started());
        awaitMigrationHeld();
        startReleased.countDown();
        CustodyHarness.awaitTrue("nó promovido", () -> state("storage-a") == NodeState.DRAINED);
        assertTrue(catalog.placementStrong(SERIES).orElseThrow().isOwnedBy("storage-b"));
    }

    /** Segura o {@code MIGRATE_START} numa espera interrompível, como a de uma resposta de rede. */
    private final class HeldStartRpc implements ClusterRpc {
        @Override
        @SuppressWarnings("unchecked")
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            return (R) switch (command) {
                case Commands.MIGRATE_START -> {
                    startReached.countDown();
                    try {
                        startReleased.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "espera interrompida");
                    }
                    yield MigrateResponse.of(MigrateStatus.OK, null);
                }
                case Commands.MIGRATE_STATUS -> MigrateResponse.of(MigrateStatus.COMMITTED, null);
                default -> MigrateResponse.of(MigrateStatus.OK, null);
            };
        }

        @Override public NodeId localId() { return NodeId.of("test-rebalancer"); }
        @Override public Optional<NodeId> leaderId() { return Optional.empty(); }
    }
}
