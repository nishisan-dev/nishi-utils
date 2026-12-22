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

import dev.nishisan.utils.ngrid.cluster.coordination.LeadershipListener;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.ngrid.structures.NGridNodeBuilder;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.admin.AdminService;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.client.CatalogLookupClient;
import dev.nishisan.utils.oss.cluster.client.NodeCapabilities;
import dev.nishisan.utils.oss.cluster.client.RetryPolicy;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.placement.LeastLoadedPlacementPolicy;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationExecutor;
import dev.nishisan.utils.oss.cluster.rebalance.RebalanceSettings;
import dev.nishisan.utils.oss.cluster.rebalance.Rebalancer;
import dev.nishisan.utils.oss.cluster.rpc.LocalRequestHandler;
import dev.nishisan.utils.oss.cluster.rpc.TransportClusterRpc;
import dev.nishisan.utils.oss.metrics.BlobVolumeMetrics;

import java.io.Closeable;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Um storage node do cluster ngrrd: um {@link NGridNode} com role
 * {@code storage} + um {@link BlobVolume} local, com os handlers do protocolo
 * ({@link StorageRequestHandler}, {@link PlacementRequestHandler}) e o
 * {@link NodeStatusReporter} já registrados e em execução.
 */
public final class NgrrdStorageNode implements Closeable {

    private static final Logger LOGGER = Logger.getLogger(NgrrdStorageNode.class.getName());

    private static final String STORAGE_ROLE = "storage";
    /**
     * Tópicos prioritários do desempate de fronteiras incomparáveis: catálogo, depois geometries e nodes — a
     * mesma ordem efetiva da 8.15 (catálogo e o resto por nome), com {@code ngrrd.nodes} explícito.
     */
    static final java.util.List<String> PRIORITY_TOPICS = java.util.List.of(
            MapClusterService.topicFor(CatalogService.CATALOG_MAP),
            MapClusterService.topicFor(CatalogService.GEOMETRIES_MAP),
            MapClusterService.topicFor(CatalogService.NODES_MAP));
    /** Backoff das retentativas de {@code ngrrd.catalog.lookup} na confirmação de redirecionamentos. */
    private static final Duration LEADER_LOOKUP_BACKOFF_MIN = Duration.ofMillis(50);
    private static final Duration LEADER_LOOKUP_BACKOFF_MAX = Duration.ofMillis(500);
    /** Chaves por página de {@code ngrrd.catalog.lookup} na confirmação de redirecionamentos. */
    private static final int LEADER_LOOKUP_BATCH_SIZE = 2_000;
    /** Hooks no-op — usado por {@link #start(StorageNodeConfig)} (produção; sem testes de queda do líder). */
    private static final MigrationCoordinator.MigrationHooks DEFAULT_MIGRATION_HOOKS =
            new MigrationCoordinator.MigrationHooks() {
            };

    private final StorageNodeConfig config;
    private final BlobVolumeRegistry volumeRegistry;
    private final BlobVolume volume;
    private final NGridNode node;
    private final CatalogService catalog;
    private final TransportClusterRpc rpc;
    private final SeriesHandleRegistry registry;
    private final StorageRequestHandler storageHandler;
    private final PlacementRequestHandler placementHandler;
    private final NodeStatusReporter statusReporter;
    private final AdminRequestHandler adminHandler;
    private final MigrationExecutor migrationExecutor;
    private final MigrationCoordinator migrationCoordinator;
    private final Rebalancer rebalancer;
    private final LocalReconciler localReconciler;
    private final GeometryService geometryService;
    private final SeriesDeleteHandler deleteHandler;
    /** Registrador de época do escritor (8.16.0, §3.3.6). */
    private final WriterEpochRequestHandler writerEpochHandler;
    /** {@code null} com o checkpoint local desligado ({@code ngrrd.checkpoint.enabled=false}, o padrão). */
    private final LocalCheckpointer localCheckpointer;
    /**
     * Pool dedicado do force dos checkpoints ({@code ngrrd.checkpoint.threads}); {@code null} com
     * {@code threads=0} (o padrão: force inline no writer). Só termina depois do {@code registry.close()}.
     */
    private final ThreadPoolExecutor forcePool;
    /** Commit em grupo dos vínculos e dos epochs de escritor. */
    private final BindingCommitter bindingCommitter;
    /** Repositório local de definições; {@code null} com {@code ngrrd.definitions.persist=false}. */
    private final DefinitionStore definitionStore;
    /** Resolvedor da marca "cedida" e limpeza das cópias com reivindicação (8.16.0). */
    private CustodyWorker custodyWorker;
    /** Reflip pela cadeia de tags e liberação administrativa, no líder (8.16.0). */
    private dev.nishisan.utils.oss.cluster.rebalance.CustodyReconciler custodyReconciler;

    /** Um fechamento por vez, venha de {@link #close()} ou de {@link #closeAbruptly()}. */
    private final CloseGuard closing = new CloseGuard();

    /** Intervalo da coleta dos cercamentos de custódia (§2.5). */
    private static final Duration CUSTODY_FENCE_GC_INTERVAL = Duration.ofHours(1);

    /** Intervalo da coleta de lixo do {@link DefinitionStore} (§2.3.8). */
    private static final Duration DEFINITION_GC_INTERVAL = Duration.ofHours(1);

    private NgrrdStorageNode(StorageNodeConfig config, BlobVolumeRegistry volumeRegistry, BlobVolume volume,
            NGridNode node, CatalogService catalog, TransportClusterRpc rpc, SeriesHandleRegistry registry,
            StorageRequestHandler storageHandler, PlacementRequestHandler placementHandler,
            NodeStatusReporter statusReporter, AdminRequestHandler adminHandler,
            MigrationExecutor migrationExecutor, MigrationCoordinator migrationCoordinator, Rebalancer rebalancer,
            LocalReconciler localReconciler, GeometryService geometryService, SeriesDeleteHandler deleteHandler,
            LocalCheckpointer localCheckpointer, ThreadPoolExecutor forcePool, BindingCommitter bindingCommitter,
            DefinitionStore definitionStore, WriterEpochRequestHandler writerEpochHandler) {
        this.config = config;
        this.writerEpochHandler = writerEpochHandler;
        this.volumeRegistry = volumeRegistry;
        this.volume = volume;
        this.node = node;
        this.catalog = catalog;
        this.rpc = rpc;
        this.registry = registry;
        this.storageHandler = storageHandler;
        this.placementHandler = placementHandler;
        this.statusReporter = statusReporter;
        this.adminHandler = adminHandler;
        this.migrationExecutor = migrationExecutor;
        this.migrationCoordinator = migrationCoordinator;
        this.rebalancer = rebalancer;
        this.localReconciler = localReconciler;
        this.geometryService = geometryService;
        this.deleteHandler = deleteHandler;
        this.localCheckpointer = localCheckpointer;
        this.forcePool = forcePool;
        this.bindingCommitter = bindingCommitter;
        this.definitionStore = definitionStore;
    }

    /** Prazo de espera pelos forces em voo ao encerrar o pool de force. */
    private static final long FORCE_POOL_TERMINATION_SECONDS = 5L;
    /**
     * Prazo comum das esperas dos componentes que não são interrompidos no fechamento ({@link StagedClose}): recuperação de
     * exclusões, relatório de status, reconciliador, coordenador e executor de migração, custódia e registrador de época.
     */
    private static final Duration STAGED_CLOSE_BUDGET = Duration.ofSeconds(10);

    /**
     * Cria o pool fixo {@code ngrrd-checkpoint-force-N} (threads daemon, fila sem limite: a entrada já é
     * limitada por {@code maxInFlight} e pela concorrência de RPC), ou {@code null} com {@code threads=0}.
     */
    private static ThreadPoolExecutor newForcePool(int threads) {
        if (threads <= 0) {
            return null;
        }
        AtomicInteger sequence = new AtomicInteger();
        return new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = new Thread(runnable, "ngrrd-checkpoint-force-" + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Encerra o pool de force: {@code shutdown()} (os forces já aceitos terminam) e espera até 5 s. Só
     * deve rodar depois do {@code registry.close()}, que espera os forces em voo de cada writer. Passado o
     * prazo, loga (com a quantidade de tarefas descartadas) e interrompe o que sobrou. {@code null} é ignorado.
     */
    private static void shutdownForcePool(ExecutorService pool, String nodeId) {
        if (pool == null) {
            return;
        }
        pool.shutdown();
        try {
            if (!pool.awaitTermination(FORCE_POOL_TERMINATION_SECONDS, TimeUnit.SECONDS)) {
                int dropped = pool.shutdownNow().size();
                LOGGER.warning("NGRRD_CHECKPOINT_FORCE_POOL storage node " + nodeId + ": forces em voo não terminaram em "
                        + FORCE_POOL_TERMINATION_SECONDS + " s; interrompendo dropped=" + dropped);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pool.shutdownNow();
        }
    }

    /**
     * Sobe um storage node completo a partir de {@code cfg}: volume, NGridNode,
     * handlers e reporter.
     *
     * <p>m1: qualquer falha depois de abrir o volume ou o {@code NGridNode}
     * fecha o que já foi aberto antes de propagar — o {@code try/catch} cobre
     * toda a sequência até o {@code return}, não só a abertura do
     * {@code NGridNode}.</p>
     */
    public static NgrrdStorageNode start(StorageNodeConfig cfg) throws IOException {
        return start(cfg, DEFAULT_MIGRATION_HOOKS);
    }

    /**
     * Como {@link #start(StorageNodeConfig)}, mas injetando {@code migrationHooks} no
     * {@link MigrationCoordinator} deste nó — usado exclusivamente pelos testes de queda do líder
     * durante uma migração (ver Javadoc de {@link MigrationCoordinator.MigrationHooks}).
     */
    public static NgrrdStorageNode start(StorageNodeConfig cfg, MigrationCoordinator.MigrationHooks migrationHooks)
            throws IOException {
        return start(cfg, migrationHooks, UnaryOperator.identity());
    }

    /**
     * Gancho de teste: como {@link #start(StorageNodeConfig, MigrationCoordinator.MigrationHooks)}, mas
     * aplicando {@code lookupDecorator} ao {@link StorageRequestHandler.PlacementLookup} de produção antes
     * de entregá-lo ao {@link StorageRequestHandler} — permite simular, num cluster real, a réplica local do
     * catálogo atrasada neste nó (issue #177). Não é API estável.
     *
     * <p>Limitação: só o {@link StorageRequestHandler} enxerga a visão decorada. {@link MigrationExecutor},
     * {@link LocalReconciler}, {@link GeometryService}, {@link PlacementRequestHandler} e o reporter de status
     * continuam lendo a réplica real via {@link CatalogService}.</p>
     *
     * @param lookupDecorator recebe o adaptador de produção e devolve o que o handler vai usar (nunca
     *                        {@code null}); {@link UnaryOperator#identity()} equivale ao comportamento normal
     */
    public static NgrrdStorageNode start(StorageNodeConfig cfg, MigrationCoordinator.MigrationHooks migrationHooks,
            UnaryOperator<StorageRequestHandler.PlacementLookup> lookupDecorator) throws IOException {
        Objects.requireNonNull(cfg, "cfg");
        Objects.requireNonNull(migrationHooks, "migrationHooks");
        Objects.requireNonNull(lookupDecorator, "lookupDecorator");

        ThreadPoolExecutor forcePool = newForcePool(cfg.localCheckpoint().threads());
        BlobVolumeMetrics blobMetrics = new BlobVolumeMetrics();
        BlobVolumeRegistry volumeRegistry;
        try {
            volumeRegistry = NgrrdBlob.registry()
                    .basePath(cfg.volumeDir())
                    .shardCount(cfg.shardCount())
                    .segmentBytes(cfg.segmentBytes())
                    .initialShardCapacityBytes(cfg.initialShardCapacityBytes())
                    .writeMode(cfg.volumeWriteMode())
                    .checkpointForceExecutor(forcePool)
                    .volumeMetricsListener(blobMetrics)
                    .volume(cfg.volumeName())
                    .build();
        } catch (RuntimeException e) {
            shutdownForcePool(forcePool, cfg.nodeId());
            throw e;
        }
        try {
            BlobVolume volume = volumeRegistry.require(cfg.volumeName());
            volume.storage().configureCapacity(cfg.capacityBytes());

            NGridNodeBuilder builder = NGrid.node(cfg.host(), cfg.port())
                    .id(cfg.nodeId())
                    .priority(cfg.priority())
                    .roles(STORAGE_ROLE)
                    .dataDir(cfg.dataDir())
                    // Mitiga a deferência mútua a três (D9/D10c) que trava a sincronização do 3º nó
                    // (achado desta sessão em RebalanceClusterTest/PlacementUnderLeaderChurnClusterTest):
                    // dá tempo do nó recém-subido descobrir peers e watermarks antes de se autoeleger.
                    // O cliente não passa por aqui (é inelegível para liderança, não precisa da janela).
                    .bootDiscoveryWindow(cfg.bootDiscoveryWindow())
                    // Handback orquestrado (D11): sem ele, o nó de maior afinidade que volta reassume
                    // por watermark enquanto o incumbente ainda produz — dois líderes, e o D10c descarta
                    // a cauda do perdedor (flips do catálogo já confirmados sumiam e a série migrada era
                    // recriada vazia na origem — achado do RebalanceClusterTest com log FINE).
                    .affinityHandbackMode(cfg.affinityHandbackMode())
                    // Issue #178: entre dois sobreviventes com fronteiras incomparáveis (cada um com uma op
                    // que o outro não tem), o CATÁLOGO decide — perder uma op de status (`ngrrd.nodes`,
                    // regravada a cada tick) é irrelevante; perder um flip do catálogo perde uma migração.
                    // 8.16.0: ngrrd.nodes entra entre os prioritários (manutenção e state vivem nele), mas a
                    // lista TEM de produzir a mesma ordem efetiva do desempate da 8.15 (catálogo e depois os
                    // demais por nome: geometries, nodes) — a lista precisa ser idêntica em todos os nós e,
                    // no rolling, um nó 8.15 e um 8.16 desempatariam diferente (os dois cedem, ou nenhum).
                    .priorityTopics(PRIORITY_TOPICS);
            CatalogService.declareMaps(builder);
            if (cfg.seed() != null) {
                builder.seed(cfg.seed());
            }
            if (!cfg.peers().isEmpty()) {
                builder.peers(cfg.peers().toArray(new String[0]));
            }
            NGridNode node = builder.start();
            SeriesLifecycleJournal startupJournal = null;
            SeriesHandleRegistry startupRegistry = null;
            SeriesDeleteHandler startupDeleteHandler = null;
            LocalCheckpointer startupCheckpointer = null;
            BindingCommitter startupCommitter = null;
            DefinitionStore startupStore = null;
            WriterEpochRequestHandler startupWriterEpoch = null;
            CustodyWorker startupCustodyWorker = null;
            dev.nishisan.utils.oss.cluster.rebalance.CustodyReconciler startupCustodyReconciler = null;
            try {
                CatalogService catalog = CatalogService.from(node);
                TransportClusterRpc rpc = new TransportClusterRpc(node.transport(), node.coordinator(),
                        cfg.requestTimeout());
                placementInspectTimeoutWarning(cfg.placementInspectTimeout(), cfg.requestTimeout())
                        .ifPresent(LOGGER::warning);
                SeriesHandleRegistry registry = new SeriesHandleRegistry(volume, cfg.volumeName(),
                        cfg.handleIdleTtl(), cfg.handleIdleTtlStepFactor(), cfg.maxOpenHandles(),
                        Clock.systemUTC());
                // Índice incremental de sujas só com o checkpoint local ligado: é o ciclo dele que poda.
                registry.trackDirtyIndex(cfg.localCheckpoint().enabled());

                startupRegistry = registry;
                var lifecycleJournal = new SeriesLifecycleJournal(cfg.volumeDir().resolve(cfg.volumeName()));
                startupJournal = lifecycleJournal;
                var lifecycle = new SeriesLifecycleService(lifecycleJournal, volume, catalog, registry, cfg.nodeId(),
                        cfg.seriesObjectPrefix(), Clock.systemUTC(), Long.getLong("ngrrd.series.receiptIntervalMillis", 3_600_000L));
                registry.lifecycle(lifecycle);
                // 8.16: definição persistida (vínculo no journal + YAML por hash) e reabertura pelo disco.
                // O committer existe sempre: além dos vínculos, ele torna durável o epoch do escritor (cerca, §3.3).
                BindingCommitter bindingCommitter = new BindingCommitter(lifecycleJournal,
                        cfg.definitions().bindingCommitInterval());
                startupCommitter = bindingCommitter;
                lifecycle.fencing(new WriterFencing(lifecycleJournal, bindingCommitter, cfg.unfencedWrites()));
                DefinitionStore definitionStore = null;
                if (cfg.definitions().persist()) {
                    definitionStore = new DefinitionStore(
                            cfg.volumeDir().resolve(cfg.volumeName()).resolve("definitions"),
                            cfg.definitions().storeSettings(), Clock.systemUTC(), registry::cachedYamlByHash);
                    startupStore = definitionStore;
                    definitionStore.startCollector(DEFINITION_GC_INTERVAL, registry::isDefinitionReferenced,
                            registry::onDefinitionCollected);
                }
                registry.definitions(definitionStore, bindingCommitter, cfg.defaultDurability());
                NodeId self = node.transport().local().nodeId();
                // Adaptador em vez de método de referência: StorageRequestHandler.PlacementLookup agora
                // também exige placementStrong (round-trip ao líder), usado quando a réplica local do
                // catálogo ainda está vazia (ex.: logo após um restart) — ver F1.2.
                StorageRequestHandler.PlacementLookup productionLookup = new StorageRequestHandler.PlacementLookup() {
                    @Override
                    public Optional<SeriesPlacement> placementLocal(String seriesKey) {
                        return catalog.placementLocal(seriesKey);
                    }

                    @Override
                    public Optional<SeriesPlacement> placementStrong(String seriesKey) {
                        return catalog.placementStrong(seriesKey);
                    }

                    @Override
                    public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys,
                            Duration maxWait) {
                        return placementsAtLeaderOf(node, catalog, rpc, seriesKeys, maxWait);
                    }

                    @Override
                    public boolean localIsAuthoritative() {
                        return node.coordinator().isLeader();
                    }

                    @Override
                    public boolean leaderKnown() {
                        return rpc.leaderId().isPresent();
                    }
                };
                StorageRequestHandler.PlacementLookup placementLookup = Objects.requireNonNull(
                        lookupDecorator.apply(productionLookup), "lookupDecorator devolveu null");
                StorageRequestHandler storageHandler = new StorageRequestHandler(node.transport(),
                        placementLookup, registry, volume, cfg.seriesObjectPrefix(), self, cfg.defaultDurability(),
                        cfg.defaultOnGeometryChange(), Clock.systemUTC());
                PlacementRequestHandler.LeaderView leaderView =
                        PlacementRequestHandler.fromCoordinator(node.coordinator(), node.transport());
                PlacementRequestHandler placementHandler = new PlacementRequestHandler(node.transport(), catalog,
                        leaderView, node.replicationManager()::isLeaderSyncing, new LeastLoadedPlacementPolicy(),
                        cfg.nodeStatusStaleAfter(), cfg.placementGraceAfterLeadership(), Clock.systemUTC(),
                        cfg.placementRules());
                // Q2 (8.16.0): OPEN e PLACE contam chaves com barra na borda no mesmo contador.
                SeriesKeyAudit seriesKeyAudit = new SeriesKeyAudit(Clock.systemUTC());
                storageHandler.seriesKeyAudit(seriesKeyAudit);
                placementHandler.seriesKeyAudit(seriesKeyAudit);
                wirePlacementHandler(placementHandler, self, node.coordinator()::addLeadershipListener,
                        node.transport()::addListener, rpc::registerLocalHandler);

                GeometryService geometryService = new GeometryService(node.transport(), catalog, volume, rpc,
                        leaderView, registry, cfg.seriesObjectPrefix(), Clock.systemUTC());
                storageHandler.geometryService(geometryService);
                storageHandler.durabilityTimeout(cfg.requestTimeout());
                MigrationExecutor migrationExecutor = new MigrationExecutor(node.transport(), registry, volume, rpc,
                        catalog, self, cfg.seriesObjectPrefix(), cfg.migrationChunkBytes(), cfg.maxSeriesBytes(),
                        cfg.migrationBytesPerSecond(), Clock.systemUTC(), cfg.quotaMaxSeries(), cfg.quotaMaxBytes());
                // 8.16.0 (marca "cedida"): resolvedor e limpeza no nó; a releitura do destino antes do corte usa o
                // prazo da inspeção (E7).
                CustodyWorker custodyWorker = new CustodyWorker(registry, volume, catalog, rpc, cfg.nodeId(),
                        cfg.seriesObjectPrefix(), Clock.systemUTC());
                startupCustodyWorker = custodyWorker;
                custodyWorker.rpcTimeout(cfg.requestTimeout());
                lifecycle.custodyResolver(custodyWorker::resolve);
                migrationExecutor.custodyWorker(custodyWorker);
                migrationExecutor.custodyReadTimeout(cfg.placementInspectTimeout());
                custodyWorker.startFenceCollector(CUSTODY_FENCE_GC_INTERVAL,
                        cfg.migrationTimeout().multipliedBy(2).plus(cfg.requestTimeout()));
                // Fence do catálogo (issue #178): o novo líder só retoma migrações MIGRATING quando a réplica
                // local do catálogo drenou o relay e alcançou a maior fronteira anunciada pelos peers elegíveis.
                String catalogTopicForFence = MapClusterService.topicFor(CatalogService.CATALOG_MAP);
                java.util.function.BooleanSupplier catalogFence = () ->
                        topicCaughtUp(node.replicationManager().getTopicReplicationStatuses().get(catalogTopicForFence));
                // 8.16.0 (§4.3.2): mesmo critério para ngrrd.nodes — o líder só mescla status e atende admin
                // depois do catch-up desse mapa.
                String nodesTopicForFence = MapClusterService.topicFor(CatalogService.NODES_MAP);
                java.util.function.BooleanSupplier nodesFence = () ->
                        topicCaughtUp(node.replicationManager().getTopicReplicationStatuses().get(nodesTopicForFence));
                SeriesDeleteHandler deleteHandler = new SeriesDeleteHandler(node.transport(), catalog, rpc,
                        lifecycle, node.coordinator()::isLeader, catalogFence, Clock.systemUTC(),
                        leaderView::reachableNodeIds, cfg.placementInspectTimeout());
                startupDeleteHandler = deleteHandler;
                placementHandler.creationGate(deleteHandler::creationGate);
                node.transport().addListener(deleteHandler);
                rpc.registerLocalHandler(deleteHandler);
                MigrationCoordinator migrationCoordinator = new MigrationCoordinator(catalog, rpc, leaderView,
                        cfg.maxConcurrentMigrations(), cfg.migrationStatusPollInterval(), cfg.migrationTimeout(),
                        Clock.systemUTC(), migrationHooks, cfg.maxDestinationCatalogLag(), cfg.placementRules(),
                        catalogFence, MigrationCoordinator.DEFAULT_RESUME_FENCE_TIMEOUT);
                RebalanceSettings rebalanceSettings = new RebalanceSettings(cfg.rebalanceMinDelta(),
                        cfg.rebalanceTolerance(), cfg.maxMovesPerCycle(), cfg.maxDestinationCatalogLag());
                Rebalancer rebalancer = new Rebalancer(catalog, leaderView, migrationCoordinator, rebalanceSettings,
                        cfg.rebalanceEnabled(), cfg.rebalanceInterval(), cfg.migrationTimeout(), Clock.systemUTC(),
                        cfg.placementRules());
                AdminService adminService = new AdminService(catalog, rebalancer, Clock.systemUTC());
                LocalReconciler localReconciler = new LocalReconciler(volume, catalog, rpc, registry, cfg.nodeId(),
                        cfg.seriesObjectPrefix(), cfg.orphanGrace(), cfg.reconcileInterval(),
                        node.coordinator()::isLeader, Clock.systemUTC());
                localReconciler.custodyWorker(custodyWorker);
                localReconciler.custodyProofTimeout(cfg.placementInspectTimeout());
                var custodyReconciler = new dev.nishisan.utils.oss.cluster.rebalance.CustodyReconciler(node.transport(),
                        catalog, rpc, leaderView, Clock.systemUTC(), cfg.requestTimeout());
                startupCustodyReconciler = custodyReconciler;
                migrationCoordinator.custodyReconcile(custodyReconciler::enqueue);

                NodeStatusReporter statusReporter = new NodeStatusReporter(catalog, volume, registry, cfg.nodeId(),
                        cfg.capacityBytes(), cfg.statusReportInterval(), Clock.systemUTC(),
                        storageHandler::metricsSnapshot, node.coordinator()::isLeader, cfg.metricsListener(),
                        migrationExecutor, cfg.migrationTimeout(), localReconciler);
                AdminRequestHandler adminHandler = new AdminRequestHandler(node.transport(), self, leaderView,
                        catalog, statusReporter::metricsSnapshot, rpc, rebalancer, adminService, migrationCoordinator,
                        cfg.placementRules(), peerId -> node.decommissionPeer(NodeId.of(peerId)));

                adminHandler.nodesCatchUp(nodesFence);
                // 8.16.0: hold de tópico do NGrid exposto ao operador (status, gauges e comando de resolução).
                NgridLineagePort ngridLineage = NgridLineagePort.of(node);
                adminHandler.ngridLineage(ngridLineage);
                // 8.16.0 (§3.3.6): registrador de época do escritor, com o mesmo catch-up de ngrrd.nodes.
                WriterEpochRequestHandler writerEpochHandler = WriterEpochRequestHandler.forNode(node, catalog,
                        WriterEpochState.open(cfg.volumeDir().resolve(cfg.volumeName()), node.transport().local()
                                .nodeId().value()), rpc, leaderView, nodesFence, cfg.requestTimeout(), STORAGE_ROLE);
                startupWriterEpoch = writerEpochHandler;
                adminHandler.writerEpochAllocator(writerEpochHandler.allocator(), cfg.requestTimeout());
                rebalancer.nodesCatchUp(nodesFence);
                statusReporter.leaderReporting(rpc);
                statusReporter.dynamicCapabilities(dynamicCapabilities(cfg.definitions(), writerEpochHandler::capabilities));
                statusReporter.writerEpochMetrics(writerEpochHandler::metrics);
                statusReporter.custodyMetrics(() -> {
                    Map<String, Long> custody = new java.util.LinkedHashMap<>(custodyWorker.metrics());
                    custody.putAll(migrationExecutor.custodyMetrics());
                    custody.putAll(custodyReconciler.metrics());
                    custody.putAll(migrationCoordinator.custodyMetrics());
                    custody.put("drain.blockedByCustody", rebalancer.drainBlockedByCustody());
                    custody.putAll(seriesKeyAudit.metrics());
                    custody.putAll(localReconciler.custodyMetrics());
                    return custody;
                });
                statusReporter.ngridHoldMetrics(ngridLineage::holdMetrics);
                statusReporter.writerEpochCeiling(writerEpochHandler::reportedCeiling);
                statusReporter.distribution(cfg.distributionMode(), cfg.weight());
                statusReporter.volumeMetrics(blobMetrics);
                // Issue #167 (item 3): cota dura e fingerprint das regras de placement em todo status.
                statusReporter.quota(cfg.quotaMaxSeries(), cfg.quotaMaxBytes());
                statusReporter.placementRulesHash(cfg.placementRules().fingerprint());
                LOGGER.info("NGRRD_PLACEMENT_RULES loaded count=" + cfg.placementRules().size() + " hash="
                        + (cfg.placementRules().fingerprint() == null ? "-" : cfg.placementRules().fingerprint())
                        + " node=" + cfg.nodeId());
                // Issue #177: lag POR TÓPICO do catálogo (o lag global do snapshot operacional não serve).
                String catalogTopic = MapClusterService.topicFor(CatalogService.CATALOG_MAP);
                statusReporter.catalogReplication(() -> CatalogReplicaStatus.from(node.coordinator().isLeader(),
                        node.replicationManager().getTopicReplicationStatuses().get(catalogTopic)));
                LocalCheckpointer localCheckpointer = cfg.localCheckpoint().enabled()
                        ? new LocalCheckpointer(registry, cfg.localCheckpoint()) : null;
                startupCheckpointer = localCheckpointer;
                if (localCheckpointer != null) {
                    statusReporter.localCheckpointMetrics(localCheckpointer::metrics);
                }
                node.transport().addListener(geometryService);
                rpc.registerLocalHandler(geometryService);
                node.transport().addListener(storageHandler);
                node.transport().addListener(adminHandler);
                node.transport().addListener(migrationExecutor);
                node.coordinator().addLeadershipListener(migrationCoordinator);
                node.coordinator().addLeadershipListener(rebalancer);
                node.coordinator().addMembershipListener(rebalancer);
                node.coordinator().addLeadershipListener(localReconciler);
                rpc.registerLocalHandler(storageHandler);
                rpc.registerLocalHandler(adminHandler);
                rpc.registerLocalHandler(migrationExecutor);
                node.transport().addListener(writerEpochHandler);
                rpc.registerLocalHandler(writerEpochHandler);
                node.transport().addListener(custodyReconciler);
                rpc.registerLocalHandler(custodyReconciler);
                node.coordinator().addLeadershipListener(writerEpochHandler);

                node.coordinator().addLeadershipListener(statusReporter);
                statusReporter.start();
                localReconciler.start();
                geometryService.start();
                deleteHandler.start();
                if (localCheckpointer != null) {
                    localCheckpointer.start();
                }

                // Seed: addLeadershipListener não dispara um callback sintético para quem já registra o
                // listener com o nó JÁ líder — ex.: o primeiro líder eleito, decidido durante
                // builder.start() acima, ANTES deste registro. Sem isto, migrationCoordinator/rebalancer
                // deste nó nunca saberiam que já são líder até a PRÓXIMA troca de liderança (se houver
                // alguma) — nenhuma migração nem rebalanceamento automático rodaria nele enquanto ele
                // seguisse líder ininterruptamente desde o início. O placementHandler já foi semeado em
                // wirePlacementHandler, antes de atender requisições.
                migrationCoordinator.onLeaderChanged(self);
                rebalancer.onLeaderChanged(self);

                NgrrdStorageNode started = new NgrrdStorageNode(cfg, volumeRegistry, volume, node, catalog, rpc, registry,
                        storageHandler, placementHandler, statusReporter, adminHandler, migrationExecutor,
                        migrationCoordinator, rebalancer, localReconciler, geometryService, deleteHandler,
                        localCheckpointer, forcePool, bindingCommitter, definitionStore, writerEpochHandler);
                started.custodyWorker = custodyWorker;
                started.custodyReconciler = custodyReconciler;
                return started;
            } catch (IOException | RuntimeException e) {
                signalClose(cfg.nodeId(), startupCustodyWorker, startupWriterEpoch, startupDeleteHandler);
                CloseBudget budget = new CloseBudget(STAGED_CLOSE_BUDGET);
                if (startupCustodyReconciler != null) startupCustodyReconciler.close();
                closeStarted(cfg.nodeId(), startupCustodyWorker, budget);
                closeStarted(cfg.nodeId(), startupWriterEpoch, budget);
                if (startupCheckpointer != null) startupCheckpointer.close();
                closeStarted(cfg.nodeId(), startupDeleteHandler, budget);
                if (startupCommitter != null) startupCommitter.close();
                if (startupStore != null) startupStore.close();
                try {
                    if (startupRegistry != null) startupRegistry.close();
                    if (startupJournal != null) startupJournal.close();
                } catch (IOException | RuntimeException closeError) { e.addSuppressed(closeError); }
                try {
                    node.close();
                } catch (IOException | RuntimeException closeError) {
                    e.addSuppressed(closeError);
                }
                throw e;
            }
        } catch (IOException | RuntimeException e) {
            // O registry de séries (aberto no try interno) já foi fechado: o pool pode terminar.
            shutdownForcePool(forcePool, cfg.nodeId());
            try {
                volumeRegistry.close();
            } catch (RuntimeException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
    }

    /**
     * Se a réplica local de um mapa já drenou o relay e alcançou a maior fronteira anunciada pelos peers
     * elegíveis — o critério do fence do catálogo (issue #178), reaproveitado para {@code ngrrd.nodes}
     * (8.16.0). Sem estado do tópico ({@code null}), não há o que esperar.
     */
    static boolean topicCaughtUp(dev.nishisan.utils.ngrid.replication.ReplicationManager.TopicReplicationStatus status) {
        if (status == null) {
            return true;
        }
        boolean drained = status.relayBacklog() == 0 && !status.syncing() && !status.relayPendingBootstrap();
        boolean caughtUp = status.maxPeerFrontier() < 0
                || status.nextExpectedSequence() - 1 >= status.maxPeerFrontier();
        return drained && caughtUp;
    }

    /**
     * {@link StorageRequestHandler.PlacementLookup#placementsAtLeader} de produção (issue #177): no líder,
     * a réplica local é a fonte; num seguidor, {@code ngrrd.catalog.lookup} via {@link CatalogLookupClient}
     * com prazo total {@code maxWait}. Nunca usa {@code placementStrong}/{@code DistributedMap} num
     * seguidor — o {@code invokeLeader} do core pode bloquear por muito mais que o prazo (várias tentativas
     * de {@code requestTimeout} com espera entre elas), e esta consulta roda segurando o lock de
     * coordenação de um {@code OPEN}.
     *
     * <p>A capacidade {@code catalog.lookup} do líder é conferida só na réplica local de
     * {@code ngrrd.nodes} (sem leitura forte, pelo mesmo motivo — ver {@link #leaderCapabilitiesFromLocal}):
     * um líder que não a anuncie falha a consulta na hora, e o handler responde pela réplica local durante o
     * cooldown.</p>
     */
    private static Map<String, SeriesPlacement> placementsAtLeaderOf(NGridNode node, CatalogService catalog,
            TransportClusterRpc rpc, Collection<String> seriesKeys, Duration maxWait) {
        if (node.coordinator().isLeader()) {
            Map<String, SeriesPlacement> found = new HashMap<>();
            for (String seriesKey : seriesKeys) {
                catalog.placementLocal(seriesKey).ifPresent(placement -> found.put(seriesKey, placement));
            }
            return found;
        }
        CatalogLookupClient lookup = new CatalogLookupClient(rpc,
                new RetryPolicy(maxWait, LEADER_LOOKUP_BACKOFF_MIN, LEADER_LOOKUP_BACKOFF_MAX), Clock.systemUTC(),
                LEADER_LOOKUP_BATCH_SIZE, leaderCapabilitiesFromLocal(catalog::nodeStatusLocal));
        return lookup.lookup(seriesKeys, maxWait);
    }

    /**
     * Conferência de capacidades do líder usada por {@link #placementsAtLeaderOf}: só a réplica local de
     * {@code ngrrd.nodes}, e resposta negativa imediata — status presente sem a capacidade (líder anterior à
     * 8.6.0) ou status ainda ausente na réplica. Sem isso, um status ausente faria o {@link NodeCapabilities}
     * reler a réplica até o prazo inteiro da confirmação, a cada fim de cooldown; aqui a falha é imediata e o
     * handler responde pela réplica local.
     */
    /**
     * Aviso de subida quando {@code placementInspectTimeout >= requestTimeout}: o rpc do storage nunca espera
     * mais que o {@code requestTimeout}, então o prazo configurado para as inspeções do gate de criação não
     * vale por inteiro. Não impede a subida.
     */
    static Optional<String> placementInspectTimeoutWarning(Duration placementInspectTimeout, Duration requestTimeout) {
        if (placementInspectTimeout.compareTo(requestTimeout) < 0) {
            return Optional.empty();
        }
        return Optional.of("ngrrd.placement.inspectTimeout=" + placementInspectTimeout
                + " >= ngrrd.requestTimeout=" + requestTimeout + ": cada inspeção do gate de criação fica limitada a "
                + requestTimeout + "; use um valor bem abaixo do requestTimeout e do timeout de PLACE dos clientes");
    }

    /**
     * Capacidades dinâmicas publicadas pelo {@link NodeStatusReporter}, somadas a {@link StorageCapabilities#ALL}:
     * {@code series.definition.persisted} só com {@code ngrrd.definitions.persist=true} (a 8.17 escolhe o caminho do
     * cliente por ela), mais as do registrador de época do momento.
     */
    static Supplier<Set<String>> dynamicCapabilities(DefinitionSettings definitions,
            Supplier<Set<String>> writerEpochCapabilities) {
        boolean persisted = definitions.persist();
        return () -> {
            Set<String> writerEpoch = writerEpochCapabilities.get();
            if (!persisted) {
                return writerEpoch;
            }
            Set<String> all = new HashSet<>(writerEpoch);
            all.add(StorageCapabilities.SERIES_DEFINITION_PERSISTED);
            return Set.copyOf(all);
        };
    }

    static NodeCapabilities leaderCapabilitiesFromLocal(Function<String, Optional<StorageNodeStatus>> localStatus) {
        Function<String, Optional<StorageNodeStatus>> presentOrFail = nodeId -> {
            Optional<StorageNodeStatus> status = localStatus.apply(nodeId);
            if (status.isEmpty()) {
                throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "status do líder " + nodeId
                        + " ausente na réplica local; não foi possível conferir as capacidades dele");
            }
            return status;
        };
        return new NodeCapabilities(localStatus, presentOrFail);
    }

    /**
     * Liga o {@link PlacementRequestHandler} ao nó numa ordem que fecha a janela do "não existe" falso
     * logo após o boot: (1) listener de liderança, para nenhuma troca de líder posterior se perder;
     * (2) seed ({@code onLeaderChanged(self)}), que marca o início da janela de graça se o nó já for o
     * líder — {@code addLeadershipListener} não dispara callback sintético para quem registra com o nó
     * JÁ líder, o que vale para qualquer primeiro líder eleito durante {@code builder.start()}; (3) só
     * então os caminhos de requisição (rede e local). Com a ordem invertida, um {@code CATALOG_LOOKUP}
     * que chegasse entre o registro e o seed veria a janela como expirada e responderia um miss como
     * "não existe" definitivo.
     */
    static void wirePlacementHandler(PlacementRequestHandler handler, NodeId self,
            Consumer<? super LeadershipListener> leadershipRegistrar,
            Consumer<? super TransportListener> transportRegistrar,
            Consumer<? super LocalRequestHandler> localRegistrar) {
        leadershipRegistrar.accept(handler);
        handler.onLeaderChanged(self);
        transportRegistrar.accept(handler);
        localRegistrar.accept(handler);
    }

    public String nodeId() {
        return config.nodeId();
    }

    public NGridNode node() {
        return node;
    }

    public CatalogService catalog() {
        return catalog;
    }

    public BlobVolume volume() {
        return volume;
    }

    public SeriesHandleRegistry registry() {
        return registry;
    }

    public TransportClusterRpc rpc() {
        return rpc;
    }

    public boolean isLeader() {
        return node.coordinator().isLeader();
    }

    public StorageNodeConfig config() {
        return config;
    }

    public MigrationExecutor migrationExecutor() {
        return migrationExecutor;
    }

    public MigrationCoordinator migrationCoordinator() {
        return migrationCoordinator;
    }

    public Rebalancer rebalancer() {
        return rebalancer;
    }

    /** Resolvedor e limpeza da custódia (8.16.0). */
    public CustodyWorker custodyWorker() {
        return custodyWorker;
    }

    /** Reflip e liberação administrativa da custódia, no líder (8.16.0). */
    public dev.nishisan.utils.oss.cluster.rebalance.CustodyReconciler custodyReconciler() {
        return custodyReconciler;
    }

    public LocalReconciler localReconciler() {
        return localReconciler;
    }

    /** Registrador de época do escritor deste nó (8.16.0); ganchos de teste e alocador. */
    WriterEpochRequestHandler writerEpochHandler() {
        return writerEpochHandler;
    }

    /** Pool de force dos checkpoints; vazio com {@code ngrrd.checkpoint.threads=0} (o padrão). */
    Optional<ExecutorService> checkpointForcePool() {
        return Optional.ofNullable(forcePool);
    }

    /** Commit em grupo dos vínculos e epochs deste nó (testes). */
    BindingCommitter bindingCommitter() {
        return bindingCommitter;
    }

    /** Repositório local de definições; vazio com {@code ngrrd.definitions.persist=false} (testes). */
    Optional<DefinitionStore> definitionStore() {
        return Optional.ofNullable(definitionStore);
    }

    /** Checkpoint local deste nó; vazio com {@code ngrrd.checkpoint.enabled=false} (o padrão). */
    public Optional<LocalCheckpointer> localCheckpointer() {
        return Optional.ofNullable(localCheckpointer);
    }

    /** Snapshot completo das métricas operacionais deste nó (ver {@link NodeMetricsSnapshot}). */
    public NodeMetricsSnapshot metricsSnapshot() {
        return statusReporter.metricsSnapshot();
    }

    /**
     * Sinaliza a parada a todos os {@link StagedClose} e encerra na ordem: <b>statusReporter → localReconciler</b> (cada um
     * espera até 5 s, dentro do prazo comum ({@link #STAGED_CLOSE_BUDGET}), o próprio executor parar antes de devolver;
     * {@code NodeStatusReporter} tem ainda o executor de publicação dedicado, com 5 s fora do prazo comum, ver seu Javadoc —
     * de propósito ANTES de qualquer coisa tocar o volume/registry, para que nenhum tick tardio de
     * {@code publishMetrics}/reconciliação ainda em voo encontre o volume já fechado) → checkpoint local
     * (se ligado: para o agendamento e espera, com prazo, os checkpoints em voo — antes dos handlers e do
     * registry, que faz o checkpoint final de tudo) → rebalancer →
     * migrationCoordinator → migrationExecutor → handlers (removidos do transporte/coordenador, o que
     * impede qualquer NOVA requisição de entrar — uma já em trânsito ainda pode concluir de forma
     * concorrente com os passos seguintes: best-effort, não uma garantia dura, por isso
     * {@code metricsSnapshot()}/{@code NodeStatusReporter} toleram um volume já fechado sem logar
     * SEVERE) → registry (checkpoint+close de tudo que estiver aberto; espera os forces em voo) → pool
     * de force ({@code shutdown} + espera de 5 s, só depois do registry) → nó NGrid → registro de
     * volumes. Erros de cada etapa são logados, não propagados — um recurso não fechado não deve
     * impedir o fechamento dos demais.
     *
     * <p>Idempotente: depois de um fechamento terminado, mesmo com falha numa etapa, uma nova chamada não refaz nada.
     * Chamado de dentro do próprio fechamento, volta na hora. Chamado enquanto outra thread já fecha o nó, espera esse
     * fechamento por <strong>até 2 min</strong>; se ele não terminar, volta com um log {@code SEVERE}, sem exceção, e o nó
     * <strong>pode ainda não estar fechado</strong>: não reabra os mesmos diretórios nem os apague com base nessa volta.
     * Um fechamento lento, com muitas séries presas em disco, pode passar desse limite.</p>
     *
     * <p>Uma interrupção da thread que chama é guardada e devolvida no fim. Ela não encurta as esperas por quem grava no
     * journal de lifecycle; as exceções estão em {@link CloseGuard}.</p>
     */
    @Override
    public void close() {
        closing.run(() -> close(false));
    }

    /**
     * <strong>Só para testes</strong> (não faz parte da API): simula a queda abrupta do processo quanto à definição
     * persistida. Derruba o transporte primeiro, como uma queda de rede, e abandona o {@link BindingCommitter} sem o
     * último commit: os vínculos da janela em curso se perdem, como numa queda real. O resto fecha como em
     * {@link #close()}, para liberar o volume e o journal no mesmo processo e permitir subir o nó de novo. Divide com
     * {@link #close()} a regra de um fechamento por vez.
     */
    void closeAbruptly() {
        closing.run(this::shutdownAbruptly);
    }

    private void shutdownAbruptly() {
        bindingCommitter.abandon();
        safely("NGrid node", () -> {
            try {
                node.close();
            } catch (IOException e) {
                throw new UncheckedIOExceptionOnClose(e);
            }
        });
        close(true);
    }

    private void close(boolean abrupt) {
        // Todos param ao mesmo tempo; cada espera, na ordem abaixo, sai do mesmo prazo.
        signalClose(config.nodeId(), deleteHandler, statusReporter, localReconciler, migrationCoordinator, custodyWorker,
                migrationExecutor, writerEpochHandler);
        CloseBudget budget = new CloseBudget(STAGED_CLOSE_BUDGET);
        safely("series deletion recovery", () -> deleteHandler.closeWithin(budget));
        safely("geometry service", geometryService::close);
        safely("status reporter", () -> statusReporter.closeWithin(budget));
        safely("local reconciler", () -> localReconciler.closeWithin(budget));
        if (localCheckpointer != null) {
            safely("local checkpointer", localCheckpointer::close);
        }
        safely("rebalancer", rebalancer::close);
        safely("migration coordinator", () -> migrationCoordinator.closeWithin(budget));
        safely("custody reconciler", () -> {
            if (custodyReconciler != null) custodyReconciler.close();
        });
        safely("custody worker", () -> {
            if (custodyWorker != null) custodyWorker.closeWithin(budget);
        });
        safely("migration executor", () -> migrationExecutor.closeWithin(budget));
        safely("writer epoch", () -> writerEpochHandler.closeWithin(budget));
        safely("handlers", () -> {
            node.transport().removeListener(deleteHandler);
            rpc.unregisterLocalHandler(deleteHandler);
            node.transport().removeListener(geometryService);
            rpc.unregisterLocalHandler(geometryService);
            node.transport().removeListener(storageHandler);
            node.transport().removeListener(placementHandler);
            node.transport().removeListener(adminHandler);
            node.transport().removeListener(migrationExecutor);
            node.coordinator().removeLeadershipListener(placementHandler);
            node.coordinator().removeLeadershipListener(migrationCoordinator);
            node.coordinator().removeLeadershipListener(rebalancer);
            node.coordinator().removeMembershipListener(rebalancer);
            node.coordinator().removeLeadershipListener(localReconciler);
            node.coordinator().removeLeadershipListener(statusReporter);
            rpc.unregisterLocalHandler(storageHandler);
            rpc.unregisterLocalHandler(placementHandler);
            rpc.unregisterLocalHandler(adminHandler);
            rpc.unregisterLocalHandler(migrationExecutor);
            node.transport().removeListener(writerEpochHandler);
            node.coordinator().removeLeadershipListener(writerEpochHandler);
            rpc.unregisterLocalHandler(writerEpochHandler);
            if (custodyReconciler != null) {
                node.transport().removeListener(custodyReconciler);
                rpc.unregisterLocalHandler(custodyReconciler);
            }
        });
        // 8.16 (D-8.15-9): o committer drena os vínculos pendentes depois de nenhuma requisição nova entrar e antes
        // de o registry fechar o journal; o repositório fecha depois do registry, mesmo que ele lance a exceção
        // agregada de writers abandonados.
        if (!abrupt) {
            safely("binding committer", bindingCommitter::close);
        }
        safely("series handle registry", registry::close);
        if (definitionStore != null) {
            safely("definition store", definitionStore::close);
        }
        // Só agora: o registry.close() espera os forces em voo de cada writer, e esses forces rodam neste
        // pool. Encerrá-lo antes faria o shutdownNow descartar as fases B (force) de writers ainda abertos,
        // com Sync pendurado ou writer abandonado (o teto de espera do Shutdown do writer é de 20 s,
        // SHUTDOWN_FORCE_WAIT_SECONDS). O volume fecha por último.
        safely("checkpoint force pool", () -> shutdownForcePool(forcePool, config.nodeId()));
        if (!abrupt) {
            safely("NGrid node", () -> {
                try {
                    node.close();
                } catch (IOException e) {
                    throw new UncheckedIOExceptionOnClose(e);
                }
            });
        }
        safely("blob volume registry", volumeRegistry::close);
    }

    /**
     * Sinaliza a parada de cada componente já criado ({@link StagedClose#signalClose()}); nenhuma espera. A falha de um é
     * logada e não impede o sinal dos demais nem o resto do fechamento.
     */
    private static void signalClose(String nodeId, StagedClose... components) {
        for (StagedClose component : components) {
            if (component != null) {
                runSafely("sinalizar a parada de " + component.getClass().getSimpleName(), nodeId,
                        component::signalClose);
            }
        }
    }

    /** {@link StagedClose#closeWithin} de um componente que a subida interrompida pode não ter criado. */
    private static void closeStarted(String nodeId, StagedClose component, CloseBudget budget) {
        if (component != null) {
            runSafely("fechar " + component.getClass().getSimpleName(), nodeId, () -> component.closeWithin(budget));
        }
    }

    private void safely(String what, Runnable action) {
        closing.holdInterrupt(); // uma etapa que devolve a flag ligada não encurta as esperas nem fecha os canais das seguintes
        runSafely("fechar " + what, config.nodeId(), action);
    }

    private static void runSafely(String what, String nodeId, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha ao " + what + " do storage node " + nodeId, e);
        }
    }

    /** Envelope interno só para carregar {@link IOException} através de {@link Runnable#run()}. */
    private static final class UncheckedIOExceptionOnClose extends RuntimeException {
        UncheckedIOExceptionOnClose(IOException cause) {
            super(cause);
        }
    }
}
