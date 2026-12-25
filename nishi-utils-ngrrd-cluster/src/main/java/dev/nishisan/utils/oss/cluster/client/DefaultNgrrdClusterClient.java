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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.ngrid.structures.NGridNodeBuilder;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.api.DefinitionRef;
import dev.nishisan.utils.oss.cluster.api.DeleteResult;
import dev.nishisan.utils.oss.cluster.protocol.DeleteRequest;
import dev.nishisan.utils.oss.cluster.protocol.DeleteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.DeleteBatchResponse;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileResponse;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.RebalanceTrigger;
import dev.nishisan.utils.oss.cluster.api.ReleaseOptions;
import dev.nishisan.utils.oss.cluster.api.ReleaseResult;
import dev.nishisan.utils.oss.cluster.api.RouteMetrics;
import dev.nishisan.utils.oss.cluster.api.SeriesInfo;
import dev.nishisan.utils.oss.cluster.api.SeriesVerification;
import dev.nishisan.utils.oss.cluster.api.WriteMark;
import dev.nishisan.utils.oss.cluster.api.WriterOptions;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.client.DefinitionInterner.InternedDefinition;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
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
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.TransportClusterRpc;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.UUID;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

/**
 * Implementação padrão de {@link NgrrdClusterClient}: entra no cluster NGrid
 * como membro sem volume ({@code client} + {@link NodeInfo#ROLE_LEADER_INELIGIBLE}),
 * monta os colaboradores ({@link PlacementResolver}, {@link WriteDispatcher})
 * e devolve {@link RemoteSeriesHandle} por série, com deduplicação por
 * {@code seriesKey}.
 *
 * <p>O nó do cliente só registra {@code ngrrd.nodes} ({@link ClientCatalogView}); não há réplica do catálogo de séries
 * nem das geometrias (8.17, §5.1).</p>
 */
public final class DefaultNgrrdClusterClient implements NgrrdClusterClient {

    private static final Logger LOGGER = Logger.getLogger(DefaultNgrrdClusterClient.class.getName());
    private static final long LEADER_POLL_INTERVAL_MS = 50L;
    private static final String CLIENT_ROLE = "client";
    /** Mesmo papel usado por {@code NgrrdStorageNode} para se anunciar ao cluster. */
    private static final String STORAGE_ROLE = "storage";

    private static final int MAX_NOT_LEADER_ATTEMPTS = 5;
    /** Placeholder do supplier de métricas do {@code WriteDispatcher} até {@code clientRef} ser publicado em {@link #connect}. */
    private static final ClientMetricsSnapshot EMPTY_METRICS = new ClientMetricsSnapshot(0L, 0L, 0L, 0L,
            Map.of(), Map.of(), 0, LatencySnapshot.EMPTY, 0L);

    private final NgrrdClusterConfig config;
    private final NGridNode node;
    private final Path dataDir;
    private final boolean temporaryDataDir;
    private final ClusterRpc rpc;
    /** Mesma instância de {@link #rpc}, com o tipo concreto — só para expor {@code latencySnapshot()}/{@code placeCount()} em {@link #metrics()}. */
    private final MetricsTrackingClusterRpc metricsRpc;
    private final PlacementResolver resolver;
    private final SeriesExistence existence;
    private final SeriesVerifier verifier;
    private final WriteDispatcher dispatcher;
    /** Handles principais abertos, com as regras de reaproveitamento de {@link #open(String, Map, Ngrrd.OpenOptions)}. */
    private final SeriesHandleCache handles;
    /** Capacidades anunciadas pelos storages, conferidas antes de operações que dependem delas. */
    private final NodeCapabilities capabilities;
    /** Definições YAML internadas por conteúdo: parse, hash e geometria uma vez por definição distinta. */
    private final DefinitionInterner interner;
    /** Implementação de {@link #release(Collection, ReleaseOptions)}, com o executor {@code ngrrd-release-}. */
    private final SeriesReleaser releaser;
    /** Manutenção dos storage nodes vista pelo cliente: prazos estendidos e métricas {@code maintenance.*}. */
    private final ClientMaintenance maintenance;
    /** OPENs por hash reenviados com o YAML ({@code definitions.resent}, 8.17, §6.4). */
    private final LongAdder definitionsResent = new LongAdder();
    /** Cache de rotas do {@link #resolver} e do {@link #dispatcher}, aqui só pelas métricas. */
    private final BoundedRouteCache routeCache;

    private volatile boolean closed;

    private DefaultNgrrdClusterClient(NgrrdClusterConfig config, NGridNode node, Path dataDir,
            boolean temporaryDataDir, MetricsTrackingClusterRpc rpc, PlacementResolver resolver,
            SeriesExistence existence, SeriesVerifier verifier, WriteDispatcher dispatcher,
            SeriesHandleCache handles, NodeCapabilities capabilities, DefinitionInterner interner,
            ClientMaintenance maintenance, BoundedRouteCache routeCache) {
        this.routeCache = routeCache;
        this.config = config;
        this.node = node;
        this.dataDir = dataDir;
        this.temporaryDataDir = temporaryDataDir;
        this.rpc = rpc;
        this.metricsRpc = rpc;
        this.resolver = resolver;
        this.existence = existence;
        this.verifier = verifier;
        this.dispatcher = dispatcher;
        this.handles = handles;
        this.capabilities = capabilities;
        this.interner = interner;
        this.maintenance = maintenance;
        dispatcher.maintenanceView(maintenance.view());
        // 8.16 (D9/D40): conferência de write.fencing no redirecionamento e a política requireFencing.
        dispatcher.fencingPolicy(config.requireFencing(), fencingSupport(capabilities, config.requestTimeout()),
                nodeId -> capabilities.localAdvertisedAt(nodeId, StorageCapabilities.WRITE_FENCING));
        // 8.17 (§8.3, D26): forma compacta da época só para dono cujo status local anuncia write.fencing.batchEpoch.
        dispatcher.batchEpochSupport(nodeId -> capabilities.localAdvertisedAt(nodeId,
                StorageCapabilities.WRITE_FENCING_BATCH_EPOCH));
        dispatcher.routeLimits(new WriteDispatcher.RouteLimits(config.routesActiveIdleTtl(), config.routesMaxActive(),
                WriteDispatcher.RouteLimits.DEFAULT_SWEEP_INTERVAL));
        dispatcher.seriesSucceededListener(maintenance::endDeferredEpisode);
        dispatcher.routeRemovedListener(maintenance::endDeferredEpisode);
        dispatcher.maintenanceSweep(() -> {
            handles.sweep();
            maintenance.sweep(Clock.systemUTC().millis(), (key, holder) -> handles.get(key) == holder);
        });
        this.releaser = new SeriesReleaser(handles, dispatcher, resolver, config.closeTimeout(), () -> closed);
    }

    /** Conecta ao cluster ngrrd e devolve um cliente pronto para {@link #open}. */
    public static DefaultNgrrdClusterClient connect(NgrrdClusterConfig cfg) {
        Objects.requireNonNull(cfg, "cfg");
        Path dataDir;
        boolean temporaryDataDir;
        try {
            if (cfg.dataDir() != null) {
                Files.createDirectories(cfg.dataDir());
                dataDir = cfg.dataDir();
                temporaryDataDir = false;
            } else {
                dataDir = Files.createTempDirectory("ngrrd-client");
                temporaryDataDir = true;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("falha ao preparar o dataDir do cliente ngrrd", e);
        }

        NGridNode node;
        try {
            node = nodeBuilder(cfg, dataDir).start();
        } catch (IOException e) {
            throw new UncheckedIOException("falha ao iniciar o nó cliente do cluster ngrrd", e);
        }
        try {
            awaitLeaderOrThrow(node, cfg.leaderWaitTimeout());
            awaitStorageConnectionsOrThrow(node, cfg.leaderWaitTimeout());
            return assemble(cfg, node, dataDir, temporaryDataDir);
        } catch (RuntimeException e) {
            try {
                node.close();
            } catch (IOException | RuntimeException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
    }

    /**
     * Nó NGrid do cliente, pronto para iniciar. Só registra {@code ngrrd.nodes} (8.17, §5.1): o placement das séries vem
     * do cache de rotas e do líder.
     */
    static NGridNodeBuilder nodeBuilder(NgrrdClusterConfig cfg, Path dataDir) {
        NGridNodeBuilder builder = NGrid.node(cfg.host(), cfg.port())
                .id(cfg.clientId())
                .priority(0)
                .roles(CLIENT_ROLE, NodeInfo.ROLE_LEADER_INELIGIBLE)
                .dataDir(dataDir);
        CatalogService.declareClientMaps(builder);
        if (cfg.seed() != null && !cfg.seed().isBlank()) {
            builder.seed(cfg.seed());
        }
        if (!cfg.peers().isEmpty()) {
            builder.peers(cfg.peers().toArray(new String[0]));
        }
        return builder;
    }

    /** Monta os colaboradores sobre {@code node}, já iniciado, sem esperar líder nem falar com o cluster. */
    static DefaultNgrrdClusterClient assemble(NgrrdClusterConfig cfg, NGridNode node, Path dataDir,
            boolean temporaryDataDir) {
        ClientCatalogView catalog = new ClientCatalogView(node);
        return assemble(cfg, node, dataDir, temporaryDataDir, catalog, new TransportClusterRpc(node.transport(),
                node.coordinator(), cfg.requestTimeout()), NodeCapabilities.from(catalog));
    }

    /** A montagem com o transporte e as capacidades já escolhidos, para testar o cliente inteiro sem um cluster. */
    static DefaultNgrrdClusterClient assemble(NgrrdClusterConfig cfg, NGridNode node, Path dataDir,
            boolean temporaryDataDir, ClientCatalogView catalog, ClusterRpc transportRpc,
            NodeCapabilities capabilities) {
        MetricsTrackingClusterRpc rpc = new MetricsTrackingClusterRpc(transportRpc);
        RetryPolicy leaderRetry = new RetryPolicy(cfg.leaderWaitTimeout(), cfg.retryBackoffMin(),
                cfg.retryBackoffMax());
        CatalogLookupClient catalogLookupClient = new CatalogLookupClient(rpc, leaderRetry, Clock.systemUTC(),
                cfg.catalogLookupBatchSize(), capabilities);
        // Um cache só: o resolver e o dispatcher têm de ver as mesmas lápides, dicas e recusas.
        BoundedRouteCache routeCache = new BoundedRouteCache(cfg.routesMaxEntries(), Clock.systemUTC());
        PlacementResolver resolver = new PlacementResolver(routeCache, rpc, leaderRetry, Clock.systemUTC(),
                catalogLookupClient);
        SeriesExistence existence = new SeriesExistence(catalogLookupClient);
        SeriesVerifier verifier = new SeriesVerifier(catalogLookupClient, rpc, capabilities,
                cfg.requestTimeout(), cfg.retryTimeout(), cfg.catalogLookupBatchSize());

        RetryPolicy opRetry = new RetryPolicy(cfg.retryTimeout(), cfg.retryBackoffMin(), cfg.retryBackoffMax());
        // Referência publicada com segurança (AtomicReference = volatile) para a thread do
        // tickLoop do WriteDispatcher, que só a lê ~METRICS_TICK_INTERVAL ticks depois de criada
        // (bem depois deste método retornar) — resolve o auto-referenciamento (o supplier de
        // métricas do cliente precisa do próprio DefaultNgrrdClusterClient, que só existe depois
        // do WriteDispatcher já estar construído).
        AtomicReference<DefaultNgrrdClusterClient> clientRef = new AtomicReference<>();
        Supplier<ClientMetricsSnapshot> metricsSupplier = cfg.metricsListener() == null ? null : () -> {
            DefaultNgrrdClusterClient client = clientRef.get();
            return client != null ? client.metrics() : EMPTY_METRICS;
        };
        // B1 (achado do Refuter): este era `cfg.requestTimeout()` — o WriteDispatcher usava o
        // requestTimeout (tipicamente segundos) como se fosse o closeTimeout (tipicamente dezenas
        // de segundos) em TODO close()/flushAllSync(), truncando o dreno bem antes do que o
        // cliente anuncia via NgrrdClusterConfig#closeTimeout().
        WriteDispatcher dispatcher = new WriteDispatcher(rpc, resolver, opRetry, cfg.batchMaxSamples(),
                cfg.batchMaxDelay(), cfg.maxBufferedPerNode(), cfg.bufferFullPolicy(),
                cfg.closeTimeout(), Clock.systemUTC(), cfg.metricsListener(), metricsSupplier,
                cfg.writeFailureReporting(), cfg.reopenParallelism(),
                cfg.bufferFullPolicy() == NgrrdClusterConfig.BufferFullPolicy.SPILL
                        ? WriteDispatcher.SpillSettings.of(cfg) : null);
        dispatcher.routeCache(routeCache);
        SeriesHandleCache handles = new SeriesHandleCache(cfg.handlesMaxOpen(), cfg.handlesIdleTtl(),
                dispatcher::mayHavePendingWrites, System::nanoTime);
        resolver.liveRoutes(dispatcher::routeGeneration, dispatcher::noteGenerationDeleted);
        // 8.16 (T9): manutenção lida da réplica local de ngrrd.nodes, com cache de 1 s por nó.
        ClientMaintenance maintenance = new ClientMaintenance(
                new CatalogNodeMaintenanceView(catalog::nodeStatusLocal, Clock.systemUTC()),
                cfg.maintenanceTimeout(), cfg.reopenParallelism());
        DefaultNgrrdClusterClient client = new DefaultNgrrdClusterClient(cfg, node, dataDir, temporaryDataDir,
                rpc, resolver, existence, verifier, dispatcher, handles, capabilities, new DefinitionInterner(),
                maintenance, routeCache);
        clientRef.set(client);
        return client;
    }

    private static void awaitLeaderOrThrow(NGridNode node, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        Optional<NodeInfo> leader = node.coordinator().leaderInfo();
        while (leader.isEmpty() && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(LEADER_POLL_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new NgrrdClusterException(ErrorCode.NO_LEADER, "interrompido aguardando líder do cluster", e);
            }
            leader = node.coordinator().leaderInfo();
        }
        if (leader.isEmpty()) {
            throw new NgrrdClusterException(ErrorCode.NO_LEADER,
                    "nenhum líder eleito ao conectar em " + timeout);
        }
    }

    /**
     * B3(i) (achado do Refuter do M1c): esperar só o líder estar eleito não bastava — o cliente podia
     * ficar "pronto" antes do {@code Transport} TCP terminar de conectar com algum storage node, e a 1a
     * chamada RPC para esse nó falhava com "No connection available for storage-N".
     *
     * <p>M3: passa a exigir só que <strong>ao menos UM</strong> storage node ativo esteja conectado —
     * não mais todos (nota do checkpoint do M1c: "connect() falha se qualquer storage node ativo
     * estiver inalcançável dentro de leaderWaitTimeout, sem disponibilidade parcial"). A conectividade
     * com os demais é responsabilidade da retentativa de transporte por operação
     * ({@code TransportRetry}); nós ainda inalcançáveis ao final da espera só geram um WARN.</p>
     */
    private static void awaitStorageConnectionsOrThrow(NGridNode node, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        boolean anyConnected = hasAnyConnectedStorageMember(node);
        while (!anyConnected && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(LEADER_POLL_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                        "interrompido aguardando conexão de transporte com os storage nodes", e);
            }
            anyConnected = hasAnyConnectedStorageMember(node);
        }
        if (!anyConnected) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                    "nenhum storage node alcançável via transporte dentro de " + timeout);
        }
        List<NodeId> stillDisconnected = disconnectedStorageMembers(node);
        if (!stillDisconnected.isEmpty()) {
            LOGGER.log(Level.WARNING, "connect(): " + stillDisconnected.size() + " storage node(s) ainda "
                    + "inalcançável(is) via transporte após " + timeout + " — prosseguindo com disponibilidade "
                    + "parcial (as chamadas para eles retentam por conta própria): " + stillDisconnected);
        }
    }

    private static boolean hasAnyConnectedStorageMember(NGridNode node) {
        List<NodeId> storageMembers = storageMemberIds(node);
        return !storageMembers.isEmpty()
                && storageMembers.stream().anyMatch(id -> node.transport().isConnected(id));
    }

    private static List<NodeId> storageMemberIds(NGridNode node) {
        return node.coordinator().activeMembers().stream()
                .filter(info -> info.roles().contains(STORAGE_ROLE))
                .map(NodeInfo::nodeId)
                .toList();
    }

    private static List<NodeId> disconnectedStorageMembers(NGridNode node) {
        return storageMemberIds(node).stream()
                .filter(id -> !node.transport().isConnected(id))
                .toList();
    }

    @Override
    public NgrrdHandle open(String yaml, Map<String, String> tags) {
        return open(yaml, tags, Ngrrd.OpenOptions.defaults());
    }

    @Override
    public NgrrdHandle open(String yaml, Map<String, String> tags, Ngrrd.OpenOptions options) {
        return open(yaml, tags, options, null);
    }

    @Override
    public NgrrdHandle open(String yaml, Map<String, String> tags, Ngrrd.OpenOptions options, WriterOptions writer) {
        // Mesma ordem de recusa de antes da 8.17: cliente fechado, yaml nulo e tags nulo, antes de interpretar o YAML.
        ensureOpen();
        Objects.requireNonNull(yaml, "yaml");
        Objects.requireNonNull(tags, "tags");
        return open(definition(yaml), tags, options, writer);
    }

    @Override
    public DefinitionRef definition(String yaml) {
        ensureOpen();
        Objects.requireNonNull(yaml, "yaml");
        return interner.intern(yaml);
    }

    @Override
    public DefinitionRef definition(Path yamlFile) {
        ensureOpen();
        Objects.requireNonNull(yamlFile, "yamlFile");
        try {
            return definition(Files.readString(yamlFile, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("falha ao ler a definição YAML: " + yamlFile, e);
        }
    }

    @Override
    public NgrrdHandle open(DefinitionRef ref, Map<String, String> tags, Ngrrd.OpenOptions options,
            WriterOptions writer) {
        ensureOpen();
        InternedDefinition definition = DefinitionInterner.fromRef(ref);
        Objects.requireNonNull(tags, "tags");
        String seriesKey = SeriesKeyTemplate.resolve(definition.seriesKeyTemplate(), tags);
        Ngrrd.OpenOptions effective = options != null ? options : Ngrrd.OpenOptions.defaults();
        requireWritableForWriter(effective, writer);
        RemoteSeriesHandle cached = handles.get(seriesKey);
        if (cached != null && cached.isOpen()) {
            var current = resolver.resolveExistingAtLeader(List.of(seriesKey), config.retryTimeout()).get(seriesKey);
            if (current == null || !current.generationId().equals(cached.generationId())) {
                failRemovedGenerations(resolver, handles, seriesKey, List.of(cached.generationId()),
                        "series generation removed: ");
            }
        }
        long writerEpoch = writer == null ? 0L : writer.writerEpoch();
        return handles.open(seriesKey, effective.createIfMissing(), writerEpoch,
                () -> openNewHandle(seriesKey, definition, tags, effective, writerEpoch));
    }

    /**
     * Gerações que o líder já não tem: grava a lápide no cache de rotas e só depois torna terminal o handle que ainda
     * estiver numa delas. Falhar o handle retira a rota de escrita, e a rota retirada entra no cache: sem a lápide já
     * gravada, a geração apagada ficaria nele como se estivesse viva. O cache guarda uma lápide por série, a da última
     * geração da lista. Sem geração conhecida, só descarta a entrada.
     */
    static void failRemovedGenerations(PlacementLookup resolver, SeriesHandleCache handles, String seriesKey,
            Collection<String> generations, String message) {
        if (generations.isEmpty()) {
            resolver.noteDeleted(seriesKey, null);
            return;
        }
        for (String generation : generations) {
            resolver.noteDeleted(seriesKey, generation);
        }
        for (String generation : generations) {
            handles.fail(seriesKey, generation,
                    new NgrrdClusterException(ErrorCode.SERIES_DELETED, message + seriesKey));
        }
    }

    /**
     * Gerações de {@code seriesKey} que este cliente conhece antes de perguntar ao líder: a do cache de rotas e a do
     * handle aberto, que podem diferir. Se a série não existe no líder, ou acabou de ser apagada nele, nenhuma delas
     * vale mais. Lidas depois da resposta, elas poderiam já ser de uma série recriada nesse meio-tempo.
     */
    static Set<String> knownGenerations(PlacementLookup resolver, SeriesHandleCache handles, String seriesKey) {
        Set<String> generations = new LinkedHashSet<>();
        resolver.placementCached(seriesKey).map(SeriesPlacement::generationId).ifPresent(generations::add);
        RemoteSeriesHandle handle = handles.get(seriesKey);
        if (handle != null && handle.generationId() != null) {
            generations.add(handle.generationId());
        }
        return generations;
    }

    /**
     * Conferência de {@code write.fencing} usada no redirecionamento (D9): só a recusa confirmada pelo status no líder
     * recusa; status indisponível (nenhum publicado, ou leitura forte falhando até {@code maxWait}) é desconhecido e
     * não torna a rota terminal (§3.3.4 item 7: o eco do próximo lote decide).
     */
    static WriteDispatcher.FencingSupport fencingSupport(NodeCapabilities capabilities, Duration maxWait) {
        return nodeId -> capabilities.probe(nodeId, StorageCapabilities.WRITE_FENCING, maxWait);
    }

    /**
     * {@code WriterOptions} exige handle gravável: um leitor ({@code createIfMissing=false}) nunca leva epoch ao dono
     * nem cerca o escritor. Recusado antes de qualquer RPC.
     */
    static void requireWritableForWriter(Ngrrd.OpenOptions options, WriterOptions writer) {
        if (writer != null && !options.createIfMissing()) {
            throw new IllegalArgumentException("WriterOptions exige handle gravável (createIfMissing=true): um open"
                    + " somente leitura não leva epoch nem cerca o escritor");
        }
    }

    @Override
    public NgrrdHandle open(Path yamlFile, Map<String, String> tags) {
        Objects.requireNonNull(yamlFile, "yamlFile");
        try {
            String yaml = Files.readString(yamlFile, StandardCharsets.UTF_8);
            return open(yaml, tags);
        } catch (IOException e) {
            throw new UncheckedIOException("falha ao ler a definição YAML: " + yamlFile, e);
        }
    }

    @Override
    public DeleteResult deleteSeries(String key, DeletePrecondition precondition) {
        return deleteSeriesBatch(Map.of(key, precondition)).get(key);
    }

    @Override
    public Map<String, DeleteResult> deleteSeriesBatch(Map<String, DeletePrecondition> requests) {
        ensureOpen();
        List<DeleteRequest> pending = new ArrayList<>();
        requests.forEach((key, condition) -> pending.add(new DeleteRequest(
                key, condition, UUID.randomUUID().toString())));
        Map<String, DeleteResult> results = new LinkedHashMap<>();
        long deadline = System.currentTimeMillis() + config.retryTimeout().toMillis();
        for (int offset = 0; offset < pending.size(); offset += config.catalogLookupBatchSize()) {
            var inputPage = pending.subList(offset, Math.min(pending.size(), offset + config.catalogLookupBatchSize()));
            List<DeleteRequest> page = new ArrayList<>();
            try {
                Map<String, Set<String>> knownGenerations = new LinkedHashMap<>();
                for (var request : inputPage) knownGenerations.put(request.seriesKey(),
                        knownGenerations(resolver, handles, request.seriesKey()));
                var placements = resolver.resolveExistingAtLeader(inputPage.stream().map(r -> r.seriesKey()).toList(),
                        LeaderCalls.remainingUntil(Clock.systemUTC(), deadline, "series.delete lookup"));
                for (var request : inputPage) {
                    var placement = placements.get(request.seriesKey());
                    if (placement == null) {
                        results.put(request.seriesKey(), DeleteResult.of(DeleteStatus.NOT_FOUND, null));
                        failRemovedGenerations(resolver, handles, request.seriesKey(),
                                knownGenerations.get(request.seriesKey()), "series absent: ");
                    } else page.add(new DeleteRequest(request.seriesKey(),
                            request.precondition(), request.operationId(), placement.generationId()));
                }
                if (page.isEmpty()) continue;
                var response = callDeletePage(page, deadline);
                for (var request : page) {
                    var result = response.results().getOrDefault(request.seriesKey(),
                            DeleteResult.error(ErrorCode.REMOTE_ERROR, "incomplete deletion response"));
                    results.put(request.seriesKey(), result);
                    if (result.status() == DeleteStatus.DELETED || result.status() == DeleteStatus.NOT_FOUND)
                    {
                        // A geração apagada agora vai por último: é a lápide dela que fica no cache.
                        Set<String> removed = knownGenerations.get(request.seriesKey());
                        removed.remove(request.generationId());
                        removed.add(request.generationId());
                        failRemovedGenerations(resolver, handles, request.seriesKey(), removed, "series deleted: ");
                    }
                }
            } catch (NgrrdClusterException e) {
                for (var request : inputPage) results.putIfAbsent(request.seriesKey(), DeleteResult.error(e.code(), e.getMessage()));
            }
        }
        return Collections.unmodifiableMap(results);
    }

    private DeleteBatchResponse callDeletePage(
            List<DeleteRequest> page, long deadline) {
        for (;;) {
            NodeId leader = LeaderCalls.awaitLeaderOrThrow(rpc, Clock.systemUTC(), deadline, "series.delete");
            capabilities.require(leader.value(), StorageCapabilities.SERIES_DELETE,
                    LeaderCalls.remainingUntil(Clock.systemUTC(), deadline, "series.delete"));
            try {
                var response = rpc.call(leader, Commands.SERIES_DELETE_BATCH,
                        new DeleteBatchRequest(page),
                        DeleteBatchResponse.class,
                        LeaderCalls.remainingUntil(Clock.systemUTC(), deadline, "series.delete"));
                boolean retry = response.results().values().stream().anyMatch(r -> r.errorCode() == ErrorCode.NO_LEADER);
                if (!retry) return response;
            } catch (NgrrdClusterException e) {
                if (!TransportRetry.isTransportFailure(e)) throw e;
            }
            LeaderCalls.sleepQuietly(LeaderCalls.cappedBackoff(Clock.systemUTC(), config.retryBackoffMin(), deadline, "series.delete"));
        }
    }

    @Override
    public ReconcileResponse reconcile(String nodeId,
            ReconcileRequest request) {
        ensureOpen();
        return reconcile(capabilities, rpc, config, nodeId, request);
    }

    /**
     * {@code reconcile} sobre os colaboradores dados (testável sem um nó NGrid). Um prazo só ({@code retryTimeout})
     * para a conferência da capacidade e o RPC: o call recebe a sobra. Só aqui (comando administrativo, pelo CLI) a
     * recusa do líder adotado é cortada em {@code leaderWaitTimeout}: o CLI que entrou por uma semente que ainda não
     * reconhece o líder falha com {@code NO_LEADER} em vez de esperar o prazo inteiro.
     */
    static ReconcileResponse reconcile(NodeCapabilities capabilities, ClusterRpc rpc, NgrrdClusterConfig config,
            String nodeId, ReconcileRequest request) {
        return capabilities.requireThen(nodeId, StorageCapabilities.RECONCILE, config.retryTimeout(),
                config.leaderWaitTimeout(), remainingMs -> rpc.call(NodeId.of(nodeId), Commands.RECONCILE, request,
                        ReconcileResponse.class, Duration.ofMillis(remainingMs)));
    }

    @Override
    public boolean exists(String seriesKey) {
        ensureOpen();
        Objects.requireNonNull(seriesKey, "seriesKey");
        return existence.exists(seriesKey, config.retryTimeout());
    }

    @Override
    public Map<String, Boolean> exists(Collection<String> seriesKeys) {
        ensureOpen();
        Objects.requireNonNull(seriesKeys, "seriesKeys");
        return existence.exists(seriesKeys, config.retryTimeout());
    }

    @Override
    public Optional<SeriesInfo> find(String seriesKey) {
        ensureOpen();
        Objects.requireNonNull(seriesKey, "seriesKey");
        return existence.find(seriesKey, config.retryTimeout());
    }

    @Override
    public Map<String, SeriesVerification> verify(Collection<String> seriesKeys) {
        ensureOpen();
        Objects.requireNonNull(seriesKeys, "seriesKeys");
        return verifier.verify(seriesKeys);
    }

    private RemoteSeriesHandle openNewHandle(String seriesKey, InternedDefinition definition,
            Map<String, String> tags, Ngrrd.OpenOptions options, long writerEpoch) {
        RetryPolicy opRetry = new RetryPolicy(config.retryTimeout(), config.retryBackoffMin(),
                config.retryBackoffMax());
        // Issue #167 (item 3): o metadata.name vai ao líder no PLACE para as regras de placement.
        RemoteSeriesHandle handle = new RemoteSeriesHandle(seriesKey, definition.yaml(), definition.hashHex(), tags,
                options, resolver, rpc, dispatcher, opRetry, config.requestTimeout(), config.closeTimeout(),
                Clock.systemUTC(), handles::remove, capabilities, () -> closed, definition.geometry(),
                definition.definitionName(), maintenance, definitionsResent);
        handle.initialWriterEpoch(writerEpoch);
        handle.open();
        return handle;
    }

    /** OPENs por hash reenviados com o YAML ({@code definitions.resent}, {@link RouteMetrics#definitionsResent()}). */
    long definitionsResent() {
        return definitionsResent.sum();
    }

    @Override
    public void flushAll() {
        ensureOpen();
        dispatcher.flushAllSync();
    }

    @Override
    public WriteMark mark() {
        ensureOpen();
        return dispatcher.mark();
    }

    @Override
    public CompletableFuture<ReleaseResult> release(Collection<String> seriesKeys, ReleaseOptions options) {
        return releaser.release(seriesKeys, options);
    }

    @Override
    public ClientMetricsSnapshot metrics() {
        return new ClientMetricsSnapshot(dispatcher.samplesEnqueued(), dispatcher.samplesSent(),
                dispatcher.samplesFailed(), dispatcher.batchesSent(), dispatcher.retriesByStatus(),
                dispatcher.bufferedSamples(), handles.size(), metricsRpc.latencySnapshot(), metricsRpc.placeCount(),
                dispatcher.ownerLookups(), dispatcher.redirectCycles(), metricsRpc.latencySnapshotByCommand(),
                dispatcher.routes(), dispatcher.routesRemoved(), interner.size(), dispatcher.bufferMetrics(),
                dispatcher.maintenanceHeldNodes(), maintenance.extendedOperations(), dispatcher.fenced(),
                dispatcher.fencingDrainedOnReopen(), dispatcher.unfencedSeries(),
                // O cliente ainda não monta a escrita direta: os contadores que só ela produz ficam em zero.
                routeMetrics(dispatcher, routeCache, handles, definitionsResent(), DirectWriteCounters.NOT_MOUNTED));
    }

    /** {@link RouteMetrics} lidas das fontes dadas. */
    static RouteMetrics routeMetrics(WriteDispatcher dispatcher, BoundedRouteCache routeCache,
            SeriesHandleCache handles, long definitionsResent, DirectWriteCounters directWrites) {
        return new RouteMetrics(dispatcher.routes(), routeCache.size(), routeCache.hits(), routeCache.misses(),
                routeCache.evicted(), dispatcher.routesEvicted(), directWrites.lookupBatches(),
                directWrites.lookupKeys(), directWrites.created(), directWrites.unreportedFailures(),
                handles.weakHandles(), handles.collectedHandles(), definitionsResent, directWrites.samples(),
                dispatcher.batchEpochFallbacks());
    }

    @Override
    public AdminStatusResponse clusterStatus() {
        ensureOpen();
        int attempt = 0;
        NodeId leaderHint = null;
        for (;;) {
            attempt++;
            NodeId leader = leaderHint != null ? leaderHint : awaitLeaderIdOrThrow();
            leaderHint = null;
            AdminStatusResponse response = rpc.call(leader, Commands.ADMIN_STATUS, null, AdminStatusResponse.class);
            if (response.status() == SeriesStatus.OK) {
                return response;
            }
            if (response.status() != SeriesStatus.NOT_LEADER) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                        "ngrrd.admin.status respondeu " + response.status());
            }
            if (attempt >= MAX_NOT_LEADER_ATTEMPTS) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER,
                        "NOT_LEADER persistente ao consultar o status do cluster após " + attempt + " tentativas");
            }
            // Menor (achado do Refuter): só dorme quando NÃO sabemos já para onde ir — com leaderHint
            // preenchido (a resposta já indicou o líder atual), a próxima tentativa vai direto a ele,
            // sem uma espera artificial de LEADER_POLL_INTERVAL_MS no meio do caminho.
            if (response.leaderNodeId() != null) {
                leaderHint = NodeId.of(response.leaderNodeId());
            } else {
                sleepQuietly(LEADER_POLL_INTERVAL_MS);
            }
        }
    }

    @Override
    public void rebalanceNow() {
        triggerRebalance();
    }

    @Override
    public RebalanceTrigger triggerRebalance() {
        ensureOpen();
        int attempt = 0;
        NodeId leaderHint = null;
        for (;;) {
            attempt++;
            NodeId leader = leaderHint != null ? leaderHint : awaitLeaderIdOrThrow();
            leaderHint = null;
            AdminRebalanceResponse response =
                    rpc.call(leader, Commands.ADMIN_REBALANCE, null, AdminRebalanceResponse.class);
            if (response.status() == SeriesStatus.OK) {
                return new RebalanceTrigger(response.planned(), response.started(),
                        response.excludedDestinations());
            }
            if (response.status() != SeriesStatus.NOT_LEADER) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                        "ngrrd.admin.rebalance respondeu " + response.status());
            }
            if (attempt >= MAX_NOT_LEADER_ATTEMPTS) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER,
                        "NOT_LEADER persistente ao disparar o rebalanceamento após " + attempt + " tentativas");
            }
            if (response.leaderNodeId() != null) {
                leaderHint = NodeId.of(response.leaderNodeId());
            } else {
                sleepQuietly(LEADER_POLL_INTERVAL_MS);
            }
        }
    }

    @Override
    public StorageNodeStatus drainNode(String nodeId) {
        return adminTransition(Commands.ADMIN_DRAIN, new AdminNodeRequest(Objects.requireNonNull(nodeId, "nodeId"), false), "ngrrd.admin.drain");
    }

    @Override
    public StorageNodeStatus activateNode(String nodeId) {
        return adminTransition(Commands.ADMIN_ACTIVATE, new AdminNodeRequest(Objects.requireNonNull(nodeId, "nodeId"), false), "ngrrd.admin.activate");
    }

    @Override
    public StorageNodeStatus maintenanceNode(String nodeId, boolean enable, String reason) {
        ensureOpen();
        Objects.requireNonNull(nodeId, "nodeId");
        // O líder 8.15 não conhece o comando: exige a capacidade de CADA líder alvo, inclusive o de uma dica
        // NOT_LEADER, antes de enviar (UNSUPPORTED_BY_NODE).
        return adminTransition(Commands.ADMIN_MAINTENANCE, new AdminMaintenanceRequest(nodeId, enable, reason),
                "ngrrd.admin.maintenance", leader -> capabilities.require(leader.value(),
                        StorageCapabilities.NODE_MAINTENANCE, config.leaderWaitTimeout()));
    }

    /** Tamanho máximo de {@code scope} em {@link #acquireWriterEpoch(String)}, em bytes UTF-8. */
    static final int MAX_WRITER_EPOCH_SCOPE_BYTES = 256;

    @Override
    public long acquireWriterEpoch(String scope) {
        ensureOpen();
        return acquireWriterEpoch(rpc, capabilities,
                new RetryPolicy(config.retryTimeout(), config.retryBackoffMin(), config.retryBackoffMax()),
                Clock.systemUTC(), scope);
    }

    /**
     * {@code ngrrd.writerEpoch.acquire} ao líder dentro de {@code retry.timeout()}: confere
     * {@code writer.epoch.acquire} (fixa da versão) em cada líder alvo, inclusive o de uma dica {@code NOT_LEADER}.
     * Retenta {@code NOT_LEADER}, falha de transporte e as recusas transitórias do líder ({@code TIMEOUT}: onda sem
     * maioria ou {@code ngrrd.nodes} ainda sincronizando). {@code UNSUPPORTED_BY_NODE}, que
     * o líder só manda para ausência estável, propaga na hora com o motivo dele.
     */
    static long acquireWriterEpoch(ClusterRpc rpc, NodeCapabilities capabilities, RetryPolicy retry, Clock clock,
            String scope) {
        validateWriterEpochScope(scope);
        String description = "acquireWriterEpoch";
        long deadline = clock.millis() + retry.timeout().toMillis();
        NodeId leaderHint = null;
        NgrrdClusterException lastFailure = null;
        for (int attempt = 1; ; attempt++) {
            if (attempt > 1 && clock.millis() >= deadline) {
                ErrorCode code = lastFailure != null && lastFailure.code() == ErrorCode.NO_LEADER
                        ? ErrorCode.NO_LEADER : ErrorCode.TIMEOUT;
                throw new NgrrdClusterException(code, description + " sem sucesso dentro de " + retry.timeout()
                        + (lastFailure != null ? ": " + lastFailure.getMessage() : ""), lastFailure);
            }
            NodeId leader = leaderHint != null ? leaderHint
                    : LeaderCalls.awaitLeaderOrThrow(rpc, clock, deadline, description);
            leaderHint = null;
            capabilities.require(leader.value(), StorageCapabilities.WRITER_EPOCH_ACQUIRE,
                    Duration.ofMillis(Math.max(1L, deadline - clock.millis())));
            WriterEpochAcquireResponse response;
            try {
                response = rpc.call(leader, Commands.WRITER_EPOCH_ACQUIRE, new WriterEpochAcquireRequest(scope),
                        WriterEpochAcquireResponse.class, Duration.ofMillis(Math.max(1L, deadline - clock.millis())));
            } catch (NgrrdClusterException e) {
                if (!TransportRetry.isTransportFailure(e)) {
                    throw e;
                }
                lastFailure = e;
                TransportRetry.awaitConnectionOrBackoff(rpc, leader, backoffWithin(clock, retry, attempt, deadline));
                continue;
            }
            if (response == null || response.status() == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "resposta inválida do líder para " + description);
            }
            switch (response.status()) {
                case OK -> {
                    if (response.epoch() <= 0) {
                        throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                                "época inválida do líder: " + response.epoch());
                    }
                    if (LOGGER.isLoggable(Level.FINE)) {
                        LOGGER.fine("acquireWriterEpoch scope=" + scope + " epoch=" + response.epoch()
                                + " lider=" + response.leaderNodeId());
                    }
                    return response.epoch();
                }
                case NOT_LEADER -> {
                    lastFailure = new NgrrdClusterException(ErrorCode.NO_LEADER,
                            leader.value() + " não é o líder (dica: " + response.leaderNodeId() + ")");
                    if (response.leaderNodeId() != null) {
                        leaderHint = NodeId.of(response.leaderNodeId());
                    }
                }
                default -> {
                    ErrorCode code = response.errorCode() != null ? response.errorCode() : ErrorCode.REMOTE_ERROR;
                    String message = description + " respondeu " + response.status() + " (" + code + ")"
                            + (response.message() != null ? ": " + response.message() : "");
                    if (code != ErrorCode.TIMEOUT && code != ErrorCode.NO_LEADER && code != ErrorCode.CLOSED) {
                        throw new NgrrdClusterException(code, message);
                    }
                    lastFailure = new NgrrdClusterException(ErrorCode.TIMEOUT, message);
                }
            }
            LeaderCalls.sleepQuietly(backoffWithin(clock, retry, attempt, deadline));
        }
    }

    /** Backoff da tentativa {@code attempt}, limitado ao tempo restante até {@code deadline} (mínimo de 1 ms). */
    private static Duration backoffWithin(Clock clock, RetryPolicy retry, int attempt, long deadline) {
        long remaining = Math.max(1L, deadline - clock.millis());
        long backoff = retry.backoffFor(attempt).toMillis();
        return Duration.ofMillis(Math.min(backoff, remaining));
    }

    /** {@code scope} não nulo, não vazio nem só espaços, com no máximo 256 bytes em UTF-8. */
    static void validateWriterEpochScope(String scope) {
        Objects.requireNonNull(scope, "scope");
        if (scope.isBlank()) {
            throw new IllegalArgumentException("scope não pode ser vazio");
        }
        int bytes = scope.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > MAX_WRITER_EPOCH_SCOPE_BYTES) {
            throw new IllegalArgumentException("scope com " + bytes + " bytes em UTF-8; o máximo é "
                    + MAX_WRITER_EPOCH_SCOPE_BYTES);
        }
    }

    @Override
    public AdminWriterEpochResponse writerEpochInit(Set<String> expect, Set<String> absent) {
        Objects.requireNonNull(expect, "expect");
        return writerEpochAdmin(Commands.ADMIN_WRITER_EPOCH_INIT, new AdminWriterEpochInitRequest(
                List.copyOf(new TreeSet<>(expect)), absent == null ? List.of()
                        : List.copyOf(new TreeSet<>(absent))), "writer-epoch-init");
    }

    @Override
    public AdminWriterEpochResponse writerEpochAdmit(String nodeId, boolean force) {
        Objects.requireNonNull(nodeId, "nodeId");
        return writerEpochAdmin(Commands.ADMIN_WRITER_EPOCH_ADMIT, new AdminWriterEpochAdmitRequest(nodeId, force),
                "writer-epoch-admit");
    }

    @Override
    public AdminWriterEpochResponse writerEpochReset(Set<String> expect) {
        Objects.requireNonNull(expect, "expect");
        return writerEpochAdmin(Commands.ADMIN_WRITER_EPOCH_RESET, new AdminWriterEpochResetRequest(
                List.copyOf(new TreeSet<>(expect))), "writer-epoch-reset");
    }

    /**
     * Comando de admin do registrador de época ao líder: exige {@code writer.epoch.acquire} do líder (um líder 8.15
     * não responde a comando desconhecido), segue {@code NOT_LEADER} e converte {@code ERROR} na exceção com a
     * recusa do líder.
     */
    private AdminWriterEpochResponse writerEpochAdmin(String command, Object request, String label) {
        ensureOpen();
        int attempt = 0;
        NodeId leaderHint = null;
        for (;;) {
            attempt++;
            NodeId leader = leaderHint != null ? leaderHint : awaitLeaderIdOrThrow();
            leaderHint = null;
            capabilities.require(leader.value(), StorageCapabilities.WRITER_EPOCH_ACQUIRE, config.leaderWaitTimeout());
            AdminWriterEpochResponse response = rpc.call(leader, command, request, AdminWriterEpochResponse.class);
            if (response == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "resposta vazia do líder para " + label);
            }
            if (response.status() == SeriesStatus.OK) {
                return response;
            }
            if (response.status() != SeriesStatus.NOT_LEADER) {
                throw new NgrrdClusterException(response.errorCode() != null ? response.errorCode()
                        : ErrorCode.REMOTE_ERROR, label + ": " + response.message());
            }
            if (attempt >= MAX_NOT_LEADER_ATTEMPTS) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER,
                        "NOT_LEADER persistente ao executar " + label + " após " + attempt + " tentativas");
            }
            if (response.leaderNodeId() != null) {
                leaderHint = NodeId.of(response.leaderNodeId());
            } else {
                sleepQuietly(LEADER_POLL_INTERVAL_MS);
            }
        }
    }

    @Override
    public dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseResponse custodyRelease(String nodeId,
            String seriesKey, boolean force) {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(seriesKey, "seriesKey");
        ensureOpen();
        for (int attempt = 1; ; attempt++) {
            NodeId leader = awaitLeaderIdOrThrow();
            capabilities.require(leader.value(), StorageCapabilities.SERIES_CUSTODY, config.leaderWaitTimeout());
            var response = rpc.call(leader, Commands.ADMIN_CUSTODY_RELEASE,
                    new dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseRequest(nodeId, seriesKey, force),
                    dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseResponse.class);
            if (response == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "resposta vazia do líder para custody --release");
            }
            if (!"NOT_LEADER".equals(response.status())) {
                return response;
            }
            if (attempt >= MAX_NOT_LEADER_ATTEMPTS) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER,
                        "NOT_LEADER persistente ao executar custody --release após " + attempt + " tentativas");
            }
            sleepQuietly(LEADER_POLL_INTERVAL_MS);
        }
    }

    @Override
    public AdminForgetResponse forgetNode(String nodeId) {
        return forgetNode(nodeId, false);
    }

    @Override
    public AdminForgetResponse forgetNode(String nodeId, boolean assumeUninitialized) {
        ensureOpen();
        Objects.requireNonNull(nodeId, "nodeId");
        int attempt = 0;
        NodeId leaderHint = null;
        for (;;) {
            attempt++;
            NodeId leader = leaderHint != null ? leaderHint : awaitLeaderIdOrThrow();
            leaderHint = null;
            AdminForgetResponse response = rpc.call(leader, Commands.ADMIN_FORGET,
                    new AdminNodeRequest(nodeId, false, assumeUninitialized), AdminForgetResponse.class);
            if (response.status() == SeriesStatus.OK) {
                return response;
            }
            if (response.status() != SeriesStatus.NOT_LEADER) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                        "ngrrd.admin.forget respondeu " + response.status()
                                + (response.message() != null ? " (" + response.message() + ")" : ""));
            }
            if (attempt >= MAX_NOT_LEADER_ATTEMPTS) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER,
                        "NOT_LEADER persistente ao executar ngrrd.admin.forget após " + attempt + " tentativas");
            }
            if (response.leaderNodeId() != null) {
                leaderHint = NodeId.of(response.leaderNodeId());
            } else {
                sleepQuietly(LEADER_POLL_INTERVAL_MS);
            }
        }
    }

    @Override
    public AdminLineageResponse ngridLeaderLineage(AdminLineageRequest request) {
        ensureOpen();
        return ngridLeaderLineage(rpc, capabilities, config.leaderWaitTimeout(), this::awaitLeaderIdOrThrow, request);
    }

    /**
     * {@code ngrrd.admin.ngridLineage} ao líder (8.16.0): exige {@code ngrid.lineage} de cada líder alvo, inclusive o
     * de uma dica {@code NOT_LEADER}, antes de enviar (um líder 8.15 não conhece o comando), e retenta
     * {@code NOT_LEADER} como o {@code forget}. {@code ERROR} do líder vira {@code REMOTE_ERROR} com o motivo.
     */
    static AdminLineageResponse ngridLeaderLineage(ClusterRpc rpc, NodeCapabilities capabilities,
            Duration capabilityWait, Supplier<NodeId> leaderLookup, AdminLineageRequest request) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(request.nodeId(), "nodeId");
        Objects.requireNonNull(request.topic(), "topic");
        int attempt = 0;
        NodeId leaderHint = null;
        for (;;) {
            attempt++;
            NodeId leader = leaderHint != null ? leaderHint : leaderLookup.get();
            leaderHint = null;
            capabilities.require(leader.value(), StorageCapabilities.NGRID_LINEAGE, capabilityWait);
            AdminLineageResponse response = rpc.call(leader, Commands.ADMIN_NGRID_LINEAGE, request,
                    AdminLineageResponse.class);
            if (response.status() == SeriesStatus.OK) {
                return response;
            }
            if (response.status() != SeriesStatus.NOT_LEADER) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "ngrrd.admin.ngridLineage respondeu "
                        + response.status() + (response.message() != null ? " (" + response.message() + ")" : ""));
            }
            if (attempt >= MAX_NOT_LEADER_ATTEMPTS) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER,
                        "NOT_LEADER persistente ao executar ngrrd.admin.ngridLineage após " + attempt + " tentativas");
            }
            if (response.leaderNodeId() != null) {
                leaderHint = NodeId.of(response.leaderNodeId());
            } else {
                sleepQuietly(LEADER_POLL_INTERVAL_MS);
            }
        }
    }

    /** Implementação comum de {@link #drainNode}/{@link #activateNode}/{@link #maintenanceNode}. */
    private StorageNodeStatus adminTransition(String command, Object request, String commandLabel) {
        return adminTransition(command, request, commandLabel, leader -> { });
    }

    /** Como a sobrecarga simples, conferindo {@code beforeCall} em cada líder alvo antes de enviar. */
    private StorageNodeStatus adminTransition(String command, Object request, String commandLabel,
            java.util.function.Consumer<NodeId> beforeCall) {
        ensureOpen();
        int attempt = 0;
        NodeId leaderHint = null;
        for (;;) {
            attempt++;
            NodeId leader = leaderHint != null ? leaderHint : awaitLeaderIdOrThrow();
            leaderHint = null;
            beforeCall.accept(leader);
            AdminNodeStatusResponse response = rpc.call(leader, command, request, AdminNodeStatusResponse.class);
            if (response.status() == SeriesStatus.OK) {
                return response.nodeStatus();
            }
            if (response.status() != SeriesStatus.NOT_LEADER) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                        commandLabel + " respondeu " + response.status()
                                + (response.message() != null ? " (" + response.message() + ")" : ""));
            }
            if (attempt >= MAX_NOT_LEADER_ATTEMPTS) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER,
                        "NOT_LEADER persistente ao executar " + commandLabel + " após " + attempt + " tentativas");
            }
            if (response.leaderNodeId() != null) {
                leaderHint = NodeId.of(response.leaderNodeId());
            } else {
                sleepQuietly(LEADER_POLL_INTERVAL_MS);
            }
        }
    }

    @Override
    public NodeMetricsSnapshot nodeMetrics(String nodeId) {
        ensureOpen();
        Objects.requireNonNull(nodeId, "nodeId");
        return rpc.call(NodeId.of(nodeId), Commands.ADMIN_METRICS, new AdminNodeRequest(nodeId, false),
                NodeMetricsSnapshot.class);
    }

    /** Mesma lógica de {@link #awaitLeaderOrThrow(NGridNode, Duration)}, mas via {@link #rpc} já conectado. */
    private NodeId awaitLeaderIdOrThrow() {
        long deadline = System.currentTimeMillis() + config.leaderWaitTimeout().toMillis();
        Optional<NodeId> leader = rpc.leaderId();
        while (leader.isEmpty() && System.currentTimeMillis() < deadline) {
            sleepQuietly(LEADER_POLL_INTERVAL_MS);
            leader = rpc.leaderId();
        }
        return leader.orElseThrow(() -> new NgrrdClusterException(ErrorCode.NO_LEADER,
                "nenhum líder eleito para consultar o status do cluster"));
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido aguardando retentativa", e);
        }
    }

    /** Nó NGrid deste cliente — visível para testes. */
    NGridNode node() {
        return node;
    }

    /** Resolução de placement deste cliente — visível para testes. */
    PlacementResolver resolver() {
        return resolver;
    }

    /** Handles deste cliente — visível para testes. */
    SeriesHandleCache handles() {
        return handles;
    }

    /** Escrita deste cliente — visível para testes. */
    WriteDispatcher dispatcher() {
        return dispatcher;
    }

    @Override
    public NodeId clientNodeId() {
        return node.transport().local().nodeId();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        releaser.close();
        // B1 (achado do Refuter): UM ÚNICO deadline alimenta handles -> dispatcher -> node.close, não
        // um closeTimeout inteiro "renovado" para cada fase — do contrário N handles lentos, mais o
        // dispatcher, podiam multiplicar o tempo total de close() por várias vezes closeTimeout.
        long deadline = System.currentTimeMillis() + config.closeTimeout().toMillis();
        for (RemoteSeriesHandle handle : handles.snapshot()) {
            long remainingMs = deadline - System.currentTimeMillis();
            Duration flushBudget = remainingMs > 0 ? Duration.ofMillis(remainingMs) : Duration.ZERO;
            try {
                handle.close(flushBudget);
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha ao fechar a série " + handle.seriesKey() + " durante o close do cliente", e);
            }
        }
        long dispatcherRemainingMs = deadline - System.currentTimeMillis();
        Duration dispatcherBudget = dispatcherRemainingMs > 0 ? Duration.ofMillis(dispatcherRemainingMs) : Duration.ZERO;
        try {
            dispatcher.close(dispatcherBudget);
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha ao fechar o write dispatcher do cliente", e);
        }
        try {
            node.close();
        } catch (IOException | RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha ao fechar o nó cliente do cluster ngrrd", e);
        }
        if (temporaryDataDir) {
            deleteRecursivelyQuietly(dataDir);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new NgrrdClusterException(ErrorCode.CLOSED, "cliente do cluster ngrrd já foi fechado");
        }
    }

    private static void deleteRecursivelyQuietly(Path dir) {
        try (Stream<Path> paths = Files.walk(dir)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    LOGGER.log(Level.WARNING, "Falha ao apagar " + path + " do dataDir temporário do cliente", e);
                }
            });
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Falha ao apagar o dataDir temporário do cliente: " + dir, e);
        }
    }
}
