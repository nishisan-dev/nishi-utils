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
 *  along with this program.  Ref: <https://www.gnu.org/licenses/>
 */

package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.ngrid.BroadcastListener;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;

import dev.nishisan.utils.ngrid.cluster.transport.TcpTransport;
import dev.nishisan.utils.ngrid.cluster.transport.TcpTransportConfig;
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.cluster.transport.codec.CompositeMessageCodec;
import dev.nishisan.utils.ngrid.cluster.transport.codec.MessageCodec;
import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.ConfigFetchRequestPayload;
import dev.nishisan.utils.ngrid.common.ConfigFetchResponsePayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.config.NGridConfigLoader;
import dev.nishisan.utils.ngrid.config.NGridYamlConfig;
import dev.nishisan.utils.ngrid.config.QueuePolicyConfig;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.map.NMapConfig;
import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.ngrid.metrics.LeaderReelectionService;
import dev.nishisan.utils.ngrid.metrics.NGridMetrics;
import dev.nishisan.utils.ngrid.metrics.NGridAlertEngine;
import dev.nishisan.utils.ngrid.metrics.NGridAlertListener;
import dev.nishisan.utils.ngrid.metrics.NGridDashboardReporter;
import dev.nishisan.utils.ngrid.metrics.NGridOperationalSnapshot;
import dev.nishisan.utils.ngrid.metrics.NGridStatsSnapshot;
import dev.nishisan.utils.ngrid.metrics.RttMonitor;
import dev.nishisan.utils.ngrid.metrics.VirtualThreadStallProbe;
import dev.nishisan.utils.ngrid.queue.QueueClusterService;
import dev.nishisan.utils.ngrid.queue.DistributedOffsetStore;
import dev.nishisan.utils.ngrid.queue.OffsetStore;
import dev.nishisan.utils.ngrid.replication.ReplicationConfig;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.queue.NQueue;
import dev.nishisan.utils.stats.StatsUtils;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import java.util.Set;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * High level component that ties together transport, coordination, replication
 * and data
 * structures for a single node instance.
 */
public final class NGridNode implements Closeable {
    private static final Logger LOGGER = Logger.getLogger(NGridNode.class.getName());
    private NGridConfig config;
    private Path configFile;
    private NGridYamlConfig yamlConfig;

    private Transport transport;
    private ClusterCoordinator coordinator;
    private ReplicationManager replicationManager;
    private DistributedQueueConfig defaultQueueConfig;
    private final Map<String, QueueClusterService<Serializable>> queueServices = new ConcurrentHashMap<>();
    private final Map<String, DistributedQueue<Serializable>> queues = new ConcurrentHashMap<>();
    private DistributedQueue<Serializable> queue;
    private final Map<String, MapClusterService<Serializable, Serializable>> mapServices = new ConcurrentHashMap<>();
    private final Map<String, DistributedMap<Serializable, Serializable>> maps = new ConcurrentHashMap<>();
    /**
     * Every {@link MapClusterService} created by this node, including those the {@code close}/{@code
     * destroy} callback of the {@link DistributedMap} already removed from {@link #mapServices}. {@link
     * #close()} closes and drains each one (8.10.1).
     */
    private final Set<MapClusterService<Serializable, Serializable>> createdMapServices =
            ConcurrentHashMap.newKeySet();
    /** Maps map names to their per-map persistence mode override (from YAML config). */
    private final Map<String, NMapPersistenceMode> mapPersistenceOverrides = new ConcurrentHashMap<>();
    /** Maps map names to their per-map leader-local by-reference override. */
    private final Map<String, Boolean> mapByReferenceOverrides = new ConcurrentHashMap<>();
    private DistributedMap<Serializable, Serializable> map;
    private ScheduledExecutorService coordinatorScheduler;
    private ScheduledExecutorService metricsScheduler;
    private RttMonitor rttMonitor;
    private VirtualThreadStallProbe virtualThreadStallProbe;
    private LeaderReelectionService leaderReelectionService;
    private NGridAlertEngine alertEngine;
    private NGridDashboardReporter dashboardReporter;
    private final StatsUtils stats = new StatsUtils();
    private final AtomicBoolean started = new AtomicBoolean();
    private final List<Runnable> resourceListeners = new ArrayList<>();

    /**
     * Test seam (8.11.2): invoked with the map name right before a configured map's service is created
     * (disk load + handler registration) during {@link #start()}. Lets a test hold the registration of
     * one map to reproduce a node whose handler set is still partial while the coordinator is live. The
     * default does nothing; package-private on purpose, never part of the public API.
     */
    private final Consumer<String> mapRegistrationBarrier;

    /**
     * Whether every configured queue and map has been registered ({@code markHandlersReady()}).
     * It stays false from before {@code transport.start()} until that point. In this window the other nodes
     * may already have adopted this node as leader and send map {@code CLIENT_REQUEST}s; the
     * {@link UnknownMapRequestHandler} answers "Not the leader", which the caller retries, instead of
     * leaving the request unanswered until the transport request timeout.
     */
    private volatile boolean clientHandlersReady;

    public NGridNode(NGridConfig config) {
        this(config, name -> { });
    }

    NGridNode(NGridConfig config, Consumer<String> mapRegistrationBarrier) {
        this.config = config;
        this.mapRegistrationBarrier = Objects.requireNonNull(mapRegistrationBarrier, "mapRegistrationBarrier");
    }

    public NGridNode(Path configFile) throws IOException {
        this.configFile = Objects.requireNonNull(configFile, "configFile");
        this.yamlConfig = NGridConfigLoader.load(configFile);
        this.config = NGridConfigLoader.convertToDomain(this.yamlConfig);
        this.mapRegistrationBarrier = name -> { };
    }

    public void addResourceListener(Runnable listener) {
        synchronized (resourceListeners) {
            resourceListeners.add(Objects.requireNonNull(listener));
        }
    }

    private void notifyResourceListeners() {
        List<Runnable> copy;
        synchronized (resourceListeners) {
            copy = new ArrayList<>(resourceListeners);
        }
        copy.forEach(Runnable::run);
    }

    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }

        if (yamlConfig != null && yamlConfig.getAutodiscover() != null && yamlConfig.getAutodiscover().isEnabled()) {
            try {
                performAutodiscover();
            } catch (Exception e) {
                LOGGER.log(Level.SEVERE, "Autodiscover failed", e);
                throw new IllegalStateException("Autodiscover failed", e);
            }
        }

        startServices();
    }

    private void performAutodiscover() throws Exception {

        String seedAddress = yamlConfig.getAutodiscover().getSeed();

        LOGGER.info(() -> "Starting autodiscover (Socket Mode) via seed: " + seedAddress);

        if (seedAddress == null || seedAddress.isBlank()) {

            throw new IllegalStateException("Autodiscover enabled but no seed provided");

        }

        String[] parts = seedAddress.split(":");

        if (parts.length != 2)
            throw new IllegalArgumentException("Invalid seed address format");

        String host = parts[0];

        int port = Integer.parseInt(parts[1]);

        NodeId localId = config.local().nodeId();

        MessageCodec codec = new CompositeMessageCodec();

        try (java.net.Socket socket = new java.net.Socket()) {

            socket.connect(new java.net.InetSocketAddress(host, port), 5000);

            socket.setTcpNoDelay(true);

            socket.setSoTimeout(15_000);

            java.io.DataOutputStream dos = new java.io.DataOutputStream(socket.getOutputStream());
            java.io.DataInputStream dis = new java.io.DataInputStream(socket.getInputStream());

            // 1. Send Handshake (required by TcpTransport on the seed)

            int advertisedPort = config.local().port() > 0 ? config.local().port() : 0;
            // Carry the full local NodeInfo (roles + priority), not just id/host/port: the seed must
            // learn this node's leadership role (e.g. NodeInfo.ROLE_LEADER_INELIGIBLE) and priority
            // from the very first handshake, so its ClusterCoordinator elects correctly from the start.
            dev.nishisan.utils.ngrid.common.HandshakePayload handshake = new dev.nishisan.utils.ngrid.common.HandshakePayload(

                    new NodeInfo(localId, config.local().host(), advertisedPort,
                            config.local().roles(), config.local().priority()),

                    java.util.Collections.emptySet()

            );

            ClusterMessage hsMsg = ClusterMessage.request(MessageType.HANDSHAKE, "hello", localId, null, handshake);

            byte[] hsData = codec.encode(hsMsg);
            dos.writeInt(hsData.length);
            dos.write(hsData);
            dos.flush();

            // 2. Send Config Request

            ConfigFetchRequestPayload requestPayload = new ConfigFetchRequestPayload(
                    yamlConfig.getAutodiscover().getSecret());

            ClusterMessage request = ClusterMessage.request(MessageType.CONFIG_FETCH_REQUEST, "config", localId, null,
                    requestPayload);

            byte[] reqData = codec.encode(request);
            dos.writeInt(reqData.length);
            dos.write(reqData);
            dos.flush();

            // 3. Await Response

            long deadline = System.currentTimeMillis() + 15000;

            while (System.currentTimeMillis() < deadline) {

                int length = dis.readInt();
                if (length <= 0 || length > 64 * 1024 * 1024) {
                    throw new IOException("Invalid frame length: " + length);
                }
                byte[] frameData = dis.readNBytes(length);
                if (frameData.length < length) {
                    throw new java.io.EOFException("Unexpected end of stream reading frame");
                }
                ClusterMessage msg = codec.decode(frameData);

                if (msg.type() == MessageType.CONFIG_FETCH_RESPONSE) {

                    ConfigFetchResponsePayload responsePayload = msg.payload(ConfigFetchResponsePayload.class);

                    // Merge config

                    yamlConfig.setCluster(responsePayload.cluster());

                    yamlConfig.setQueue(responsePayload.queue());
                    if (responsePayload.queues() != null && !responsePayload.queues().isEmpty()) {
                        yamlConfig.setQueues(responsePayload.queues());
                        if (responsePayload.queue() == null) {
                            yamlConfig.setQueue(responsePayload.queues().get(0));
                        }
                    }

                    yamlConfig.setMaps(responsePayload.maps());

                    if (responsePayload.seedInfo() != null && yamlConfig.getCluster() != null) {
                        dev.nishisan.utils.ngrid.config.ClusterPolicyConfig.SeedNodeConfig seedNode = new dev.nishisan.utils.ngrid.config.ClusterPolicyConfig.SeedNodeConfig();
                        seedNode.setId(responsePayload.seedInfo().nodeId().value());
                        seedNode.setHost(responsePayload.seedInfo().host());
                        seedNode.setPort(responsePayload.seedInfo().port());
                        yamlConfig.getCluster().setSeedNodes(java.util.List.of(seedNode));
                    }

                    yamlConfig.getAutodiscover().setEnabled(false);

                    if (configFile != null) {

                        NGridConfigLoader.save(configFile, yamlConfig);

                        LOGGER.info(
                                () -> "Cluster configuration updated via raw socket and saved to " + configFile);

                    }

                    this.config = NGridConfigLoader.convertToDomain(yamlConfig, responsePayload.seedInfo());

                    return; // Success!

                }

            }

            throw new IOException("Timeout waiting for config response from seed");

        }

    }

    private static Duration max(Duration a, Duration b) {
        return a.compareTo(b) >= 0 ? a : b;
    }

    private void startServices() {
        Duration requestTimeout = config.requestTimeout();
        Duration replicationTimeout = config.replicationOperationTimeout();
        if (replicationTimeout == null) {
            replicationTimeout = Duration.ofSeconds(30);
        }
        if (requestTimeout != null && replicationTimeout.compareTo(requestTimeout) > 0) {
            requestTimeout = replicationTimeout.plusSeconds(5);
        }
        TcpTransportConfig.Builder transportBuilder = TcpTransportConfig.builder(config.local())
                .connectTimeout(config.connectTimeout())
                .reconnectInterval(config.reconnectInterval())
                .requestTimeout(requestTimeout)
                .workerThreads(config.transportWorkerThreads())
                .outboundQueueCapacity(config.outboundQueueCapacity())
                .compressionEnabled(config.transportCompressionEnabled())
                .compressionMinSize(config.transportCompressionMinSize())
                // Backstop for ephemeral members (clients) that vanish without a LEAVE: forgotten once
                // disconnected for two heartbeat timeouts (3 x interval, as the coordinator below), and
                // never before one minute.
                .departedPeerForgetAfter(max(Duration.ofMinutes(1), config.heartbeatInterval().multipliedBy(6)));
        config.peers().forEach(transportBuilder::addPeer);
        transport = new TcpTransport(transportBuilder.build(), stats);

        if (yamlConfig != null) {
            LOGGER.fine(() -> "Registering ConfigHandler on node " + config.local().nodeId());
            transport.addListener(new ConfigHandler());
        }

        // Registered BEFORE the transport accepts connections: a node that already adopted this one as
        // leader may send a map CLIENT_REQUEST while the maps below are still being registered. With nobody
        // to answer, the request was silently dropped and the caller waited for the whole transport timeout
        // (~35 s). Until clientHandlersReady the answer is "Not the leader", which is true (the readiness
        // gate keeps this node from leading) and which DistributedMap.invokeLeader already retries.
        transport.addListener(new UnknownMapRequestHandler());

        transport.start();

        coordinatorScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ngrid-coordinator");
            t.setDaemon(true);
            return t;
        });
        int derivedMinClusterSize = Math.max(1, Math.min(config.replicationQuorum(), config.peers().size() + 1));
        int minClusterSize = config.minClusterSize() != null ? config.minClusterSize() : derivedMinClusterSize;
        // Revisão #178 (C8): persist the leader epoch under the data directory so a restarted node
        // never regresses the cluster term (a null directory silently disabled persistence).
        ClusterCoordinatorConfig coordinatorConfig = ClusterCoordinatorConfig.of(
                config.heartbeatInterval(),
                config.heartbeatInterval().multipliedBy(3),
                config.leaseTimeout(),
                minClusterSize,
                config.dataDirectory())
                .withPairMode(config.pairMode())
                .withBootDiscoveryWindow(
                        config.bootDiscoveryWindow() != null ? config.bootDiscoveryWindow() : Duration.ZERO);
        coordinator = new ClusterCoordinator(transport, coordinatorConfig, coordinatorScheduler);

        ReplicationConfig.Builder replicationBuilder = ReplicationConfig.builder(config.replicationFactor());
        if (config.replicationOperationTimeout() != null) {
            replicationBuilder.operationTimeout(config.replicationOperationTimeout());
        }
        if (config.replicationLogRetention() != null) {
            replicationBuilder.replicationLogRetention(config.replicationLogRetention());
        }
        if (config.replicationLogRetentionTime() != null) {
            replicationBuilder.replicationLogRetentionTime(config.replicationLogRetentionTime());
        }
        if (config.resendLogMaxEntries() != null) {
            replicationBuilder.resendLogMaxEntries(config.resendLogMaxEntries());
        }
        if (config.resendLogSegmentMaxEntries() != null) {
            replicationBuilder.resendLogSegmentMaxEntries(config.resendLogSegmentMaxEntries());
        }
        if (config.resendLogSegmentMaxBytes() != null) {
            replicationBuilder.resendLogSegmentMaxBytes(config.resendLogSegmentMaxBytes());
        }
        if (config.resendLogMaxSegments() != null) {
            replicationBuilder.resendLogMaxSegments(config.resendLogMaxSegments());
        }
        replicationBuilder.strictConsistency(config.strictConsistency());
        replicationBuilder.followerIngestMode(config.followerIngestMode());
        replicationBuilder.relayDurability(config.relayDurability());
        replicationBuilder.relayGroupCommitInterval(config.relayGroupCommitInterval());
        if (config.relayExpireAfterWrite() != null) {
            replicationBuilder.relayExpireAfterWrite(config.relayExpireAfterWrite());
        }
        replicationBuilder.persistentResendLog(config.persistentResendLog());
        replicationBuilder.relayApplyBatchSize(config.relayApplyBatchSize());
        replicationBuilder.leaderPauseOnJoin(config.leaderPauseOnJoin());
        replicationBuilder.joinQuiesceMaxDuration(config.joinQuiesceMaxDuration());
        replicationBuilder.leaderPauseOnReclaim(config.leaderPauseOnReclaim());
        replicationBuilder.reclaimQuiesceThreshold(config.reclaimQuiesceThreshold());
        replicationBuilder.reclaimQuiesceMaxDuration(config.reclaimQuiesceMaxDuration());
        replicationBuilder.reclaimQuiesceCooldown(config.reclaimQuiesceCooldown());
        replicationBuilder.affinityHandbackMode(config.affinityHandbackMode());
        replicationBuilder.priorityTopics(config.priorityTopics());
        replicationBuilder.handoverMaxDuration(config.handoverMaxDuration());
        replicationBuilder.handoverSnapshotTimeout(config.handoverSnapshotTimeout());
        replicationBuilder.handoverRequestTimeout(config.handoverRequestTimeout());
        replicationBuilder.handoverCooldown(config.handoverCooldown());

        // Determine replication data directory
        Path replicationDataDir;
        if (config.dataDirectory() != null) {
            replicationDataDir = config.dataDirectory().resolve("replication");
        } else if (config.queueDirectory() != null) {
            // Fallback for legacy config
            replicationDataDir = config.queueDirectory().getParent().resolve("replication");
        } else {
            throw new IllegalStateException("Neither dataDirectory nor queueDirectory is configured");
        }
        replicationBuilder.dataDirectory(replicationDataDir);

        replicationManager = new ReplicationManager(transport, coordinator, replicationBuilder.build());
        // 8.10.1: the clean-shutdown marker is written by close() only after the map services drained.
        replicationManager.deferCleanShutdownMarker();
        // 8.11.2: the node is not leader-eligible, advertises no frontier and takes part in no handback
        // until every configured queue and map below is registered (markHandlersReady). The coordinator
        // and the handback tick start now, but a map still loading from disk must not leave the node
        // with a partial handler set in an election or a handback (CTP incident, 2026-10-05).
        replicationManager.deferHandlersReady();
        // The leader high-watermark supplier is wired by ReplicationManager.start() itself (#131), so
        // it is correct for manual assemblies too — no external wiring needed here.
        replicationManager.start();
        coordinator.start();

        metricsScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ngrid-metrics");
            t.setDaemon(true);
            return t;
        });
        rttMonitor = new RttMonitor(transport, coordinator, stats, metricsScheduler, config.rttProbeInterval());
        rttMonitor.start();
        virtualThreadStallProbe = new VirtualThreadStallProbe(config.local().nodeId().value(), metricsScheduler,
                config.virtualThreadStallProbeInterval(), config.virtualThreadStallThreshold(),
                VirtualThreadStallProbe.DEFAULT_LOG_INTERVAL);
        virtualThreadStallProbe.start();
        if (config.leaderReelectionEnabled()) {
            leaderReelectionService = new LeaderReelectionService(
                    transport,
                    coordinator,
                    stats,
                    metricsScheduler,
                    config.leaderReelectionInterval(),
                    config.leaderReelectionCooldown(),
                    config.leaderReelectionSuggestionTtl(),
                    config.leaderReelectionMinDelta());
            leaderReelectionService.start();
        }

        NQueue.Options queueOptions = config.queueOptions() != null ? config.queueOptions() : NQueue.Options.defaults();
        defaultQueueConfig = DistributedQueueConfig.builder(config.queueName())
                .queueOptions(queueOptions)
                .replicationFactor(config.replicationFactor())
                .build();

        // Only create default queue if no queues are explicitly configured
        // This maintains backward compatibility with single-queue API
        if (config.queues() == null || config.queues().isEmpty()) {
            queue = getQueue(config.queueName(), defaultQueueConfig, Serializable.class);
        } else {
            // For multi-queue setup, eagerly register all configured queues so leaders can
            // serve requests.
            queue = null;
            for (QueueConfig queueConfig : config.queues()) {
                DistributedQueueConfig effectiveConfig = toDistributedQueueConfig(queueConfig);
                DistributedQueue<Serializable> created = getQueue(queueConfig.name(), effectiveConfig,
                        Serializable.class);
                if (queue == null && config.queues().size() == 1) {
                    queue = created;
                }
            }
        }

        // Register per-map overrides BEFORE creating any map. createMapService reads
        // these overrides, and computeIfAbsent will not rebuild an already-created
        // map — so the default map (config.mapName()) must see its override too.
        if (config.configuredMaps() != null) {
            for (MapConfig mapConfig : config.configuredMaps()) {
                mapPersistenceOverrides.put(mapConfig.name(), mapConfig.persistenceMode());
                // Tri-state: only record an override when the map sets it explicitly;
                // otherwise the map inherits the global mapLeaderLocalByReference default.
                Boolean byRefOverride = mapConfig.leaderLocalByReference();
                if (byRefOverride != null) {
                    mapByReferenceOverrides.put(mapConfig.name(), byRefOverride);
                }
            }
        }

        String defaultMapName = config.mapName();
        map = maps.computeIfAbsent(defaultMapName, this::createDistributedMap);

        // Eagerly register all configured maps so that leaders can serve
        // CLIENT_REQUEST for any map declared in the YAML config.
        // This is analogous to the queue eager-registration loop above.
        if (config.configuredMaps() != null && !config.configuredMaps().isEmpty()) {
            for (MapConfig mapConfig : config.configuredMaps()) {
                maps.computeIfAbsent(mapConfig.name(), this::createDistributedMap);
            }
        }
        // 8.11.2: every configured queue and map is registered — release the readiness gate.
        replicationManager.markHandlersReady();

        // From here on the UnknownMapRequestHandler (registered before transport.start()) answers
        // "Map not found" for maps not registered on this node, so the caller does not hang on join().
        clientHandlersReady = true;

        // ── Observability: Alert Engine + Dashboard Reporter ──
        alertEngine = NGridAlertEngine.builder(this::operationalSnapshot, metricsScheduler)
                .build();
        alertEngine.start();

        if (config.dashboardEnabled()) {
            Path dashboardPath = null;
            if (config.dataDirectory() != null) {
                dashboardPath = config.dataDirectory().resolve("dashboard.yaml");
            } else if (config.queueDirectory() != null) {
                dashboardPath = config.queueDirectory().getParent().resolve("dashboard.yaml");
            }
            if (dashboardPath != null) {
                dashboardReporter = new NGridDashboardReporter(
                        this::operationalSnapshot, metricsScheduler,
                        dashboardPath, Duration.ofSeconds(10));
                dashboardReporter.start();
            }
        }
    }

    @Deprecated
    @SuppressWarnings("unchecked")
    public <T> DistributedQueue<T> queue(Class<T> type) {
        if (queue == null) {
            throw new IllegalStateException("Multiple queues configured; use getQueue(name, type) instead");
        }
        return (DistributedQueue<T>) queue;
    }

    @SuppressWarnings("unchecked")
    public <T> DistributedQueue<T> getQueue(String name, Class<T> type) {
        return (DistributedQueue<T>) getQueue(name, null, type);
    }

    /**
     * Type-safe queue accessor using {@link TypedQueue}.
     * <p>
     * Provides compile-time type safety by packaging queue name and type together.
     * 
     * @param typedQueue queue descriptor with name and type
     * @return distributed queue instance
     * @since 2.1.0
     */
    public <T> DistributedQueue<T> getQueue(TypedQueue<T> typedQueue) {
        Objects.requireNonNull(typedQueue, "typedQueue cannot be null");
        return getQueue(typedQueue.name(), typedQueue.type());
    }

    @SuppressWarnings("unchecked")
    public <T> DistributedQueue<T> getQueue(String name, DistributedQueueConfig queueConfig,
            Class<T> type) {
        Objects.requireNonNull(name, "queue name cannot be null");
        if (!started.get()) {
            throw new IllegalStateException("Node not started");
        }
        DistributedQueueConfig effectiveConfig = buildQueueConfig(name, queueConfig);
        return (DistributedQueue<T>) queues.computeIfAbsent(name, key -> createDistributedQueue(key, effectiveConfig));
    }

    @SuppressWarnings("unchecked")
    public <K, V> DistributedMap<K, V> map(Class<K> keyType,
            Class<V> valueType) {
        return (DistributedMap<K, V>) map;
    }

    @SuppressWarnings("unchecked")
    public <K, V> DistributedMap<K, V> getMap(String name, Class<K> keyType,
            Class<V> valueType) {
        Objects.requireNonNull(name, "map name cannot be null");
        if (!started.get()) {
            throw new IllegalStateException("Node not started");
        }
        return (DistributedMap<K, V>) maps.computeIfAbsent(name, this::createDistributedMap);
    }

    public Set<String> getQueueNames() {
        return queues.keySet();
    }

    public Set<String> getMapNames() {
        return maps.keySet();
    }

    public NGridConfig config() {
        return config;
    }

    /**
     * Decommissions a leader-eligible peer on THIS node (revisão #178, B9): the transport forgets it
     * (tombstoned for a long window, out of the voter majority) and the coordinator drops it from the
     * membership at once. Must be run on every node of the cluster; the peer must already be down.
     *
     * @param nodeId the voter to forget
     * @return {@code true} if the transport knew the peer
     * @since 8.8.0
     */
    public boolean decommissionPeer(NodeId nodeId) {
        java.util.Objects.requireNonNull(nodeId, "nodeId");
        boolean forgotten = transport.decommissionPeer(nodeId);
        coordinator.onPeerLeft(nodeId);
        return forgotten;
    }

    public Transport transport() {
        return transport;
    }

    public void join(NodeInfo peer) {
        Objects.requireNonNull(peer, "peer");
        if (transport == null) {
            throw new IllegalStateException("Transport not initialized");
        }
        transport.addPeer(peer);
    }

    public ClusterCoordinator coordinator() {
        return coordinator;
    }

    public ReplicationManager replicationManager() {
        return replicationManager;
    }

    /**
     * Broadcasts a small, best-effort message to every node in the cluster, including this one
     * (loopback). Delivered to listeners registered via {@link #addBroadcastListener(BroadcastListener)}
     * with the producer's node id. Fire-and-forget: not ordered, not durable — for guaranteed delivery
     * use a distributed queue. Lets code coordinating over the cluster exchange lightweight signals.
     *
     * @param message the message body (must not be {@code null})
     */
    public void broadcastMessage(String message) {
        replicationManager.broadcastMessage(message);
    }

    /**
     * Registers a listener for user-level broadcast messages (see {@link #broadcastMessage(String)}).
     *
     * @param listener the listener (must not be {@code null})
     */
    public void addBroadcastListener(BroadcastListener listener) {
        replicationManager.addBroadcastListener(listener);
    }

    /**
     * Removes a previously registered broadcast listener.
     *
     * @param listener the listener to remove
     */
    public void removeBroadcastListener(BroadcastListener listener) {
        replicationManager.removeBroadcastListener(listener);
    }

    /**
     * Returns the alert engine for this node. May be null if the node has not
     * started.
     */
    public NGridAlertEngine alertEngine() {
        return alertEngine;
    }

    /**
     * Registers an alert listener on the embedded alert engine.
     *
     * @throws IllegalStateException if the node has not started
     */
    public void addAlertListener(NGridAlertListener listener) {
        if (alertEngine == null) {
            throw new IllegalStateException("Node not started; alert engine not available");
        }
        alertEngine.addListener(listener);
    }

    public StatsUtils stats() {
        return stats;
    }

    public NGridStatsSnapshot metricsSnapshot() {
        List<String> nodeIds = new ArrayList<>();
        if (coordinator != null) {
            coordinator.activeMembers().forEach(member -> nodeIds.add(member.nodeId().value()));
        }
        List<String> mapNames = new ArrayList<>(mapServices.keySet());
        Map<String, Long> writesByNode = new HashMap<>();
        Map<String, Long> ingressWritesByNode = new HashMap<>();
        Map<String, Long> queueOffersByNode = new HashMap<>();
        Map<String, Long> queuePollsByNode = new HashMap<>();
        Map<String, Map<String, Long>> mapPutsByName = new HashMap<>();
        Map<String, Map<String, Long>> mapRemovesByName = new HashMap<>();
        Map<String, Double> rttMsByNode = new HashMap<>();
        Map<String, Long> rttFailuresByNode = new HashMap<>();

        for (String nodeId : nodeIds) {
            Long writes = stats.getCounterValueOrNull(NGridMetrics.writeNode(NodeId.of(nodeId)));
            if (writes != null) {
                writesByNode.put(nodeId, writes);
            }
            Long ingressWrites = stats.getCounterValueOrNull(NGridMetrics.ingressWrite(NodeId.of(nodeId)));
            if (ingressWrites != null) {
                ingressWritesByNode.put(nodeId, ingressWrites);
            }
            Long offers = stats.getCounterValueOrNull(NGridMetrics.queueOffer(NodeId.of(nodeId)));
            if (offers != null) {
                queueOffersByNode.put(nodeId, offers);
            }
            Long polls = stats.getCounterValueOrNull(NGridMetrics.queuePoll(NodeId.of(nodeId)));
            if (polls != null) {
                queuePollsByNode.put(nodeId, polls);
            }
            Double rtt = stats.getAverageOrNull(NGridMetrics.rttMs(NodeId.of(nodeId)));
            if (rtt != null) {
                rttMsByNode.put(nodeId, rtt);
            }
            Long rttFail = stats.getCounterValueOrNull(NGridMetrics.rttFailure(NodeId.of(nodeId)));
            if (rttFail != null) {
                rttFailuresByNode.put(nodeId, rttFail);
            }
        }

        for (String mapName : mapNames) {
            Map<String, Long> putByNode = new HashMap<>();
            Map<String, Long> removeByNode = new HashMap<>();
            for (String nodeId : nodeIds) {
                NodeId id = NodeId.of(nodeId);
                Long put = stats.getCounterValueOrNull(NGridMetrics.mapPut(mapName, id));
                if (put != null) {
                    putByNode.put(nodeId, put);
                }
                Long remove = stats.getCounterValueOrNull(NGridMetrics.mapRemove(mapName, id));
                if (remove != null) {
                    removeByNode.put(nodeId, remove);
                }
            }
            if (!putByNode.isEmpty()) {
                mapPutsByName.put(mapName, putByNode);
            }
            if (!removeByNode.isEmpty()) {
                mapRemovesByName.put(mapName, removeByNode);
            }
        }

        return new NGridStatsSnapshot(
                Instant.now(),
                writesByNode,
                ingressWritesByNode,
                queueOffersByNode,
                queuePollsByNode,
                mapPutsByName,
                mapRemovesByName,
                rttMsByNode,
                rttFailuresByNode);
    }

    /**
     * Replication lag reported in the operational snapshot: how far this node's applied frontier
     * trails the leader's watermark. The leader is the reference itself, so its lag is always zero.
     *
     * @param isLeader    whether this node is the current leader
     * @param trackedHwm  the leader high watermark tracked by this node
     * @param lastApplied the last sequence applied locally
     * @return the non-negative lag; {@code 0} on the leader
     */
    static long replicationLag(boolean isLeader, long trackedHwm, long lastApplied) {
        if (isLeader) {
            return 0L;
        }
        return Math.max(0L, trackedHwm - lastApplied);
    }

    /**
     * Captures a comprehensive operational snapshot of this node, aggregating
     * cluster state, replication health, and I/O metrics into a single immutable
     * object suitable for dashboards and alerting engines.
     *
     * @return an operational snapshot of the current node state
     * @since 2.1.0
     */
    public NGridOperationalSnapshot operationalSnapshot() {
        String localId = config.local().nodeId().value();
        String leaderId = coordinator.leaderInfo()
                .map(info -> info.nodeId().value())
                .orElse("unknown");
        long leaderEpoch = coordinator.getLeaderEpoch();
        long trackedLeaderEpoch = coordinator.getTrackedLeaderEpoch();
        int activeMembersCount = coordinator.getActiveMembersCount();
        boolean isLeader = coordinator.isLeader();
        boolean hasValidLease = coordinator.hasValidLease();
        // The tracked leader watermark only moves on heartbeats received from the agreed leader, and
        // a node never heartbeats itself: on the leader that value is stale (whatever it last saw as
        // a follower), which produced a bogus HIGH_REPLICATION_LAG. The leader reports its own
        // advertised watermark instead.
        long trackedHighWatermark = isLeader
                ? replicationManager.getAdvertisedHighWatermark()
                : coordinator.getTrackedLeaderHighWatermark();

        long globalSeq = replicationManager.getGlobalSequence();
        long lastApplied = replicationManager.getLastAppliedSequence();
        // Issue #178: the lag is the SUM of the per-topic lags (leader HWM per topic learned from the
        // stream) whenever at least one topic's leader HWM is known; the scalar difference is only the
        // fallback for a follower that has not streamed anything yet.
        long topicLag = replicationManager.getTotalReplicationLag();
        long lag = isLeader ? 0L
                : topicLag >= 0L ? topicLag : replicationLag(isLeader, trackedHighWatermark, lastApplied);
        long gaps = replicationManager.getGapsDetected();
        long resendSuccess = replicationManager.getResendSuccessCount();
        long snapshotFallback = replicationManager.getSnapshotFallbackCount();
        double avgConvergence = replicationManager.getAverageConvergenceTimeMs();
        int pendingOps = replicationManager.getPendingOperationsCount();

        // Count reachable nodes from the expected cluster membership (configured peers
        // + local), so quorum reflects partitions even when membership views shrink.
        int totalNodes = config.peers().size() + 1;
        int reachable = 1; // local node is always reachable
        for (NodeInfo peer : config.peers()) {
            if (transport.isReachable(peer.nodeId())) {
                reachable++;
            }
        }

        NGridStatsSnapshot ioStats = metricsSnapshot();

        Map<String, Integer> outboundDepthByNode = new HashMap<>();
        transport.outboundQueueDepths().forEach((nodeId, depth) -> outboundDepthByNode.put(nodeId.value(), depth));
        Map<String, Long> outboundDroppedByNode = new HashMap<>();
        transport.outboundDropped().forEach((nodeId, count) -> outboundDroppedByNode.put(nodeId.value(), count));

        java.util.function.Supplier<Map<String, ReplicationManager.TopicHoldStatus>> holdSource =
                topicHoldStatusSourceForTest;
        HoldCounts holds = holdCounts((holdSource != null ? holdSource.get()
                : replicationManager.getTopicHoldStatuses()).values());
        int topicsHeld = holds.held();
        int topicsDiverged = holds.diverged();
        boolean handbackBlocked = replicationManager.isHandbackBlocked();
        // 8.16.0: gauges written on every snapshot, so on every alert evaluation tick.
        stats.notifyCurrentValue(NGridMetrics.TOPICS_HOLD_DIVERGED, (long) topicsDiverged);
        stats.notifyCurrentValue(NGridMetrics.TOPICS_HELD_AGAINST_LEADER, (long) topicsHeld);
        stats.notifyCurrentValue(NGridMetrics.HANDBACK_BLOCKED, handbackBlocked ? 1L : 0L);

        return new NGridOperationalSnapshot(
                localId,
                leaderId,
                leaderEpoch,
                trackedLeaderEpoch,
                activeMembersCount,
                isLeader,
                hasValidLease,
                trackedHighWatermark,
                globalSeq,
                lastApplied,
                lag,
                gaps,
                resendSuccess,
                snapshotFallback,
                avgConvergence,
                pendingOps,
                reachable,
                totalNodes,
                outboundDepthByNode,
                outboundDroppedByNode,
                ioStats,
                Instant.now(),
                replicationManager.appliedFrontiers().byTopic(),
                topicsHeld,
                topicsDiverged,
                handbackBlocked);
    }

    /**
     * Operator command (8.16.0): on this follower, accepts the current leader's lineage for a topic held against it,
     * discarding the local state of the topic. Every precondition must hold (see
     * {@link ReplicationManager#acceptLeaderLineage}); otherwise nothing is done and the result says why.
     *
     * @param topic                 the replication topic, as reported by {@code NGRID_LEADER_MISSING_TOPIC} (for
     *                              example {@code map:catalog})
     * @param expectedLeader        the leader whose lineage is accepted; must be the adopted leader
     * @param expectedLocalPosition the local position of the topic the operator saw; must match
     * @param requestedBy           who asked, for the audit line
     * @return {@code ACCEPTED}, or why nothing was done
     */
    public ReplicationManager.LineageAcceptResult acceptLeaderLineage(String topic, NodeId expectedLeader,
                                                                      long expectedLocalPosition, String requestedBy) {
        return replicationManager.acceptLeaderLineage(topic, expectedLeader, expectedLocalPosition, requestedBy);
    }

    /**
     * Test seam (8.16.0): when set, {@link #operationalSnapshot()} reads the topic holds from it instead of the
     * replication manager. {@code null} in production. Package-visible for tests.
     */
    volatile java.util.function.Supplier<Map<String, ReplicationManager.TopicHoldStatus>> topicHoldStatusSourceForTest;

    /** Held (not diverged) and diverged topic counts (8.16.0). */
    record HoldCounts(int held, int diverged) {
    }

    /**
     * Counts the topics held against the leader by state (8.16.0). {@code DIVERGED} counts as diverged. {@code HELD},
     * {@code ACCEPT_PENDING} and {@code BOOTSTRAP_PENDING} count as held (for the last two the node is armed and not
     * eligible until an install); an ambiguous hold (only idle batches with frontier 0: the leader may not serve the
     * topic) is not counted. Package-visible for tests.
     */
    static HoldCounts holdCounts(java.util.Collection<ReplicationManager.TopicHoldStatus> holds) {
        int held = 0;
        int diverged = 0;
        for (ReplicationManager.TopicHoldStatus hold : holds) {
            if (hold.state() == ReplicationManager.TopicHoldState.DIVERGED) {
                diverged++;
            } else if (!hold.ambiguous()) {
                held++;
            }
        }
        return new HoldCounts(held, diverged);
    }

    @Override
    public void close() throws IOException {
        if (!started.compareAndSet(true, false)) {
            return;
        }
        IOException first = null;
        boolean queuesClosed = true;
        for (Map.Entry<String, DistributedQueue<Serializable>> entry : queues.entrySet()) {
            try {
                entry.getValue().close();
            } catch (IOException | RuntimeException e) {
                // Every queue is closed no matter which one failed: the rest of this method depends on it.
                LOGGER.log(Level.WARNING, "Failed to close queue " + entry.getKey(), e);
                queuesClosed = false;
                if (first == null) {
                    first = e instanceof IOException io ? io : new IOException("Failed to close queue "
                            + entry.getKey(), e);
                }
            }
        }
        for (DistributedMap<Serializable, Serializable> m : maps.values()) {
            try {
                m.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                }
            }
        }
        // 8.10.1 (M1): each DistributedMap.close() fires the callback that removes its service from
        // mapServices, so iterating mapServices here closed no service at all and the NMap async writer was
        // never drained. The services are closed from createdMapServices, AFTER the replicationManager: its
        // stop() joins the relay apply threads, so no operation can reach a map whose persistence is closed.
        try {
            if (coordinator != null) {
                coordinator.stop();
            }
        } catch (RuntimeException e) {
            if (first == null) {
                first = new IOException("Failed to stop coordinator", e);
            }
        }
        try {
            if (replicationManager != null) {
                replicationManager.close();
            }
        } catch (IOException e) {
            if (first == null) {
                first = e;
            }
        }
        IOException mapServicesFailure = closeMapServices();
        if (first == null) {
            first = mapServicesFailure;
        }
        // 8.10.1: only now is the handlers' durable state (the NMap WALs) drained; a kill before this
        // point leaves no clean marker, so the next start bootstraps instead of trusting an incomplete WAL.
        // The same goes for a queue that failed to close: elements it had confirmed in memory may be missing
        // from its log, while the applied position already counts them.
        if (replicationManager != null) {
            replicationManager.markCleanShutdownIfEligible(mapServicesFailure == null && queuesClosed);
        }
        if (virtualThreadStallProbe != null) {
            virtualThreadStallProbe.close();
        }
        try {
            if (rttMonitor != null) {
                rttMonitor.close();
            }
        } catch (RuntimeException e) {
            if (first == null) {
                first = new IOException("Failed to stop RTT monitor", e);
            }
        }
        try {
            if (leaderReelectionService != null) {
                leaderReelectionService.close();
            }
        } catch (RuntimeException e) {
            if (first == null) {
                first = new IOException("Failed to stop leader reelection service", e);
            }
        }
        try {
            if (alertEngine != null) {
                alertEngine.close();
            }
        } catch (RuntimeException e) {
            // best-effort shutdown
        }
        try {
            if (dashboardReporter != null) {
                dashboardReporter.close();
            }
        } catch (RuntimeException e) {
            // best-effort shutdown
        }
        try {
            if (coordinator != null) {
                coordinator.close();
            }
        } catch (IOException e) {
            if (first == null) {
                first = e;
            }
        }
        try {
            if (coordinatorScheduler != null) {
                coordinatorScheduler.shutdownNow();
            }
        } catch (RuntimeException e) {
            // best-effort shutdown
        }
        try {
            if (metricsScheduler != null) {
                metricsScheduler.shutdownNow();
            }
        } catch (RuntimeException e) {
            // best-effort shutdown
        }
        try {
            if (transport != null) {
                transport.close();
            }
        } catch (IOException e) {
            if (first == null) {
                first = e;
            }
        }
        if (first != null) {
            throw first;
        }
    }

    private DistributedQueue<Serializable> createDistributedQueue(String queueName,
            DistributedQueueConfig queueConfig) {
        QueueClusterService<Serializable> service = queueServices.computeIfAbsent(queueName,
                key -> createQueueService(key, queueConfig));
        DistributedQueue<Serializable> q = new DistributedQueue<>(transport, coordinator, service, queueName, stats);
        notifyResourceListeners();
        return q;
    }

    private QueueClusterService<Serializable> createQueueService(String queueName, DistributedQueueConfig queueConfig) {
        NQueue.Options options = queueConfig.queueOptions();
        if (options == null) {
            options = config.queueOptions() != null ? config.queueOptions() : NQueue.Options.defaults();
        }
        int replicationFactor = queueConfig.replicationFactor() != null ? queueConfig.replicationFactor()
                : config.replicationFactor();
        OffsetStore offsetStore = null;
        if (config.queueDirectory() == null) {
            DistributedMap<String, Long> offsets = getMap("_ngrid-queue-offsets", String.class, Long.class);
            offsetStore = new DistributedOffsetStore(offsets, queueName);
        }

        // Determine queue directory
        // For new API: dataDirectory/queues/{queueName}
        // For legacy API: queueDirectory (deprecated)
        Path queueDir;
        if (config.dataDirectory() != null) {
            queueDir = config.dataDirectory().resolve("queues").resolve(queueName);
        } else if (config.queueDirectory() != null) {
            queueDir = config.queueDirectory();
        } else {
            throw new IllegalStateException("Neither dataDirectory nor queueDirectory is configured");
        }

        return new QueueClusterService<>(queueDir, queueName, replicationManager, options,
                replicationFactor, offsetStore);
    }

    private DistributedQueueConfig buildQueueConfig(String queueName, DistributedQueueConfig queueConfig) {
        if (queueConfig == null) {
            if (defaultQueueConfig != null && defaultQueueConfig.name().equals(queueName)) {
                return defaultQueueConfig;
            }
            NQueue.Options options = config.queueOptions() != null ? config.queueOptions() : NQueue.Options.defaults();
            return DistributedQueueConfig.builder(queueName)
                    .replicationFactor(config.replicationFactor())
                    .queueOptions(options)
                    .build();
        }
        if (!queueName.equals(queueConfig.name())) {
            NQueue.Options options = queueConfig.queueOptions();
            if (options == null) {
                options = config.queueOptions() != null ? config.queueOptions() : NQueue.Options.defaults();
            }
            return DistributedQueueConfig.builder(queueName)
                    .replicationFactor(queueConfig.replicationFactor() != null ? queueConfig.replicationFactor()
                            : config.replicationFactor())
                    .queueOptions(options)
                    .build();
        }
        return queueConfig;
    }

    private DistributedQueueConfig toDistributedQueueConfig(QueueConfig queueConfig) {
        NQueue.Options options = queueConfig.nqueueOptions();
        if (options == null) {
            options = config.queueOptions() != null ? config.queueOptions() : NQueue.Options.defaults();
        }
        options = options.copy();
        if (config.queueDirectory() == null) {
            QueueConfig.RetentionPolicy retention = queueConfig.retention();
            Duration retentionTime = retention != null ? retention.duration() : Duration.ofDays(7);
            options.withRetentionPolicy(NQueue.Options.RetentionPolicy.TIME_BASED)
                    .withRetentionTime(retentionTime);
        }
        return DistributedQueueConfig.builder(queueConfig.name())
                .replicationFactor(config.replicationFactor())
                .queueOptions(options)
                .build();
    }

    /**
     * Closes and drains every {@link MapClusterService} created by this node (8.10.1, M1). {@link
     * MapClusterService#close()} closes the {@code NMapPersistence}, whose writer empties the asynchronous
     * write queue before terminating. Idempotent: a closed service leaves the set, and closing an already
     * closed persistence again has no effect.
     *
     * @return the first close failure, or {@code null}
     */
    private IOException closeMapServices() {
        IOException first = null;
        for (MapClusterService<Serializable, Serializable> service : new ArrayList<>(createdMapServices)) {
            try {
                service.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                }
            } finally {
                createdMapServices.remove(service);
            }
        }
        mapServices.clear();
        return first;
    }

    private DistributedMap<Serializable, Serializable> createDistributedMap(String mapName) {
        MapClusterService<Serializable, Serializable> service = mapServices.computeIfAbsent(mapName,
                this::createMapService);
        createdMapServices.add(service);
        DistributedMap<Serializable, Serializable> m = new DistributedMap<>(transport, coordinator, service, mapName,
                stats, replicationManager);
        m.setOnDestroyCallback(() -> {
            maps.remove(mapName);
            mapServices.remove(mapName);
        });
        notifyResourceListeners();
        return m;
    }

    private MapClusterService<Serializable, Serializable> createMapService(String mapName) {
        mapRegistrationBarrier.accept(mapName);
        // Infrastructure maps (like offset tracking) always persist regardless of user
        // configuration
        NMapPersistenceMode effectiveMode = mapPersistenceOverrides.getOrDefault(mapName, config.mapPersistenceMode());
        if ("_ngrid-queue-offsets".equals(mapName)
                && (effectiveMode == null || effectiveMode == NMapPersistenceMode.DISABLED)) {
            effectiveMode = NMapPersistenceMode.ASYNC_WITH_FSYNC;
        }
        // Resolve leader-local by-reference: per-map override else global default.
        // Internal maps must never use by-reference (e.g. offsets rely on the
        // monotonic-Long apply path; Long is immutable, so by-reference is moot anyway).
        boolean byReference = !"_ngrid-queue-offsets".equals(mapName)
                && mapByReferenceOverrides.getOrDefault(mapName, config.mapLeaderLocalByReference());
        if (effectiveMode != null && effectiveMode != NMapPersistenceMode.DISABLED) {
            NMapConfig nmapConfig = NMapConfig.builder()
                    .mode(effectiveMode)
                    .build();
            MapClusterService<Serializable, Serializable> service = new MapClusterService<>(
                    replicationManager,
                    MapClusterService.topicFor(mapName),
                    config.mapDirectory(),
                    mapName,
                    nmapConfig,
                    byReference);
            service.loadFromDisk();
            return service;
        }
        return new MapClusterService<>(replicationManager, MapClusterService.topicFor(mapName), null, byReference);
    }

    /**
     * Defensive handler that intercepts {@code CLIENT_REQUEST} messages for
     * distributed maps that are not registered on this node. Without this handler,
     * a follower sending a map operation to a leader that has not instantiated the
     * target map would hang indefinitely on {@code CompletableFuture.join()}
     * because no listener ever responds.
     */
    private class UnknownMapRequestHandler implements TransportListener {
        private static final String MAP_PUT_PREFIX = "map.put:";
        private static final String MAP_REMOVE_PREFIX = "map.remove:";
        private static final String MAP_GET_PREFIX = "map.get:";
        private static final String MAP_DESTROY_PREFIX = "map.destroy:";

        @Override
        public void onMessage(ClusterMessage message) {
            if (message.type() != MessageType.CLIENT_REQUEST) {
                return;
            }
            ClientRequestPayload payload = message.payload(ClientRequestPayload.class);
            String command = payload.command();
            if (command == null) {
                return;
            }

            String targetMapName = extractMapName(command);

            if (targetMapName == null) {
                return; // Not a map command
            }

            // If a DistributedMap is registered for this name and still active,
            // it will handle the request. Respond with error if no map is known
            // or the map has been locally destroyed (closed).
            DistributedMap<?, ?> existing = maps.get(targetMapName);
            if (existing != null && !existing.isClosed()) {
                return;
            }

            if (!clientHandlersReady) {
                // Still starting: the map may just not be registered yet. "Map not found" would make the
                // caller's strong read fall back to its local replica; "Not the leader" makes it retry.
                LOGGER.fine(() -> "Received CLIENT_REQUEST for map '" + targetMapName + "' from "
                        + message.source() + " during startup. Responding with 'Not the leader'.");
                transport.send(ClusterMessage.response(message, new ClientResponsePayload(
                        payload.requestId(), false, null, "Not the leader")));
                return;
            }

            LOGGER.warning(() -> "Received CLIENT_REQUEST for unknown map '" + targetMapName
                    + "' from " + message.source() + ". Responding with error.");

            ClientResponsePayload errorResponse = new ClientResponsePayload(
                    payload.requestId(), false, null,
                    "Map not found: " + targetMapName);
            ClusterMessage response = ClusterMessage.response(message, errorResponse);
            transport.send(response);
        }

        private String extractMapName(String command) {
            if (command.startsWith(MAP_PUT_PREFIX)) {
                return command.substring(MAP_PUT_PREFIX.length());
            }
            if (command.startsWith(MAP_REMOVE_PREFIX)) {
                return command.substring(MAP_REMOVE_PREFIX.length());
            }
            if (command.startsWith(MAP_GET_PREFIX)) {
                return command.substring(MAP_GET_PREFIX.length());
            }
            if (command.startsWith(MAP_DESTROY_PREFIX)) {
                return command.substring(MAP_DESTROY_PREFIX.length());
            }
            return null;
        }

        @Override
        public void onPeerConnected(NodeInfo peer) {
        }

        @Override
        public void onPeerDisconnected(NodeId peerId) {
        }
    }

    private class ConfigHandler implements TransportListener {
        @Override
        public void onMessage(ClusterMessage message) {
            if (message.type() != MessageType.CONFIG_FETCH_REQUEST)
                return;

            LOGGER.info(() -> "ConfigHandler received request from " + message.source());
            ConfigFetchRequestPayload payload = message.payload(ConfigFetchRequestPayload.class);
            String secret = yamlConfig != null && yamlConfig.getAutodiscover() != null
                    ? yamlConfig.getAutodiscover().getSecret()
                    : null;

            if (secret != null && secret.equals(payload.secret())) {
                LOGGER.info(() -> "Autodiscover secret valid for " + message.source() + ". Sending configuration...");
                QueuePolicyConfig queuePolicy = yamlConfig.getQueue();
                java.util.List<QueuePolicyConfig> queuePolicies = yamlConfig.getQueues();
                if (queuePolicy == null && queuePolicies != null && !queuePolicies.isEmpty()) {
                    queuePolicy = queuePolicies.get(0);
                }
                ConfigFetchResponsePayload responsePayload = new ConfigFetchResponsePayload(
                        yamlConfig.getCluster(),
                        queuePolicy,
                        queuePolicies != null ? java.util.List.copyOf(queuePolicies) : java.util.List.of(),
                        yamlConfig.getMaps(),
                        config.local());

                ClusterMessage response = new ClusterMessage(
                        java.util.UUID.randomUUID(),
                        message.messageId(),
                        MessageType.CONFIG_FETCH_RESPONSE,
                        message.qualifier(),
                        config.local().nodeId(),
                        message.source(),
                        responsePayload);

                transport.send(response);
            } else {
                LOGGER.warning(() -> "Autodiscover secret INVALID from " + message.source());
            }
        }

        @Override
        public void onPeerConnected(NodeInfo peer) {
        }

        @Override
        public void onPeerDisconnected(NodeId peerId) {
        }
    }
}
