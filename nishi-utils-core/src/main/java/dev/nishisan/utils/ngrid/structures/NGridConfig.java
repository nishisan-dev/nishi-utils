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

package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.replication.FollowerIngestMode;
import dev.nishisan.utils.ngrid.replication.RelayDurability;
import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.queue.NQueue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Configuration container used to bootstrap an {@link NGridNode} instance.
 */
public final class NGridConfig {
    private final String clusterName;
    private final NodeInfo local;
    private final DeploymentProfile deploymentProfile;
    private final Set<NodeInfo> peers;
    private final int replicationQuorum;
    private final int replicationFactor;
    private final Duration replicationOperationTimeout;
    private final Integer replicationLogRetention;
    private final Duration replicationLogRetentionTime;
    private final Long resendLogMaxEntries;
    private final Integer resendLogSegmentMaxEntries;
    private final Long resendLogSegmentMaxBytes;
    private final Integer resendLogMaxSegments;
    private final FollowerIngestMode followerIngestMode;
    private final RelayDurability relayDurability;
    private final Duration relayGroupCommitInterval;
    private final Duration relayExpireAfterWrite;
    private final boolean persistentResendLog;
    private final int relayApplyBatchSize;
    private final boolean leaderPauseOnJoin;
    private final Duration joinQuiesceMaxDuration;
    private final boolean leaderPauseOnReclaim;
    private final long reclaimQuiesceThreshold;
    private final Duration reclaimQuiesceMaxDuration;
    private final Duration reclaimQuiesceCooldown;
    private final boolean affinityHandbackMode;
    private final java.util.List<String> priorityTopics;
    private final Duration handoverMaxDuration;
    private final Duration handoverSnapshotTimeout;
    private final Duration handoverRequestTimeout;
    private final Duration handoverCooldown;
    private final Duration rttProbeInterval;
    private final Duration virtualThreadStallProbeInterval;
    private final Duration virtualThreadStallThreshold;
    private final Duration heartbeatInterval;
    private final Duration leaseTimeout;
    private final boolean pairMode;
    private final Integer minClusterSize;
    private final Duration bootDiscoveryWindow;
    private final boolean leaderReelectionEnabled;
    private final Duration leaderReelectionInterval;
    private final Duration leaderReelectionCooldown;
    private final Duration leaderReelectionSuggestionTtl;
    private final double leaderReelectionMinDelta;
    private final boolean dashboardEnabled;

    // New fields for multiple queues and maps
    private final Path dataDirectory;
    private final List<QueueConfig> queues;
    private final List<MapConfig> configuredMaps;

    // Legacy fields (deprecated but maintained for compatibility)
    @Deprecated
    private final Path queueDirectory;
    @Deprecated
    private final String queueName;
    private final NQueue.Options queueOptions;

    private final Path mapDirectory;
    private final String mapName;
    private final NMapPersistenceMode mapPersistenceMode;
    private final boolean mapLeaderLocalByReference;
    private final boolean strictConsistency;
    private final Duration connectTimeout;
    private final Duration reconnectInterval;
    private final Duration requestTimeout;
    private final int transportWorkerThreads;
    private final int outboundQueueCapacity;
    private final boolean transportCompressionEnabled;
    private final int transportCompressionMinSize;

    private NGridConfig(Builder builder) {
        this.clusterName = builder.clusterName;
        this.local = builder.local;
        this.deploymentProfile = builder.deploymentProfile;
        this.peers = Collections.unmodifiableSet(new HashSet<>(builder.peers));
        int effectiveReplication = builder.replicationFactor != null ? builder.replicationFactor
                : builder.replicationQuorum;
        this.replicationQuorum = effectiveReplication;
        this.replicationFactor = effectiveReplication;
        this.replicationOperationTimeout = builder.replicationOperationTimeout;
        this.replicationLogRetention = builder.replicationLogRetention;
        this.replicationLogRetentionTime = builder.replicationLogRetentionTime;
        this.resendLogMaxEntries = builder.resendLogMaxEntries;
        this.resendLogSegmentMaxEntries = builder.resendLogSegmentMaxEntries;
        this.resendLogSegmentMaxBytes = builder.resendLogSegmentMaxBytes;
        this.resendLogMaxSegments = builder.resendLogMaxSegments;
        this.followerIngestMode = builder.followerIngestMode;
        this.relayDurability = builder.relayDurability;
        this.relayGroupCommitInterval = builder.relayGroupCommitInterval;
        this.relayExpireAfterWrite = builder.relayExpireAfterWrite;
        this.persistentResendLog = builder.persistentResendLog;
        this.relayApplyBatchSize = builder.relayApplyBatchSize;
        this.leaderPauseOnJoin = builder.leaderPauseOnJoin;
        this.joinQuiesceMaxDuration = builder.joinQuiesceMaxDuration;
        this.leaderPauseOnReclaim = builder.leaderPauseOnReclaim;
        this.reclaimQuiesceThreshold = builder.reclaimQuiesceThreshold;
        this.reclaimQuiesceMaxDuration = builder.reclaimQuiesceMaxDuration;
        this.reclaimQuiesceCooldown = builder.reclaimQuiesceCooldown;
        this.affinityHandbackMode = builder.affinityHandbackMode;
        this.priorityTopics = java.util.List.copyOf(builder.priorityTopics);
        this.handoverMaxDuration = builder.handoverMaxDuration;
        this.handoverSnapshotTimeout = builder.handoverSnapshotTimeout;
        this.handoverRequestTimeout = builder.handoverRequestTimeout;
        this.handoverCooldown = builder.handoverCooldown;
        this.rttProbeInterval = builder.rttProbeInterval;
        this.virtualThreadStallProbeInterval = builder.virtualThreadStallProbeInterval;
        this.virtualThreadStallThreshold = builder.virtualThreadStallThreshold;
        this.heartbeatInterval = builder.heartbeatInterval;
        this.leaseTimeout = builder.leaseTimeout;
        this.pairMode = builder.pairMode;
        this.minClusterSize = builder.minClusterSize;
        this.bootDiscoveryWindow = builder.bootDiscoveryWindow;
        this.leaderReelectionEnabled = builder.leaderReelectionEnabled;
        this.leaderReelectionInterval = builder.leaderReelectionInterval;
        this.leaderReelectionCooldown = builder.leaderReelectionCooldown;
        this.leaderReelectionSuggestionTtl = builder.leaderReelectionSuggestionTtl;
        this.leaderReelectionMinDelta = builder.leaderReelectionMinDelta;
        this.dashboardEnabled = builder.dashboardEnabled != null
                ? builder.dashboardEnabled
                : builder.deploymentProfile == DeploymentProfile.PRODUCTION;

        // New fields
        this.dataDirectory = builder.dataDirectory != null ? builder.dataDirectory : builder.queueDirectory;
        this.queues = Collections.unmodifiableList(new ArrayList<>(builder.queues));
        this.configuredMaps = Collections.unmodifiableList(new ArrayList<>(builder.configuredMaps));

        // Legacy fields (deprecated)
        this.queueDirectory = builder.queueDirectory;
        this.queueName = builder.queueName;
        this.queueOptions = builder.queueOptions;

        this.mapDirectory = builder.mapDirectory != null ? builder.mapDirectory
                : (dataDirectory != null ? dataDirectory.resolve("maps") : builder.queueDirectory.resolve("maps"));
        this.mapName = builder.mapName;
        this.mapPersistenceMode = builder.mapPersistenceMode;
        this.mapLeaderLocalByReference = builder.mapLeaderLocalByReference;
        this.strictConsistency = builder.strictConsistency;
        this.connectTimeout = builder.connectTimeout;
        this.reconnectInterval = builder.reconnectInterval;
        this.requestTimeout = builder.requestTimeout;
        this.transportWorkerThreads = builder.transportWorkerThreads;
        this.outboundQueueCapacity = builder.outboundQueueCapacity;
        this.transportCompressionEnabled = builder.transportCompressionEnabled;
        this.transportCompressionMinSize = builder.transportCompressionMinSize;
    }

    public String clusterName() {
        return clusterName;
    }

    /**
     * Returns the deployment profile for this configuration.
     *
     * @return the deployment profile (never null)
     * @since 3.2.0
     */
    public DeploymentProfile deploymentProfile() {
        return deploymentProfile;
    }

    public NodeInfo local() {
        return local;
    }

    public Set<NodeInfo> peers() {
        return peers;
    }

    /**
     * Returns the replication quorum (same value as {@link #replicationFactor()}).
     *
     * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
     * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
     * asynchronous.
     * The value still derives the default {@code minClusterSize} for leadership when none is set.
     *
     * @return the replication quorum
     */
    public int replicationQuorum() {
        return replicationQuorum;
    }

    /**
     * Returns the replication factor.
     *
     * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
     * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
     * asynchronous.
     * The value still derives the default {@code minClusterSize} for leadership when none is set.
     *
     * @return the factor
     */
    public int replicationFactor() {
        return replicationFactor;
    }

    /**
     * Optional replication operation timeout. When null, the replication layer
     * default is used.
     */
    public Duration replicationOperationTimeout() {
        return replicationOperationTimeout;
    }

    /**
     * Optional count-based retention cap for the leader-side resend log (op-log). When null, the
     * replication layer default is used.
     *
     * @return the resend-log count cap, or {@code null} when unset
     */
    public Integer replicationLogRetention() {
        return replicationLogRetention;
    }

    /**
     * Optional count cap for the leader-side durable op-log (the binlog: ResendLog), in entries per
     * topic. This is the deep on-disk window that bounds how far a lagging follower can fall behind
     * and still stream (below it the follower bootstraps from a snapshot) — distinct from the small
     * heap hot-cache {@link #replicationLogRetention()}. When {@code null}, the replication-layer
     * default (10,000,000) is used. Tune it to size the binlog retention window (analogous to a
     * MySQL binlog size/count bound).
     *
     * @return the op-log count cap, or {@code null} when unset (replication default applies)
     */
    public Long resendLogMaxEntries() {
        return resendLogMaxEntries;
    }

    /**
     * Optional per-segment entry cap for the leader-side binlog (ResendLog). A segment rolls on
     * whichever per-segment bound is hit first (entries, age, or bytes). When {@code null}, the
     * replication-layer default is used. Set this high when byte-sized segments should govern rolling.
     *
     * @return the per-segment entry cap, or {@code null} when unset
     */
    public Integer resendLogSegmentMaxEntries() {
        return resendLogSegmentMaxEntries;
    }

    /**
     * Optional per-segment byte cap for the leader-side binlog (ResendLog) — the MySQL
     * {@code max_binlog_size} analog. A segment rolls on whichever per-segment bound is hit first
     * (entries, age, or bytes). When {@code null}, byte-based rolling is disabled (entry/age rolling
     * still applies). Combine with {@link #resendLogMaxSegments()} to express "N files of X bytes".
     *
     * @return the per-segment byte cap, or {@code null} when unset
     */
    public Long resendLogSegmentMaxBytes() {
        return resendLogSegmentMaxBytes;
    }

    /**
     * Optional cap on the number of binlog segment files retained per topic — the MySQL "keep N
     * binlog files" model. When the count would exceed this, the oldest sealed segment is dropped
     * whole (the active tail segment is never dropped). When {@code null}, the cap is disabled
     * (count/time retention still applies). Combine with {@link #resendLogSegmentMaxBytes()} for
     * "N files of X bytes" or with the replication-layer per-segment entry cap for "N files of X ops".
     *
     * @return the retained segment-count cap, or {@code null} when unset
     */
    public Integer resendLogMaxSegments() {
        return resendLogMaxSegments;
    }

    /**
     * Optional temporal retention window for the leader-side resend log (op-log). When null, the
     * replication layer default is used (temporal eviction disabled). Complements
     * {@link #replicationLogRetention()} — whichever limit is reached first evicts.
     *
     * @return the resend-log temporal retention window, or {@code null} when unset
     */
    public Duration replicationLogRetentionTime() {
        return replicationLogRetentionTime;
    }

    /**
     * How a follower ingests replicated operations. Since 5.0.0 the only mode is
     * {@link FollowerIngestMode#RELAY_STREAM} (the default): the follower PULLS the leader's durable
     * op-log as a sequential stream and applies it at its own pace.
     *
     * @return the follower ingest mode (never {@code null})
     */
    public FollowerIngestMode followerIngestMode() {
        return followerIngestMode;
    }

    /**
     * Relay-log tail durability policy (#124), analogous to MySQL's {@code sync_relay_log}.
     * Defaults to {@link RelayDurability#OS_MANAGED}.
     *
     * @return the relay durability policy (never {@code null})
     */
    public RelayDurability relayDurability() {
        return relayDurability;
    }

    /**
     * Optional write-time TTL for the follower relay-log — the MySQL relay-log expiry analog. Relay
     * entries older than this are discarded at peek/poll time even if not yet applied; a follower
     * lagging beyond it falls into the snapshot bootstrap path. When {@code null}, the replication
     * default ({@link Duration#ZERO}, disabled) applies.
     *
     * @return the relay write-time TTL, or {@code null} when unset
     */
    public Duration relayExpireAfterWrite() {
        return relayExpireAfterWrite;
    }

    /**
     * Whether the leader-side resend op-log is backed by a durable, segmented on-disk store (#127),
     * keeping the deep backlog window off-heap. Defaults to {@code false}. Pair with
     * {@link #replicationLogRetentionTime()} to size the temporal window.
     *
     * @return {@code true} when the disk-backed resend op-log is enabled
     */
    public boolean persistentResendLog() {
        return persistentResendLog;
    }

    /**
     * Number of relay-log entries a follower's apply consumer drains per batch (#128). Higher values
     * raise apply throughput under burst by amortizing per-operation overhead; the consumer stays
     * single-threaded and in strict sequence order. Defaults to 256.
     *
     * @return the relay apply batch size
     */
    public int relayApplyBatchSize() {
        return relayApplyBatchSize;
    }

    /**
     * Whether the leader pauses production while a not-caught-up follower joins (#129). Defaults to
     * {@code false}. Relevant in deployments needing deterministic bootstrap convergence.
     *
     * @return {@code true} when leader-pause-on-join is enabled
     */
    public boolean leaderPauseOnJoin() {
        return leaderPauseOnJoin;
    }

    /**
     * Hard cap on a leader-pause-on-join pause (#129), so a follower that dies mid-join cannot freeze
     * the leader. Defaults to 10s.
     *
     * @return the maximum join-quiesce duration
     */
    public Duration joinQuiesceMaxDuration() {
        return joinQuiesceMaxDuration;
    }

    /**
     * Whether the leader pauses production when a HIGHER-affinity candidate approaches its watermark,
     * so the affinity handoff completes coordinately under continuous production (issue tems#9,
     * D10b). Defaults to {@code false} (opt-in). Recommended for HA pairs with distinct priorities.
     *
     * @return {@code true} when leader-pause-on-reclaim is enabled
     */
    public boolean leaderPauseOnReclaim() {
        return leaderPauseOnReclaim;
    }

    /**
     * How close (in sequences) the reclaim candidate must be for the reclaim-quiesce to engage
     * (issue tems#9, D10b). Defaults to 1024.
     *
     * @return the reclaim-quiesce approach threshold
     */
    public long reclaimQuiesceThreshold() {
        return reclaimQuiesceThreshold;
    }

    /**
     * Hard cap on a reclaim-quiesce pause (issue tems#9, D10b). Defaults to 5s.
     *
     * @return the maximum reclaim-quiesce duration
     */
    public Duration reclaimQuiesceMaxDuration() {
        return reclaimQuiesceMaxDuration;
    }

    /**
     * Cooldown before re-engaging the reclaim-quiesce after an aborted attempt (issue tems#9, D10b).
     * Defaults to 60s.
     *
     * @return the reclaim-quiesce cooldown
     */
    public Duration reclaimQuiesceCooldown() {
        return reclaimQuiesceCooldown;
    }

    /**
     * Whether the orchestrated automatic affinity handback is enabled (issue tems#9, D11): a returning
     * highest-affinity follower hands leadership back via an explicit stop-the-world snapshot handover
     * instead of the lineage-blind watermark reclaim. Defaults to {@code false} (opt-in).
     *
     * @return {@code true} when orchestrated affinity handback is enabled
     */
    public boolean affinityHandbackMode() {
        return affinityHandbackMode;
    }

    /**
     * Replication topics ({@code "map:<name>"} / {@code "queue:<name>"}) that take precedence, in order,
     * when two nodes hold incomparable per-topic frontiers with the same total after a failover (issue
     * #178): the first listed topic on which they differ decides which lineage survives. Must be the
     * same on every node. Defaults to empty (topic-name order).
     *
     * @return the topic priority list (never null)
     */
    public java.util.List<String> priorityTopics() {
        return priorityTopics;
    }

    /**
     * Upper bound on a handback once the incumbent freezes production (issue tems#9, D11). Defaults to 120s.
     *
     * @return the maximum handover duration
     */
    public Duration handoverMaxDuration() {
        return handoverMaxDuration;
    }

    /**
     * Candidate-side snapshot-install timeout for a handback (issue tems#9, D11). Defaults to 120s.
     *
     * @return the handover snapshot timeout
     */
    public Duration handoverSnapshotTimeout() {
        return handoverSnapshotTimeout;
    }

    /**
     * Candidate-side wait for a {@code HANDBACK_GRANT} before retrying (issue tems#9, D11). Defaults to 30s.
     *
     * @return the handover request timeout
     */
    public Duration handoverRequestTimeout() {
        return handoverRequestTimeout;
    }

    /**
     * Cooldown after an aborted/timed-out handback before another attempt (issue tems#9, D11). Defaults to 60s.
     * Since 8.16.0 it doubles with each consecutive handback to the same candidate that misses its deadline, up to
     * 1 hour.
     *
     * @return the handover cooldown
     */
    public Duration handoverCooldown() {
        return handoverCooldown;
    }

    /**
     * Interval between forced relay syncs when {@link RelayDurability#GROUP_COMMIT} is active.
     *
     * @return the group-commit interval (never {@code null})
     */
    public Duration relayGroupCommitInterval() {
        return relayGroupCommitInterval;
    }

    public Duration rttProbeInterval() {
        return rttProbeInterval;
    }

    /**
     * Interval of the virtual-thread scheduler latency probe ({@code NGRID_VT_STALL}): each tick starts
     * one tiny virtual thread and measures how long it took to run. {@link Duration#ZERO} disables the
     * probe. Defaults to 1s.
     *
     * @return the probe interval
     */
    public Duration virtualThreadStallProbeInterval() {
        return virtualThreadStallProbeInterval;
    }

    /**
     * Virtual-thread start latency from which the probe logs {@code NGRID_VT_STALL} (rate-limited).
     * Defaults to 1s — a third of the default heartbeat interval, well above GC pauses.
     *
     * @return the stall threshold
     */
    public Duration virtualThreadStallThreshold() {
        return virtualThreadStallThreshold;
    }

    /**
     * Returns whether the dashboard YAML reporter is enabled.
     * Defaults to {@code true} for {@link DeploymentProfile#PRODUCTION},
     * {@code false} otherwise.
     *
     * @return true if dashboard reporting is enabled
     * @since 3.3.0
     */
    public boolean dashboardEnabled() {
        return dashboardEnabled;
    }

    public Duration heartbeatInterval() {
        return heartbeatInterval;
    }

    /**
     * Optional leader lease timeout. When {@code null}, the coordinator will use
     * its default ({@code 3 × heartbeatTimeout}).
     */
    public Duration leaseTimeout() {
        return leaseTimeout;
    }

    /**
     * Whether pair-mode is enabled (active/standby of two nodes): leadership requires only
     * {@link #minClusterSize()} active members, so a node that loses its peer still leads. Default
     * {@code false}. See {@code ClusterCoordinatorConfig.withPairMode(boolean)}.
     *
     * @return {@code true} if pair-mode is enabled
     */
    public boolean pairMode() {
        return pairMode;
    }

    /**
     * Explicit minimum cluster size for leadership, or {@code null} to derive it from the replication
     * quorum. In pair-mode set this to {@code 1} so a solo node leads.
     *
     * @return the configured minimum cluster size, or {@code null} to derive
     */
    public Integer minClusterSize() {
        return minClusterSize;
    }

    /**
     * Boot-discovery window during which a freshly started node defers self-election while it discovers
     * peers and their replication watermarks (sync-before-reclaim). {@code null}/{@code ZERO} disables it.
     *
     * @return the boot-discovery window, or {@code null} if unset
     */
    public Duration bootDiscoveryWindow() {
        return bootDiscoveryWindow;
    }

    /**
     * Returns whether strict consistency is configured.
     *
     * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
     * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
     * asynchronous.
     *
     * @return {@code true} if strict consistency is configured
     */
    public boolean strictConsistency() {
        return strictConsistency;
    }

    public Duration connectTimeout() {
        return connectTimeout;
    }

    public Duration reconnectInterval() {
        return reconnectInterval;
    }

    public Duration requestTimeout() {
        return requestTimeout;
    }

    public int transportWorkerThreads() {
        return transportWorkerThreads;
    }

    /**
     * Per-connection outbound replication capacity. When the number of pending
     * replication messages on a connection reaches this value, excess replication
     * is dropped and the lagging follower recovers via the gap/snapshot catch-up.
     * Control traffic is never bounded. {@code 0} means unbounded (default).
     *
     * @return the outbound replication capacity
     * @since 2.2.0
     */
    public int outboundQueueCapacity() {
        return outboundQueueCapacity;
    }

    /**
     * Whether outbound transport frames are eligible for LZ4 compression. Compression is
     * additionally gated per-peer by the handshake capability negotiation, and decoding of
     * compressed frames is always supported regardless of this flag. Defaults to {@code true}.
     *
     * @return {@code true} if outbound transport compression is enabled
     * @since 4.6.0
     */
    public boolean transportCompressionEnabled() {
        return transportCompressionEnabled;
    }

    /**
     * Minimum serialized JSON size, in bytes, below which a transport frame is never
     * compressed. Defaults to {@code 512}.
     *
     * @return the minimum payload size eligible for compression
     * @since 4.6.0
     */
    public int transportCompressionMinSize() {
        return transportCompressionMinSize;
    }

    public boolean leaderReelectionEnabled() {
        return leaderReelectionEnabled;
    }

    public Duration leaderReelectionInterval() {
        return leaderReelectionInterval;
    }

    public Duration leaderReelectionCooldown() {
        return leaderReelectionCooldown;
    }

    public Duration leaderReelectionSuggestionTtl() {
        return leaderReelectionSuggestionTtl;
    }

    public double leaderReelectionMinDelta() {
        return leaderReelectionMinDelta;
    }

    /**
     * @return the data directory for all distributed structures
     * @since 2.1.0
     */
    public Path dataDirectory() {
        return dataDirectory;
    }

    /**
     * @return the list of configured queues
     * @since 2.1.0
     */
    public List<QueueConfig> queues() {
        return queues;
    }

    /**
     * Returns the list of configured maps.
     *
     * @return an unmodifiable list of map configurations
     * @since 2.2.0
     */
    public List<MapConfig> configuredMaps() {
        return configuredMaps;
    }

    /**
     * @return the legacy queue directory (deprecated)
     * @deprecated Use {@link #dataDirectory()} instead
     */
    @Deprecated
    public Path queueDirectory() {
        return queueDirectory;
    }

    /**
     * @return the legacy queue name (deprecated)
     * @deprecated Use {@link #queues()} instead
     */
    @Deprecated
    public String queueName() {
        return queueName;
    }

    public NQueue.Options queueOptions() {
        return queueOptions;
    }

    public Path mapDirectory() {
        return mapDirectory;
    }

    public String mapName() {
        return mapName;
    }

    public NMapPersistenceMode mapPersistenceMode() {
        return mapPersistenceMode;
    }

    /**
     * Global default for leader-local by-reference mode applied to maps that do not
     * override it via {@link MapConfig#leaderLocalByReference()}. Defaults to
     * {@code false}. Internal maps (e.g. {@code _ngrid-queue-offsets}) are never
     * affected.
     *
     * @return the global default for leader-local by-reference
     */
    public boolean mapLeaderLocalByReference() {
        return mapLeaderLocalByReference;
    }

    /**
     * Creates a builder for the given local node.
     * 
     * @param local the local node info
     * @return the builder
     */
    public static Builder builder(NodeInfo local) {
        return new Builder(local);
    }

    public static final class Builder {
        private String clusterName = "default-cluster";
        private final NodeInfo local;
        private DeploymentProfile deploymentProfile = DeploymentProfile.DEV;
        private final Set<NodeInfo> peers = new HashSet<>();
        private int replicationQuorum = 2;
        private Integer replicationFactor;
        private Duration replicationOperationTimeout;
        private Integer replicationLogRetention;
        private Long resendLogMaxEntries;
        private Integer resendLogSegmentMaxEntries;
        private Long resendLogSegmentMaxBytes;
        private Integer resendLogMaxSegments;
        private Duration replicationLogRetentionTime;
        private FollowerIngestMode followerIngestMode = FollowerIngestMode.RELAY_STREAM;
        private RelayDurability relayDurability = RelayDurability.OS_MANAGED;
        private Duration relayGroupCommitInterval = Duration.ofSeconds(1);
        private Duration relayExpireAfterWrite;
        private boolean persistentResendLog = false;
        private int relayApplyBatchSize = 256;
        private boolean leaderPauseOnJoin = false;
        private Duration joinQuiesceMaxDuration = Duration.ofSeconds(10);
        private boolean leaderPauseOnReclaim = false;
        private long reclaimQuiesceThreshold = 1024L;
        private Duration reclaimQuiesceMaxDuration = Duration.ofSeconds(5);
        private Duration reclaimQuiesceCooldown = Duration.ofSeconds(60);
        private boolean affinityHandbackMode = false;
        private java.util.List<String> priorityTopics = java.util.List.of();
        private Duration handoverMaxDuration = Duration.ofSeconds(120);
        private Duration handoverSnapshotTimeout = Duration.ofSeconds(120);
        private Duration handoverRequestTimeout = Duration.ofSeconds(30);
        private Duration handoverCooldown = Duration.ofSeconds(60);
        private Duration rttProbeInterval = Duration.ofSeconds(10);
        private Duration virtualThreadStallProbeInterval = Duration.ofSeconds(1);
        private Duration virtualThreadStallThreshold = Duration.ofSeconds(1);
        private Duration heartbeatInterval = Duration.ofSeconds(3);
        private Duration leaseTimeout;
        private boolean pairMode = false;
        private Integer minClusterSize;
        private Duration bootDiscoveryWindow;
        private boolean leaderReelectionEnabled = false;
        private Duration leaderReelectionInterval = Duration.ofSeconds(5);
        private Duration leaderReelectionCooldown = Duration.ofSeconds(60);
        private Duration leaderReelectionSuggestionTtl = Duration.ofSeconds(30);
        private double leaderReelectionMinDelta = 20.0;
        private Boolean dashboardEnabled;

        // New fields
        private Path dataDirectory;
        private final List<QueueConfig> queues = new ArrayList<>();
        private final List<MapConfig> configuredMaps = new ArrayList<>();

        // Legacy fields (deprecated)
        @Deprecated
        private Path queueDirectory;
        @Deprecated
        private String queueName = "ngrid";
        private NQueue.Options queueOptions;

        private Path mapDirectory;
        private String mapName = "default-map";
        private NMapPersistenceMode mapPersistenceMode = NMapPersistenceMode.DISABLED;
        private boolean mapLeaderLocalByReference = false;
        private boolean strictConsistency = true;
        private Duration connectTimeout = Duration.ofSeconds(5);
        private Duration reconnectInterval = Duration.ofMillis(500);
        private Duration requestTimeout = Duration.ofSeconds(20);
        private int transportWorkerThreads = 2;
        private int outboundQueueCapacity = 0;
        private boolean transportCompressionEnabled = true;
        private int transportCompressionMinSize = 512;

        private Builder(NodeInfo local) {
            this.local = Objects.requireNonNull(local, "local");
        }

        /**
         * Sets the deployment profile. When set to {@link DeploymentProfile#PRODUCTION},
         * the {@link #build()} method enforces strict safety invariants:
         * <ul>
         *   <li>{@code strictConsistency} must be {@code true}</li>
         *   <li>{@code replicationFactor} must be {@code >= 2}</li>
         *   <li>Maps with persistence {@code DISABLED} are rejected</li>
         * </ul>
         *
         * @param profile the deployment profile (default: {@link DeploymentProfile#DEV})
         * @return this builder
         * @since 3.2.0
         */
        public Builder deploymentProfile(DeploymentProfile profile) {
            this.deploymentProfile = Objects.requireNonNull(profile, "profile");
            return this;
        }

        public Builder clusterName(String name) {
            this.clusterName = Objects.requireNonNull(name, "clusterName");
            return this;
        }

        public Builder connectTimeout(Duration timeout) {
            this.connectTimeout = Objects.requireNonNull(timeout, "timeout");
            return this;
        }

        public Builder reconnectInterval(Duration interval) {
            this.reconnectInterval = Objects.requireNonNull(interval, "interval");
            return this;
        }

        public Builder requestTimeout(Duration timeout) {
            this.requestTimeout = Objects.requireNonNull(timeout, "timeout");
            return this;
        }

        public Builder transportWorkerThreads(int threads) {
            if (threads < 1) {
                throw new IllegalArgumentException("transportWorkerThreads must be >= 1");
            }
            this.transportWorkerThreads = threads;
            return this;
        }

        /**
         * Sets the per-connection outbound replication capacity. When the number
         * of pending replication messages on a connection reaches this value,
         * excess replication is dropped and the lagging follower recovers via the
         * gap/snapshot catch-up. Control traffic is never bounded.
         *
         * @param capacity the capacity, {@code 0} = unbounded (default), must be {@code >= 0}
         * @return this builder
         * @since 2.2.0
         */
        public Builder outboundQueueCapacity(int capacity) {
            if (capacity < 0) {
                throw new IllegalArgumentException("outboundQueueCapacity must be >= 0");
            }
            this.outboundQueueCapacity = capacity;
            return this;
        }

        /**
         * Enables or disables LZ4 compression of outbound transport frames (default
         * {@code true}). Compression is still negotiated per-peer in the handshake; decoding
         * of compressed frames is always supported regardless of this flag.
         *
         * @param enabled whether to compress eligible outbound frames
         * @return this builder
         * @since 4.6.0
         */
        public Builder transportCompressionEnabled(boolean enabled) {
            this.transportCompressionEnabled = enabled;
            return this;
        }

        /**
         * Sets the minimum serialized JSON size (bytes) eligible for compression (default
         * {@code 512}). Smaller frames are sent uncompressed.
         *
         * @param minSize the minimum payload size, must be {@code >= 0}
         * @return this builder
         * @since 4.6.0
         */
        public Builder transportCompressionMinSize(int minSize) {
            if (minSize < 0) {
                throw new IllegalArgumentException("transportCompressionMinSize must be >= 0");
            }
            this.transportCompressionMinSize = minSize;
            return this;
        }

        /**
         * Sets strict consistency (default {@code true}; the {@code PRODUCTION} profile requires {@code true}).
         *
         * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
         * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
         * asynchronous.
         *
         * @param strict the configured value
         * @return this builder
         */
        public Builder strictConsistency(boolean strict) {
            this.strictConsistency = strict;
            return this;
        }

        /**
         * Sets the data directory for all distributed structures.
         * This is the recommended way to configure storage location.
         * 
         * @since 2.1.0
         */
        public Builder dataDirectory(Path directory) {
            this.dataDirectory = Objects.requireNonNull(directory, "dataDirectory");
            return this;
        }

        /**
         * Adds a queue configuration. Multiple queues can be added.
         * 
         * @since 2.1.0
         */
        public Builder addQueue(QueueConfig config) {
            this.queues.add(Objects.requireNonNull(config, "queue config"));
            return this;
        }

        /**
         * Adds a map configuration. Multiple maps can be added.
         *
         * @since 2.2.0
         */
        public Builder addMap(MapConfig config) {
            this.configuredMaps.add(Objects.requireNonNull(config, "map config"));
            return this;
        }

        public Builder addPeer(NodeInfo peer) {
            if (!peer.nodeId().equals(local.nodeId())) {
                peers.add(peer);
            }
            return this;
        }

        /**
         * Sets the replication quorum (legacy; {@link #replicationFactor(int)} takes precedence).
         *
         * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
         * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
         * asynchronous.
         * The value still derives the default {@code minClusterSize} for leadership when none is set.
         *
         * @param quorum the replication quorum (must be &gt;= 1)
         * @return this builder
         */
        public Builder replicationQuorum(int quorum) {
            if (quorum < 1) {
                throw new IllegalArgumentException("Quorum must be >= 1");
            }
            this.replicationQuorum = quorum;
            return this;
        }

        /**
         * Sets the replication factor, used as the replication quorum.
         *
         * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
         * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
         * asynchronous.
         * The value still derives the default {@code minClusterSize} for leadership when none is set.
         *
         * @param factor the replication factor (must be &gt;= 1)
         * @return this builder
         */
        public Builder replicationFactor(int factor) {
            if (factor < 1) {
                throw new IllegalArgumentException("Replication factor must be >= 1");
            }
            this.replicationFactor = factor;
            return this;
        }

        public Builder replicationOperationTimeout(Duration timeout) {
            this.replicationOperationTimeout = Objects.requireNonNull(timeout, "timeout");
            return this;
        }

        /**
         * Sets the count-based retention cap for the leader-side resend log (op-log). When unset, the
         * replication layer default is used.
         *
         * @param retention maximum resend-log entries per topic (must be >= 1)
         * @return this builder
         */
        public Builder replicationLogRetention(int retention) {
            if (retention < 1) {
                throw new IllegalArgumentException("replicationLogRetention must be >= 1");
            }
            this.replicationLogRetention = retention;
            return this;
        }

        /**
         * Sets the count cap for the leader-side durable op-log (binlog), in entries per topic. This
         * sizes the deep on-disk retention window that bounds how far a follower can lag and still
         * stream (below it the follower bootstraps from a snapshot). Defaults to 10,000,000 when
         * unset. See {@link NGridConfig#resendLogMaxEntries()}.
         *
         * @param maxEntries the op-log count cap (must be {@code >= 1})
         * @return this builder
         */
        public Builder resendLogMaxEntries(long maxEntries) {
            if (maxEntries < 1) {
                throw new IllegalArgumentException("resendLogMaxEntries must be >= 1");
            }
            this.resendLogMaxEntries = maxEntries;
            return this;
        }

        /**
         * Sets the per-segment entry cap for the leader-side binlog (ResendLog). A segment rolls on
         * whichever per-segment bound is hit first (entries, age, or bytes). Combine with
         * {@link #resendLogSegmentMaxBytes(long)} when byte-sized rolling should dominate by setting a
         * sufficiently high entry cap.
         *
         * @param maxEntries entries per binlog segment (must be {@code >= 1})
         * @return this builder
         */
        public Builder resendLogSegmentMaxEntries(int maxEntries) {
            if (maxEntries < 1) {
                throw new IllegalArgumentException("resendLogSegmentMaxEntries must be >= 1");
            }
            this.resendLogSegmentMaxEntries = maxEntries;
            return this;
        }

        /**
         * Sets the per-segment byte cap for the leader-side binlog (ResendLog) — the MySQL
         * {@code max_binlog_size} analog. A segment rolls on whichever per-segment bound is hit first
         * (entries, age, or bytes). Combine with {@link #resendLogMaxSegments(int)} to express
         * "N files of X bytes". When unset (or {@code 0}), byte-based rolling is disabled.
         *
         * @param maxBytes bytes per binlog segment (must be {@code >= 0}; 0 disables)
         * @return this builder
         */
        public Builder resendLogSegmentMaxBytes(long maxBytes) {
            if (maxBytes < 0) {
                throw new IllegalArgumentException("resendLogSegmentMaxBytes must be >= 0");
            }
            this.resendLogSegmentMaxBytes = maxBytes;
            return this;
        }

        /**
         * Sets the cap on the number of binlog segment files retained per topic — the MySQL "keep N
         * binlog files" model. When exceeded, the oldest sealed segment is dropped whole (the active
         * tail segment is never dropped). Combine with {@link #resendLogSegmentMaxBytes(long)} for
         * "N files of X bytes". When unset (or {@code 0}), the cap is disabled.
         *
         * @param maxSegments the retained segment-count cap (must be {@code >= 0}; 0 disables)
         * @return this builder
         */
        public Builder resendLogMaxSegments(int maxSegments) {
            if (maxSegments < 0) {
                throw new IllegalArgumentException("resendLogMaxSegments must be >= 0");
            }
            this.resendLogMaxSegments = maxSegments;
            return this;
        }

        /**
         * Sets the temporal retention window for the leader-side resend log (op-log). Complements
         * {@link #replicationLogRetention(int)} — whichever limit is reached first evicts. When unset
         * (or {@link Duration#ZERO}), temporal eviction is disabled (count-only behavior).
         *
         * @param retentionTime the retention window ({@link Duration#ZERO} disables; must not be negative)
         * @return this builder
         */
        public Builder replicationLogRetentionTime(Duration retentionTime) {
            Objects.requireNonNull(retentionTime, "retentionTime");
            if (retentionTime.isNegative()) {
                throw new IllegalArgumentException("replicationLogRetentionTime must not be negative");
            }
            this.replicationLogRetentionTime = retentionTime;
            return this;
        }

        /**
         * Sets how a follower ingests replicated operations. Since 5.0.0 the only mode is
         * {@link FollowerIngestMode#RELAY_STREAM} (the default): the follower PULLS the leader's
         * durable op-log as a sequential stream and applies it at its own pace.
         *
         * @param followerIngestMode the follower ingest mode (must not be {@code null})
         * @return this builder
         */
        public Builder followerIngestMode(FollowerIngestMode followerIngestMode) {
            this.followerIngestMode = Objects.requireNonNull(followerIngestMode, "followerIngestMode");
            return this;
        }

        /**
         * Sets the relay-log tail durability policy (#124), analogous to MySQL's
         * {@code sync_relay_log}. Defaults to {@link RelayDurability#OS_MANAGED}.
         *
         * @param relayDurability the durability policy (must not be {@code null})
         * @return this builder
         */
        public Builder relayDurability(RelayDurability relayDurability) {
            this.relayDurability = Objects.requireNonNull(relayDurability, "relayDurability");
            return this;
        }

        /**
         * Enables the disk-backed resend op-log (#127), keeping the deep backlog window off-heap.
         * Pair with {@link #replicationLogRetentionTime(Duration)} to size the temporal window.
         * Defaults to {@code false}.
         *
         * @param persistentResendLog {@code true} to enable the on-disk resend op-log
         * @return this builder
         */
        public Builder persistentResendLog(boolean persistentResendLog) {
            this.persistentResendLog = persistentResendLog;
            return this;
        }

        /**
         * Sets how many relay-log entries a follower's apply consumer drains per batch (#128).
         * Defaults to 256.
         *
         * @param batchSize the relay apply batch size (must be >= 1)
         * @return this builder
         */
        public Builder relayApplyBatchSize(int batchSize) {
            if (batchSize < 1) {
                throw new IllegalArgumentException("relayApplyBatchSize must be >= 1");
            }
            this.relayApplyBatchSize = batchSize;
            return this;
        }

        /**
         * Enables leader-pause-on-join (#129). Defaults to {@code false}.
         *
         * @param leaderPauseOnJoin {@code true} to pause production while a behind follower joins
         * @return this builder
         */
        public Builder leaderPauseOnJoin(boolean leaderPauseOnJoin) {
            this.leaderPauseOnJoin = leaderPauseOnJoin;
            return this;
        }

        /**
         * Sets the hard cap on a leader-pause-on-join pause (#129).
         *
         * @param duration the maximum join-quiesce duration (must be positive)
         * @return this builder
         */
        public Builder joinQuiesceMaxDuration(Duration duration) {
            Objects.requireNonNull(duration, "joinQuiesceMaxDuration");
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("joinQuiesceMaxDuration must be positive");
            }
            this.joinQuiesceMaxDuration = duration;
            return this;
        }

        /**
         * Enables the quiesce-assisted reclaim (issue tems#9, D10b). Defaults to {@code false}.
         *
         * @param leaderPauseOnReclaim {@code true} to pause production for an approaching
         *                             higher-affinity reclaim candidate
         * @return this builder
         */
        public Builder leaderPauseOnReclaim(boolean leaderPauseOnReclaim) {
            this.leaderPauseOnReclaim = leaderPauseOnReclaim;
            return this;
        }

        /**
         * Sets the approach threshold for the reclaim-quiesce (issue tems#9, D10b).
         *
         * @param threshold the approach threshold in sequences (must be >= 0)
         * @return this builder
         */
        public Builder reclaimQuiesceThreshold(long threshold) {
            if (threshold < 0) {
                throw new IllegalArgumentException("reclaimQuiesceThreshold must be >= 0");
            }
            this.reclaimQuiesceThreshold = threshold;
            return this;
        }

        /**
         * Sets the hard cap on a reclaim-quiesce pause (issue tems#9, D10b).
         *
         * @param duration the maximum reclaim-quiesce duration (must be positive)
         * @return this builder
         */
        public Builder reclaimQuiesceMaxDuration(Duration duration) {
            Objects.requireNonNull(duration, "reclaimQuiesceMaxDuration");
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("reclaimQuiesceMaxDuration must be positive");
            }
            this.reclaimQuiesceMaxDuration = duration;
            return this;
        }

        /**
         * Sets the cooldown before re-engaging the reclaim-quiesce (issue tems#9, D10b).
         *
         * @param cooldown the cooldown (must not be negative)
         * @return this builder
         */
        public Builder reclaimQuiesceCooldown(Duration cooldown) {
            Objects.requireNonNull(cooldown, "reclaimQuiesceCooldown");
            if (cooldown.isNegative()) {
                throw new IllegalArgumentException("reclaimQuiesceCooldown must not be negative");
            }
            this.reclaimQuiesceCooldown = cooldown;
            return this;
        }

        /**
         * Enables the orchestrated automatic affinity handback (issue tems#9, D11). Defaults to {@code false}.
         *
         * @param enabled {@code true} to use the snapshot-orchestrated handover instead of watermark reclaim
         * @return this builder
         */
        public Builder affinityHandbackMode(boolean enabled) {
            this.affinityHandbackMode = enabled;
            return this;
        }

        /**
         * Sets the replication topics that break ties between incomparable per-topic frontiers
         * (issue #178). See {@link NGridConfig#priorityTopics()}.
         *
         * @param priorityTopics topics in precedence order, e.g. {@code List.of("map:ngrrd.catalog")}
         * @return this builder
         */
        public Builder priorityTopics(java.util.List<String> priorityTopics) {
            this.priorityTopics = priorityTopics == null ? java.util.List.of() : java.util.List.copyOf(priorityTopics);
            return this;
        }

        /**
         * Sets the upper bound on a handback once the incumbent freezes production (issue tems#9, D11).
         *
         * @param duration the maximum handover duration (must be positive)
         * @return this builder
         */
        public Builder handoverMaxDuration(Duration duration) {
            Objects.requireNonNull(duration, "handoverMaxDuration");
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("handoverMaxDuration must be positive");
            }
            this.handoverMaxDuration = duration;
            return this;
        }

        /**
         * Sets the candidate-side snapshot-install timeout for a handback (issue tems#9, D11).
         *
         * @param duration the snapshot timeout (must be positive)
         * @return this builder
         */
        public Builder handoverSnapshotTimeout(Duration duration) {
            Objects.requireNonNull(duration, "handoverSnapshotTimeout");
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("handoverSnapshotTimeout must be positive");
            }
            this.handoverSnapshotTimeout = duration;
            return this;
        }

        /**
         * Sets the candidate-side wait for a {@code HANDBACK_GRANT} before retrying (issue tems#9, D11).
         *
         * @param duration the request timeout (must be positive)
         * @return this builder
         */
        public Builder handoverRequestTimeout(Duration duration) {
            Objects.requireNonNull(duration, "handoverRequestTimeout");
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("handoverRequestTimeout must be positive");
            }
            this.handoverRequestTimeout = duration;
            return this;
        }

        /**
         * Sets the cooldown after an aborted/timed-out handback before another attempt (issue tems#9, D11).
         * Since 8.16.0 it doubles with each consecutive handback to the same candidate that misses its deadline, up to
         * 1 hour (a longer cooldown is kept as configured).
         *
         * @param cooldown the cooldown (must not be negative)
         * @return this builder
         */
        public Builder handoverCooldown(Duration cooldown) {
            Objects.requireNonNull(cooldown, "handoverCooldown");
            if (cooldown.isNegative()) {
                throw new IllegalArgumentException("handoverCooldown must not be negative");
            }
            this.handoverCooldown = cooldown;
            return this;
        }

        /**
         * Sets the forced-sync interval used when {@link RelayDurability#GROUP_COMMIT} is active.
         *
         * @param interval the group-commit interval (must be positive)
         * @return this builder
         */
        public Builder relayGroupCommitInterval(Duration interval) {
            Objects.requireNonNull(interval, "relayGroupCommitInterval");
            if (interval.isNegative() || interval.isZero()) {
                throw new IllegalArgumentException("relayGroupCommitInterval must be positive");
            }
            this.relayGroupCommitInterval = interval;
            return this;
        }

        /**
         * Sets the write-time TTL for the follower relay-log (the MySQL relay-log expiry analog).
         * Relay entries older than this are discarded at peek/poll time even if not yet applied; a
         * follower lagging beyond it falls into the snapshot bootstrap path. When unset (or
         * {@link Duration#ZERO}), the TTL is disabled.
         *
         * @param ttl the relay write-time TTL ({@link Duration#ZERO} disables; must not be negative)
         * @return this builder
         */
        public Builder relayExpireAfterWrite(Duration ttl) {
            Objects.requireNonNull(ttl, "relayExpireAfterWrite");
            if (ttl.isNegative()) {
                throw new IllegalArgumentException("relayExpireAfterWrite must not be negative");
            }
            this.relayExpireAfterWrite = ttl;
            return this;
        }

        public Builder rttProbeInterval(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative()) {
                throw new IllegalArgumentException("interval must be >= 0");
            }
            this.rttProbeInterval = interval;
            return this;
        }

        /**
         * Sets the interval of the virtual-thread scheduler latency probe ({@code NGRID_VT_STALL}).
         *
         * @param interval the probe interval ({@link Duration#ZERO} disables; must not be negative)
         * @return this builder
         */
        public Builder virtualThreadStallProbeInterval(Duration interval) {
            Objects.requireNonNull(interval, "virtualThreadStallProbeInterval");
            if (interval.isNegative()) {
                throw new IllegalArgumentException("virtualThreadStallProbeInterval must not be negative");
            }
            this.virtualThreadStallProbeInterval = interval;
            return this;
        }

        /**
         * Sets the virtual-thread start latency from which the probe logs {@code NGRID_VT_STALL}.
         *
         * @param threshold the stall threshold (must be positive)
         * @return this builder
         */
        public Builder virtualThreadStallThreshold(Duration threshold) {
            Objects.requireNonNull(threshold, "virtualThreadStallThreshold");
            if (threshold.isNegative() || threshold.isZero()) {
                throw new IllegalArgumentException("virtualThreadStallThreshold must be positive");
            }
            this.virtualThreadStallThreshold = threshold;
            return this;
        }

        /**
         * Enables or disables the dashboard YAML reporter.
         * Defaults to {@code true} for {@link DeploymentProfile#PRODUCTION},
         * {@code false} for other profiles.
         *
         * @param enabled whether dashboard reporting is enabled
         * @return this builder
         * @since 3.3.0
         */
        public Builder dashboardEnabled(boolean enabled) {
            this.dashboardEnabled = enabled;
            return this;
        }

        public Builder heartbeatInterval(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative() || interval.isZero()) {
                throw new IllegalArgumentException("interval must be positive");
            }
            this.heartbeatInterval = interval;
            return this;
        }

        /**
         * Sets the leader lease timeout. A leader that has not received
         * acknowledgment from followers within this duration will step down.
         * If not set, defaults to {@code 3 × heartbeatTimeout}.
         */
        public Builder leaseTimeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("timeout must be positive");
            }
            this.leaseTimeout = timeout;
            return this;
        }

        /**
         * Enables pair-mode (active/standby of two nodes): leadership requires only
         * {@link #minClusterSize(int)} active members, so a node that loses its peer still leads.
         * Combine with {@code minClusterSize(1)} for a two-node pair. Defaults to {@code false}.
         *
         * @param pairMode {@code true} to enable pair-mode
         * @return this builder
         */
        public Builder pairMode(boolean pairMode) {
            this.pairMode = pairMode;
            return this;
        }

        /**
         * Sets an explicit minimum cluster size for leadership (overrides the quorum-derived default).
         * In pair-mode set this to {@code 1} so a solo node leads.
         *
         * @param minClusterSize minimum active members for leadership ({@code >= 1})
         * @return this builder
         */
        public Builder minClusterSize(int minClusterSize) {
            if (minClusterSize < 1) {
                throw new IllegalArgumentException("minClusterSize must be >= 1");
            }
            this.minClusterSize = minClusterSize;
            return this;
        }

        /**
         * Sets the boot-discovery window during which a freshly started node defers self-election while
         * it discovers peers and their replication watermarks (sync-before-reclaim). A returning
         * higher-affinity node uses this window to learn the incumbent's state before deciding whether to
         * reclaim. {@code ZERO}/unset disables the deferral (legacy immediate election).
         *
         * @param bootDiscoveryWindow the deferral window
         * @return this builder
         */
        public Builder bootDiscoveryWindow(Duration bootDiscoveryWindow) {
            this.bootDiscoveryWindow = bootDiscoveryWindow;
            return this;
        }

        public Builder leaderReelectionEnabled(boolean enabled) {
            this.leaderReelectionEnabled = enabled;
            return this;
        }

        public Builder leaderReelectionInterval(Duration interval) {
            Objects.requireNonNull(interval, "interval");
            if (interval.isNegative() || interval.isZero()) {
                throw new IllegalArgumentException("interval must be positive");
            }
            this.leaderReelectionInterval = interval;
            return this;
        }

        public Builder leaderReelectionCooldown(Duration cooldown) {
            Objects.requireNonNull(cooldown, "cooldown");
            if (cooldown.isNegative()) {
                throw new IllegalArgumentException("cooldown must be >= 0");
            }
            this.leaderReelectionCooldown = cooldown;
            return this;
        }

        public Builder leaderReelectionSuggestionTtl(Duration ttl) {
            Objects.requireNonNull(ttl, "ttl");
            if (ttl.isNegative() || ttl.isZero()) {
                throw new IllegalArgumentException("ttl must be positive");
            }
            this.leaderReelectionSuggestionTtl = ttl;
            return this;
        }

        public Builder leaderReelectionMinDelta(double minDelta) {
            if (minDelta < 0.0) {
                throw new IllegalArgumentException("minDelta must be >= 0");
            }
            this.leaderReelectionMinDelta = minDelta;
            return this;
        }

        /**
         * Sets the queu directory (legacy API).
         * 
         * @deprecated Use {@link #dataDirectory(Path)} instead
         */
        @Deprecated
        public Builder queueDirectory(Path directory) {
            this.queueDirectory = Objects.requireNonNull(directory, "directory");
            return this;
        }

        /**
         * Sets the queue name (legacy API).
         * 
         * @deprecated Use {@link #addQueue(QueueConfig)} instead
         */
        @Deprecated
        public Builder queueName(String name) {
            this.queueName = Objects.requireNonNull(name, "name");
            return this;
        }

        /**
         * Options applied to the underlying {@link NQueue} instance. The grid layer
         * will
         * always disable short-circuiting to preserve ordering and disk-first
         * semantics.
         */
        public Builder queueOptions(NQueue.Options options) {
            this.queueOptions = Objects.requireNonNull(options, "options");
            return this;
        }

        public Builder mapDirectory(Path directory) {
            this.mapDirectory = Objects.requireNonNull(directory, "directory");
            return this;
        }

        public Builder mapName(String name) {
            this.mapName = Objects.requireNonNull(name, "name");
            return this;
        }

        public Builder mapPersistenceMode(NMapPersistenceMode mode) {
            this.mapPersistenceMode = Objects.requireNonNull(mode, "mode");
            return this;
        }

        /**
         * Sets the global default for leader-local by-reference mode. Maps that do
         * not override it via {@link MapConfig.Builder#leaderLocalByReference(boolean)}
         * inherit this value. Internal maps are never affected.
         *
         * @param leaderLocalByReference the global default
         * @return this builder
         */
        public Builder mapLeaderLocalByReference(boolean leaderLocalByReference) {
            this.mapLeaderLocalByReference = leaderLocalByReference;
            return this;
        }

        public NGridConfig build() {
            // Backward compatibility: convert legacy config to new format
            if (queueDirectory != null && dataDirectory == null) {
                dataDirectory = queueDirectory;
            }

            if (queues.isEmpty() && queueDirectory != null) {
                // Legacy mode: create a single queue from queueName
                QueueConfig.Builder queueBuilder = QueueConfig.builder(queueName);
                if (queueOptions != null) {
                    queueBuilder.nqueueOptions(queueOptions);
                }
                queues.add(queueBuilder.build());
            }

            if (dataDirectory == null) {
                throw new IllegalStateException(
                        "Data directory must be specified (use dataDirectory() or legacy queueDirectory())");
            }

            // ── Production guardrails ──
            if (deploymentProfile == DeploymentProfile.PRODUCTION) {
                validateProductionConfig();
            }

            return new NGridConfig(this);
        }

        private void validateProductionConfig() {
            int effectiveFactor = replicationFactor != null ? replicationFactor : replicationQuorum;

            if (!strictConsistency) {
                throw new IllegalArgumentException(
                        "[PRODUCTION] strictConsistency must be true. "
                                + "Relaxed consistency is not allowed in production profile. "
                                + "Set strictConsistency(true) or use DeploymentProfile.STAGING.");
            }

            if (effectiveFactor < 2) {
                throw new IllegalArgumentException(
                        "[PRODUCTION] replicationFactor must be >= 2 (current: " + effectiveFactor + "). "
                                + "Single-replica deployment is not safe for production.");
            }

            for (MapConfig map : configuredMaps) {
                if (map.persistenceMode() == NMapPersistenceMode.DISABLED) {
                    throw new IllegalArgumentException(
                            "[PRODUCTION] Map '" + map.name() + "' has persistence DISABLED. "
                                    + "All maps must be persisted in production profile. "
                                    + "Set persistence to ASYNC_WITH_FSYNC or SYNC.");
                }
            }

            // Binlog (ResendLog) retention guardrails: only sanity floors when the operator opts in,
            // never mandatory (the resendLogMaxEntries count backstop already bounds disk growth).
            if (resendLogSegmentMaxBytes != null && resendLogSegmentMaxBytes > 0
                    && resendLogSegmentMaxBytes < 1_048_576L) {
                throw new IllegalArgumentException(
                        "[PRODUCTION] resendLogSegmentMaxBytes must be >= 1MB (current: "
                                + resendLogSegmentMaxBytes + "). A tiny per-segment byte cap would roll "
                                + "pathologically many micro-segments. Raise it or use DeploymentProfile.STAGING.");
            }

            if (resendLogMaxSegments != null && resendLogMaxSegments > 0 && resendLogMaxSegments < 2) {
                throw new IllegalArgumentException(
                        "[PRODUCTION] resendLogMaxSegments must be >= 2 (current: " + resendLogMaxSegments
                                + "). The binlog needs at least the active segment plus one history "
                                + "segment to serve resend/stream. Raise it or use DeploymentProfile.STAGING.");
            }
        }
    }
}
