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

package dev.nishisan.utils.ngrid.replication;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for the replication manager.
 */
public final class ReplicationConfig {
    private final int quorum;
    private final Duration operationTimeout;
    private final Duration retryInterval;
    private final boolean strictConsistency;
    private final Path dataDirectory;
    private final int resendGapThreshold;
    private final Duration resendTimeout;
    private final int replicationLogRetention;
    private final Duration replicationLogRetentionTime;
    private final int appliedSetMaxSize;
    private final int operationLogMaxSize;
    private final boolean leaderLocalApply;
    private final FollowerIngestMode followerIngestMode;
    private final RelayDurability relayDurability;
    private final Duration relayGroupCommitInterval;
    private final Duration relayExpireAfterWrite;
    private final boolean persistentResendLog;
    private final int resendLogSegmentMaxEntries;
    private final Duration resendLogSegmentMaxAge;
    private final long resendLogSegmentMaxBytes;
    private final long resendLogMaxEntries;
    private final int resendLogMaxSegments;
    private final int resendLogReadBatchMax;
    private final int relayApplyBatchSize;
    private final boolean leaderPauseOnJoin;
    private final Duration joinQuiesceMaxDuration;
    private final Duration followerProgressInterval;
    private final Duration joinPeerDiscoveryWindow;
    private final long joinSyncLagThreshold;
    private final boolean leaderPauseOnReclaim;
    private final long reclaimQuiesceThreshold;
    private final Duration reclaimQuiesceMaxDuration;
    private final Duration reclaimQuiesceCooldown;
    private final int relayStreamFetchBatch;
    private final Duration relayStreamPollInterval;
    private final Duration relayStreamFetchTimeout;
    private final int relayMaxBacklog;
    private final boolean affinityHandbackMode;
    private final Duration handoverMaxDuration;
    private final Duration handoverSnapshotTimeout;
    private final Duration handoverRequestTimeout;
    private final Duration handoverCooldown;
    private final java.util.List<String> priorityTopics;

    private ReplicationConfig(int quorum, Duration operationTimeout, Duration retryInterval, boolean strictConsistency,
            Path dataDirectory, int resendGapThreshold, Duration resendTimeout, int replicationLogRetention,
            Duration replicationLogRetentionTime, int appliedSetMaxSize, int operationLogMaxSize,
            boolean leaderLocalApply, FollowerIngestMode followerIngestMode, RelayDurability relayDurability,
            Duration relayGroupCommitInterval, Duration relayExpireAfterWrite, boolean persistentResendLog,
            int resendLogSegmentMaxEntries,
            Duration resendLogSegmentMaxAge, long resendLogSegmentMaxBytes, long resendLogMaxEntries,
            int resendLogMaxSegments, int resendLogReadBatchMax,
            int relayApplyBatchSize, boolean leaderPauseOnJoin, Duration joinQuiesceMaxDuration,
            Duration followerProgressInterval, Duration joinPeerDiscoveryWindow, long joinSyncLagThreshold,
            boolean leaderPauseOnReclaim, long reclaimQuiesceThreshold, Duration reclaimQuiesceMaxDuration,
            Duration reclaimQuiesceCooldown,
            int relayStreamFetchBatch, Duration relayStreamPollInterval, Duration relayStreamFetchTimeout,
            int relayMaxBacklog,
            boolean affinityHandbackMode, Duration handoverMaxDuration, Duration handoverSnapshotTimeout,
            Duration handoverRequestTimeout, Duration handoverCooldown, java.util.List<String> priorityTopics) {
        this.quorum = quorum;
        this.operationTimeout = Objects.requireNonNull(operationTimeout, "operationTimeout");
        this.retryInterval = Objects.requireNonNull(retryInterval, "retryInterval");
        this.strictConsistency = strictConsistency;
        this.dataDirectory = Objects.requireNonNull(dataDirectory, "dataDirectory");
        this.resendGapThreshold = resendGapThreshold;
        this.resendTimeout = Objects.requireNonNull(resendTimeout, "resendTimeout");
        this.replicationLogRetention = replicationLogRetention;
        this.replicationLogRetentionTime = Objects.requireNonNull(replicationLogRetentionTime,
                "replicationLogRetentionTime");
        this.appliedSetMaxSize = appliedSetMaxSize;
        this.operationLogMaxSize = operationLogMaxSize;
        this.leaderLocalApply = leaderLocalApply;
        this.followerIngestMode = Objects.requireNonNull(followerIngestMode, "followerIngestMode");
        this.relayDurability = Objects.requireNonNull(relayDurability, "relayDurability");
        this.relayGroupCommitInterval = Objects.requireNonNull(relayGroupCommitInterval, "relayGroupCommitInterval");
        this.relayExpireAfterWrite = Objects.requireNonNull(relayExpireAfterWrite, "relayExpireAfterWrite");
        this.persistentResendLog = persistentResendLog;
        this.resendLogSegmentMaxEntries = resendLogSegmentMaxEntries;
        this.resendLogSegmentMaxAge = Objects.requireNonNull(resendLogSegmentMaxAge, "resendLogSegmentMaxAge");
        this.resendLogSegmentMaxBytes = resendLogSegmentMaxBytes;
        this.resendLogMaxEntries = resendLogMaxEntries;
        this.resendLogMaxSegments = resendLogMaxSegments;
        this.resendLogReadBatchMax = resendLogReadBatchMax;
        this.relayApplyBatchSize = relayApplyBatchSize;
        this.leaderPauseOnJoin = leaderPauseOnJoin;
        this.joinQuiesceMaxDuration = Objects.requireNonNull(joinQuiesceMaxDuration, "joinQuiesceMaxDuration");
        this.followerProgressInterval = Objects.requireNonNull(followerProgressInterval, "followerProgressInterval");
        this.joinPeerDiscoveryWindow = Objects.requireNonNull(joinPeerDiscoveryWindow, "joinPeerDiscoveryWindow");
        this.joinSyncLagThreshold = joinSyncLagThreshold;
        this.leaderPauseOnReclaim = leaderPauseOnReclaim;
        this.reclaimQuiesceThreshold = reclaimQuiesceThreshold;
        this.reclaimQuiesceMaxDuration = Objects.requireNonNull(reclaimQuiesceMaxDuration, "reclaimQuiesceMaxDuration");
        this.reclaimQuiesceCooldown = Objects.requireNonNull(reclaimQuiesceCooldown, "reclaimQuiesceCooldown");
        this.relayStreamFetchBatch = relayStreamFetchBatch;
        this.relayStreamPollInterval = Objects.requireNonNull(relayStreamPollInterval, "relayStreamPollInterval");
        this.relayStreamFetchTimeout = Objects.requireNonNull(relayStreamFetchTimeout, "relayStreamFetchTimeout");
        this.relayMaxBacklog = relayMaxBacklog;
        this.affinityHandbackMode = affinityHandbackMode;
        this.handoverMaxDuration = Objects.requireNonNull(handoverMaxDuration, "handoverMaxDuration");
        this.handoverSnapshotTimeout = Objects.requireNonNull(handoverSnapshotTimeout, "handoverSnapshotTimeout");
        this.handoverRequestTimeout = Objects.requireNonNull(handoverRequestTimeout, "handoverRequestTimeout");
        this.handoverCooldown = Objects.requireNonNull(handoverCooldown, "handoverCooldown");
        this.priorityTopics = priorityTopics == null ? java.util.List.of() : java.util.List.copyOf(priorityTopics);
    }

    /**
     * Creates a configuration with the given replication quorum and the defaults.
     *
     * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
     * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
     * asynchronous.
     *
     * @param quorum the replication quorum (must be &gt;= 1)
     * @return the configuration
     */
    public static ReplicationConfig of(int quorum) {
        return builder(quorum).build();
    }

    /**
     * Creates a configuration with the given replication quorum and operation timeout.
     *
     * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
     * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
     * asynchronous.
     *
     * @param quorum           the replication quorum (must be &gt;= 1)
     * @param operationTimeout the replication operation timeout
     * @return the configuration
     */
    public static ReplicationConfig of(int quorum, Duration operationTimeout) {
        return builder(quorum)
                .operationTimeout(operationTimeout)
                .build();
    }

    /**
     * Starts a builder with the given replication quorum.
     *
     * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
     * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
     * asynchronous.
     *
     * @param quorum the replication quorum (must be &gt;= 1)
     * @return the builder
     */
    public static Builder builder(int quorum) {
        return new Builder(quorum);
    }

    /**
     * Returns the configured replication quorum.
     *
     * <p>Accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only follower ingest
     * mode, a write is confirmed once applied to the leader's durable op-log, and replication to followers is
     * asynchronous.
     *
     * @return the configured quorum
     */
    public int quorum() {
        return quorum;
    }

    public Duration operationTimeout() {
        return operationTimeout;
    }

    public Duration retryInterval() {
        return retryInterval;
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

    public Path dataDirectory() {
        return dataDirectory;
    }

    public int resendGapThreshold() {
        return resendGapThreshold;
    }

    public Duration resendTimeout() {
        return resendTimeout;
    }

    public int replicationLogRetention() {
        return replicationLogRetention;
    }

    /**
     * Temporal retention window for the leader-side resend log (op-log). Entries older than this
     * duration are evicted from {@code replicationLogBySequence}, complementing the count-based
     * {@link #replicationLogRetention()} cap — whichever limit is reached first evicts (count bounds
     * memory; time bounds the backlog window). A follower that requests deltas beyond the expired
     * window falls into the existing gap-detection → snapshot fallback path, never silent divergence.
     *
     * <p>{@link Duration#ZERO} (the default) disables temporal eviction, preserving the previous
     * count-only behavior.</p>
     *
     * @return the temporal retention window, or {@link Duration#ZERO} when disabled
     */
    public Duration replicationLogRetentionTime() {
        return replicationLogRetentionTime;
    }

    /**
     * Maximum number of entries to keep in the dedup guard ({@code applied} set).
     * Oldest entries are evicted FIFO when the limit is reached.
     *
     * @return the cap for the applied-operations set
     */
    public int appliedSetMaxSize() {
        return appliedSetMaxSize;
    }

    /**
     * Maximum number of entries to keep in the operation audit log.
     * Committed entries are periodically trimmed when the limit is reached.
     *
     * @return the cap for the operation log map
     */
    public int operationLogMaxSize() {
        return operationLogMaxSize;
    }

    /**
     * Whether the leader applies committed operations to its OWN local state via the registered
     * {@link ReplicationHandler}. Defaults to {@code true} (correct for backends where the leader is
     * the source of truth, e.g. DistributedMap).
     *
     * <p>Set to {@code false} when an external engine already owns the authoritative state and only
     * uses the op-log to ship deltas to followers (e.g. Cardinal's correlation engine). In that mode
     * the leader-local apply would be redundant work that builds an unbounded backlog at scale; the
     * manager instead commits and indexes each operation synchronously when quorum is met, so every
     * sent operation is immediately resendable to a catching-up follower.</p>
     *
     * @return {@code true} to apply on the leader, {@code false} to skip the redundant apply
     */
    public boolean leaderLocalApply() {
        return leaderLocalApply;
    }

    /**
     * How this node, when acting as a follower, ingests replicated operations. Since 5.0.0 the only
     * mode is {@link FollowerIngestMode#RELAY_STREAM} (the default): the follower PULLS the leader's
     * durable op-log as a sequential stream from a durable cursor, persists each contiguous run in
     * order, and applies it from a separate consumer at its own pace.
     *
     * @return the follower ingest mode (never {@code null})
     */
    public FollowerIngestMode followerIngestMode() {
        return followerIngestMode;
    }

    /**
     * Durability policy for the follower relay-log tail (#124), analogous to MySQL's
     * {@code sync_relay_log}. Defaults to {@link RelayDurability#OS_MANAGED}.
     *
     * @return the relay durability policy (never {@code null})
     */
    public RelayDurability relayDurability() {
        return relayDurability;
    }

    /**
     * Interval between forced syncs of the relay when {@link RelayDurability#GROUP_COMMIT}
     * is active. Ignored for the other policies.
     *
     * @return the group-commit interval (never {@code null})
     */
    public Duration relayGroupCommitInterval() {
        return relayGroupCommitInterval;
    }

    /**
     * Optional write-time TTL for the follower relay-log — the MySQL relay-log expiry analog.
     * Relay entries older than this are discarded at peek/poll time <b>even if not yet applied</b>;
     * a follower that lags beyond it falls into the snapshot bootstrap path. Unlike the
     * consumer-clamped time retention, this is an opt-in hard bound. {@link Duration#ZERO} (default)
     * disables it.
     *
     * @return the relay write-time TTL ({@link Duration#ZERO} when disabled, never {@code null})
     */
    public Duration relayExpireAfterWrite() {
        return relayExpireAfterWrite;
    }

    /**
     * Whether the leader-side resend op-log is backed by a durable, segmented on-disk store (#127)
     * in addition to the in-heap hot cache. Defaults to {@code false} (heap-only, the previous
     * behavior). When {@code true}, the heap cache holds only the freshest window (bounded by
     * {@link #replicationLogRetention()}) and the deep, time-governed backlog window
     * ({@link #replicationLogRetentionTime()}) lives on disk — so a large window costs disk, not
     * heap, eliminating the count-vs-time eviction that collapsed the window under load.
     *
     * @return {@code true} to enable the disk-backed resend op-log
     */
    public boolean persistentResendLog() {
        return persistentResendLog;
    }

    /**
     * Maximum number of entries per on-disk resend-log segment before a new segment is rolled.
     * Retention drops whole sealed segments, so this also sets the granularity of eviction.
     *
     * @return the per-segment entry cap
     */
    public int resendLogSegmentMaxEntries() {
        return resendLogSegmentMaxEntries;
    }

    /**
     * Maximum age of an on-disk resend-log segment before a new one is rolled, bounding how long an
     * entry waits before its segment can age out of the temporal window. {@link Duration#ZERO}
     * disables age-based rolling (count-based rolling still applies).
     *
     * @return the per-segment max age
     */
    public Duration resendLogSegmentMaxAge() {
        return resendLogSegmentMaxAge;
    }

    /**
     * Maximum size in bytes of an on-disk resend-log segment before a new one is rolled — the
     * MySQL {@code max_binlog_size} analog. A roll happens on whichever per-segment bound is hit
     * first (entries, age, or bytes); a single record is never split, so a segment may exceed this
     * by at most one record. {@code 0} disables byte-based rolling (entry/age rolling still applies).
     *
     * @return the per-segment byte cap, or {@code 0} when disabled
     */
    public long resendLogSegmentMaxBytes() {
        return resendLogSegmentMaxBytes;
    }

    /**
     * Hard count backstop for the on-disk resend op-log across all segments of a topic, guarding
     * against unbounded disk growth. The temporal window ({@link #replicationLogRetentionTime()}) is
     * the intended governor; this is a safety cap.
     *
     * @return the disk-side entry cap per topic
     */
    public long resendLogMaxEntries() {
        return resendLogMaxEntries;
    }

    /**
     * Maximum number of segment files retained per topic — the MySQL "keep N binlog files" model
     * (each segment being one binlog "index"). When the count would exceed this, the oldest sealed
     * segment is dropped whole; the active (tail) segment is never dropped. Combine with
     * {@link #resendLogSegmentMaxBytes()} to express "N files of X bytes" or with
     * {@link #resendLogSegmentMaxEntries()} for "N files of X ops". {@code 0} disables the cap
     * (count/time retention still applies).
     *
     * @return the retained segment-count cap per topic, or {@code 0} when disabled
     */
    public int resendLogMaxSegments() {
        return resendLogMaxSegments;
    }

    /**
     * Maximum number of sequences served from the disk resend op-log in a single resend response,
     * bounding one read. Larger gaps fall into the snapshot-fallback path.
     *
     * @return the per-response read cap
     */
    public int resendLogReadBatchMax() {
        return resendLogReadBatchMax;
    }

    /**
     * Maximum number of relay-log entries a follower's apply consumer drains per batch (#128). The
     * consumer stays single-threaded and applies in strict sequence order; batching amortizes the
     * per-operation lock/flush/peek-poll overhead across the batch, raising apply throughput above
     * the leader's production without any ordering or fencing risk.
     *
     * @return the relay apply batch size
     */
    public int relayApplyBatchSize() {
        return relayApplyBatchSize;
    }

    /**
     * Maximum number of op-log entries the follower pulls per {@code RELAY_STREAM_FETCH} in
     * RELAY_STREAM mode (the leader also clamps to {@link #resendLogReadBatchMax()}). Defaults to 512.
     *
     * @return the relay-stream fetch batch size
     */
    public int relayStreamFetchBatch() {
        return relayStreamFetchBatch;
    }

    /**
     * How long a caught-up follower waits before re-polling the leader with a fetch in RELAY_STREAM
     * mode (lightweight long-poll). Defaults to 50ms.
     *
     * @return the relay-stream poll interval
     */
    public Duration relayStreamPollInterval() {
        return relayStreamPollInterval;
    }

    /**
     * How long the follower waits for a {@code RELAY_STREAM_BATCH} before re-issuing the fetch from
     * its durable cursor (idempotent retry) in RELAY_STREAM mode. Defaults to 2s.
     *
     * @return the relay-stream fetch timeout
     */
    public Duration relayStreamFetchTimeout() {
        return relayStreamFetchTimeout;
    }

    /**
     * Flow-control cap: the follower pauses fetching once its relay backlog (persisted-but-not-yet-
     * applied entries) reaches this size, resuming when the apply loop drains below it. Bounds the
     * follower's relay growth when apply lags the stream. Defaults to 200_000.
     *
     * @return the relay backlog flow-control cap
     */
    public int relayMaxBacklog() {
        return relayMaxBacklog;
    }

    /**
     * Enables the orchestrated automatic affinity handback (issue tems#9, D11): when the
     * highest-affinity node returns to a cluster that already has a healthy leader, it does NOT
     * reclaim via the watermark gates (which a lineage-blind counter offset can defeat — the
     * permanent {@code applied} skew that makes {@link #reclaimQuiesceThreshold()} unreachable).
     * Instead it requests a stop-the-world handover: the incumbent freezes production, the candidate
     * installs a full snapshot and cuts over (SET — lineage offset zeroed), then asserts leadership
     * and the incumbent demotes cleanly. The genuine-failover election (leader died) is unchanged.
     * Defaults to {@code false} (opt-in; the lib stays on the legacy reclaim path).
     *
     * @return {@code true} when orchestrated affinity handback is enabled
     */
    public boolean affinityHandbackMode() {
        return affinityHandbackMode;
    }

    /**
     * Topics that take precedence, in order, when two nodes' per-topic frontier vectors are
     * INCOMPARABLE with the same total (issue #178): the first listed topic on which they differ
     * decides which lineage survives a failover. Topics not listed follow by name. Must be identical
     * on every node. Defaults to empty (name order only).
     *
     * @return the topic priority list (never null)
     */
    public java.util.List<String> priorityTopics() {
        return priorityTopics;
    }

    /**
     * Upper bound on a handback once the incumbent enters PREP (issue tems#9, D11): if the candidate
     * does not complete the snapshot install + cutover within this window, the incumbent aborts,
     * un-freezes production and retains leadership (availability first; no demotion → no dual-leader).
     * Sized for a multi-GB snapshot transfer + deserialization. Defaults to 120s.
     *
     * @return the maximum handover duration
     */
    public Duration handoverMaxDuration() {
        return handoverMaxDuration;
    }

    /**
     * How long the candidate waits for snapshot progress during a handback before giving up the
     * attempt (issue tems#9, D11). Defaults to 120s.
     *
     * @return the handover snapshot timeout
     */
    public Duration handoverSnapshotTimeout() {
        return handoverSnapshotTimeout;
    }

    /**
     * How long the candidate waits for a {@code HANDBACK_GRANT} after sending a request before
     * abandoning the attempt and retrying later (issue tems#9, D11). Defaults to 30s.
     *
     * @return the handover request timeout
     */
    public Duration handoverRequestTimeout() {
        return handoverRequestTimeout;
    }

    /**
     * Cooldown after an aborted/timed-out handback before another attempt may engage (issue tems#9,
     * D11) — prevents a pause loop against a candidate that cannot complete. Defaults to 60s. Since 8.16.0 it
     * doubles with each consecutive handback to the same candidate that misses its deadline, up to 1 hour.
     *
     * @return the handover re-engagement cooldown
     */
    public Duration handoverCooldown() {
        return handoverCooldown;
    }

    /**
     * Whether the leader pauses production while a not-caught-up follower joins (#129), generalizing
     * the failover drain-gate to the join path so convergence is deterministic (no firehose during
     * bootstrap). Bounded by {@link #joinQuiesceMaxDuration()} and released on the follower catching
     * up or disconnecting. Defaults to {@code false} (opt-in; preserves current write availability).
     *
     * @return {@code true} when leader-pause-on-join is enabled
     */
    public boolean leaderPauseOnJoin() {
        return leaderPauseOnJoin;
    }

    /**
     * Hard cap on how long the leader pauses production for a joining follower (#129), so a follower
     * that dies mid-join cannot freeze the leader. Defaults to 10s.
     *
     * @return the maximum join-quiesce duration
     */
    public Duration joinQuiesceMaxDuration() {
        return joinQuiesceMaxDuration;
    }

    /**
     * How often a follower reports its apply progress to the leader (#129), driving the
     * leader-pause-on-join release. Defaults to 500ms.
     *
     * @return the follower progress-report interval
     */
    public Duration followerProgressInterval() {
        return followerProgressInterval;
    }

    /**
     * Grace window after start during which a node that self-elects leader alone (pair mode) is not
     * treated as a ready, caught-up leader (#129) — preventing a transient boot self-election from
     * marking empty state as synced. Defaults to 2s.
     *
     * @return the peer-discovery grace window
     */
    public Duration joinPeerDiscoveryWindow() {
        return joinPeerDiscoveryWindow;
    }

    /**
     * How close (in sequences) a joining follower must be to the leader's current sequence to count as
     * caught up and release the leader-pause-on-join gate (#129). Defaults to 0 (fully caught up).
     *
     * @return the join-sync lag threshold
     */
    public long joinSyncLagThreshold() {
        return joinSyncLagThreshold;
    }

    /**
     * Enables the quiesce-assisted reclaim — "leader pause on reclaim" (issue tems#9, D10b): when a
     * HIGHER-affinity candidate approaches the leader's watermark (within
     * {@link #reclaimQuiesceThreshold()}), the incumbent pauses production so the candidate can pair
     * up exactly and the affinity handoff completes coordinately. Without it, under continuous
     * production the in-flight delta never zeroes and the strict step-down gate retains leadership
     * forever. Bounded by {@link #reclaimQuiesceMaxDuration()}; re-engagement after an aborted
     * attempt is suppressed for {@link #reclaimQuiesceCooldown()}. Defaults to {@code false}
     * (opt-in, like {@link #leaderPauseOnJoin()}).
     *
     * @return {@code true} when the leader pauses production for an approaching reclaim candidate
     */
    public boolean leaderPauseOnReclaim() {
        return leaderPauseOnReclaim;
    }

    /**
     * How close (in sequences) a higher-affinity candidate must be to the leader's watermark for the
     * reclaim-quiesce to engage (issue tems#9, D10b). The pause covers only this final stretch —
     * never the full catch-up. Defaults to 1024.
     *
     * @return the reclaim-quiesce approach threshold in sequences
     */
    public long reclaimQuiesceThreshold() {
        return reclaimQuiesceThreshold;
    }

    /**
     * Upper bound for a reclaim-quiesce pause (issue tems#9, D10b): if the candidate does not pair
     * up in time, the leader resumes production and retains leadership (availability first).
     * Defaults to 5s.
     *
     * @return the maximum reclaim-quiesce duration
     */
    public Duration reclaimQuiesceMaxDuration() {
        return reclaimQuiesceMaxDuration;
    }

    /**
     * Cooldown after an aborted reclaim-quiesce (timeout / candidate left) before another attempt
     * may engage (issue tems#9, D10b) — prevents a periodic pause loop against a candidate that
     * cannot keep up. Defaults to 60s.
     *
     * @return the reclaim-quiesce re-engagement cooldown
     */
    public Duration reclaimQuiesceCooldown() {
        return reclaimQuiesceCooldown;
    }

    public static final class Builder {
        private final int quorum;
        private Duration operationTimeout = Duration.ofSeconds(30);
        private Duration retryInterval = Duration.ofSeconds(1);
        private boolean strictConsistency = true;
        private Path dataDirectory;
        private int resendGapThreshold = 50;
        private Duration resendTimeout = Duration.ofSeconds(2);
        private int replicationLogRetention = 1000;
        private Duration replicationLogRetentionTime = Duration.ZERO;
        private int appliedSetMaxSize = 5000;
        private int operationLogMaxSize = 2000;
        private boolean leaderLocalApply = true;
        private FollowerIngestMode followerIngestMode = FollowerIngestMode.RELAY_STREAM;
        private RelayDurability relayDurability = RelayDurability.OS_MANAGED;
        private Duration relayGroupCommitInterval = Duration.ofSeconds(1);
        private Duration relayExpireAfterWrite = Duration.ZERO;
        private boolean persistentResendLog = false;
        private int resendLogSegmentMaxEntries = 65_536;
        private Duration resendLogSegmentMaxAge = Duration.ofMinutes(5);
        private long resendLogSegmentMaxBytes = 0L;
        private long resendLogMaxEntries = 10_000_000L;
        private int resendLogMaxSegments = 0;
        private int resendLogReadBatchMax = 5_000;
        private int relayApplyBatchSize = 256;
        private boolean leaderPauseOnJoin = false;
        private Duration joinQuiesceMaxDuration = Duration.ofSeconds(10);
        private Duration followerProgressInterval = Duration.ofMillis(500);
        private Duration joinPeerDiscoveryWindow = Duration.ofSeconds(2);
        private long joinSyncLagThreshold = 0L;
        private boolean leaderPauseOnReclaim = false;
        private long reclaimQuiesceThreshold = 1024L;
        private Duration reclaimQuiesceMaxDuration = Duration.ofSeconds(5);
        private Duration reclaimQuiesceCooldown = Duration.ofSeconds(60);
        private int relayStreamFetchBatch = 512;
        private Duration relayStreamPollInterval = Duration.ofMillis(50);
        private Duration relayStreamFetchTimeout = Duration.ofSeconds(2);
        private int relayMaxBacklog = 200_000;
        private boolean affinityHandbackMode = false;
        private java.util.List<String> priorityTopics = java.util.List.of();
        private Duration handoverMaxDuration = Duration.ofSeconds(120);
        private Duration handoverSnapshotTimeout = Duration.ofSeconds(120);
        private Duration handoverRequestTimeout = Duration.ofSeconds(30);
        private Duration handoverCooldown = Duration.ofSeconds(60);

        private Builder(int quorum) {
            if (quorum < 1) {
                throw new IllegalArgumentException("Quorum must be >= 1");
            }
            this.quorum = quorum;
        }

        public Builder operationTimeout(Duration operationTimeout) {
            this.operationTimeout = Objects.requireNonNull(operationTimeout, "operationTimeout");
            return this;
        }

        public Builder retryInterval(Duration retryInterval) {
            Objects.requireNonNull(retryInterval, "retryInterval");
            if (retryInterval.isNegative() || retryInterval.isZero()) {
                throw new IllegalArgumentException("retryInterval must be positive");
            }
            this.retryInterval = retryInterval;
            return this;
        }

        /**
         * Sets strict consistency (default {@code true}).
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

        public Builder dataDirectory(Path dataDirectory) {
            this.dataDirectory = Objects.requireNonNull(dataDirectory, "dataDirectory");
            return this;
        }

        public Builder resendGapThreshold(int threshold) {
            if (threshold < 1) {
                throw new IllegalArgumentException("resendGapThreshold must be >= 1");
            }
            this.resendGapThreshold = threshold;
            return this;
        }

        public Builder resendTimeout(Duration timeout) {
            Objects.requireNonNull(timeout, "resendTimeout");
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("resendTimeout must be positive");
            }
            this.resendTimeout = timeout;
            return this;
        }

        public Builder replicationLogRetention(int retention) {
            if (retention < 1) {
                throw new IllegalArgumentException("replicationLogRetention must be >= 1");
            }
            this.replicationLogRetention = retention;
            return this;
        }

        /**
         * Sets the temporal retention window for the leader-side resend log (op-log). Entries older
         * than {@code retentionTime} are evicted, complementing the count-based
         * {@link #replicationLogRetention(int)} cap (whichever is reached first evicts). Pass
         * {@link Duration#ZERO} to disable temporal eviction (count-only behavior, the default).
         *
         * @param retentionTime the retention window ({@link Duration#ZERO} disables; must not be negative)
         * @return this builder
         */
        public Builder replicationLogRetentionTime(Duration retentionTime) {
            Objects.requireNonNull(retentionTime, "replicationLogRetentionTime");
            if (retentionTime.isNegative()) {
                throw new IllegalArgumentException("replicationLogRetentionTime must not be negative");
            }
            this.replicationLogRetentionTime = retentionTime;
            return this;
        }

        /**
         * Sets the maximum number of entries in the applied-operations dedup set.
         * Oldest UUIDs are evicted FIFO when the limit is exceeded.
         *
         * @param maxSize maximum entries (must be >= 1)
         * @return this builder
         */
        public Builder appliedSetMaxSize(int maxSize) {
            if (maxSize < 1) {
                throw new IllegalArgumentException("appliedSetMaxSize must be >= 1");
            }
            this.appliedSetMaxSize = maxSize;
            return this;
        }

        /**
         * Sets the maximum number of entries in the operation audit log.
         * Committed entries are periodically trimmed when the limit is exceeded.
         *
         * @param maxSize maximum entries (must be >= 1)
         * @return this builder
         */
        public Builder operationLogMaxSize(int maxSize) {
            if (maxSize < 1) {
                throw new IllegalArgumentException("operationLogMaxSize must be >= 1");
            }
            this.operationLogMaxSize = maxSize;
            return this;
        }

        /**
         * Controls whether the leader applies committed operations to its own local state through
         * the registered handler. Leave {@code true} for source-of-truth backends; set {@code false}
         * when an external engine owns the state and the op-log is delta-shipping only.
         *
         * @param leaderLocalApply {@code true} to apply on the leader, {@code false} to skip it
         * @return this builder
         */
        public Builder leaderLocalApply(boolean leaderLocalApply) {
            this.leaderLocalApply = leaderLocalApply;
            return this;
        }

        /**
         * Sets how this node ingests replication when acting as a follower. Since 5.0.0 the only mode
         * is {@link FollowerIngestMode#RELAY_STREAM} (the default): the follower PULLS the leader's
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
         * follower lagging beyond it falls into the snapshot bootstrap path. {@link Duration#ZERO}
         * (default) disables it.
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

        /**
         * Enables the disk-backed resend op-log (#127). See {@link #persistentResendLog()}. Pair with
         * {@link #replicationLogRetentionTime(Duration)} to set the temporal backlog window.
         *
         * @param persistentResendLog {@code true} to back the resend op-log with the on-disk store
         * @return this builder
         */
        public Builder persistentResendLog(boolean persistentResendLog) {
            this.persistentResendLog = persistentResendLog;
            return this;
        }

        /**
         * Sets the per-segment entry cap for the on-disk resend op-log.
         *
         * @param maxEntries entries per segment (must be >= 1)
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
         * Sets the per-segment max age for the on-disk resend op-log. {@link Duration#ZERO} disables
         * age-based segment rolling.
         *
         * @param maxAge the per-segment max age (must not be negative)
         * @return this builder
         */
        public Builder resendLogSegmentMaxAge(Duration maxAge) {
            Objects.requireNonNull(maxAge, "resendLogSegmentMaxAge");
            if (maxAge.isNegative()) {
                throw new IllegalArgumentException("resendLogSegmentMaxAge must not be negative");
            }
            this.resendLogSegmentMaxAge = maxAge;
            return this;
        }

        /**
         * Sets the per-segment byte cap for the on-disk resend op-log — the MySQL
         * {@code max_binlog_size} analog. A roll happens on whichever per-segment bound is hit first
         * (entries, age, or bytes). {@code 0} disables byte-based rolling.
         *
         * @param maxBytes bytes per segment (must be >= 0; 0 disables)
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
         * Sets the hard disk-side count backstop per topic for the on-disk resend op-log.
         *
         * @param maxEntries the disk entry cap (must be >= 1)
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
         * Sets the maximum number of segment files retained per topic — the MySQL "keep N binlog
         * files" model. When exceeded, the oldest sealed segment is dropped whole (the active tail
         * segment is never dropped). Combine with {@link #resendLogSegmentMaxBytes(long)} for
         * "N files of X bytes" or {@link #resendLogSegmentMaxEntries(int)} for "N files of X ops".
         *
         * @param maxSegments the retained segment-count cap (must be >= 0; 0 disables)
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
         * Sets the maximum number of sequences served from the disk resend op-log in one response.
         *
         * @param maxBatch the per-response read cap (must be >= 1)
         * @return this builder
         */
        public Builder resendLogReadBatchMax(int maxBatch) {
            if (maxBatch < 1) {
                throw new IllegalArgumentException("resendLogReadBatchMax must be >= 1");
            }
            this.resendLogReadBatchMax = maxBatch;
            return this;
        }

        /**
         * Sets how many relay-log entries a follower's apply consumer drains per batch (#128).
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
         * Sets the relay-stream fetch batch size (RELAY_STREAM mode). See {@link #relayStreamFetchBatch()}.
         *
         * @param batch the max entries per fetch (must be {@code >= 1})
         * @return this builder
         */
        public Builder relayStreamFetchBatch(int batch) {
            if (batch < 1) {
                throw new IllegalArgumentException("relayStreamFetchBatch must be >= 1");
            }
            this.relayStreamFetchBatch = batch;
            return this;
        }

        /**
         * Sets the relay-stream poll interval (RELAY_STREAM mode). See {@link #relayStreamPollInterval()}.
         *
         * @param interval the caught-up re-poll interval
         * @return this builder
         */
        public Builder relayStreamPollInterval(Duration interval) {
            this.relayStreamPollInterval = Objects.requireNonNull(interval, "relayStreamPollInterval");
            return this;
        }

        /**
         * Sets the relay-stream fetch timeout (RELAY_STREAM mode). See {@link #relayStreamFetchTimeout()}.
         *
         * @param timeout the fetch response timeout before idempotent re-issue
         * @return this builder
         */
        public Builder relayStreamFetchTimeout(Duration timeout) {
            this.relayStreamFetchTimeout = Objects.requireNonNull(timeout, "relayStreamFetchTimeout");
            return this;
        }

        /**
         * Sets the relay backlog flow-control cap (RELAY_STREAM mode). See {@link #relayMaxBacklog()}.
         *
         * @param backlog the backlog cap (must be {@code >= 1})
         * @return this builder
         */
        public Builder relayMaxBacklog(int backlog) {
            if (backlog < 1) {
                throw new IllegalArgumentException("relayMaxBacklog must be >= 1");
            }
            this.relayMaxBacklog = backlog;
            return this;
        }

        /**
         * Enables leader-pause-on-join (#129). See {@link #leaderPauseOnJoin()}. Defaults to
         * {@code false}.
         *
         * @param leaderPauseOnJoin {@code true} to pause production while a behind follower joins
         * @return this builder
         */
        public Builder leaderPauseOnJoin(boolean leaderPauseOnJoin) {
            this.leaderPauseOnJoin = leaderPauseOnJoin;
            return this;
        }

        /**
         * Sets the hard cap on a join-quiesce pause (#129).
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
         * Sets how often a follower reports apply progress to the leader (#129).
         *
         * @param interval the progress-report interval (must be positive)
         * @return this builder
         */
        public Builder followerProgressInterval(Duration interval) {
            Objects.requireNonNull(interval, "followerProgressInterval");
            if (interval.isNegative() || interval.isZero()) {
                throw new IllegalArgumentException("followerProgressInterval must be positive");
            }
            this.followerProgressInterval = interval;
            return this;
        }

        /**
         * Sets the peer-discovery grace window for the boot self-election guard (#129).
         *
         * @param window the grace window (must not be negative)
         * @return this builder
         */
        public Builder joinPeerDiscoveryWindow(Duration window) {
            Objects.requireNonNull(window, "joinPeerDiscoveryWindow");
            if (window.isNegative()) {
                throw new IllegalArgumentException("joinPeerDiscoveryWindow must not be negative");
            }
            this.joinPeerDiscoveryWindow = window;
            return this;
        }

        /**
         * Sets how close a joining follower must be to release the leader-pause-on-join gate (#129).
         *
         * @param threshold the lag threshold in sequences (must be >= 0)
         * @return this builder
         */
        public Builder joinSyncLagThreshold(long threshold) {
            if (threshold < 0) {
                throw new IllegalArgumentException("joinSyncLagThreshold must be >= 0");
            }
            this.joinSyncLagThreshold = threshold;
            return this;
        }

        /**
         * Enables the quiesce-assisted reclaim (issue tems#9, D10b). See
         * {@link ReplicationConfig#leaderPauseOnReclaim()}. Defaults to {@code false} (opt-in).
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
         * Sets the maximum duration of a reclaim-quiesce pause (issue tems#9, D10b).
         *
         * @param duration the maximum pause duration (must be positive)
         * @return this builder
         */
        public Builder reclaimQuiesceMaxDuration(Duration duration) {
            Objects.requireNonNull(duration, "reclaimQuiesceMaxDuration");
            if (duration.isZero() || duration.isNegative()) {
                throw new IllegalArgumentException("reclaimQuiesceMaxDuration must be positive");
            }
            this.reclaimQuiesceMaxDuration = duration;
            return this;
        }

        /**
         * Sets the re-engagement cooldown after an aborted reclaim-quiesce (issue tems#9, D10b).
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
         * Enables the orchestrated automatic affinity handback (issue tems#9, D11). See
         * {@link ReplicationConfig#affinityHandbackMode()}. Defaults to {@code false} (opt-in).
         *
         * @param affinityHandbackMode {@code true} to replace the legacy watermark reclaim with the
         *                             snapshot-orchestrated handback
         * @return this builder
         */
        public Builder affinityHandbackMode(boolean affinityHandbackMode) {
            this.affinityHandbackMode = affinityHandbackMode;
            return this;
        }

        /**
         * Sets the topic priority list used to break ties between incomparable frontier vectors
         * (issue #178). See {@link ReplicationConfig#priorityTopics()}.
         *
         * @param priorityTopics topics in precedence order (e.g. {@code "map:ngrrd.catalog"}); null = none
         * @return this builder
         */
        public Builder priorityTopics(java.util.List<String> priorityTopics) {
            this.priorityTopics = priorityTopics == null ? java.util.List.of() : java.util.List.copyOf(priorityTopics);
            return this;
        }

        /**
         * Sets the upper bound on a handback once the incumbent enters PREP (issue tems#9, D11).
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
         * Sets how long the candidate waits for snapshot progress during a handback (issue tems#9, D11).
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
         * Sets how long the candidate waits for a {@code HANDBACK_GRANT} before retrying (issue tems#9, D11).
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

        public ReplicationConfig build() {
            if (dataDirectory == null) {
                throw new IllegalStateException("dataDirectory must be set");
            }
            return new ReplicationConfig(quorum, operationTimeout, retryInterval, strictConsistency, dataDirectory,
                    resendGapThreshold, resendTimeout, replicationLogRetention, replicationLogRetentionTime,
                    appliedSetMaxSize, operationLogMaxSize, leaderLocalApply, followerIngestMode, relayDurability,
                    relayGroupCommitInterval, relayExpireAfterWrite, persistentResendLog,
                    resendLogSegmentMaxEntries, resendLogSegmentMaxAge,
                    resendLogSegmentMaxBytes, resendLogMaxEntries, resendLogMaxSegments, resendLogReadBatchMax,
                    relayApplyBatchSize, leaderPauseOnJoin,
                    joinQuiesceMaxDuration, followerProgressInterval, joinPeerDiscoveryWindow, joinSyncLagThreshold,
                    leaderPauseOnReclaim, reclaimQuiesceThreshold, reclaimQuiesceMaxDuration, reclaimQuiesceCooldown,
                    relayStreamFetchBatch, relayStreamPollInterval, relayStreamFetchTimeout, relayMaxBacklog,
                    affinityHandbackMode, handoverMaxDuration, handoverSnapshotTimeout, handoverRequestTimeout,
                    handoverCooldown, priorityTopics);
        }
    }
}
