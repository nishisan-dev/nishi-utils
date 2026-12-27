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

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.LeadershipAffinity;
import dev.nishisan.utils.ngrid.cluster.coordination.LeaseExpiredException;
import dev.nishisan.utils.ngrid.cluster.coordination.LeadershipListener;
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.BroadcastListener;
import dev.nishisan.utils.ngrid.HandoverListener;
import dev.nishisan.utils.ngrid.common.BroadcastMessagePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.FollowerProgressPayload;
import dev.nishisan.utils.ngrid.common.HandbackAbortPayload;
import dev.nishisan.utils.ngrid.common.HandbackCompletePayload;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HandbackRequestPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.TopicFrontiers;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.OperationStatus;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
import dev.nishisan.utils.ngrid.common.ReplicationPayload;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import dev.nishisan.utils.queue.NQueue;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Coordinates quorum based replication leveraging the transport. The manager
 * handles both
 * leader initiated operations and replication requests coming from other nodes.
 */
public class ReplicationManager
        implements TransportListener, LeadershipListener, ClusterCoordinator.MembershipListener, Closeable {
    private static final Logger LOGGER = Logger.getLogger(ReplicationManager.class.getName());

    private final Transport transport;
    private final ClusterCoordinator coordinator;
    private final ReplicationConfig config;
    private final Map<String, ReplicationHandler> handlers = new ConcurrentHashMap<>();
    private final Map<UUID, PendingOperation> pending = new ConcurrentHashMap<>();
    private final Map<UUID, ReplicatedRecord> log = new ConcurrentHashMap<>();
    private final LinkedHashSet<UUID> applied = new LinkedHashSet<>();
    private final java.util.concurrent.atomic.AtomicLong globalSequence = new java.util.concurrent.atomic.AtomicLong(0);
    private final Map<String, java.util.concurrent.atomic.AtomicLong> sequenceByTopic = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> leaderEmissionLocksByTopic = new ConcurrentHashMap<>();
    /** 8.10.1: sequences enqueued for the leader-local apply and not finished yet, per topic. */
    private final Map<String, java.util.NavigableSet<Long>> localAppliesInFlightByTopic = new ConcurrentHashMap<>();
    /**
     * 8.16.0: the lane that applies each topic's operations on the leader, in sequence order. An operation enters its
     * lane under the topic's emission lock, right after the op-log write. A lane thread never takes a lock of this
     * manager other than {@link #sequenceBufferLock}, and that one only after the apply returned.
     */
    private final Map<String, TopicApplyLane> applyLanes = new ConcurrentHashMap<>();
    /** What was already logged about each apply lane. Only the timeout scheduler thread uses it. */
    private final Map<String, ApplyLaneReport> applyLaneReports = new HashMap<>();
    // Issue #178: there is NO scalar applied odometer any more. The applied state of this node is the
    // per-topic frontier vector (appliedFrontiers()); getLastAppliedSequence() is derived from it as
    // the SUM of the frontiers, which is the same number for a leader and for a caught-up follower.
    // The former counter mixed three scales (sum on restart seed, max-per-topic on follower commit,
    // one-tick-per-op on leader commit) and could not be compared across roles or topics.
    /** Operations produced by this node since it last took leadership (revisão #178: fresh-leader yield). */
    private final java.util.concurrent.atomic.AtomicLong producedSinceElection = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong leadershipGeneration = new java.util.concurrent.atomic.AtomicLong();
    private final Set<String> syncingTopics = ConcurrentHashMap.newKeySet();
    // Janitor state: timestamp (millis) of the LAST sync activity per topic — updated on every
    // SYNC_RESPONSE chunk received. The janitor releases a sync guard only when NO chunk has arrived
    // for SYNC_STUCK_TIMEOUT_MS (a genuinely lost/hung sync), NOT merely because nextExpected has
    // not advanced yet. A large multi-chunk (byte-sliced) snapshot legitimately takes many seconds
    // and only advances nextExpected on the FINAL chunk; keying the janitor on chunk arrival keeps
    // it from killing a healthy in-flight transfer mid-way (which would resetState the follower and
    // never converge).
    private final Map<String, Long> lastSyncActivityByTopic = new ConcurrentHashMap<>();
    /**
     * How long a snapshot sync may go without a chunk before the janitor releases it (15 s). Also the grace G after
     * which a pending bootstrap that makes no install progress is exposed as {@code BOOTSTRAP_PENDING} (8.16.0).
     * Package-visible for tests.
     */
    static volatile long SYNC_STUCK_TIMEOUT_MS = 15_000L;
    // Watermark captured at chunk 0 of an in-flight snapshot, reused for all chunks of that snapshot
    // so a multi-chunk (byte-sliced) snapshot lands a consistent nextExpected on the follower.
    // Keyed by "<followerNodeId>::<topic>".
    private final Map<String, Long> activeSyncWatermark = new ConcurrentHashMap<>();
    private final Set<String> leaderSyncTopics = ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.atomic.AtomicBoolean leaderSyncing = new java.util.concurrent.atomic.AtomicBoolean(
            false);
    private final java.util.concurrent.atomic.AtomicReference<NodeId> lastLeader = new java.util.concurrent.atomic.AtomicReference<>();


    // Snapshot installs and rollbacks, handback preparation and listener callbacks. The leader-local applies do not
    // run here (8.16.0): each topic applies on its own lane (applyLanes), so slow applies never starve these tasks.
    private final ExecutorService executor = Executors.newFixedThreadPool(4, r -> {
        Thread t = new Thread(r, "ngrid-replication");
        t.setDaemon(true);
        return t;
    });
    private final ScheduledExecutorService timeoutScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "ngrid-replication-timeout");
        t.setDaemon(true);
        return t;
    });

    private volatile boolean running;
    /** Set once {@link #stop()} ran (revisão #178, C4): a stopping node rejects new writes at once. */
    private volatile boolean stopped;
    /** 8.10.1: the owner writes the clean-shutdown marker after draining (see deferCleanShutdownMarker). */
    private volatile boolean cleanShutdownMarkerDeferred;
    /** 8.10.1: whether the last {@link #stop()} found the shutdown eligible for the clean marker. */
    private volatile boolean cleanShutdownEligible;

    // Durable per-topic apply frontier (the next sequence the follower expects to apply) and its
    // coalesced disk persistence. This is the RELAY_STREAM apply cursor; the dedicated lock below
    // serializes frontier advances against snapshot cutover.
    private final Map<String, Long> nextExpectedSequenceByTopic = new ConcurrentHashMap<>();
    private final Path sequenceStatePath;
    // Sequence-state persistence is a recovery HINT (lost state just triggers a re-sync), so it is
    // coalesced: the hot path marks it dirty (no I/O, no lock cost) and a scheduled flush writes it
    // at most once per interval, OFF the lock. Writing the whole file on every applied op (2k+/s)
    // under sequenceBufferLock made the lock hold time bounded by disk latency — a throughput
    // bottleneck and a freeze hazard on any I/O stall.
    private volatile boolean sequenceStateDirty = false;
    /**
     * Serializes {@link #saveSequenceState} and the read of {@link #sequenceStateDirty} that decides it; nothing else is
     * locked while holding it. Package-visible for tests.
     */
    final ReentrantLock sequenceStateFileLock = new ReentrantLock();
    // Serializes apply-frontier advances (commitRelayBatch) against snapshot cutover and frontier
    // reads. Named historically; it now guards only the durable apply frontier of the relay stream.
    private final ReentrantLock sequenceBufferLock = new ReentrantLock();
    // Max time to wait when acquiring sequenceBufferLock on the replication path. A bounded tryLock
    // (instead of an unbounded lock()) means that if the lock is ever orphaned — e.g. a worker dies
    // leaving the ReentrantLock held with no live owner — the replication path degrades to a
    // recoverable timeout (the operation aborts and is retried / re-synced) instead of parking the
    // whole replication pool forever and freezing the node (which then drops the cluster's leader).
    private static final long LOCK_ACQUIRE_TIMEOUT_MS = 15_000L;
    /** 8.16.0: how long {@link #stop()} waits for the operations already in the op-log to be applied locally. */
    private static final long APPLY_LANE_DRAIN_TIMEOUT_MS = 5_000L;
    /** 8.16.0: how often the apply lanes are inspected for {@code NGRID_APPLY_LANE_STALLED}. */
    private static final long APPLY_LANE_REPORT_PERIOD_MS = 1_000L;
    /** 8.16.0: how often a snapshot install asks again whether the apply lane of its topic is idle. */
    private static final long APPLY_LANE_SUSPEND_POLL_MS = 50L;
    /** 8.16.0: minimum spacing of two {@code NGRID_APPLY_LANE_STALLED} lines of a topic. */
    private static final long APPLY_LANE_LOG_INTERVAL_MS = 60_000L;
    /** 8.16.0: a single apply running for longer than this is reported as a stalled lane, even with no error. */
    private static final long APPLY_LANE_SLOW_APPLY_MS = 10_000L;

    // Leader-side replication log indexed by sequence (per topic) for resend
    // support. Values carry a leader-local index timestamp (TimedPayload) so the log can be
    // evicted both by count (memory cap) and by time (backlog window) — see indexReplicationPayload.
    private final Map<String, java.util.NavigableMap<Long, TimedPayload>> replicationLogBySequence = new ConcurrentHashMap<>();

    // Disk tier of the hybrid resend op-log (#127): when persistentResendLog is enabled, the heap map
    // above keeps only the freshest window (count-capped) and this durable, segmented, time-governed
    // store holds the deep backlog window off-heap — so a large window costs disk, not heap (the cause
    // of the re-snapshot death spiral under high production). Null when persistence is disabled.
    private volatile ResendLogStore resendLogStore;

    // ── Numbering after a crash (8.16.0) ─────────────────────────────────────────
    // The saved sequence state may be behind the op-log after a crash: see seedTopicFromOpLog.
    /** Topics whose produced counter and next expected sequence already start from their op-log. */
    private final Set<String> opLogSeededTopics = ConcurrentHashMap.newKeySet();
    /**
     * Per-topic locks of the seeding. A leaf but for {@link #sequenceBufferLock} and the locks of the op-log: whoever
     * holds one waits for nothing else, so it may be taken under any other lock.
     */
    private final Map<String, ReentrantLock> opLogSeedLocks = new ConcurrentHashMap<>();
    /** Topics whose op-log failed to open, until they have their numbers and nothing of a former leader to apply. */
    private final Map<String, OpLogOpenFailure> opLogOpenFailures = new ConcurrentHashMap<>();
    /** How long the relay loops wait before they try again to open an op-log; writes and fetches always try. */
    private static final long OPLOG_OPEN_RETRY_NANOS = TimeUnit.SECONDS.toNanos(1);
    /** Minimum spacing of two {@value #OPLOG_OPEN_FAILED_MARKER} lines of a topic. */
    private static final long OPLOG_OPEN_FAILED_LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);
    /** What the sequence state file said on start, before anything moved: applied frontier and produced counter. */
    private Map<String, Long> savedFrontierByTopic = Map.of();
    private Map<String, Long> savedCounterByTopic = Map.of();

    // ── Join convergence (#129) ──────────────────────────────────────────────────
    // Wall-clock of construction, used by the boot-window guard that stops a transient lone
    // self-election from advertising empty state as a ready, caught-up leadership (3c).
    private final long startedAtMillis = System.currentTimeMillis();
    // Leader-side join-quiesce gate (3b, opt-in via config.leaderPauseOnJoin): the leader pauses
    // production while a not-caught-up follower joins, until it catches up / disconnects / times out.
    private final java.util.concurrent.atomic.AtomicBoolean joinQuiescing = new java.util.concurrent.atomic.AtomicBoolean(
            false);
    private final Map<NodeId, FollowerProgress> followerAppliedByNode = new ConcurrentHashMap<>();
    /** C6: per-topic exponential backoff (ms) while the adopted leader refuses to serve the stream. */
    private final Map<String, Long> refusalBackoffMsByTopic = new ConcurrentHashMap<>();
    /** C6: last time a refusal was surfaced to the coordinator, per refusing node (rate limit). */
    private final Map<NodeId, Long> lastRefusalNotedMs = new ConcurrentHashMap<>();
    /** C6: last snapshot request per topic, to keep a failing install from re-requesting every fetch. */
    private final Map<String, Long> lastSnapshotRequestMs = new ConcurrentHashMap<>();
    /**
     * C6: minimum spacing between two snapshot requests for the same topic. Also spaces the re-requests of a
     * bootstrap held against a label-0 snapshot (8.16.0, {@link #labelZeroStreakByTopic}). Package-visible for
     * tests.
     */
    static volatile long SNAPSHOT_REQUEST_COOLDOWN_MS = 5_000L;
    /**
     * 8.16.0: consecutive label-0 snapshot answers from the same leader after which a bootstrap armed over a
     * trusted local state ({@link BootstrapReason#trusted()}) is disarmed and the local state kept. The label
     * is bounded below the oldest pending operation, so a leader that HAS the topic can label 0 for an
     * instant; answers spaced by {@link #SNAPSHOT_REQUEST_COOLDOWN_MS} exclude that window.
     */
    static final int LABEL_ZERO_DISARM_CONFIRMATIONS = 3;
    /** 8.16.0: minimum spacing of two {@code NGRID_LEADER_MISSING_TOPIC} lines per topic and leader. */
    private static final long LEADER_MISSING_TOPIC_LOG_INTERVAL_MS = 10_000L;
    /** 8.16.0: why each topic of {@link #relayPendingBootstrap} was armed (guarded by {@link #bootstrapArmLock}). */
    private final Map<String, BootstrapReason> bootstrapReasonByTopic = new ConcurrentHashMap<>();
    /** 8.16.0: when each topic of {@link #relayPendingBootstrap} was armed anew (monitoring only). */
    private final Map<String, Long> bootstrapArmedAtMsByTopic = new ConcurrentHashMap<>();
    /** 8.16.0: install progress per topic for its current bootstrap arming (monitoring only). */
    private final Map<String, InstallProgress> installProgressByTopic = new ConcurrentHashMap<>();
    /** 8.16.0: serializes arming a bootstrap with recording its reason. */
    private final ReentrantLock bootstrapArmLock = new ReentrantLock();
    /** 8.16.0: label-0 snapshot answers refused over a topic this node holds, per topic. */
    private final Map<String, LabelZeroStreak> labelZeroStreakByTopic = new ConcurrentHashMap<>();
    /** 8.16.0: last {@code NGRID_LEADER_MISSING_TOPIC} line per "topic::leader" (rate limit). */
    private final Map<String, Long> lastLeaderMissingTopicLogMs = new ConcurrentHashMap<>();
    /**
     * Test hook (8.16.0): runs in {@code handleRelayStreamBatch} right before the ingest lock is taken, to interleave
     * a batch deterministically between the classification of another one and its ingestion. {@code null} in
     * production. Package-visible for tests.
     */
    static volatile Runnable BEFORE_RELAY_INGEST_LOCK_FOR_TEST;
    /**
     * Test hook (8.16.0): runs in the apply loop of a topic after it saw the relay empty and before the drain gate is
     * checked, with no lock held. {@code null} in production. Package-visible for tests.
     */
    static volatile Runnable BEFORE_RELAY_DRAIN_GATE_FOR_TEST;
    /**
     * Test hook (8.16.0): runs right before {@code resetState} of a snapshot install (chunk 0), after the operator
     * authorization was re-checked and outside {@code operatorDiscardLock}. {@code null} in production.
     * Package-visible for tests.
     */
    static volatile Runnable BEFORE_SNAPSHOT_RESET_FOR_TEST;
    /**
     * Test hook (8.16.0): runs after the label-0 guard let an authorized install through and before the authorization
     * is re-checked under {@code operatorDiscardLock}. {@code null} in production. Package-visible for tests.
     */
    static volatile Runnable AFTER_LABEL_ZERO_GUARD_FOR_TEST;
    /**
     * Test hook (8.16.0): runs in {@code handleRelayStreamBatch} after a {@code needSnapshot} batch is classified and
     * before the follower-ahead signal is handled. {@code null} in production. Package-visible for tests.
     */
    static volatile Runnable BEFORE_FOLLOWER_AHEAD_SIGNAL_FOR_TEST;
    /** Points of {@link #replicate} where a test can stop a write (8.16.0). */
    enum WriteStage {
        /** Passed the first check, with no reservation in the apply lane yet. */
        CHECKED,
        /** Has the reservation; the second check comes next. */
        RESERVED,
        /** Passed the second check; still out of {@code pending} and of the op-log. */
        ACCEPTED
    }

    /**
     * Test hook (8.16.0): runs in {@code replicate} at each {@link WriteStage}, in the thread that writes and with no
     * lock held. {@code null} in production. Package-visible for tests.
     */
    static volatile java.util.function.Consumer<WriteStage> AT_WRITE_STAGE_FOR_TEST;
    /** 8.16.0: hold reason of an idle batch with {@code leaderHighWatermark == 0} (logged once, in WARNING). */
    private static final String REASON_IDLE_LEADER = "idleLeader";
    /** 8.16.0: minimum spacing of two {@code NGRID_HANDBACK_BLOCKED} lines per leader. */
    private static final long HANDBACK_BLOCKED_LOG_INTERVAL_MS = 60_000L;
    /** 8.16.0: operator authorizations to take a leader's lineage for a topic ({@link #acceptLeaderLineage}). */
    private final Map<String, OperatorDiscard> operatorDiscardByTopic = new ConcurrentHashMap<>();
    /**
     * 8.16.0: orders the revocation of an authorization against an authorized label-0 install. The install holds it,
     * with no I/O, while it re-checks the authorization, marks itself started and, for a queue, hands the bootstrap
     * over to {@code INSTALL_STARTED}: a revocation before that keeps the local state (never reset), one after it
     * leaves the topic armed (it is reset). The revocation never waits for {@code resetState}.
     */
    private final ReentrantLock operatorDiscardLock = new ReentrantLock();
    /** 8.16.0: last {@code NGRID_HANDBACK_BLOCKED} line per leader (rate limit). */
    private final Map<NodeId, Long> lastHandbackBlockedLogMs = new ConcurrentHashMap<>();
    /**
     * 8.16.0: topics this node holds for which the adopted leader showed proof of having none of the topic: a
     * stream batch with {@code leaderHighWatermark == 0} ({@link EmptyLeaderHoldOrigin#STREAM}) or a GRANT that
     * froze the topic at 0 ({@link EmptyLeaderHoldOrigin#GRANT}). While the mark stands for that
     * leader, nothing of the topic is ingested from it. Memory only; cleared when a different non-null leader is
     * adopted (entries of other leaders; a leaderless instant keeps them), on promotion and when the topic installs
     * a snapshot. Not cleared on an epoch re-stamp of
     * the same leader: the lineage is the same.
     */
    private final Map<String, EmptyLeaderHold> emptyLeaderHoldByTopic = new ConcurrentHashMap<>();
    /** C5: consecutive failures of the SAME relay head sequence before it is dead-lettered. */
    static volatile int RELAY_DEAD_LETTER_THRESHOLD = 200; // package-visible for tests
    /** C5: per-topic (sequence, consecutive failures) of the relay head. */
    private final Map<String, long[]> relayHeadFailures = new ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicLong deadLetteredCount = new java.util.concurrent.atomic.AtomicLong();
    /**
     * Follower-ahead self-heal (8.10.1): minimum number of CONSECUTIVE responses from the same leader and
     * term with a {@code leaderHighWatermark} below the local cursor before the bootstrap is armed.
     * Package-visible for tests.
     */
    static volatile int FOLLOWER_AHEAD_CONFIRMATIONS = 3;
    /**
     * Follower-ahead self-heal (8.10.1): minimum time, since the first observation of the streak, the
     * condition must persist. Covers one heartbeat of skew and a freshly promoted leader draining its
     * relay before it advertises {@code leaderSyncing}. Package-visible for tests.
     */
    static volatile long FOLLOWER_AHEAD_MIN_DURATION_MS = 30_000L;
    /**
     * Follower-ahead self-heal (8.10.1): minimum spacing between two bootstraps armed by this trigger for
     * the same topic, so a persistent source of the condition cannot turn into a snapshot loop. Package-
     * visible for tests.
     */
    static volatile long FOLLOWER_AHEAD_COOLDOWN_MS = 300_000L;
    /** Leader side (8.10.1): last follower-ahead WARNING per "follower::topic" (rate limit). */
    private final Map<String, Long> lastFollowerAheadWarnMs = new ConcurrentHashMap<>();
    /** Per-topic detection of a follower ahead of its leader (8.10.1). */
    private final FollowerAheadDetector followerAheadDetector = new FollowerAheadDetector(
            () -> FOLLOWER_AHEAD_CONFIRMATIONS, () -> FOLLOWER_AHEAD_MIN_DURATION_MS,
            () -> FOLLOWER_AHEAD_COOLDOWN_MS);
    /** C1: source and next expected chunk of the snapshot chain in flight, per topic. */
    private final Map<String, NodeId> syncChainSource = new ConcurrentHashMap<>();
    private final Map<String, Integer> syncChainNextChunk = new ConcurrentHashMap<>();
    private final java.util.concurrent.locks.ReentrantLock snapshotLifecycleLock = new java.util.concurrent.locks.ReentrantLock();
    private final Map<String, SnapshotInstall> snapshotInstalls = new ConcurrentHashMap<>();
    // Physical map ownership is serialized by snapshotInstallLocks, independently of session fencing.
    private final Map<String, SnapshotInstall> physicalSnapshotInstalls = new ConcurrentHashMap<>();
    private final Map<String, java.util.concurrent.locks.ReentrantLock> snapshotInstallLocks = new ConcurrentHashMap<>();
    private final Set<String> failedSnapshotInstalls = ConcurrentHashMap.newKeySet();
    private long handbackAttempt;
    private record SnapshotRequest(UUID requestId, NodeId source, int chunkIndex) { }
    private final Map<String, SnapshotRequest> snapshotRequests = new ConcurrentHashMap<>();

    private static final class SnapshotInstall {
        final NodeId source;
        final long handbackAttempt;
        final long watermark;
        volatile boolean checkpointing;
        volatile boolean started;
        volatile boolean failed;
        boolean bootstrapBeforeInstall;
        /**
         * 8.16.0: the install dropped operations this node had accepted as leader and not applied yet. They are in its
         * op-log and not in its state, so only another install can make the topic whole again.
         */
        volatile boolean discardedLocalApplies;
        /**
         * 8.16.0: the apply lane this install suspended and has not resumed yet. It outlives one task while the first
         * chunk is postponed. Guarded by the install lock of the topic.
         */
        TopicApplyLane suspendedLane;
        SnapshotInstall(NodeId source, long handbackAttempt, long watermark) {
            this.source = source;
            this.handbackAttempt = handbackAttempt;
            this.watermark = watermark;
        }
    }

    private final Set<NodeId> quiescingFor = ConcurrentHashMap.newKeySet();
    private volatile long joinQuiesceStartedMs;
    // Active members observed on the previous membership change, to detect newly-joined nodes.
    private final Set<NodeId> knownActiveMembers = ConcurrentHashMap.newKeySet();
    // Leader-side reclaim-quiesce gate (issue tems#9, D10b, opt-in via config.leaderPauseOnReclaim):
    // when a HIGHER-affinity candidate approaches the local watermark (within
    // reclaimQuiesceThreshold), the leader pauses production so the candidate can pair up EXACTLY
    // and the affinity handoff completes coordinately. Without it, under continuous production the
    // in-flight delta never zeroes: the strict step-down gate (B) retains forever while the
    // candidate's caught-up latch (gate A) arms against a stale heartbeat watermark — the
    // dual-leader livelock. Separate from joinQuiescing: distinct trigger (proximity, not join),
    // single candidate, exact pairing, own timeout and cooldown.
    private final java.util.concurrent.atomic.AtomicBoolean reclaimQuiescing = new java.util.concurrent.atomic.AtomicBoolean(
            false);
    private volatile NodeId reclaimQuiesceFor;
    private volatile long reclaimQuiesceStartedMs;
    private volatile long reclaimQuiesceCooldownUntilMs;
    // True from the dual-leader yield hook (issue tems#9, D10c) until the bootstrap resync installs:
    // keeps the promoted-leader auto-disarm in drainRelayOnce from undoing the pending bootstrap in
    // the window where this (yielding) node still answers isLeader().
    private volatile boolean dualLeaderYielding = false;

    // ── Orchestrated affinity handback (issue tems#9, D11, opt-in via config.affinityHandbackMode) ──
    // Replaces the lineage-blind watermark reclaim with a stop-the-world snapshot handover. The
    // candidate (returning highest-affinity follower) requests; the interim leader freezes production
    // at a watermark, serves a full snapshot, and demotes; the candidate cuts over (SET — the lineage
    // offset is zeroed) and asserts leadership. The HandoverListener carries the app-facing pause/flush.
    // CANDIDATE_PROMOTING (8.11.2): every required topic is installed and the candidate is asserting
    // leadership. The role is only cleared AFTER the promotion and the HANDBACK_COMPLETE, so the
    // 200 ms candidate tick cannot read "no handback, not leader" in between and send a second
    // HANDBACK_REQUEST to an incumbent still serving (aborted as "already in progress", costing a
    // full cooldown).
    private enum HandbackRole {
        NONE, CANDIDATE_REQUESTING, CANDIDATE_INSTALLING, CANDIDATE_PROMOTING, LEADER_PREPARING, LEADER_SERVING
    }
    private final java.util.concurrent.atomic.AtomicReference<HandbackRole> handbackRole =
            new java.util.concurrent.atomic.AtomicReference<>(HandbackRole.NONE);
    // CANDIDATE side (8.11.2): the topics the GRANT's frozen vector names — the contract of the
    // handback. The cutover only completes once every one of them is installed; a required topic
    // whose handler registers later (a map still loading from disk at the GRANT) is armed on
    // registration. handbackInstalledTopics collects the topics installed under the current attempt.
    private volatile Set<String> handbackRequiredTopics = Set.of();
    private final Set<String> handbackInstalledTopics = ConcurrentHashMap.newKeySet();
    // Readiness gate (8.11.2): false between deferHandlersReady() and markHandlersReady() — the window
    // in which the owning NGridNode is still registering its configured queues and maps. While not
    // ready the node advertises no frontier, is not leader-eligible and neither requests nor accepts a
    // handback. Manual assemblies (tests) never defer, so they stay ready.
    private volatile boolean handlersReady = true;
    /** Log marker of a topic whose op-log was ahead of the saved frontier on start (8.16.0). */
    static final String SEQUENCE_SEEDED_MARKER = "NGRID_SEQUENCE_SEEDED_FROM_OPLOG";
    /** Log marker (SEVERE) of a topic that cannot be numbered because its op-log does not open (8.16.0). */
    static final String OPLOG_OPEN_FAILED_MARKER = "NGRID_OPLOG_OPEN_FAILED";
    /** Log marker (INFO) of the op-log of a topic opening after {@link #OPLOG_OPEN_FAILED_MARKER}. */
    static final String OPLOG_OPEN_RECOVERED_MARKER = "NGRID_OPLOG_OPEN_RECOVERED";
    /** Why a handback is refused, before the list of topics: see {@link #topicsWithoutUsableOpLog} (8.16.0). */
    private static final String NO_USABLE_OPLOG_REASON = "no usable op-log for ";
    /** Log marker of a HANDBACK_COMPLETE vector entry that does not match the frozen frontier (8.11.2). */
    static final String HANDBACK_VECTOR_MISMATCH_MARKER = "NGRID_HANDBACK_VECTOR_MISMATCH";
    // INTERIM-LEADER production freeze: gates replicate() so nothing is produced above the frozen
    // watermark while the candidate installs the snapshot (defense in depth vs the app's consumer pause).
    private final java.util.concurrent.atomic.AtomicBoolean handoverFreezing =
            new java.util.concurrent.atomic.AtomicBoolean(false);
    private volatile Map<String, Long> handoverFrozenByTopic = Map.of();
    private volatile long handoverFrozenWatermark = -1L;
    private volatile NodeId handbackPeer;        // candidate (on the leader) / interim leader (on the candidate)
    private volatile long handbackGrantedEpoch;  // candidate side: the incumbent's epoch from the GRANT
    private volatile long handbackStartedMs;
    private volatile long handbackCooldownUntilMs;
    private final Set<HandoverListener> handoverListeners = new java.util.concurrent.CopyOnWriteArraySet<>();

    // User-level broadcast messaging (broadcastMessage API): best-effort fire-and-forget messages
    // between nodes for coordination. Listeners are invoked on a worker thread (keep them non-blocking).
    private final Set<BroadcastListener> broadcastListeners = new java.util.concurrent.CopyOnWriteArraySet<>();

    // ── Relay-stream ingestion (RELAY_STREAM) ────────────────────────────────────
    // The follower PULLS the leader's durable op-log as a strictly contiguous stream, persisting
    // each run to a durable relay (one NQueue per topic); a per-topic consumer applies it at its own
    // pace, decoupling reception from application. nextExpectedSequenceByTopic is the durable apply
    // frontier. Because the pull is contiguous by construction there is no gap/reorder buffer.
    private volatile RelayStore relayStore;
    private final Map<String, Thread> relayApplyThreads = new ConcurrentHashMap<>();
    private final Map<String, Object> relaySignals = new ConcurrentHashMap<>();
    private static final int RELAY_STALE_DISCARD_BATCH = 4096;
    // Topics that must bootstrap (fresh snapshot) on this start because the prior shutdown was
    // unclean — the coalesced apply frontier may be behind the durable handler state, which would
    // re-apply (duplicating the non-idempotent queue OFFER). A clean shutdown writes a marker that
    // makes a clean restart resume without bootstrap only when the handler restored its state.
    // Set on an unclean restart (crash): the coalesced apply frontier may be behind — or entirely lost
    // — vs. the durable handler state, so every relay topic with prior data must bootstrap (a fresh
    // snapshot replaces local state) instead of risking a stale/lost-frontier re-apply that duplicates
    // the non-idempotent queue OFFER. relayPendingBootstrap holds those topics until the apply loop
    // requests the snapshot (deferred so a follower syncs from the leader, never from itself).
    private volatile boolean relayUncleanRestart = false;
    // Unclean restart with prior relay data on disk (issue tems#9, D8): engages the bootstrap gate
    // from the very first heartbeat, before any handler registers and arms the per-topic pending.
    private volatile boolean uncleanWithPriorRelayData = false;
    private final Set<String> relayPendingBootstrap = ConcurrentHashMap.newKeySet();
    // Startup-only progress: a saved cursor is usable only if the handler recovered its state (#212).
    private final Set<String> restoredTopics = ConcurrentHashMap.newKeySet();

    // RELAY_STREAM follower IO: a per-topic fetch loop pulls the leader op-log from a durable cursor
    // (the relay tail) and persists contiguous runs in order; the existing apply loop drains the relay.
    private final Map<String, Thread> relayFetchThreads = new ConcurrentHashMap<>();
    private final Map<String, Object> relayFetchSignals = new ConcurrentHashMap<>();
    private final Map<String, java.util.concurrent.atomic.AtomicLong> relayStreamCursorByTopic =
            new ConcurrentHashMap<>();
    // Epoch-millis before which the fetch loop must not issue a new fetch for a topic: set when a fetch
    // is in flight (cleared on batch arrival), and reused as the caught-up long-poll gap.
    private final Map<String, Long> relayFetchPendingUntilByTopic = new ConcurrentHashMap<>();
    // The fetch this follower has in flight per topic (8.16.0): a batch only RELEASES the fetch gate when it
    // answers this fetch, and only ONCE. A late answer to a fetch already given up as lost (relayStreamFetchTimeout
    // elapsed and a new one went out) is still ingested — idempotent — but used to clear the gate too, so every
    // late answer pulled one more fetch while the re-sent one was still pending. The entry is not removed when
    // the fetch is answered: it stays marked as answered until the next fetch replaces it, so a burst of late
    // answers carrying the same fromSequence, arriving between the answer and the next send, finds it answered
    // instead of "nothing in flight" (which would be taken as unsolicited and release the gate again).
    private final Map<String, RelayFetchInFlight> relayFetchInFlightFromByTopic = new ConcurrentHashMap<>();
    // Serializes ALL relay ingestion and cursor re-anchoring per topic (issue tems#9, D7). The transport
    // dispatches each message on its own virtual thread, so two overlapping RELAY_STREAM_BATCHes (a
    // timeout re-fetch, or an in-flight pre-sync batch racing the snapshot cutover) used to run
    // handleRelayStreamBatch concurrently; the per-frame check→offer→increment is not atomic, so a
    // doubly-approved frame advanced the cursor twice and punched a DURABLE one-op hole in the relay
    // (the second op was never appended) — surfacing much later as a forward gap → snapshot loop.
    private final Map<String, java.util.concurrent.locks.ReentrantLock> relayIngestLockByTopic =
            new ConcurrentHashMap<>();
    // Last leader high-watermark per topic, learned from RELAY_STREAM_BATCH (lag observability).
    private final Map<String, Long> leaderHwmByTopic = new ConcurrentHashMap<>();
    // Leader's retained-window floor per topic, learned from RELAY_STREAM_BATCH (snapshot-risk view).
    private final Map<String, Long> leaderOldestByTopic = new ConcurrentHashMap<>();
    // Cumulative stream bytes pulled per topic (RELAY_STREAM throughput observability).
    private final Map<String, java.util.concurrent.atomic.AtomicLong> streamBytesInByTopic =
            new ConcurrentHashMap<>();

    // Metrics
    // RELAY_STREAM has no gap detection (the pull is contiguous by construction), so this counter
    // never increments — it is retained at 0 to keep the public getGapsDetected() API/observability
    // contract stable (RELAY_STREAM tests assert gapsDetected == 0).
    private final java.util.concurrent.atomic.AtomicLong gapsDetected = new java.util.concurrent.atomic.AtomicLong(0);
    // RELAY_STREAM forward-gap recovery (relay-log TTL analog): when the relay's write-time TTL
    // (relayExpireAfterWrite) ages an UN-APPLIED head entry out from under the apply consumer, a
    // forward gap surfaces at the relay head. A FOLLOWER recovers cleanly via snapshot bootstrap
    // (requestSync). A PROMOTED LEADER has no peer to bootstrap from, so it SKIPS the gap (advances
    // nextExpected to the head and continues draining) and increments this counter — the surviving
    // entries still apply and the Cardinal re-derives the skipped state idempotently from Kafka. A
    // non-zero, growing value signals async loss for those skipped sequences (recovered to eventual
    // consistency by the upstream replay), exactly the spirit of the removed skipEvictedGapAndDrain.
    private final java.util.concurrent.atomic.AtomicLong evictedSkipCount = new java.util.concurrent.atomic.AtomicLong(0);
    private final java.util.concurrent.atomic.AtomicLong resendSuccessCount = new java.util.concurrent.atomic.AtomicLong(
            0);
    private final java.util.concurrent.atomic.AtomicLong snapshotFallbackCount = new java.util.concurrent.atomic.AtomicLong(
            0);
    // Forward-gap recoveries resolved by a cursor re-pull from the leader binlog instead of a snapshot
    // (issue tems#9, D7): with the relay TTL off, a "TTL-evicted prefix" is impossible, so the hole is
    // an ingestion artifact (or legacy on-disk damage) and the missing range still lives in the leader's
    // durable op-log — re-fetching it is orders of magnitude cheaper than a snapshot bootstrap.
    private final java.util.concurrent.atomic.AtomicLong relayRefetchCount = new java.util.concurrent.atomic.AtomicLong(
            0);
    // Rate-limit for the not-the-leader fetch refusal warning (issue tems#9, D9).
    private volatile long lastFetchRefusalLogMs = 0L;
    // Total snapshot/sync requests this node has initiated (chunk 0). In RELAY_STREAM this stays flat
    // in regime — lag is absorbed by the stream/relay; a snapshot is only the cold-bootstrap path.
    private final java.util.concurrent.atomic.AtomicLong syncRequestCount = new java.util.concurrent.atomic.AtomicLong(
            0);
    private final java.util.concurrent.atomic.AtomicLong totalConvergenceTimeMs = new java.util.concurrent.atomic.AtomicLong(
            0);
    private final java.util.concurrent.atomic.AtomicLong convergenceCount = new java.util.concurrent.atomic.AtomicLong(
            0);
    private final java.util.concurrent.atomic.AtomicLong replicationLogTimeEvictedCount = new java.util.concurrent.atomic.AtomicLong(
            0);

    private static record Failure(PendingOperation operation, Throwable error) {
    }

    /**
     * Resend-log entry: the wire {@link ReplicationPayload} plus the leader-local epoch-millis
     * timestamp captured when the operation was committed and indexed. The timestamp drives the
     * temporal retention window ({@link ReplicationConfig#replicationLogRetentionTime()}); it never
     * travels on the wire (the payload is unwrapped before being sent to followers).
     */
    private static record TimedPayload(ReplicationPayload payload, long indexedAtMillis) {
    }

    /**
     * Read-only per-topic follower state used by diagnostics dashboards and regression tests.
     *
     * @param topic                 replication topic
     * @param nextExpectedSequence  next sequence the follower expects to apply
     * @param relayHeadSequence     oldest unapplied relay sequence, or 0 when there is no relay head
     * @param relayBacklog          number of unapplied relay entries
     * @param syncing               true while a snapshot sync is active for the topic
     * @param relayPendingBootstrap true while relay replay is waiting for bootstrap sync
     * @param resendPending         always {@code false} since 5.0.0 (RELAY_STREAM has no NAK/resend)
     * @param streamCursor          RELAY_STREAM: highest sequence persisted to the relay (pull cursor)
     * @param leaderHighWatermark   leader's highest sequence for the topic (own, or learned via stream)
     * @param leaderOldestSequence  leader's retained-window floor (oldest streamable), or -1 if unknown
     * @param lag                   leader high-watermark minus the applied frontier (follower lag)
     * @param streamBytesIn         cumulative stream bytes pulled for the topic (RELAY_STREAM)
     * @param streaming             true while actively streaming the topic from the leader
     * @param maxPeerFrontier       highest applied frontier any active, leader-eligible peer advertises
     *                              for the topic in its heartbeat (issue #178), or {@code -1} if none
     *                              advertises a frontier vector
     */
    public record TopicReplicationStatus(
            String topic,
            long nextExpectedSequence,
            long relayHeadSequence,
            long relayBacklog,
            boolean syncing,
            boolean relayPendingBootstrap,
            boolean resendPending,
            long streamCursor,
            long leaderHighWatermark,
            long leaderOldestSequence,
            long lag,
            long streamBytesIn,
            boolean streaming,
            long maxPeerFrontier) {

        /** Compatibility constructor (pre-#178): {@code maxPeerFrontier = -1}. */
        public TopicReplicationStatus(String topic, long nextExpectedSequence, long relayHeadSequence,
                long relayBacklog, boolean syncing, boolean relayPendingBootstrap, boolean resendPending,
                long streamCursor, long leaderHighWatermark, long leaderOldestSequence, long lag,
                long streamBytesIn, boolean streaming) {
            this(topic, nextExpectedSequence, relayHeadSequence, relayBacklog, syncing, relayPendingBootstrap,
                    resendPending, streamCursor, leaderHighWatermark, leaderOldestSequence, lag, streamBytesIn,
                    streaming, -1L);
        }
    }

    public ReplicationManager(Transport transport, ClusterCoordinator coordinator, ReplicationConfig config) {
        this.transport = Objects.requireNonNull(transport, "transport");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.config = Objects.requireNonNull(config, "config");
        this.sequenceStatePath = config.dataDirectory().resolve("sequence-state.dat");
        loadSequenceState();
        Map<String, Long> savedFrontiers = new HashMap<>();
        nextExpectedSequenceByTopic.forEach((topic, next) -> savedFrontiers.put(topic, next - 1L));
        this.savedFrontierByTopic = Map.copyOf(savedFrontiers);
        Map<String, Long> savedCounters = new HashMap<>();
        sequenceByTopic.forEach((topic, counter) -> savedCounters.put(topic, counter.get()));
        this.savedCounterByTopic = Map.copyOf(savedCounters);
        appliedFrontiers().byTopic().forEach((topic, frontier) -> {
            if (frontier > 0) restoredTopics.add(topic);
        });
    }

    /**
     * Protected constructor for testing purposes only.
     */
    protected ReplicationManager() {
        this.transport = null;
        this.coordinator = null;
        this.config = null;
        this.sequenceStatePath = null;
    }

    public void start() {
        if (running) {
            return;
        }
        running = true;
        // Wire the leader high-watermark supplier so heartbeats carry a real watermark even when the
        // ReplicationManager is assembled manually (without NGridNode). The follower reads this
        // watermark to drive the proactive cold-join sync (#129); the coordinator default (-1) starved
        // it, so a fresh follower never converged against a quiescent leader in manual assemblies (#131).
        //
        // The advertised watermark is the node's TOTAL APPLIED state frontier — for the leader this is
        // max(produced, applied), NOT just globalSequence. A follower that is PROMOTED to leader has a
        // globalSequence that counts only ITS OWN productions (it never produced while a follower), which
        // is BELOW the state it actually applied from the previous leader. Advertising the raw
        // globalSequence would make the promoted leader claim a watermark below its real state — and the
        // sync-before-reclaim gate would then let a returning higher-affinity peer reclaim after matching
        // only that understated frontier, i.e. with the incumbent's tail still unsynced. Using
        // max(globalSequence, lastApplied) keeps the advertised watermark on the same scale as every
        // follower's applied frontier, so the gate compares like with like.
        coordinator.setLeaderHighWatermarkSupplier(this::advertisedLeaderHighWatermark);
        // Issue #178: the heartbeat also carries the frontier PER TOPIC, so the gates below compare
        // like with like topic by topic instead of through the aggregated total.
        coordinator.setTopicFrontiersSupplier(this::advertisedTopicFrontiers);
        coordinator.setTopicPriority(config.priorityTopics());
        coordinator.setLeaderProductionSupplier(() -> producedSinceElection.get() > 0L);
        // Sync-before-reclaim (watermark gate): feed the coordinator the local APPLIED frontier and the
        // catch-up tolerance. The coordinator compares this against every peer's advertised watermark
        // (learned from heartbeats) to decide whether a returning higher-affinity node may reclaim
        // leadership (only once caught up) and whether an incumbent may step down (only once the
        // higher-affinity candidate has caught up). The threshold reuses joinSyncLagThreshold (#129).
        coordinator.setReplicationProgressGate(this::localAppliedForReclaim, config.joinSyncLagThreshold());
        coordinator.setLocalLeadershipEligibility(this::isLocallyEligibleForLeadership);
        // Dual-leader resolution (issue tems#9, D10c): when this node is the losing (lower-affinity)
        // side, discard the dual-window lineage and resync from the winner via the D8 machinery.
        coordinator.setDualLeaderYieldHook(this::onDualLeaderYield);
        // Orchestrated affinity handback (issue tems#9, D11): gate the coordinator's watermark reclaim
        // and let it suppress the epoch re-stamp / dual-leader contest while a handover is in flight.
        coordinator.setAffinityHandbackMode(config.affinityHandbackMode());
        coordinator.setHandoverInProgressSupplier(() -> handbackRole.get() != HandbackRole.NONE);
        // Nudge the coordinator to recompute leadership as our applied frontier advances, so a deferred
        // reclaim is promoted promptly once we catch up (membership/eviction ticks would also trigger it).
        timeoutScheduler.scheduleAtFixedRate(this::nudgeLeadershipOnCatchUp, 200, 200, TimeUnit.MILLISECONDS);
        if (isStreamMode()) {
            // Restore the applied progress metric from the durable per-topic frontiers so a clean
            // restart does not report 0 applied (the counter is otherwise per-session). A bootstrap,
            // if one happens, re-anchors it at the snapshot watermark.
            seedAppliedSequenceFromFrontier();
            detectUncleanRestartAndMarkBootstrap();
            markPendingBootstrapForRegisteredHandlers();
            // Relay retention mirrors the leader op-log window (#122): an over-retention
            // backlog is surfaced to the consumer and resolved by bootstrap, never silently
            // dropped (the clamp guarantees that).
            this.relayStore = new RelayStore(config.dataDirectory().resolve("relay"),
                    config.replicationLogRetentionTime(), config.relayDurability(),
                    config.relayGroupCommitInterval(), config.relayExpireAfterWrite());
            // Disk-backed op-log (the leader's binlog and stream source of truth). Initialized
            // regardless of role — a follower may be promoted to leader later and must already be
            // serving the stream from a durable window.
            this.resendLogStore = new ResendLogStore(config.dataDirectory().resolve("resend-log"),
                    config.resendLogSegmentMaxEntries(), config.resendLogSegmentMaxAge(),
                    config.resendLogSegmentMaxBytes(), config.replicationLogRetentionTime(),
                    config.resendLogMaxEntries(), config.resendLogMaxSegments(),
                    config.relayDurability() == RelayDurability.ALWAYS);
            // Start consumers for any handler registered before start() (normal flow registers after), each one only
            // after its topic got its numbers from the op-log.
            for (String topic : handlers.keySet()) {
                seedTopicFromOpLog(topic, true);
                ensureRelayApplyLoop(topic);
                ensureRelayFetchLoop(topic);
            }
        }
        transport.addListener(this);
        coordinator.addLeadershipListener(this);
        if (config.leaderPauseOnJoin()) {
            // Leader-pause-on-join (#129): detect joins (membership), have followers report progress, and
            // periodically re-evaluate the quiesce gate (release on catch-up / disconnect / timeout).
            coordinator.addMembershipListener(this);
            timeoutScheduler.scheduleAtFixedRate(this::checkJoinQuiesce, 200, 200, TimeUnit.MILLISECONDS);
        }
        if (config.leaderPauseOnJoin() || config.leaderPauseOnReclaim()) {
            // Both quiesce gates are driven by FOLLOWER_PROGRESS reports.
            long progressMs = Math.max(50L, config.followerProgressInterval().toMillis());
            timeoutScheduler.scheduleAtFixedRate(this::sendFollowerProgress, progressMs, progressMs,
                    TimeUnit.MILLISECONDS);
        }
        if (config.leaderPauseOnReclaim()) {
            // Quiesce-assisted reclaim (issue tems#9, D10b): engage on candidate approach, bound the
            // pause, abort (with cooldown) if the candidate never pairs up or leaves.
            timeoutScheduler.scheduleAtFixedRate(this::checkReclaimQuiesce, 200, 200, TimeUnit.MILLISECONDS);
        }
        if (config.affinityHandbackMode()) {
            // Orchestrated affinity handback (issue tems#9, D11): the candidate periodically checks
            // whether to request a handover; the interim leader bounds an in-flight handover (timeout
            // / candidate gone → abort and retain leadership).
            timeoutScheduler.scheduleAtFixedRate(this::maybeInitiateHandback, 200, 200, TimeUnit.MILLISECONDS);
            timeoutScheduler.scheduleAtFixedRate(this::checkHandover, 200, 200, TimeUnit.MILLISECONDS);
        }
        Duration timeout = config.operationTimeout();
        long periodMs = Math.max(100L, timeout.toMillis() / 2);
        timeoutScheduler.scheduleAtFixedRate(this::checkTimeouts, periodMs, periodMs, TimeUnit.MILLISECONDS);
        Duration retryInterval = config.retryInterval();
        long retryMs = Math.max(100L, retryInterval.toMillis());
        timeoutScheduler.scheduleAtFixedRate(this::retryPending, retryMs, retryMs, TimeUnit.MILLISECONDS);
        timeoutScheduler.scheduleAtFixedRate(this::checkStuckSyncs, 1000, 1000, TimeUnit.MILLISECONDS);
        timeoutScheduler.scheduleAtFixedRate(this::reportApplyLanes, APPLY_LANE_REPORT_PERIOD_MS,
                APPLY_LANE_REPORT_PERIOD_MS, TimeUnit.MILLISECONDS);
        // Coalesced off-lock persistence of the sequence state (dirty-flag flush)
        timeoutScheduler.scheduleAtFixedRate(this::flushSequenceStateIfDirty, 1000, 1000, TimeUnit.MILLISECONDS);
        // Periodic memory eviction for the operation audit log
        long cleanupPeriodMs = Math.max(5000L, timeout.toMillis() * 5);
        timeoutScheduler.scheduleAtFixedRate(this::trimLog, cleanupPeriodMs, cleanupPeriodMs, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        if (!running) {
            return;
        }
        stopped = true;
        boolean snapshotInstallsComplete;
        snapshotLifecycleLock.lock();
        try {
            snapshotInstallsComplete = snapshotInstalls.isEmpty() && failedSnapshotInstalls.isEmpty()
                    && relayPendingBootstrap.isEmpty();
            snapshotInstalls.clear();
            snapshotRequests.clear();
        } finally {
            snapshotLifecycleLock.unlock();
        }
        running = false;
        // Stop the RELAY_STREAM fetch loops first: they only pull and persist to the relay (no apply
        // state), so quiescing them before the apply loops keeps shutdown ordering simple and avoids a
        // late append racing the clean-marker.
        stopRelayFetchLoops();
        // Interrupt + wake the per-topic relay apply consumers, then JOIN them: no apply may be in
        // flight when we flush the final frontier and mark the shutdown clean — otherwise a thread still
        // inside handler.apply() could advance/poll the relay AFTER the flush, leaving durable state
        // ahead of the saved frontier under a clean marker (gaps/duplicates on the next start).
        List<Thread> relayThreads = new ArrayList<>(relayApplyThreads.values());
        for (Map.Entry<String, Thread> e : relayApplyThreads.entrySet()) {
            e.getValue().interrupt();
            Object sig = relaySignals.get(e.getKey());
            if (sig != null) {
                synchronized (sig) {
                    sig.notifyAll();
                }
            }
        }
        boolean allAppliersTerminated = true;
        for (Thread t : relayThreads) {
            try {
                t.join(5000);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            if (t.isAlive()) {
                allAppliersTerminated = false;
            }
        }
        relayApplyThreads.clear();
        boolean localAppliesDrained = drainApplyLanes();
        // Frontier is now consistent (no in-flight apply). Persist it, then mark the shutdown clean ONLY
        // if every applier actually terminated AND the final flush landed on disk; otherwise leave no
        // marker so the next start bootstraps (the safe side — a clean marker over a stale frontier
        // would replay/skip ops on restart).
        boolean frontierFlushed = flushSequenceStateIfDirty();
        cleanShutdownEligible = allAppliersTerminated && localAppliesDrained && frontierFlushed
                && snapshotInstallsComplete && !hasPendingLocalApplies();
        if (!cleanShutdownEligible) {
            LOGGER.warning("Skipping clean-shutdown marker (appliersTerminated=" + allAppliersTerminated
                    + ", localAppliesDrained=" + localAppliesDrained + ", frontierFlushed=" + frontierFlushed
                    + "); the next start bootstraps as a safety measure.");
        } else if (!cleanShutdownMarkerDeferred) {
            writeCleanShutdownMarker();
        }
        // 8.10.1: with a deferred marker the owner (NGridNode) still has to drain the handlers' own
        // durable state (the NMap async WAL writers) and calls markCleanShutdownIfEligible afterwards.
        transport.removeListener(this);
        coordinator.removeLeadershipListener(this);
        failAllPending("ReplicationManager stopped");
    }

    /**
     * Closes the apply lanes and waits a bounded time for the operations already in the op-log to be applied (8.16.0).
     *
     * @return whether all of them were; if not, the shutdown must not be declared clean
     */
    private boolean drainApplyLanes() {
        applyLanes.values().forEach(TopicApplyLane::close);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(APPLY_LANE_DRAIN_TIMEOUT_MS);
        boolean drained = true;
        try {
            for (TopicApplyLane lane : applyLanes.values()) {
                // Waits for the writes that reserved their place before the close; the later ones are refused.
                drained &= lane.awaitDrained(deadline);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        return drained;
    }

    /**
     * Detects whether the previous shutdown was unclean (no clean-shutdown marker). On a crash the
     * coalesced apply frontier may be behind — or lost entirely — so every relay topic with prior data
     * must bootstrap (the snapshot replaces local state, so a stale/lost frontier cannot duplicate the
     * non-idempotent queue OFFER by re-applying). The per-topic decision is made in {@link
     * #registerHandler} (which knows the topic) and the snapshot request is deferred to the apply loop
     * (so a follower syncs from the leader, never from itself).
     */
    private void detectUncleanRestartAndMarkBootstrap() {
        Path relayDir = config.dataDirectory().resolve("relay");
        relayUncleanRestart = RelayStore.isUncleanRestart(relayDir);
        // Issue tems#9, D8: the per-topic pending bootstrap only arms in registerHandler (the relay
        // dir names are hashed, so topics cannot be enumerated from disk). In wirings where handlers
        // register AFTER start(), the early heartbeats would otherwise advertise the seeded frontier
        // of a possibly dead lineage as a real watermark. This flag keeps the node un-advertisable
        // and ineligible from the FIRST heartbeat until the first handler arms (or no data exists).
        uncleanWithPriorRelayData = relayUncleanRestart && RelayStore.hasAnyTopicData(relayDir);
        RelayStore.consumeCleanMarker(relayDir);
        if (relayUncleanRestart) {
            LOGGER.warning("Unclean relay restart detected; topics with prior data will bootstrap from a "
                    + "fresh snapshot before applying (frontier may be stale or lost).");
        }
    }

    /**
     * Defers the clean-shutdown marker to the owner of this manager (8.10.1). By default {@link #stop()}
     * writes the marker as soon as the relay appliers terminated and the final frontier flush landed.
     * That is too early when the replicated handlers keep durable state of their own that is drained
     * only after the manager stops — the NMap async WAL writers {@code NGridNode.close()} closes after
     * this manager: a kill during that drain left a clean marker over an incomplete WAL, and the next
     * start resumed from the frontier without the bootstrap that would have restored the lost writes.
     * Once deferred, {@link #stop()} only records whether the shutdown is eligible and the owner calls
     * {@link #markCleanShutdownIfEligible(boolean)} after draining. Must be called before {@link #stop()}.
     *
     * <p><b>Internal:</b> part of the {@code NGridNode} lifecycle; not meant for application code.
     */
    public void deferCleanShutdownMarker() {
        cleanShutdownMarkerDeferred = true;
    }

    /**
     * Writes the clean-shutdown marker deferred by {@link #deferCleanShutdownMarker()} when {@link #stop()}
     * found the shutdown eligible (every relay applier terminated and the final frontier flush landed)
     * AND the owner drained the handlers' durable state. Without the marker the next start treats the
     * shutdown as unclean and bootstraps every topic with relay data from a fresh snapshot.
     *
     * <p><b>Internal:</b> part of the {@code NGridNode} lifecycle; not meant for application code.
     *
     * @param handlersDrained whether the owner closed and drained every handler's durable state
     * @return {@code true} when the marker was written
     */
    public boolean markCleanShutdownIfEligible(boolean handlersDrained) {
        if (!stopped || !cleanShutdownEligible) {
            return false;
        }
        if (!handlersDrained) {
            LOGGER.warning("Skipping clean-shutdown marker: the replicated handlers' durable state was not"
                    + " fully drained; the next start bootstraps as a safety measure.");
            return false;
        }
        writeCleanShutdownMarker();
        return isStreamMode();
    }

    private void writeCleanShutdownMarker() {
        if (!isStreamMode()) {
            return;
        }
        RelayStore.writeCleanMarker(config.dataDirectory().resolve("relay"));
    }

    public void registerHandler(String topic, ReplicationHandler handler) {
        applyLane(topic); // before the handler is visible, so no reader of the lanes misses a topic that takes writes
        if (isStreamMode()) {
            // Also before the handler is visible: this node may lead already, and a write must not get a number the
            // op-log has. Before start() there is no op-log yet; start() does it.
            seedTopicFromOpLog(topic, true);
        }
        handlers.put(topic, handler);
        if (isStreamMode()) {
            markPendingBootstrapIfNeeded(topic);
            // Tie the apply consumer to handler registration, not to start(): an op may reach
            // the relay before the handler exists (it is durably parked on disk until then),
            // but apply must not begin until the handler is available.
            ensureRelayApplyLoop(topic);
            ensureRelayFetchLoop(topic);
        }
    }

    /**
     * Declares that the owner of this manager still has handlers to register (8.11.2): until
     * {@link #markHandlersReady()} the node advertises no frontier, is not leader-eligible and neither
     * requests nor accepts an affinity handback. {@code NGridNode.start()} calls this before starting the
     * manager and {@link #markHandlersReady()} once every configured queue and map is registered — the
     * window in which a map still loading from disk left the node with a partial handler set while
     * the coordinator and the handback tick were already live (CTP incident, 8.11.2).
     *
     * <p><b>Internal:</b> part of the {@code NGridNode} lifecycle; not meant for application code.
     */
    public void deferHandlersReady() {
        handlersReady = false;
    }

    /**
     * Releases the readiness gate armed by {@link #deferHandlersReady()} and re-evaluates leadership so
     * the deferred election or handback happens promptly.
     *
     * <p><b>Internal:</b> part of the {@code NGridNode} lifecycle; not meant for application code.
     */
    public void markHandlersReady() {
        if (!handlersReady) {
            handlersReady = true;
            LOGGER.info("Replication handlers ready: the node may now advertise, lead and request a handback");
            coordinator.reevaluateLeadership();
        }
    }

    /**
     * Whether the owner finished registering its handlers (8.11.2). Observability mirror of the
     * readiness gate; always {@code true} for a manually assembled manager.
     *
     * <p><b>Internal:</b> part of the {@code NGridNode} lifecycle and its tests; not meant for
     * application code.
     *
     * @return {@code true} when the node may advertise, lead and take part in a handback
     */
    public boolean isHandlersReady() {
        return handlersReady;
    }

    /**
     * Whether an affinity handback is in flight on this node, in any role (8.11.2). On the candidate it
     * stays {@code true} from the request through the promotion until the {@code HANDBACK_COMPLETE} has
     * been sent — the window in which a second request must not be issued.
     *
     * <p><b>Internal:</b> observability hook of the handback state machine for the {@code NGridNode}
     * lifecycle and its tests; not meant for application code.
     *
     * @return {@code true} while a handback is in progress
     */
    public boolean isHandbackInProgress() {
        return handbackRole.get() != HandbackRole.NONE;
    }

    private long advertisedLeaderHighWatermark() {
        if (bootstrapGateEngaged()) {
            return -1L;
        }
        // Issue #178: one scale for both roles — the sum of the per-topic applied frontiers. On the
        // leader the frontier of a topic already covers everything it produced (advanceLeaderFrontier
        // on commit, and the D9 re-anchor on restart), so globalSequence no longer takes part.
        return getLastAppliedSequence();
    }

    private long localAppliedForReclaim() {
        return bootstrapGateEngaged() ? Long.MIN_VALUE : getLastAppliedSequence();
    }

    /**
     * The per-topic frontier vector this node advertises in heartbeats (issue #178): empty while the
     * bootstrap gate is engaged (the scalar watermark is {@code -1} then, and an empty vector reads as
     * "no vector" to peers, which fall back to that scalar), else {@link #appliedFrontiers()}.
     */
    private Map<String, Long> advertisedTopicFrontiers() {
        if (bootstrapGateEngaged()) {
            return Map.of();
        }
        return appliedFrontiers().byTopic();
    }

    private boolean isLocallyEligibleForLeadership() {
        return !bootstrapGateEngaged();
    }

    private boolean hasPendingRelayBootstrap() {
        return isStreamMode() && !relayPendingBootstrap.isEmpty();
    }

    /**
     * True while the node must not advertise its frontier nor accept leadership (issue tems#9, D8):
     * a per-topic bootstrap is pending (unclean restart or missing handler state, cleared only when the
     * snapshot INSTALLS), or the unclean restart was detected but no handler has registered yet to
     * arm the per-topic pending (the startup window where the seeded frontier of a possibly dead
     * lineage would otherwise leak into the first heartbeats as a real watermark).
     */
    private boolean bootstrapGateEngaged() {
        // 8.11.2: also engaged while the owner is still registering handlers — the D8 clause below only
        // held until the FIRST handler registered, so a later map (still loading from disk) left the
        // node advertising its disk frontier and eligible with a partial handler set.
        return hasPendingRelayBootstrap()
                || !handlersReady
                || (isStreamMode() && uncleanWithPriorRelayData && handlers.isEmpty());
    }

    private void markPendingBootstrapForRegisteredHandlers() {
        handlers.keySet().forEach(this::markPendingBootstrapIfNeeded);
    }

    private void markPendingBootstrapIfNeeded(String topic) {
        if (!isStreamMode()) {
            return;
        }
        ReplicationHandler handler = handlers.get(topic);
        boolean missingState = restoredTopics.contains(topic) && handler != null && !handler.hasRestoredState();
        boolean uncleanRelay = relayUncleanRestart
                && RelayStore.hasTopicData(config.dataDirectory().resolve("relay"), topic);
        if (!missingState && !uncleanRelay) {
            return;
        }
        if (armBootstrap(topic, missingState ? BootstrapReason.MISSING_STATE : BootstrapReason.UNCLEAN)) {
            // Missing handler state or an unclean relay requires bootstrap before applying,
            // regardless of the saved frontier. The snapshot is requested by the
            // apply loop once a leader is known and this node is a follower.
            LOGGER.info(() -> "Relay bootstrap pending for topic " + topic
                    + (missingState ? " because handler state was not restored" : " after unclean restart"));
            coordinator.reevaluateLeadership();
        }
    }

    public long getGlobalSequence() {
        return globalSequence.get();
    }

    /**
     * Total applied progress of this node: the SUM of the per-topic applied frontiers (issue #178).
     * Derived, never counted — a leader and a fully caught-up follower report the same number, and a
     * restart resumes it from the durable frontiers. For per-topic comparisons use
     * {@link #appliedFrontiers()}; this scalar only serves observability and peers that predate the
     * frontier vector.
     *
     * @return the sum of {@code nextExpected - 1} (or the produced counter, whichever is higher) over
     *         every replicated topic
     */
    public long getLastAppliedSequence() {
        return appliedFrontiers().total();
    }

    /**
     * The per-topic applied frontier vector of this node (issue #178): for every replicated topic
     * (registered handler, durable follower frontier or produced counter), the highest sequence this
     * node holds — {@code max(produced, nextExpected - 1)}. Read lock-free from the concurrent maps
     * (single-key reads are atomic; the lock only guards compound mutations), so it is safe on the
     * heartbeat and transport threads.
     *
     * @return the frontier vector (synthetic sequence-state keys excluded)
     */
    public TopicFrontiers appliedFrontiers() {
        Map<String, Long> frontiers = new HashMap<>();
        for (String topic : handlers.keySet()) {
            frontiers.put(topic, topicFrontier(topic));
        }
        for (String topic : nextExpectedSequenceByTopic.keySet()) {
            if (!TopicFrontiers.isSyntheticKey(topic)) {
                frontiers.put(topic, topicFrontier(topic));
            }
        }
        for (String topic : sequenceByTopic.keySet()) {
            if (!TopicFrontiers.isSyntheticKey(topic)) {
                frontiers.put(topic, topicFrontier(topic));
            }
        }
        return TopicFrontiers.of(frontiers);
    }

    /** Applied frontier of one topic: {@code max(produced, nextExpected - 1)}, never negative. */
    private long topicFrontier(String topic) {
        java.util.concurrent.atomic.AtomicLong counter = sequenceByTopic.get(topic);
        long produced = counter == null ? 0L : counter.get();
        long appliedFrontier = nextExpectedSequenceByTopic.getOrDefault(topic, 1L) - 1L;
        return Math.max(0L, Math.max(produced, appliedFrontier));
    }

    /**
     * The watermark this node currently advertises in heartbeats: {@code -1} while the bootstrap
     * gate is engaged (unclean restart with un-bootstrapped prior data — issue tems#9, D8), else
     * the applied frontier (leaders advertise {@code max(produced, applied)}). Observability mirror
     * of the heartbeat supplier — what peers' sync-before-reclaim gates actually see.
     *
     * @return the advertised high watermark, or {@code -1} while not advertisable
     */
    public long getAdvertisedHighWatermark() {
        return advertisedLeaderHighWatermark();
    }

    /**
     * Whether this node currently accepts leadership: {@code false} while the bootstrap gate is
     * engaged (a pending relay bootstrap, or an unclean restart with prior data before any handler
     * registered — issue tems#9, D8). Observability mirror of the coordinator eligibility hook.
     *
     * @return {@code true} when the node may lead
     */
    public boolean isLeadershipEligible() {
        return isLocallyEligibleForLeadership();
    }

    /**
     * Re-anchors the durable per-topic apply frontiers on the per-topic PRODUCED counters after a
     * restart (issue tems#9, D9). The applied progress itself is no longer seeded: it is derived from
     * these frontiers ({@link #appliedFrontiers()}, issue #178), so a restart resumes it automatically.
     */
    private void seedAppliedSequenceFromFrontier() {
        // D9 (issue tems#9): the FRONTIER must be re-anchored on the per-topic PRODUCED counter. An
        // ex-leader's frontier could be stale at the point it last applied as a follower (before #178
        // a leader never advanced it — advanceLeaderFrontier now does, but a sequence-state file written
        // by an older version, or one flushed before the last commits, still needs this), while
        // "_topic:{t}" holds everything it produced — and the node is the source of truth for its own
        // production. Leaving the stale frontier in place made a clean rejoin re-pull (and RE-APPLY!)
        // the node's own produced tail from the new leader's binlog, double-counting it into the
        // applied metric: the inflated counter armed a PREMATURE reclaim, then froze, the follower's
        // honest counter crossed it ~20 heartbeats later, and gate A evicted the leader into a
        // leaderless mutual-deferral stalemate.
        acquireSequenceLock();
        try {
            sequenceByTopic.forEach((topic, seq) -> {
                long produced = seq.get();
                if (produced <= 0L) {
                    return;
                }
                Long frontier = nextExpectedSequenceByTopic.get(topic);
                if (frontier == null || frontier < produced + 1L) {
                    nextExpectedSequenceByTopic.put(topic, produced + 1L);
                    sequenceStateDirty = true;
                }
            });
        } finally {
            sequenceBufferLock.unlock();
        }
    }

    /**
     * Makes the topic number its next operation after everything its op-log holds (8.16.0). The leader writes an
     * operation to the op-log before applying it, while the counters reach the disk up to about a second later. After a
     * crash of the process the saved counter could be behind the op-log, and the new operations got numbers already
     * given to others: a follower up to date never received them.
     *
     * <p>The produced counter and the next expected sequence go up to the newest sequence of the op-log, never down.
     * Nothing is applied: the op-log does not say which of its last operations this node applied, and a queue would
     * take them twice. The ones it had not applied were never confirmed to their writer, but a map
     * saves asynchronously and may also have lost some that it had applied and confirmed. Followers get both kinds from
     * the op-log; the {@value #SEQUENCE_SEEDED_MARKER} line says how many may be in that case.
     *
     * <p>Runs once per topic, before its handler is visible (or, for a handler registered before {@link #start()},
     * before its relay loops), so the pull cursor of the topic is anchored on the new value.
     *
     * <p><b>Invariant.</b> While the op-log does not open, the topic neither takes writes, nor answers a stream fetch
     * or a snapshot request, nor fetches, nor applies its relay: every one of these paths asks here first, and so
     * tries again. Only the topic stops: a node that leads releases it from the drain gate
     * ({@link #maybeReleaseRelayDrainGate}) and refuses its writes on its own ({@link #refusalOfUnnumberedTopic}).
     *
     * @param retryNow whether to try even right after a failure; the relay loops, which come back several times a
     *                 second, do not, because an attempt may read the whole op-log
     * @return whether the topic has its numbers; {@code false} when the op-log is not there or does not open
     */
    private boolean seedTopicFromOpLog(String topic, boolean retryNow) {
        if (opLogSeededTopics.contains(topic)) {
            return true;
        }
        ReentrantLock seedLock = opLogSeedLocks.computeIfAbsent(topic, ignored -> new ReentrantLock());
        seedLock.lock();
        try {
            if (opLogSeededTopics.contains(topic)) {
                return true;
            }
            ResendLogStore store = resendLogStore;
            if (store == null) {
                return false; // not started yet, or closed
            }
            OpLogOpenFailure failure = opLogOpenFailures.get(topic);
            if (!retryNow && failure != null
                    && System.nanoTime() - failure.lastAttemptNanos < OPLOG_OPEN_RETRY_NANOS) {
                return false;
            }
            long newest;
            try {
                newest = store.logFor(topic).newestSequence();
                raiseSequencesTo(topic, newest);
            } catch (RuntimeException e) {
                reportOpLogOpenFailure(topic, store.directoryOf(topic), e);
                return false;
            }
            noteOpLogUsable(topic, store, newest);
            reportOperationsInDoubt(topic, newest);
            return true;
        } finally {
            seedLock.unlock();
        }
    }

    /** Failed attempts to open the op-log of a topic. Written under the topic's lock in {@link #opLogSeedLocks}. */
    private static final class OpLogOpenFailure {
        private long failures;
        private long lastAttemptNanos;
        private long lastLoggedNanos;
    }

    /** The topic has its numbers. Called under its lock in {@link #opLogSeedLocks}, with the op-log open. */
    private void noteOpLogUsable(String topic, ResendLogStore store, long newest) {
        OpLogOpenFailure failure = opLogOpenFailures.get(topic);
        if (opLogSeededTopics.add(topic) && failure != null) {
            LOGGER.info(OPLOG_OPEN_RECOVERED_MARKER + " topic=" + topic + " dir=" + store.directoryOf(topic)
                    + " failures=" + failure.failures + " opLogNewest=" + newest);
        }
    }

    /**
     * Empties the op-log of a replaced lineage and only then SETs the produced counter and the next expected sequence
     * of the topic to {@code watermark} (8.16.0). Its tail above the watermark is dead and would be served verbatim to
     * a follower fetching that range after a later promotion; the stream rebuilds the log from watermark+1.
     *
     * <p><b>Order.</b> The op-log goes first because a crash in between must leave old numbers over an empty log, never
     * the new numbers over the old log: the next start raises the numbers to whatever the log holds
     * ({@link #seedTopicFromOpLog}). Both steps run under the topic's seed lock, so no seeding reads the old log and
     * raises the numbers after the SET.
     *
     * @return whether nothing of the old op-log is left; when {@code false} with {@code requireEmptyOpLog}, the numbers
     *         were not touched
     */
    private boolean restartTopicNumbering(String topic, long watermark, boolean requireEmptyOpLog) {
        ReentrantLock seedLock = opLogSeedLocks.computeIfAbsent(topic, ignored -> new ReentrantLock());
        seedLock.lock();
        try {
            ResendLogStore store = resendLogStore;
            boolean emptied = store == null ? !isStreamMode() : truncateOpLog(topic, store);
            if (!emptied && requireEmptyOpLog) {
                return false;
            }
            sequenceByTopic.computeIfAbsent(topic, k -> new java.util.concurrent.atomic.AtomicLong())
                    .set(watermark);
            acquireSequenceLock();
            try {
                nextExpectedSequenceByTopic.put(topic, watermark + 1);
                sequenceStateDirty = true;
            } finally {
                sequenceBufferLock.unlock();
            }
            if (emptied && store != null) {
                noteOpLogUsable(topic, store, -1L);
            }
            return emptied;
        } finally {
            seedLock.unlock();
        }
    }

    private static boolean truncateOpLog(String topic, ResendLogStore store) {
        try {
            return store.logFor(topic).truncate();
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Cannot open the op-log of topic " + topic + " to empty it", e);
            return false;
        }
    }

    /** Logs at most once per interval per topic, with the failures so far. */
    private void reportOpLogOpenFailure(String topic, Path directory, RuntimeException cause) {
        OpLogOpenFailure failure = opLogOpenFailures.computeIfAbsent(topic, ignored -> new OpLogOpenFailure());
        long now = System.nanoTime();
        failure.failures++;
        failure.lastAttemptNanos = now;
        if (failure.failures > 1L && now - failure.lastLoggedNanos < OPLOG_OPEN_FAILED_LOG_INTERVAL_NANOS) {
            return;
        }
        failure.lastLoggedNanos = now;
        LOGGER.log(Level.SEVERE, OPLOG_OPEN_FAILED_MARKER + " topic=" + topic + " dir=" + directory + " failures="
                + failure.failures + " cause=" + cause
                + " action=refuse: writes to the topic are refused, fetches and snapshot requests of it are not answered"
                + " and this node does not follow it until the op-log opens; retried on each write and each fetch."
                + " Check the disk, the permissions and the files of that directory.", cause);
    }

    /**
     * Why a write of the topic cannot take a sequence now, or {@code null} when it can (8.16.0). Called under the
     * emission lock of the topic, before the sequence is taken.
     *
     * <p>A topic whose op-log did not open leaves the drain gate with its relay as it was. Once the op-log opens, its
     * writes still wait for the relay loop to apply what the former leader left there.
     */
    private IllegalStateException refusalOfUnnumberedTopic(String topic) {
        if (!isStreamMode() || hasUsableOpLog(topic)) {
            return null;
        }
        if (!seedTopicFromOpLog(topic, true)) {
            return new IllegalStateException("The op-log of topic " + topic + " does not open, write rejected");
        }
        if (opLogOpenFailures.containsKey(topic)) {
            try {
                if (relayFor(topic).peek().isPresent()) {
                    return new LeaderSyncingException("Leader still applies what the former leader left of topic "
                            + topic + ", write rejected");
                }
            } catch (IOException | RuntimeException e) {
                return new LeaderSyncingException("Leader cannot read the relay of topic " + topic
                        + ", write rejected", e);
            }
            opLogOpenFailures.remove(topic);
        }
        return null;
    }

    /** Raises, never lowers, the produced counter and the applied frontier of the topic to {@code sequence}. */
    private void raiseSequencesTo(String topic, long sequence) {
        if (sequence <= 0L) {
            return;
        }
        acquireSequenceLock();
        try {
            sequenceByTopic.computeIfAbsent(topic, ignored -> new java.util.concurrent.atomic.AtomicLong())
                    .accumulateAndGet(sequence, Math::max);
            nextExpectedSequenceByTopic.merge(topic, sequence + 1L, Math::max);
            sequenceStateDirty = true;
        } finally {
            sequenceBufferLock.unlock();
        }
    }

    /** Logs the operations of the op-log above the saved frontier: this node may not have applied all of them. */
    private void reportOperationsInDoubt(String topic, long newest) {
        long savedFrontier = savedFrontierByTopic.getOrDefault(topic, 0L);
        if (newest <= savedFrontier) {
            return;
        }
        LOGGER.warning(() -> SEQUENCE_SEEDED_MARKER + " topic=" + topic + " savedFrontier=" + savedFrontier
                + " savedCounter=" + savedCounterByTopic.getOrDefault(topic, 0L) + " opLogNewest=" + newest
                + " inDoubt=" + (newest - savedFrontier) + " uncleanRestart=" + relayUncleanRestart
                + ": operations " + (savedFrontier + 1L) + ".." + newest + " are in the op-log and the saved state does"
                + " not say whether this node applied them. The frontier is saved about once per second, so after a"
                + " process crash most or all of them are usually already applied. The ones missing here"
                + " were never confirmed to their writer, or were confirmed and lost before a map saved them to disk."
                + " They are not re-applied, and any follower, a new one included, still gets them from the op-log."
                + " If this node installs a snapshot from a leader, this no longer applies.");
    }

    /**
     * Returns the current number of entries in the applied-operations dedup set.
     * Intended for testing and observability.
     */
    public int getAppliedSetSize() {
        acquireSequenceLock();
        try {
            return applied.size();
        } finally {
            sequenceBufferLock.unlock();
        }
    }

    /**
     * Returns the current number of entries in the operation audit log.
     * Intended for testing and observability.
     */
    public int getOperationLogSize() {
        return log.size();
    }

    public boolean isLeaderSyncing() {
        return leaderSyncing.get();
    }

    /**
     * Periodic nudge for sync-before-reclaim (watermark gate): when this node is a deferring follower
     * that has now caught up to the cluster's max peer watermark, ask the coordinator to recompute
     * leadership so the deferred affinity reclaim is promoted promptly (rather than waiting for the next
     * membership/eviction tick). No-op when we already lead or when no peer is ahead. The authoritative
     * decision still lives in {@link ClusterCoordinator#recomputeLeader()}; this only reduces latency.
     */
    private void nudgeLeadershipOnCatchUp() {
        if (!running || coordinator.isLeader() || hasPendingRelayBootstrap()) {
            return;
        }
        try {
            long maxPeer = coordinator.maxActivePeerHighWatermark();
            if (maxPeer < 0) {
                return; // no peer ahead — nothing deferred (lead-while-alone is handled by recompute)
            }
            // Issue #178: caught up = no eligible peer ahead, decided per topic by the coordinator.
            if (!coordinator.localBehindEligiblePeer()) {
                coordinator.reevaluateLeadership();
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "nudgeLeadershipOnCatchUp failed", t);
        }
    }

    /**
     * Epoch-millis timestamp of the oldest unapplied relay entry for {@code topic} (the relay head),
     * or {@link Long#MAX_VALUE} when there is no relay/entry. Backs the public
     * {@link #getRelayHeadAgeMillis(String)} apply-lag metric.
     */
    private long relayHeadTimestamp(String topic) {
        RelayStore store = relayStore;
        if (store == null) {
            return Long.MAX_VALUE;
        }
        try {
            return store.relayFor(topic).peekRecord()
                    .map(record -> record.meta().getTimestamp())
                    .orElse(Long.MAX_VALUE);
        } catch (Exception e) {
            LOGGER.log(Level.FINE, "Relay head-age read failed for topic " + topic, e);
            return Long.MAX_VALUE;
        }
    }

    /**
     * Exposes the configured replication operation timeout for callers that need to
     * bound their waiting time (e.g. higher-level services calling
     * {@code future.get(...)}).
     */
    public Duration operationTimeout() {
        return config.operationTimeout();
    }

    /**
     * Replicates an operation. Equivalent to {@link #replicate(String, Object, Integer)} with no quorum override.
     *
     * @param topic   the replication topic
     * @param payload the payload applied locally and shipped to followers
     * @return a future completed when the operation commits on the leader
     */
    public CompletableFuture<ReplicationResult> replicate(String topic, Object payload) {
        return replicate(topic, payload, null);
    }

    /**
     * Replicates an operation with an optional quorum override.
     *
     * <p>{@code quorumOverride} is accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only
     * follower ingest mode, a write is confirmed once applied to the leader's durable op-log, and replication to
     * followers is asynchronous.
     *
     * <p>A {@link ReplicationHandler#apply} may call this method, but it must not wait, directly or indirectly, for the
     * result of a write of its own topic, which is applied only after that {@code apply} returns (8.16.0). The same
     * goes for a dependent stage of the returned future, which may run on the thread that applies the topic. On that
     * thread, {@code get}, with or without a timeout, and {@code join} on an unfinished write of the topic, or on a
     * future derived from it by its own methods, throw {@link IllegalStateException}. A result already known is
     * returned as usual, and so is one of another topic, as long as the topics do not wait for each other. Waits
     * through another thread, through {@link CompletableFuture#allOf}, {@link CompletableFuture#anyOf} of two or more
     * futures or {@link CompletableFuture#minimalCompletionStage()}, and cycles between topics, are not detected and
     * last until the operation times out.
     *
     * @param topic          the replication topic
     * @param payload        the payload applied locally and shipped to followers
     * @param quorumOverride the requested quorum, or {@code null} for the configured one
     * @return a future completed when the operation commits on the leader
     */
    public CompletableFuture<ReplicationResult> replicate(String topic, Object payload, Integer quorumOverride) {
        return replicate(topic, payload, payload, quorumOverride);
    }

    /**
     * Replicates an operation, allowing the leader's local apply to use a payload
     * distinct from the one shipped to followers.
     *
     * <p>The {@code wirePayload} is what travels to followers and is recorded in the
     * resend log (it must be serialization-stable across the transport, e.g. the
     * {@code byte[]} produced by {@code MapReplicationCodec}). The
     * {@code localApplyPayload} is handed to the local {@link ReplicationHandler#apply}
     * on this (leader) node only. Passing the live command object as
     * {@code localApplyPayload} lets the leader keep the original value instance in
     * its local state (leader-local by-reference), while followers still receive the
     * serialized, type-faithful copy.
     *
     * <p>When {@code wirePayload == localApplyPayload} this behaves exactly like the
     * single-payload overload.
     *
     * <p>{@code quorumOverride} is accepted, but does not change write confirmation: in {@code RELAY_STREAM}, the only
     * follower ingest mode, a write is confirmed once applied to the leader's durable op-log, and replication to
     * followers is asynchronous.
     */
    public CompletableFuture<ReplicationResult> replicate(String topic, Object wirePayload,
            Object localApplyPayload, Integer quorumOverride) {
        long epoch = coordinator.getLeaderEpoch(); // the leadership this write is for
        checkAcceptsWrites();
        if (!handlers.containsKey(topic)) {
            throw new IllegalArgumentException("No replication handler registered for topic: " + topic);
        }
        reachWriteStage(WriteStage.CHECKED);
        // Closed in every outcome: whatever does not reach the lane gives its place back.
        try (TopicApplyLane.Reservation reservation = reserveApplyLane(topic)) {
            reachWriteStage(WriteStage.RESERVED);
            checkAcceptsWrites();
            if (coordinator.getLeaderEpoch() != epoch) {
                // Leadership lost and won back since the first check, or a new term adopted meanwhile.
                throw new LeaderSyncingException("Leadership changed while the write was starting, write rejected");
            }
            reachWriteStage(WriteStage.ACCEPTED);
            UUID operationId = UUID.randomUUID();
            PendingOperation operation = new PendingOperation(operationId, topic, wirePayload, localApplyPayload,
                    epoch, requiredQuorum(quorumOverride),
                    reservation == null ? new CompletableFuture<>() : reservation.newResult());
            pending.put(operationId, operation);
            log.put(operationId, new ReplicatedRecord(operationId, topic, wirePayload, OperationStatus.PENDING));

            // Local node acknowledges receipt, but defers application until quorum
            operation.ack(transport.local().nodeId());

            replicateToFollowers(operation, reservation);
            return operation.future();
        }
    }

    private static void reachWriteStage(WriteStage stage) {
        java.util.function.Consumer<WriteStage> hook = AT_WRITE_STAGE_FOR_TEST;
        if (hook != null) {
            hook.accept(stage);
        }
    }

    /**
     * Refuses the write when this node cannot take one now. {@link #replicate} calls it before and after reserving a
     * place in the apply lane of the topic (8.16.0).
     *
     * <p><b>Invariant.</b> The writer reserves and then reads the state of the node. Whoever takes the right to write
     * away (demotion, handback freeze, stop) changes that state and then reads the reservations. One of the two always
     * sees the other: a write either is refused, or is waited for by the relay drain, the relay fetch, the handback
     * grant, the snapshot install and the shutdown. This holds because every reservation is written and read under the
     * lane lock, and every signal read here is volatile: {@code stopped}, {@code leaderSyncing},
     * {@code joinQuiescing}, {@code reclaimQuiescing} and {@code handoverFreezing} in this class, and the leader, the
     * epoch and the lease in {@link ClusterCoordinator}. A plain field on either side would break it.
     *
     * <p>The epoch covers a leadership lost and won back between the two checks: the coordinator raises it on every
     * demotion, before any later promotion.
     *
     * <p>The first check keeps a caller that insists on a node that refuses writes from taking reservations. The
     * reservation is taken with no lock held, and who waits for one holds no lock the writer needs.
     */
    private void checkAcceptsWrites() {
        if (stopped) {
            throw new IllegalStateException("ReplicationManager is shutting down; write rejected");
        }
        if (!coordinator.isLeader()) {
            throw new IllegalStateException("Replication can only be initiated by the leader");
        }
        // Gate writes while this node, although leader, is still catching up from a peer. Accepting
        // a write now would advance from stale state and overwrite the previous leader's progress —
        // defense in depth that closes the divergence window for ALL backends (queue and map).
        if (isLeaderSyncing()) {
            throw new LeaderSyncingException(
                    "Leader is syncing (catch-up in progress), write rejected to prevent stale-state divergence");
        }
        if (config.leaderPauseOnJoin() && isJoinQuiescing()) {
            // Leader-pause-on-join (#129): a not-caught-up follower is joining; pause production until it
            // drains so convergence is deterministic (no firehose during bootstrap). Bounded + released
            // on catch-up/disconnect/timeout. Mirror of the failover drain-gate, on the join path.
            throw new LeaderSyncingException(
                    "Leader is quiescing for a joining follower (catch-up in progress), write rejected");
        }
        if (config.leaderPauseOnReclaim() && isReclaimQuiescing()) {
            // Quiesce-assisted reclaim (issue tems#9, D10b): a higher-affinity candidate is within the
            // approach threshold; pause production so it pairs up EXACTLY and the handoff completes —
            // under a firehose the in-flight delta would otherwise never zero. Bounded + cooldown.
            throw new LeaderSyncingException(
                    "Leader is quiescing for an affinity handoff (candidate pairing up), write rejected");
        }
        if (handoverFreezing.get()) {
            // Orchestrated affinity handback (issue tems#9, D11): production is frozen at the handover
            // watermark while the returning higher-affinity candidate installs a full snapshot and cuts
            // over. Nothing may get a sequence above the frozen watermark until the handover completes or
            // aborts — defense in depth even if the app's consumer pause races a straggler thread.
            throw new LeaderSyncingException(
                    "Leader is frozen for an affinity handback (snapshot handover in progress), write rejected");
        }
        if (!coordinator.hasValidLease()) {
            throw new LeaseExpiredException("Leader lease expired, write rejected to prevent data divergence");
        }
    }

    private int requiredQuorum(Integer override) {
        if (isStreamMode()) {
            // RELAY_STREAM is ASYNC: the leader commits on its own durable op-log (the binlog) and
            // never blocks on followers, which pull the stream at their own pace. (Semi-sync, which
            // waits for a follower receipt before acking the client, is a separate opt-in.)
            return 1;
        }
        int requested = override != null ? override : config.quorum();
        if (requested < 1) {
            requested = 1;
        }
        if (config.strictConsistency()) {
            return requested;
        }
        int members = coordinator.activeMembers().size();
        if (members == 0) {
            members = 1;
        }
        return Math.max(1, Math.min(requested, members));
    }

    private void replicateToFollowers(PendingOperation operation, TopicApplyLane.Reservation reservation) {
        ReentrantLock emissionLock = leaderEmissionLock(operation.topic);
        emissionLock.lock();
        try {
            IllegalStateException refusal = refusalOfUnnumberedTopic(operation.topic);
            if (refusal != null) {
                failOperation(operation, refusal); // nothing of the write remains: no sequence, no op-log record
                return;
            }
            globalSequence.incrementAndGet();
            producedSinceElection.incrementAndGet();
            long seq = nextSequenceForTopic(operation.topic);
            operation.sequence = seq;

            // Persist sequence state for leader recovery (coalesced; flushed off the hot path)
            sequenceStateDirty = true;

            // RELAY_STREAM: the durable op-log (binlog) is the ONLY delivery path to followers, so it
            // must be written BEFORE the write is acked. If the append fails, rewind the per-topic
            // sequence (held under the emission lock, so safe and contiguous — no permanent hole that
            // would stall followers) and fail the write instead of acking a record that is absent from
            // the stream source.
            if (isStreamMode() && !appendStreamOpLog(operation, seq)) {
                rollbackTopicSequence(operation.topic, seq);
                globalSequence.decrementAndGet(); // C4: the production counter must not count a failed emission
                failOperation(operation, new IllegalStateException(
                        "RELAY_STREAM op-log append failed (seq " + seq + ", topic " + operation.topic
                                + "); write not durable in the stream source"));
                return;
            }

            // RELAY_STREAM does NOT push: the leader records the op in its durable op-log (the binlog,
            // appended above and indexed in completeOperation) and followers PULL it as a sequential
            // stream via RELAY_STREAM_FETCH. The local node already acked on receipt, so checkCompletion
            // commits the (async, quorum-1) write here.
            if (config.leaderLocalApply()) {
                // Only the emission enqueues, still under its lock: that is what makes the lane order the sequence
                // order. The lane commits the operation when it applies it.
                enqueueLocalApply(operation, handlers.get(operation.topic), reservation);
            }
            operation.markEmitted();
            checkCompletion(operation);
        } finally {
            emissionLock.unlock();
        }
    }

    /**
     * Appends a committed operation's frame to the durable op-log (binlog) for RELAY_STREAM, returning
     * {@code false} on failure so the caller can fail the write rather than ack a record absent from
     * the stream source. Called under the per-topic emission lock.
     */
    private boolean appendStreamOpLog(PendingOperation operation, long seq) {
        ResendLogStore store = resendLogStore;
        if (store == null) {
            return false; // stream mode always initializes the op-log; defensive
        }
        ReplicationHandler handler = handlers.get(operation.topic);
        if (handler == null) {
            return false;
        }
        try {
            byte[] payloadBytes = handler.encodePayload(operation.payload);
            RelayEntry entry = new RelayEntry(operation.epoch, seq, operation.topic, operation.operationId,
                    payloadBytes);
            return store.append(operation.topic, seq, System.currentTimeMillis(), RelayEntryCodec.encode(entry));
        } catch (Exception e) {
            LOGGER.log(Level.WARNING, "RELAY_STREAM op-log append failed for seq " + seq
                    + " (topic " + operation.topic + ")", e);
            return false;
        }
    }

    /**
     * Rewinds the per-topic sequence counter from {@code seq} to {@code seq-1} so a failed emission does
     * not burn the sequence (which would leave a permanent op-log hole). Safe only under the per-topic
     * emission lock, where no other emission for the topic can race.
     */
    private void rollbackTopicSequence(String topic, long seq) {
        java.util.concurrent.atomic.AtomicLong counter = sequenceByTopic.get(topic);
        if (counter != null) {
            counter.compareAndSet(seq, seq - 1);
        }
        sequenceStateDirty = true;
    }

    /** 8.10.1: sequences whose leader-local apply is queued or running, per topic (see checkCompletion). */
    private java.util.NavigableSet<Long> localAppliesInFlight(String topic) {
        return localAppliesInFlightByTopic.computeIfAbsent(topic,
                k -> new java.util.concurrent.ConcurrentSkipListSet<>());
    }

    /**
     * Whether some operation already accepted by this leader still lacks its local apply (8.10.1): one
     * still pending (not completed, not applied) or one whose asynchronous apply is queued or running. A write that
     * reserved its place in a lane counts too (8.16.0), since it may already have passed every check.
     */
    private boolean hasPendingLocalApplies() {
        for (PendingOperation operation : pending.values()) {
            if (!operation.isDone() && !operation.isLocallyApplied()) {
                return true;
            }
        }
        for (java.util.NavigableSet<Long> inFlight : localAppliesInFlightByTopic.values()) {
            if (!inFlight.isEmpty()) {
                return true;
            }
        }
        for (TopicApplyLane lane : applyLanes.values()) {
            if (lane.hasPending()) {
                return true;
            }
        }
        return false;
    }

    private ReentrantLock leaderEmissionLock(String topic) {
        return leaderEmissionLocksByTopic.computeIfAbsent(topic, ignored -> new ReentrantLock());
    }

    private void retryPending() {
        try {
            if (!running || !coordinator.isLeader()) {
                return;
            }
            // RELAY_STREAM does not push: followers pull committed ops from the durable op-log, so the
            // only retry work here is to re-drive the (async, quorum-1) commit of any still-pending op.
            for (PendingOperation operation : pending.values()) {
                if (operation.isDone()) {
                    continue;
                }
                checkCompletion(operation);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.SEVERE, "Unexpected error in retryPending loop", t);
        }
    }

    /**
     * Acquires {@link #sequenceBufferLock} with a bounded wait. Callers MUST follow the
     * {@code acquireSequenceLock(); try { ... } finally { sequenceBufferLock.unlock(); }} idiom: on a
     * timeout this throws BEFORE the {@code try}, so the {@code finally} never runs and no spurious
     * unlock happens. A timeout indicates a stuck/orphaned lock; the caller aborts and the operation
     * is retried or recovered via re-sync — far better than parking forever and freezing the node.
     */
    private void acquireSequenceLock() {
        try {
            if (!sequenceBufferLock.tryLock(LOCK_ACQUIRE_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Timed out after " + LOCK_ACQUIRE_TIMEOUT_MS
                        + "ms acquiring sequenceBufferLock (possible orphaned lock); aborting to recover");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while acquiring sequenceBufferLock", e);
        }
    }

    /**
     * Commits the operation once its quorum is met. A no-op until the operation is emitted (8.16.0): it enters
     * {@code pending} and takes the local ack before the emission lock, and {@code retryPending} or
     * {@code onPeerDisconnected}, which take no lock, used to apply it without a sequence and before the op-log.
     * With {@code leaderLocalApply} it is always a no-op: the lane commits the operation, and those two callers must
     * not enqueue it, because the next sequence could get there first.
     */
    private void checkCompletion(PendingOperation operation) {
        if (config.leaderLocalApply() || !operation.isEmitted() || operation.isCommitted()) {
            return;
        }
        if (operation.ackCount() >= operation.quorum) {
            // External engine owns the authoritative state (delta-shipping op-log): skip the
            // redundant leader-local apply and commit + INDEX the operation SYNCHRONOUSLY now
            // that quorum is met, so it is immediately resendable to a catching-up follower.
            // Indexing at the end of the async apply (what the lane does with leaderLocalApply=true) let
            // the resend index lag the send frontier by the whole apply backlog under high
            // throughput, which made frontier resends impossible → perpetual snapshot fallback.
            if (operation.markCommitStarted()) {
                operation.markLocalApplied();
                completeOperation(operation);
            }
        }
    }

    /**
     * Reserves the place of a write in the apply lane of the topic, or refuses the write when the lane cannot take it
     * (8.16.0). Nothing of a refused write remains: no sequence, no op-log record, no pending entry. The refusal is of
     * this topic only: it never raises {@code leaderSyncing}. See {@link #checkAcceptsWrites()} for what the
     * reservation protects.
     *
     * @return the reservation, or {@code null} without {@code leaderLocalApply}, where there is no local apply to order
     */
    private TopicApplyLane.Reservation reserveApplyLane(String topic) {
        if (!config.leaderLocalApply()) {
            return null;
        }
        TopicApplyLane lane = applyLane(topic);
        if (stopped) {
            lane.close(); // created, or about to be used, after stop() went through the lanes
        }
        TopicApplyLane.Reservation reservation = lane.reserve();
        switch (reservation.admission()) {
            case ACCEPTED -> {
            }
            case CLOSED -> throw new IllegalStateException("ReplicationManager is shutting down; write rejected");
            case STALLED -> {
                TopicApplyLane.Stall stall = lane.status().lastStall();
                throw new LeaderSyncingException("Leader cannot apply sequence " + stall.sequence() + " of topic "
                        + topic + " because of a storage failure and is retrying, write rejected", stall.cause());
            }
            case FULL -> throw new LeaderSyncingException("Leader has too many writes of topic " + topic
                    + " waiting to be applied, write rejected");
        }
        return reservation;
    }

    /** What to add to the timeout of a write whose topic a storage failure stopped; empty when none did. */
    private String describeStall(String topic) {
        TopicApplyLane lane = applyLanes.get(topic);
        TopicApplyLane.Stall stall = lane == null ? null : lane.status().stall();
        return stall == null ? "" : "; topic " + topic + " is stopped by a storage failure at sequence "
                + stall.sequence() + ": " + stall.cause();
    }

    private TopicApplyLane applyLane(String topic) {
        return applyLanes.computeIfAbsent(topic, TopicApplyLane::new);
    }

    /**
     * Whether operations this node accepted as leader of the topic still wait for their local apply, or a write is on
     * its way to the op-log. Ask it only after seeing that this node does not lead: see {@link #checkAcceptsWrites()}.
     */
    private boolean hasPendingLaneApplies(String topic) {
        TopicApplyLane lane = applyLanes.get(topic);
        return lane != null && lane.hasPending();
    }

    /** Topics whose apply lane is stopped by a storage failure. */
    private Set<String> topicsStalledOnStorage() {
        Set<String> stalled = new TreeSet<>();
        applyLanes.forEach((topic, lane) -> {
            if (lane.status().stall() != null) {
                stalled.add(topic);
            }
        });
        return stalled;
    }

    /**
     * Whether this node knows where the topic stands, as leader: its op-log opened and nothing a former leader left
     * waits in its relay (8.16.0). Reads known state only, no file. Once {@code true} it stays so.
     */
    private boolean hasUsableOpLog(String topic) {
        return opLogSeededTopics.contains(topic) && !opLogOpenFailures.containsKey(topic);
    }

    /** Topics this node serves without a usable op-log: see {@link #hasUsableOpLog}. */
    private Set<String> topicsWithoutUsableOpLog() {
        Set<String> unusable = new TreeSet<>(handlers.keySet());
        unusable.removeIf(this::hasUsableOpLog);
        return unusable;
    }

    /**
     * Hands an operation the op-log accepted to its lane. The only caller is the emission itself, under the topic's
     * emission lock, so the lane order is the sequence order. The sequence is tracked until the apply returns, even if the
     * operation times out and leaves {@code pending} meanwhile: the apply still happens, in its turn (8.10.1).
     */
    private void enqueueLocalApply(PendingOperation operation, ReplicationHandler handler,
            TopicApplyLane.Reservation reservation) {
        java.util.NavigableSet<Long> inFlight = localAppliesInFlight(operation.topic);
        inFlight.add(operation.sequence);
        if (!reservation.enqueue(new LeaderLocalApply(operation, handler, inFlight))) {
            // The stop gave up on the lane meanwhile: the op-log has the operation and this node will not apply it. The
            // sequence stays tracked, so the shutdown is not declared clean.
            failOperation(operation, new RejectedExecutionException("ReplicationManager stopped before the local"
                    + " apply of sequence " + operation.sequence + " of topic " + operation.topic));
        }
    }

    /** What was already logged about one apply lane. */
    private static final class ApplyLaneReport {
        private boolean announced;
        private long announcedAtNanos;
        /** Whether the node led when the lane was announced: a change of role is announced at once. */
        private boolean announcedAsLeader;
        /** Whether the lane was announced as unable to recover by itself: finding that out is announced at once. */
        private boolean announcedAsPermanent;
        /** Start of the latest stall already seen, so one shorter than the inspection period is not missed. */
        private TopicApplyLane.Stall seenStall;
    }

    /**
     * Makes a stopped apply lane visible, with a limited frequency per topic, and says when it moves again. A lane
     * whose thread died gets another one here.
     */
    private void reportApplyLanes() {
        if (!running) {
            return;
        }
        for (Map.Entry<String, TopicApplyLane> lane : applyLanes.entrySet()) {
            try {
                lane.getValue().revive();
                reportApplyLane(lane.getKey(), lane.getValue().status());
            } catch (Throwable t) {
                LOGGER.log(Level.SEVERE, "Unexpected error reporting the apply lane of topic " + lane.getKey(), t);
            }
        }
    }

    private void reportApplyLane(String topic, TopicApplyLane.Status status) {
        ApplyLaneReport report = applyLaneReports.computeIfAbsent(topic, ignored -> new ApplyLaneReport());
        TopicApplyLane.Stall stall = status.lastStall();
        boolean newStall = stall != null
                && (report.seenStall == null || report.seenStall.sinceNanos() != stall.sinceNanos());
        report.seenStall = stall;
        long runningMs = TimeUnit.NANOSECONDS.toMillis(status.runningNanos());
        boolean ioError = status.stall() != null || newStall;
        boolean permanent = status.stall() != null && status.stall().permanent();
        String reason;
        if (ioError) {
            reason = permanent ? "io-error-permanent" : "io-error";
        } else if (runningMs >= APPLY_LANE_SLOW_APPLY_MS) {
            reason = "slow-apply";
        } else if (status.queued() >= TopicApplyLane.maxQueued) {
            reason = "queue-full";
        } else {
            if (report.announced) {
                report.announced = false;
                LOGGER.info("NGRID_APPLY_LANE_RESUMED topic=" + topic + " queued=" + status.queued() + " refused="
                        + status.refused());
            }
            return;
        }
        long now = System.nanoTime();
        boolean leading = coordinator.isLeader();
        boolean roleChanged = report.announced && report.announcedAsLeader != leading;
        boolean becamePermanent = report.announced && permanent && !report.announcedAsPermanent;
        if (!roleChanged && !becamePermanent && report.announcedAtNanos != 0L && now - report.announcedAtNanos
                < TimeUnit.MILLISECONDS.toNanos(APPLY_LANE_LOG_INTERVAL_MS)) {
            return;
        }
        report.announced = true;
        report.announcedAtNanos = now;
        report.announcedAsLeader = leading;
        report.announcedAsPermanent = permanent;
        LOGGER.log(Level.SEVERE, "NGRID_APPLY_LANE_STALLED topic=" + topic
                + " seq=" + (ioError ? stall.sequence() : status.runningSequence())
                + " role=" + (leading ? "leader" : "demoted")
                + " reason=" + reason
                + " sinceMs=" + (ioError ? TimeUnit.NANOSECONDS.toMillis(now - stall.sinceNanos()) : runningMs)
                + " attempts=" + (ioError ? stall.attempts() : 1)
                + " queued=" + status.queued() + " refused=" + status.refused()
                + " cause=" + (ioError ? stall.cause() : "none")
                + (leading
                        ? ": the local state of the topic does not advance until this operation is applied"
                        : ": until this operation is applied, this node neither follows the leader on the topic nor"
                                + " keeps a copy of its writes")
                + (permanent
                        ? "; repeating it does not help while the files stay as they are: fix the cause and restart the"
                                + " node"
                        : ""),
                ioError ? stall.cause() : null);
    }

    /** The leader-local apply of one operation, run by the lane of its topic (8.16.0). */
    private final class LeaderLocalApply implements TopicApplyLane.Operation {
        private final PendingOperation operation;
        private final ReplicationHandler handler;
        private final java.util.NavigableSet<Long> inFlight;

        private LeaderLocalApply(PendingOperation operation, ReplicationHandler handler,
                java.util.NavigableSet<Long> inFlight) {
            this.operation = operation;
            this.handler = handler;
            this.inFlight = inFlight;
        }

        @Override
        public long sequence() {
            return operation.sequence;
        }

        @Override
        public void apply() throws Exception {
            // localApplyPayload keeps the original value instance of leader-local by-reference maps (defaults to the
            // wire payload).
            handler.apply(operation.operationId, operation.localApplyPayload);
        }

        @Override
        public void applied() {
            acquireSequenceLock();
            try {
                applied.add(operation.operationId);
                trimApplied();
            } finally {
                sequenceBufferLock.unlock();
            }
            operation.markLocalApplied();
            // Applied: no longer in flight (before the future completes, so a caller that saw its write commit never
            // sees it still holding the snapshot label down).
            inFlight.remove(operation.sequence);
            completeOperation(operation);
        }

        @Override
        public void failed(Throwable error) {
            LOGGER.log(Level.SEVERE, "NGRID_LEADER_APPLY_FAILED topic=" + operation.topic + " seq="
                    + operation.sequence + ": reported as failed, and the topic moves on; the op-log and the followers"
                    + " have the operation. " + error,
                    error);
            failOperation(operation, error);
            inFlight.remove(operation.sequence);
        }

        @Override
        public void discarded() {
            failOperation(operation, new IllegalStateException("Sequence " + operation.sequence + " of topic "
                    + operation.topic + " was dropped before its local apply: the node stopped or installed a snapshot"));
            inFlight.remove(operation.sequence);
        }
    }

    private void completeOperation(PendingOperation operation) {
        advanceLeaderFrontier(operation.topic, operation.sequence);
        operation.complete(OperationStatus.COMMITTED);
        log.computeIfPresent(operation.operationId, (id, record) -> {
            record.status(OperationStatus.COMMITTED);
            return record;
        });
        // Only committed operations are eligible for resend.
        ReplicationPayload committedPayload = new ReplicationPayload(
                operation.operationId,
                operation.sequence,
                operation.epoch,
                operation.topic,
                operation.payload);
        indexReplicationPayload(operation.topic, operation.sequence, committedPayload);
        pending.remove(operation.operationId);
    }

    @Override
    public void onPeerConnected(NodeInfo peer) {
        // No-op
    }

    @Override
    public void onPeerDisconnected(NodeId peerId) {
        // Join-quiesce (#129): a follower that vanishes mid-join must not freeze the leader — drop it
        // from the wait set and release the gate if it was the last one we were waiting on.
        knownActiveMembers.remove(peerId);
        followerAppliedByNode.remove(peerId);
        if (quiescingFor.remove(peerId)) {
            maybeReleaseJoinQuiesce();
        }
        for (PendingOperation operation : pending.values()) {
            if (operation.isDone()) {
                continue;
            }
            // Dynamically adjust quorum based on reachable members
            if (!config.strictConsistency()) {
                int newQuorum = computeQuorumForReachable(operation.originalQuorum);
                operation.updateQuorum(newQuorum);
                LOGGER.info(() -> String.format(
                        "Peer %s disconnected, adjusted quorum from %d to %d for operation %s",
                        peerId, operation.originalQuorum, newQuorum, operation.operationId));
            }
            checkCompletion(operation);
        }
    }

    @Override
    public void onMessage(ClusterMessage message) {
        if (message.type() == MessageType.SYNC_REQUEST) {
            handleSyncRequest(message);
        } else if (message.type() == MessageType.SYNC_RESPONSE) {
            handleSyncResponse(message);
        } else if (message.type() == MessageType.RELAY_STREAM_FETCH) {
            handleRelayStreamFetch(message);
        } else if (message.type() == MessageType.RELAY_STREAM_BATCH) {
            handleRelayStreamBatch(message);
        } else if (message.type() == MessageType.FOLLOWER_PROGRESS) {
            handleFollowerProgress(message);
        } else if (message.type() == MessageType.USER_BROADCAST) {
            handleBroadcast(message);
        } else if (message.type() == MessageType.HANDBACK_REQUEST) {
            handleHandbackRequest(message);
        } else if (message.type() == MessageType.HANDBACK_GRANT) {
            handleHandbackGrant(message);
        } else if (message.type() == MessageType.HANDBACK_COMPLETE) {
            handleHandbackComplete(message);
        } else if (message.type() == MessageType.HANDBACK_ABORT) {
            handleHandbackAbort(message);
        }
    }

    private void handleSyncRequest(ClusterMessage message) {
        SyncRequestPayload payload = message.payload(SyncRequestPayload.class);
        if (!coordinator.isLeader() && !payload.allowFollowerResponse()) {
            return;
        }
        ReplicationHandler handler = handlers.get(payload.topic());
        if (handler == null)
            return;

        // Watermark capture for a (possibly multi-chunk) snapshot:
        // - Read it BEFORE capturing chunk 0 so it is a safe LOWER BOUND for the snapshot content
        //   (on the leader the state mutation precedes the sequence assignment in
        //   replicateToFollowers(), so a sequence read before the capture is reflected by a snapshot
        //   taken afterwards). Reading it AFTER the capture could label the snapshot with a sequence
        //   ABOVE its content → the follower skips entries never in the snapshot and never resent
        //   (the permanent phantom gap on topic=cardinal-state).
        // - REUSE the chunk-0 watermark for every subsequent chunk, so a large snapshot transferred
        //   over many chunks still lands the follower's nextExpected on a value consistent with the
        //   captured content, even though the leader keeps producing during the transfer.
        // - 8.10.1: the chunks of one transfer are served from ONE capture taken on chunk 0 (a snapshot
        //   session keyed by requester and topic), never from live state re-read per chunk, which skipped
        //   entries under concurrent writes. A later chunk whose session or watermark is gone (expired,
        //   superseded) gets no answer: the requester's stuck-sync janitor restarts from chunk 0, instead
        //   of mixing a fresh label with a stale capture.
        String syncKey = message.source() + "::" + payload.topic();
        long seq;
        if (payload.chunkIndex() == 0) {
            if (isStreamMode() && !seedTopicFromOpLog(payload.topic(), true)) {
                return; // the label would be below the content, and whoever installs it would apply the rest twice
            }
            seq = getSyncSequenceForTopic(payload.topic());
            activeSyncWatermark.put(syncKey, seq);
        } else {
            Long stored = activeSyncWatermark.get(syncKey);
            if (stored == null) {
                handler.releaseSnapshotSession(syncKey);
                LOGGER.warning(() -> "Ignoring snapshot chunk " + payload.chunkIndex() + " request for "
                        + payload.topic() + " from " + message.source() + ": no transfer in progress");
                return;
            }
            seq = stored;
        }
        ReplicationHandler.SnapshotChunk chunk = handler.getSnapshotChunk(syncKey, payload.chunkIndex());
        if (chunk == null) {
            activeSyncWatermark.remove(syncKey);
            handler.releaseSnapshotSession(syncKey);
            return;
        }
        if (!chunk.hasMore()) {
            activeSyncWatermark.remove(syncKey);
            handler.releaseSnapshotSession(syncKey);
        }

        SyncResponsePayload responsePayload = new SyncResponsePayload(payload.topic(), seq, payload.chunkIndex(),
                chunk.hasMore(), chunk.data());
        ClusterMessage response = new ClusterMessage(UUID.randomUUID(),
                message.messageId(),
                MessageType.SYNC_RESPONSE,
                message.qualifier(),
                transport.local().nodeId(),
                message.source(),
                responsePayload,
                5);
        transport.send(response);
    }

    private void handleSyncResponse(ClusterMessage message) {
        SyncResponsePayload payload = message.payload(SyncResponsePayload.class);
        String topic = payload.topic();
        ReplicationHandler handler = handlers.get(topic);
        if (handler == null) return;
        NodeId source = message.source();
        SnapshotInstall install;
        snapshotLifecycleLock.lock();
        try {
            SnapshotRequest expectedRequest = snapshotRequests.get(topic);
            if (expectedRequest == null || !expectedRequest.source().equals(source)
                || expectedRequest.chunkIndex() != payload.chunkIndex()
                || !message.correlationId().filter(expectedRequest.requestId()::equals).isPresent()) {
                // Stale responses never invalidate a current attempt, including after leader change.
                return;
            }
            NodeId agreedLeader = coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
            if (stopped || coordinator.isLeader() || !source.equals(agreedLeader)) {
                abandonSyncChain(topic);
                return;
            }
            snapshotRequests.remove(topic, expectedRequest);
            if (payload.chunkIndex() == 0) {
                SnapshotInstall existing = snapshotInstalls.get(topic);
                // A checkpoint is progress, not a stuck transfer. Do not reset its state while
                // the final checkpoint is still running; a changed leader invalidates it below.
                if (existing != null && existing.checkpointing && existing.source.equals(source)) return;
                install = new SnapshotInstall(source,
                    handbackRole.get() == HandbackRole.CANDIDATE_INSTALLING ? handbackAttempt : 0L, payload.sequence());
                install.bootstrapBeforeInstall = relayPendingBootstrap.contains(topic);
                snapshotInstalls.put(topic, install);
                syncChainSource.put(topic, source);
                syncChainNextChunk.put(topic, 1);
            } else {
                install = snapshotInstalls.get(topic);
                Integer expected = syncChainNextChunk.get(topic);
                if (install == null || expected == null || expected != payload.chunkIndex()
                    || !source.equals(install.source) || payload.sequence() != install.watermark) {
                    abandonSyncChain(topic);
                    return;
                }
                syncChainNextChunk.put(topic, payload.chunkIndex() + 1);
            }
        } finally {
            snapshotLifecycleLock.unlock();
        }
        submitSnapshotChunk(payload, source, handler, install);
    }

    private void submitSnapshotChunk(SyncResponsePayload payload, NodeId source, ReplicationHandler handler,
            SnapshotInstall install) {
        String topic = payload.topic();
        try {
            executor.submit(() -> {
                java.util.concurrent.locks.ReentrantLock lock = snapshotInstallLocks.computeIfAbsent(topic,
                    key -> new java.util.concurrent.locks.ReentrantLock());
                lock.lock();
                boolean postponed = false;
                try {
                    snapshotLifecycleLock.lock();
                    try {
                        if (!isCurrentSnapshotInstall(topic, install)) return;
                    } finally {
                        snapshotLifecycleLock.unlock();
                    }
                    lastSyncActivityByTopic.put(topic, System.currentTimeMillis());
                    noteInstallProgress(topic, payload.chunkIndex());
                    long currentApplied = Math.max(0L, currentNextExpected(topic) - 1L);
                    if (!relayPendingBootstrap.contains(topic) && payload.sequence() < currentApplied) {
                        snapshotLifecycleLock.lock();
                        try {
                            if (snapshotInstalls.get(topic) == install) abandonSyncChain(topic);
                        } finally {
                            snapshotLifecycleLock.unlock();
                        }
                        if (leaderSyncTopics.remove(topic) && leaderSyncTopics.isEmpty()) leaderSyncing.set(false);
                        return;
                    }
                    if (payload.chunkIndex() == 0 && payload.sequence() == 0L && localHasTopic(topic)
                            && !operatorDiscardAuthorized(topic, source)) {
                        // 8.16.0 (I-R8a): a label-0 snapshot never replaces a topic this node holds, whatever
                        // armed the bootstrap and whatever the leader's version, unless the operator explicitly
                        // authorized it for that topic and that leader (acceptLeaderLineage). Checked before
                        // resetState.
                        refuseLabelZeroSnapshot(topic, source, install);
                        return;
                    }
                    if (payload.chunkIndex() == 0) {
                        // 8.16.0: an operation this node accepted as leader must not be applied over the snapshot, nor
                        // reported after the cutover. Nothing of the topic was touched yet. While an apply is still
                        // running the chunk goes back to the queue instead of holding a thread of the executor, which
                        // the promotion also needs.
                        TopicApplyLane lane = applyLane(topic);
                        boolean firstTry = install.suspendedLane == null;
                        install.suspendedLane = lane;
                        if (!lane.suspend()) {
                            if (firstTry) {
                                LOGGER.warning(() -> "Snapshot of " + topic + " postponed: a local write or apply is"
                                        + " still running; it installs as soon as that ends");
                            }
                            postponed = postponeSnapshotChunk(payload, source, handler, install);
                            return;
                        }
                        labelZeroStreakByTopic.remove(topic);
                        SnapshotInstall previous = physicalSnapshotInstalls.get(topic);
                        if (previous != null && previous != install) restoreSnapshotInstallation(topic, previous);
                        // 8.16.0 (r4): a label 0 over a held topic only got here by the operator authorization. Under
                        // operatorDiscardLock, with no I/O, the authorization is re-checked and the install is marked
                        // started; for a handler without transactional rollback (a queue) the bootstrap reason also
                        // becomes INSTALL_STARTED, so a revocation that comes after this point can no longer disarm
                        // it: the local state is about to be reset and only a new install can restore the topic. A
                        // map keeps OPERATOR_DISCARD: on revocation its rollback restores the local state.
                        boolean byAuthorization = payload.sequence() == 0L && localHasTopic(topic);
                        if (byAuthorization) {
                            Runnable afterGuard = AFTER_LABEL_ZERO_GUARD_FOR_TEST;
                            if (afterGuard != null) {
                                afterGuard.run();
                            }
                            operatorDiscardLock.lock();
                        }
                        try {
                            if (byAuthorization && !operatorDiscardAuthorized(topic, source)) {
                                refuseLabelZeroSnapshot(topic, source, install);
                                return;
                            }
                            snapshotLifecycleLock.lock();
                            try {
                                if (!isCurrentSnapshotInstall(topic, install)) return;
                                physicalSnapshotInstalls.put(topic, install);
                                install.started = true;
                            } finally {
                                snapshotLifecycleLock.unlock();
                            }
                            if (byAuthorization && !handler.usesTransactionalSnapshotInstallation()) {
                                replaceBootstrapReason(topic, BootstrapReason.OPERATOR_DISCARD,
                                        BootstrapReason.INSTALL_STARTED);
                            }
                        } finally {
                            if (byAuthorization) {
                                operatorDiscardLock.unlock();
                            }
                        }
                        LOGGER.info(() -> "Starting sync for " + topic + " at sequence " + payload.sequence());
                        failedSnapshotInstalls.add(topic);
                        armBootstrap(topic, BootstrapReason.INSTALL_STARTED);
                        noteInstallProgress(topic, 0); // an arming made by this very chunk starts with its progress
                        Runnable beforeReset = BEFORE_SNAPSHOT_RESET_FOR_TEST;
                        if (beforeReset != null) {
                            beforeReset.run();
                        }
                        // Only now, with the bootstrap armed: the dropped operations leave a hole until the cutover.
                        int discarded = lane.discardPending();
                        if (discarded > 0) {
                            install.discardedLocalApplies = true;
                            LOGGER.warning(() -> "Snapshot of " + topic + " replaces " + discarded
                                    + " operations accepted as leader and not applied yet");
                        }
                        handler.resetState();
                    }
                    handler.installSnapshot(payload.data());
                    if (payload.hasMore()) {
                        snapshotLifecycleLock.lock();
                        try {
                            if (isCurrentSnapshotInstall(topic, install)
                                && !requestSync(topic, payload.chunkIndex() + 1)) abandonSyncChain(topic);
                        } finally {
                            snapshotLifecycleLock.unlock();
                        }
                    } else {
                        snapshotLifecycleLock.lock();
                        try {
                            if (!isCurrentSnapshotInstall(topic, install)) return;
                            install.checkpointing = true;
                        } finally {
                            snapshotLifecycleLock.unlock();
                        }
                        // Full checkpoint runs on the replication executor, never a transport or
                        // heartbeat thread. Its completion is fenced by session and handback attempt.
                        handler.onSnapshotInstalled();
                        snapshotLifecycleLock.lock();
                        try {
                            if (!isCurrentSnapshotInstall(topic, install)) {
                                if (snapshotInstalls.get(topic) == install) abandonSyncChain(topic);
                                return;
                            }
                            boolean completedBootstrap = completeSnapshotCutover(topic, payload.sequence(),
                                    install.handbackAttempt != 0L);
                            handler.onSnapshotCommitted();
                            physicalSnapshotInstalls.remove(topic, install);
                            finishSyncChain(topic);
                            LOGGER.info(() -> "Sync completed for " + topic + ". Final sequence: " + payload.sequence());
                            if (handler.hasDurableSnapshotCheckpoint()) {
                                LOGGER.info(() -> "Sync durable for " + topic + ". Final sequence: " + payload.sequence());
                            }
                            failedSnapshotInstalls.remove(topic);
                            if (leaderSyncTopics.remove(topic) && leaderSyncTopics.isEmpty()) leaderSyncing.set(false);
                            if (completedBootstrap) completeBootstrapPromotion(topic, payload.sequence());
                        } finally {
                            snapshotLifecycleLock.unlock();
                        }
                    }
                } catch (Throwable e) {
                    LOGGER.log(Level.SEVERE, "Failed to install snapshot chunk", e);
                    install.failed = true;
                    if (coordinator.isLeader()) leaderSyncing.set(true);
                    failedSnapshotInstalls.add(topic);
                    armBootstrap(topic, BootstrapReason.INSTALL_STARTED);
                    snapshotLifecycleLock.lock();
                    try {
                        if (snapshotInstalls.get(topic) == install) abandonSyncChain(topic);
                    } finally {
                        snapshotLifecycleLock.unlock();
                    }
                } finally {
                    install.checkpointing = false;
                    if (!postponed && install.suspendedLane != null) {
                        install.suspendedLane.resume();
                        install.suspendedLane = null;
                    }
                    lock.unlock();
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException e) {
            failedSnapshotInstalls.add(topic);
            snapshotLifecycleLock.lock();
            try {
                if (snapshotInstalls.get(topic) == install) abandonSyncChain(topic);
            } finally {
                snapshotLifecycleLock.unlock();
            }
        }
    }

    /**
     * Schedules the first chunk of an install again, for an apply lane that is still busy (8.16.0). The lane stays
     * suspended in between, so it starts nothing else and the wait is only for what was already running when the
     * install arrived: a node that does not lead takes no new reservation, so later work cannot postpone the install.
     *
     * <p>The task runs again whatever happened to the install meanwhile. It installs, waits a little more or, when the
     * install is no longer current (another leader, a promotion, a handback given up, the stop), resumes the lane.
     *
     * @return {@code false} when nothing can be scheduled any more because the node is closing
     */
    private boolean postponeSnapshotChunk(SyncResponsePayload payload, NodeId source, ReplicationHandler handler,
            SnapshotInstall install) {
        try {
            timeoutScheduler.schedule(() -> submitSnapshotChunk(payload, source, handler, install),
                    APPLY_LANE_SUSPEND_POLL_MS, TimeUnit.MILLISECONDS);
            return true;
        } catch (RejectedExecutionException e) {
            return false;
        }
    }

    private boolean isCurrentSnapshotInstall(String topic, SnapshotInstall install) {
        if (stopped || coordinator.isLeader() || snapshotInstalls.get(topic) != install
            || !coordinator.leaderInfo().map(NodeInfo::nodeId).filter(install.source::equals).isPresent()) return false;
        return install.handbackAttempt == 0L
            || (handbackRole.get() == HandbackRole.CANDIDATE_INSTALLING
            && handbackAttempt == install.handbackAttempt
            && install.source.equals(handbackPeer)
            && System.currentTimeMillis() - handbackStartedMs <= config.handoverSnapshotTimeout().toMillis());
    }

    /**
     * Why a topic's bootstrap is armed (8.16.0). A label-0 snapshot never replaces a topic this node holds
     * ({@link #localHasTopic}); what happens to the armed bootstrap then depends on whether the local state
     * can still be trusted.
     */
    enum BootstrapReason {
        /** Unclean restart with relay data on disk: the applied frontier may be behind the handler state. */
        UNCLEAN(false),
        /** The handler did not restore its state on start. */
        MISSING_STATE(false),
        /** Dual-leader yield (D10c): the local state is the one of a healthy node. */
        YIELD(true),
        /** Affinity handback install (D11): the local state is the one of a healthy node. */
        HANDBACK(true),
        /** Follower ahead of its leader (8.10.1): the local state is the one of a healthy node. */
        FOLLOWER_AHEAD(true),
        /** A snapshot install reset the local state (or failed midway): the local state is not trusted. */
        INSTALL_STARTED(false),
        /**
         * The operator accepted the leader's lineage for the topic ({@code acceptLeaderLineage}, 8.16.0): the local
         * state is discarded on purpose. Never disarmed by the label-0 rule.
         */
        OPERATOR_DISCARD(false);

        private final boolean trusted;

        BootstrapReason(boolean trusted) {
            this.trusted = trusted;
        }

        /** Whether the local state is the one of a healthy node, so keeping it beats installing an empty one. */
        boolean trusted() {
            return trusted;
        }
    }

    /** Label-0 snapshot answers refused for a topic: from which leader, how many in a row, and the last one. */
    private record LabelZeroStreak(NodeId leader, int count, long lastAtMs) {
    }

    /**
     * Where an empty-leader mark came from (8.16.0, r3.1). {@code STREAM}: a stream batch with {@code
     * leaderHighWatermark == 0}, which is also what a leader that does not serve the topic at all answers, so it
     * only holds ingestion. {@code GRANT}: the incumbent froze the topic at 0 in a handback GRANT, the
     * authoritative statement of what it serves; only this origin blocks the handback request (A1-a).
     */
    enum EmptyLeaderHoldOrigin {
        STREAM,
        GRANT
    }

    /**
     * Mark of a leader seen with none of a topic this node holds: who, the local position then, when and how. Once the
     * marked leader shows production in the topic, {@code divergedSinceMs} records when (0 while only held) and
     * {@code lastLeaderHwm} the last leader watermark seen.
     */
    private record EmptyLeaderHold(NodeId leader, long localAtMark, long markedAtMs, EmptyLeaderHoldOrigin origin,
                                   long divergedSinceMs, long lastLeaderHwm, boolean ambiguous) {

        EmptyLeaderHold(NodeId leader, long localAtMark, long markedAtMs, EmptyLeaderHoldOrigin origin) {
            this(leader, localAtMark, markedAtMs, origin, 0L, 0L, false);
        }

        /** This mark after the leader showed production at {@code leaderHwm}; the divergence start is kept. */
        EmptyLeaderHold diverged(long nowMs, long leaderHwm) {
            return new EmptyLeaderHold(leader, localAtMark, markedAtMs, origin,
                    divergedSinceMs == 0L ? nowMs : divergedSinceMs, Math.max(lastLeaderHwm, leaderHwm), ambiguous);
        }

        /** This mark confirmed by a stronger proof (a {@code needSnapshot} with frontier 0): no longer ambiguous. */
        EmptyLeaderHold confirmed() {
            return new EmptyLeaderHold(leader, localAtMark, markedAtMs, origin, divergedSinceMs, lastLeaderHwm, false);
        }

        /**
         * Whether the only proof is an idle batch with {@code leaderHighWatermark == 0} (8.16.0, r3.4): the leader may
         * not serve the topic at all. A divergence or a {@code needSnapshot} with frontier 0 settles it.
         */
        boolean onlyIdleProof() {
            return ambiguous && divergedSinceMs == 0L && origin == EmptyLeaderHoldOrigin.STREAM;
        }
    }

    /** State of a topic held against the leader (8.16.0). */
    public enum TopicHoldState {
        /** The leader showed it has none of the topic; nothing of it is ingested. */
        HELD,
        /** The leader then produced in the topic: the two lineages diverged and the operator must decide. */
        DIVERGED,
        /**
         * The operator accepted the leader's lineage ({@code acceptLeaderLineage}): the topic is armed to bootstrap
         * from the leader and the node is not eligible until the snapshot installs.
         */
        ACCEPT_PENDING,
        /**
         * The topic is armed to bootstrap (any {@code bootstrapReason}) and the bootstrap is stalled: armed for longer
         * than the sync stall timeout G and with no install progress (a snapshot chunk beyond the highest received since
         * the arming) in the last G. The node is not eligible meanwhile. A routine install that keeps progressing never
         * shows. For an untrusted reason a label-0 answer is refused and {@code acceptLeaderLineage} can accept that
         * leader's (empty) lineage.
         */
        BOOTSTRAP_PENDING
    }

    /**
     * A topic this node holds while its leader showed it has none of it (8.16.0), as exposed for monitoring.
     *
     * @param topic               the topic
     * @param leaderId            the leader the topic is held against
     * @param state               held, or diverged once the leader produced in it
     * @param localPosition       the local position of the topic now (highest of applied frontier and relay cursor)
     * @param localAtMark         the local position when the hold started
     * @param leaderHighWatermark the last leader watermark seen for the topic ({@code 0} while only held)
     * @param sinceMs             epoch millis of the hold start ({@code HELD}), of the divergence ({@code DIVERGED})
     *                            or of the operator command ({@code ACCEPT_PENDING})
     * @param blocksHandback      whether the hold came from the leader's handback GRANT and blocks the handback
     * @param ambiguous           {@code HELD} only from an idle batch with frontier 0: the leader may simply not serve
     *                            the topic (a map only this node opens). Not counted in the snapshot, the alerts or
     *                            the gauges, and {@code acceptLeaderLineage} refuses it ({@code AMBIGUOUS_HOLD})
     * @param bootstrapReason     why the topic's bootstrap is armed ({@code UNCLEAN}, {@code MISSING_STATE},
     *                            {@code INSTALL_STARTED}, {@code OPERATOR_DISCARD}, ...), or {@code null} when it is
     *                            not armed. For {@code BOOTSTRAP_PENDING}, {@code leaderId} is the current leader (or
     *                            {@code null}), {@code localAtMark} equals {@code localPosition} and {@code sinceMs} is
     *                            when the bootstrap was armed
     */
    public record TopicHoldStatus(String topic, String leaderId, TopicHoldState state, long localPosition,
                                  long localAtMark, long leaderHighWatermark, long sinceMs, boolean blocksHandback,
                                  boolean ambiguous, String bootstrapReason) {
    }

    /** The topic's empty-leader mark for {@code leader}, or {@code null}. */
    private EmptyLeaderHold emptyLeaderHoldFor(String topic, NodeId leader) {
        EmptyLeaderHold hold = emptyLeaderHoldByTopic.get(topic);
        return hold != null && hold.leader().equals(leader) ? hold : null;
    }

    /**
     * Whether a dual-leader yield is still waiting for its bootstrap resync (8.16.0). Invariant: true only while a
     * bootstrap armed by the yield is pending. Package-visible for tests.
     */
    boolean isDualLeaderYieldPending() {
        return dualLeaderYielding;
    }

    /**
     * Records that the marked leader showed production in the held topic (8.16.0): the mark becomes {@code DIVERGED}
     * from the first sign on, with the last leader watermark seen.
     */
    private void noteEmptyLeaderHoldDiverged(String topic, NodeId leader, long leaderHwm) {
        long now = System.currentTimeMillis();
        emptyLeaderHoldByTopic.computeIfPresent(topic, (key, hold) -> hold.leader().equals(leader)
                ? hold.diverged(now, leaderHwm) : hold);
    }

    /**
     * Topics this node holds against its leader (8.16.0), sorted by topic: held while the leader showed it has none of
     * the topic, diverged once it produced in it. Empty when nothing is held.
     *
     * @return the hold status per topic
     */
    public Map<String, TopicHoldStatus> getTopicHoldStatuses() {
        Map<String, TopicHoldStatus> out = new TreeMap<>();
        emptyLeaderHoldByTopic.forEach((topic, hold) -> {
            boolean diverged = hold.divergedSinceMs() > 0L;
            out.put(topic, new TopicHoldStatus(topic, hold.leader().value(),
                    diverged ? TopicHoldState.DIVERGED : TopicHoldState.HELD, localTopicPosition(topic),
                    hold.localAtMark(), hold.lastLeaderHwm(), diverged ? hold.divergedSinceMs() : hold.markedAtMs(),
                    hold.origin() == EmptyLeaderHoldOrigin.GRANT, hold.onlyIdleProof(), bootstrapReasonName(topic)));
        });
        // 8.16.0 (r3.4): a topic armed by the operator command stays visible until its snapshot installs, so a node
        // that is not eligible meanwhile does not vanish from the alerts and the gauges.
        operatorDiscardByTopic.forEach((topic, discard) -> out.put(topic, new TopicHoldStatus(topic,
                discard.leader().value(), TopicHoldState.ACCEPT_PENDING, localTopicPosition(topic),
                discard.localDiscarded(), discard.leaderHwm(), discard.atMs(), false, false,
                bootstrapReasonName(topic))));
        // 8.16.0 (r5): a pending bootstrap, for any reason, keeps the node not eligible. It is exposed once it is
        // stalled: armed for longer than G and with no install progress in the last G (G = SYNC_STUCK_TIMEOUT_MS). A
        // routine install that keeps progressing never shows; an abandoned chain, an unanswered SYNC_REQUEST or an
        // install that restarts from scratch in a loop does. A final checkpoint in course is progress, as it is for the
        // stuck-sync janitor (r6): both use isSnapshotCheckpointing, so there is one notion of "stalled".
        String leaderId = coordinator.leaderInfo().map(info -> info.nodeId().value()).orElse(null);
        long now = System.currentTimeMillis();
        long grace = SYNC_STUCK_TIMEOUT_MS;
        for (String topic : relayPendingBootstrap) {
            if (out.containsKey(topic)) {
                continue;
            }
            BootstrapReason reason = armedBootstrapReason(topic);
            if (reason == null || isSnapshotCheckpointing(topic)) {
                continue;
            }
            InstallProgress progress = installProgressByTopic.get(topic);
            long lastProgressMs = progress == null ? 0L : progress.atMs();
            if (now - bootstrapArmedAtMsByTopic.getOrDefault(topic, 0L) <= grace || now - lastProgressMs <= grace) {
                continue; // not stalled: armed recently, or the install advanced recently
            }
            long local = localTopicPosition(topic);
            out.put(topic, new TopicHoldStatus(topic, leaderId, TopicHoldState.BOOTSTRAP_PENDING, local, local,
                    leaderHwmByTopic.getOrDefault(topic, 0L), bootstrapArmedAtMsByTopic.getOrDefault(topic, 0L), false,
                    false, reason.name()));
        }
        return Collections.unmodifiableMap(out);
    }

    /**
     * Whether the topic's current snapshot install is running its final checkpoint (8.16.0). A checkpoint is progress,
     * not a stall: the stuck-sync janitor and the {@code BOOTSTRAP_PENDING} rule both skip a topic while it holds.
     */
    private boolean isSnapshotCheckpointing(String topic) {
        SnapshotInstall install = snapshotInstalls.get(topic);
        return install != null && install.checkpointing;
    }

    /** Highest snapshot chunk received for the current arming of a topic's bootstrap, and when it was first reached. */
    private record InstallProgress(int maxChunk, long atMs) {
    }

    /**
     * Records install progress for the topic's current bootstrap arming (8.16.0): only a chunk beyond the highest one
     * already received since the arming counts, so an install that restarts from chunk 0 in a loop makes no progress.
     */
    private void noteInstallProgress(String topic, int chunkIndex) {
        long now = System.currentTimeMillis();
        installProgressByTopic.compute(topic, (key, current) -> current == null || chunkIndex > current.maxChunk()
                ? new InstallProgress(chunkIndex, now) : current);
    }

    /** Name of the reason the topic's bootstrap is armed for, or {@code null} when it is not armed (8.16.0). */
    private String bootstrapReasonName(String topic) {
        BootstrapReason reason = armedBootstrapReason(topic);
        return reason == null ? null : reason.name();
    }

    /**
     * Whether this node does not ask for the affinity handback because of a held topic (8.16.0, A1-a): handback mode is
     * on, this node is the preferred leader, and the current leader's GRANT froze at 0 a topic this node holds.
     *
     * @return {@code true} while the handback is blocked
     */
    public boolean isHandbackBlocked() {
        if (!config.affinityHandbackMode() || coordinator.isLeader() || !coordinator.localIsPreferredLeader()) {
            return false;
        }
        NodeId currentLeader = coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
        return currentLeader != null && !topicsHeldAgainst(currentLeader).isEmpty();
    }

    /** Outcome of {@link #acceptLeaderLineage}: {@code ACCEPTED} or why nothing was done. */
    public enum LineageAcceptResult {
        /** Authorized: the topic bootstraps from the leader, discarding the local state. */
        ACCEPTED,
        /** This node is the leader: there is no other lineage to accept. */
        NOT_A_FOLLOWER,
        /** No leader is adopted, or it is not the expected one. */
        LEADER_MISMATCH,
        /** The topic is not held against that leader (no empty-leader mark, no refused label-0 bootstrap). */
        NOT_HELD,
        /** The local position of the topic is not the expected one: the operator acted on a stale view. */
        LOCAL_POSITION_MISMATCH,
        /** Not in stream mode, or no handler for the topic on this node. */
        UNKNOWN_TOPIC,
        /** An authorization for the topic is already waiting for its install. */
        ALREADY_PENDING,
        /** An affinity handback is in progress on this node. */
        HANDBACK_IN_PROGRESS,
        /**
         * The topic is held only because the leader answered idle batches with frontier 0 (8.16.0, r3.4). That is
         * also what a leader answers for a topic it does not serve at all (a map only this node opens): there may be
         * no lineage to accept, and the snapshot request would never be answered. Accepted only once the hold is
         * confirmed: a {@code needSnapshot} with frontier 0, a divergence, or the leader's GRANT.
         */
        AMBIGUOUS_HOLD
    }

    /** Operator authorization to discard the local state of a topic for a leader's lineage (8.16.0). */
    private record OperatorDiscard(NodeId leader, String requestedBy, long atMs, long localDiscarded, long leaderHwm) {
    }

    /**
     * Whether the operator authorized replacing the topic by the snapshot of {@code source} (8.16.0): only the leader
     * named in the command, never another source. Package-visible for tests.
     */
    boolean operatorDiscardAuthorized(String topic, NodeId source) {
        OperatorDiscard discard = operatorDiscardByTopic.get(topic);
        return discard != null && discard.leader().equals(source);
    }

    /**
     * Whether the topic sits in an untrusted bootstrap that keeps refusing the label-0 snapshot of {@code leader}
     * (8.16.0, A4 hold): it waits for a leader that holds the topic.
     */
    private boolean heldByRefusedLabelZero(String topic, NodeId leader) {
        BootstrapReason reason = armedBootstrapReason(topic);
        LabelZeroStreak streak = labelZeroStreakByTopic.get(topic);
        return reason != null && !reason.trusted() && streak != null && streak.leader().equals(leader);
    }

    /**
     * Operator command (8.16.0): accepts the current leader's lineage for a topic held against it, discarding the
     * local state of the topic on this node. Applies when the topic is held by an empty-leader mark (held or
     * diverged) or sits in an untrusted bootstrap refusing the leader's label-0 snapshot. Every precondition is
     * checked; on any mismatch nothing is done. There is no way to force it.
     *
     * <p>On {@code ACCEPTED} the topic bootstraps from the leader through the normal path: the node advertises
     * {@code -1} and is not eligible until the install. A label-0 snapshot from that leader installs too (the only
     * exception to the label-0 guard). The authorization is single use (consumed by the install) and is revoked
     * when a different leader is adopted or this node is promoted; on revocation a bootstrap armed only by it is
     * disarmed and the local state is kept. Logs {@code NGRID_TOPIC_LINEAGE_ACCEPTED} and, on the install,
     * {@code NGRID_TOPIC_LINEAGE_INSTALLED} (SEVERE).
     *
     * @param topic                 the replication topic (for example {@code map:catalog})
     * @param expectedLeader        the leader whose lineage is accepted; must be the adopted leader
     * @param expectedLocalPosition the local position of the topic the operator saw ({@code local=} of the
     *                              {@code NGRID_LEADER_MISSING_TOPIC} line, or {@code localPosition} of
     *                              {@link #getTopicHoldStatuses()}); must match
     * @param requestedBy           who asked, for the audit line
     * @return {@code ACCEPTED}, or why nothing was done
     */
    public LineageAcceptResult acceptLeaderLineage(String topic, NodeId expectedLeader, long expectedLocalPosition,
                                                   String requestedBy) {
        Objects.requireNonNull(topic, "topic");
        if (!isStreamMode() || !handlers.containsKey(topic)) {
            return LineageAcceptResult.UNKNOWN_TOPIC;
        }
        if (coordinator.isLeader()) {
            return LineageAcceptResult.NOT_A_FOLLOWER;
        }
        NodeId leader = coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
        if (leader == null || !leader.equals(expectedLeader)) {
            return LineageAcceptResult.LEADER_MISMATCH;
        }
        if (handbackRole.get() != HandbackRole.NONE) {
            return LineageAcceptResult.HANDBACK_IN_PROGRESS;
        }
        long local;
        long leaderHwm;
        ReentrantLock ingest = relayIngestLock(topic);
        ingest.lock();
        try {
            local = localTopicPosition(topic);
            bootstrapArmLock.lock();
            try {
                if (operatorDiscardByTopic.containsKey(topic)) {
                    return LineageAcceptResult.ALREADY_PENDING;
                }
                EmptyLeaderHold mark = emptyLeaderHoldFor(topic, leader);
                boolean refusedLabelZero = heldByRefusedLabelZero(topic, leader);
                if (mark == null && !refusedLabelZero) {
                    return LineageAcceptResult.NOT_HELD;
                }
                if (!refusedLabelZero && mark.onlyIdleProof()) {
                    // 8.16.0 (r3.4): the leader may not serve the topic at all; its SYNC_REQUEST would never be
                    // answered and the node would stay armed and not eligible. Nothing to accept.
                    return LineageAcceptResult.AMBIGUOUS_HOLD;
                }
                if (local != expectedLocalPosition) {
                    return LineageAcceptResult.LOCAL_POSITION_MISMATCH;
                }
                leaderHwm = mark != null ? mark.lastLeaderHwm() : leaderHwmByTopic.getOrDefault(topic, 0L);
                operatorDiscardByTopic.put(topic, new OperatorDiscard(leader, String.valueOf(requestedBy),
                        System.currentTimeMillis(), local, leaderHwm));
                emptyLeaderHoldByTopic.remove(topic);
                labelZeroStreakByTopic.remove(topic); // ask the leader again now, not after the refusal cooldown
                armBootstrap(topic, BootstrapReason.OPERATOR_DISCARD);
            } finally {
                bootstrapArmLock.unlock();
            }
        } finally {
            ingest.unlock();
        }
        long discarded = local;
        long hwm = leaderHwm;
        LOGGER.severe(() -> "NGRID_TOPIC_LINEAGE_ACCEPTED topic=" + topic + " leader=" + leader + " localDiscarded="
                + discarded + " leaderHwm=" + hwm + " requestedBy=" + requestedBy);
        coordinator.reevaluateLeadership();
        signalRelay(topic);
        return LineageAcceptResult.ACCEPTED;
    }

    /**
     * Revokes the operator authorizations given for a leader other than {@code newLeader} (8.16.0): a bootstrap armed
     * only by the authorization is disarmed, so the local state stays and the node is eligible again.
     */
    void revokeOperatorDiscards(NodeId newLeader) {
        for (Map.Entry<String, OperatorDiscard> entry : operatorDiscardByTopic.entrySet()) {
            if (entry.getValue().leader().equals(newLeader)) {
                continue;
            }
            String topic = entry.getKey();
            boolean removed;
            boolean disarmed = false;
            // Under operatorDiscardLock: an authorized label-0 install either reset the state before this (it was
            // authorized then) or sees the authorization gone and never resets it.
            operatorDiscardLock.lock();
            try {
                removed = operatorDiscardByTopic.remove(topic, entry.getValue());
                if (removed) {
                    // Disarmed right here, so no snapshot of the new leader installs without an authorization.
                    disarmed = disarmBootstrapIfReasonQuietly(topic, BootstrapReason.OPERATOR_DISCARD);
                }
            } finally {
                operatorDiscardLock.unlock();
            }
            if (removed) {
                boolean revokedDisarmed = disarmed;
                if (disarmed) {
                    try {
                        executor.execute(coordinator::reevaluateLeadership);
                    } catch (RejectedExecutionException e) {
                        LOGGER.log(Level.FINE, "Leadership recompute after a revoked lineage authorization skipped", e);
                    }
                }
                LOGGER.warning(() -> "NGRID_TOPIC_LINEAGE_REVOKED topic=" + topic + " leader="
                        + entry.getValue().leader() + " newLeader=" + newLeader + " disarmed=" + revokedDisarmed);
            }
        }
    }

    /** Whether the topic carries an empty-leader mark (8.16.0). Package-visible for tests. */
    boolean hasEmptyLeaderHold(String topic) {
        return emptyLeaderHoldByTopic.containsKey(topic);
    }

    /**
     * Topics held against {@code leader} by a {@code GRANT} empty-leader mark, sorted (8.16.0, r3.1): a stream mark
     * may come from a topic the leader does not serve at all, so it never blocks the handback.
     */
    private Set<String> topicsHeldAgainst(NodeId leader) {
        Set<String> topics = new TreeSet<>();
        emptyLeaderHoldByTopic.forEach((topic, hold) -> {
            if (hold.leader().equals(leader) && hold.origin() == EmptyLeaderHoldOrigin.GRANT) {
                topics.add(topic);
            }
        });
        return topics;
    }

    /**
     * {@code NGRID_HANDBACK_BLOCKED leader= topics= reason=leader-missing-topic} in SEVERE (8.16.0, A1), at most
     * once per {@link #HANDBACK_BLOCKED_LOG_INTERVAL_MS} per leader unless forced.
     */
    private void logHandbackBlocked(NodeId leader, Set<String> topics, boolean force) {
        long now = System.currentTimeMillis();
        Long last = lastHandbackBlockedLogMs.get(leader);
        if (!force && last != null && now - last < HANDBACK_BLOCKED_LOG_INTERVAL_MS) {
            return;
        }
        lastHandbackBlockedLogMs.put(leader, now);
        LOGGER.severe(() -> "NGRID_HANDBACK_BLOCKED leader=" + leader + " topics=" + topics
                + " reason=leader-missing-topic");
    }

    /**
     * Arms the topic's bootstrap and records why (8.16.0). A topic armed anew takes the given reason; one
     * already armed keeps the least trusted of the two, so an install that started over a trusted bootstrap
     * is no longer trusted. Arming anew also restarts the label-0 count: refusals of a previous arming never
     * add up with the ones of this one.
     *
     * @return {@code true} when the topic was not armed before (same as {@code relayPendingBootstrap.add})
     */
    boolean armBootstrap(String topic, BootstrapReason reason) {
        bootstrapArmLock.lock();
        try {
            boolean armed = relayPendingBootstrap.add(topic);
            if (armed) {
                bootstrapReasonByTopic.put(topic, reason);
                bootstrapArmedAtMsByTopic.put(topic, System.currentTimeMillis());
                installProgressByTopic.remove(topic); // progress is counted per arming
                labelZeroStreakByTopic.remove(topic);
            } else {
                bootstrapReasonByTopic.merge(topic, reason, (current, next) -> current.trusted() ? next : current);
            }
            return armed;
        } finally {
            bootstrapArmLock.unlock();
        }
    }

    /**
     * Replaces the reason of an armed bootstrap when it is still {@code expected} (8.16.0), under
     * {@link #bootstrapArmLock}. Unlike {@link #armBootstrap}, which keeps the least trusted reason, this is an
     * explicit hand-over between two untrusted reasons.
     */
    private void replaceBootstrapReason(String topic, BootstrapReason expected, BootstrapReason replacement) {
        bootstrapArmLock.lock();
        try {
            if (relayPendingBootstrap.contains(topic) && bootstrapReasonByTopic.get(topic) == expected) {
                bootstrapReasonByTopic.put(topic, replacement);
            }
        } finally {
            bootstrapArmLock.unlock();
        }
    }

    /** The reason of an armed bootstrap; {@code null} when the topic is not armed. Unknown counts as untrusted. */
    private BootstrapReason armedBootstrapReason(String topic) {
        bootstrapArmLock.lock();
        try {
            if (!relayPendingBootstrap.contains(topic)) {
                return null;
            }
            return bootstrapReasonByTopic.getOrDefault(topic, BootstrapReason.INSTALL_STARTED);
        } finally {
            bootstrapArmLock.unlock();
        }
    }

    /**
     * Whether this node holds the topic (8.16.0): its applied frontier or its relay cursor is above 0. The
     * cursor counts as well, so a follower that already received the stream but applied nothing yet is not
     * taken for an empty one.
     */
    private boolean localHasTopic(String topic) {
        return localTopicPosition(topic) > 0L;
    }

    /** The highest of the applied frontier and the relay cursor of the topic. */
    private long localTopicPosition(String topic) {
        return Math.max(currentNextExpected(topic) - 1L, getRelayStreamCursor(topic));
    }

    /**
     * Refuses a label-0 snapshot over a topic this node holds (8.16.0, I-R8a): abandons the sync chain without
     * touching the local state (no {@code resetState}). A bootstrap armed over a trusted state is disarmed after
     * {@link #LABEL_ZERO_DISARM_CONFIRMATIONS} consecutive refusals from the same leader ({@code action=keep-local}):
     * the node keeps its state, advertises its frontier again and becomes eligible. An untrusted one stays
     * armed ({@code action=hold}) and is asked again after {@link #SNAPSHOT_REQUEST_COOLDOWN_MS}, waiting for a
     * leader that holds the topic. The refusal is recorded before the chain is abandoned, so the apply loop
     * cannot re-ask in between without seeing it.
     */
    private void refuseLabelZeroSnapshot(String topic, NodeId leader, SnapshotInstall install) {
        long now = System.currentTimeMillis();
        long local = localTopicPosition(topic);
        BootstrapReason reason = armedBootstrapReason(topic);
        LabelZeroStreak streak = null;
        if (reason == null) {
            labelZeroStreakByTopic.remove(topic);
        } else {
            streak = labelZeroStreakByTopic.compute(topic, (key, previous) ->
                    previous != null && previous.leader().equals(leader)
                            ? new LabelZeroStreak(leader, previous.count() + 1, now)
                            : new LabelZeroStreak(leader, 1, now));
        }
        snapshotLifecycleLock.lock();
        try {
            if (snapshotInstalls.get(topic) == install) abandonSyncChain(topic);
        } finally {
            snapshotLifecycleLock.unlock();
        }
        NodeId incumbent = handbackPeer;
        if (handbackRole.get() == HandbackRole.CANDIDATE_INSTALLING && leader.equals(incumbent)
                && handbackRequiredTopics.contains(topic)) {
            // 8.16.0 (A1-c): the incumbent serves a required topic at label 0 (a GRANT without the frozen vector,
            // older than 8.8.0, or an anomaly). The install can never complete: abort at the first refusal instead
            // of freezing the incumbent until handoverSnapshotTimeout. No mark: a label 0 is not strong proof.
            sendHandbackAbort(incumbent, "incumbent lacks topic " + topic);
            clearCandidateHandback("incumbent lacks topic " + topic, true);
            logHandbackBlocked(incumbent, Set.of(topic), true);
        }
        if (streak == null) {
            // Plain sync (not a bootstrap): nothing to disarm, the local state is simply kept.
            logLeaderMissingTopic(topic, leader, local, "keep-local", "sync", 0, false);
            return;
        }
        if (reason.trusted() && streak.count() >= LABEL_ZERO_DISARM_CONFIRMATIONS) {
            if (disarmBootstrapIfReason(topic, reason)) {
                logLeaderMissingTopic(topic, leader, local, "keep-local", reason.name(), streak.count(), true);
                return;
            }
            // Re-armed meanwhile for another reason (possibly untrusted): the disarm no longer applies.
            BootstrapReason current = armedBootstrapReason(topic);
            logLeaderMissingTopic(topic, leader, local, "hold", current == null ? "none" : current.name(),
                    streak.count(), false);
            return;
        }
        logLeaderMissingTopic(topic, leader, local, "hold", reason.name(), streak.count(), false);
    }

    /**
     * Disarms a bootstrap after the label-0 confirmations, only if it is still armed for {@code expected}
     * (8.16.0): the reason is re-checked under {@link #bootstrapArmLock}, so a topic re-armed meanwhile for an
     * untrusted reason is never disarmed by the trusted-state rule. On success the local state stays and the
     * fetch resumes.
     *
     * @return {@code true} when the bootstrap was disarmed
     */
    boolean disarmBootstrapIfReason(String topic, BootstrapReason expected) {
        boolean disarmed = disarmBootstrapIfReasonQuietly(topic, expected);
        if (disarmed) {
            coordinator.reevaluateLeadership();
        }
        return disarmed;
    }

    /** {@link #disarmBootstrapIfReason} without the leadership recompute, for callers inside a leadership callback. */
    private boolean disarmBootstrapIfReasonQuietly(String topic, BootstrapReason expected) {
        bootstrapArmLock.lock();
        try {
            if (!relayPendingBootstrap.contains(topic) || bootstrapReasonByTopic.get(topic) != expected) {
                return false;
            }
            relayPendingBootstrap.remove(topic);
            bootstrapReasonByTopic.remove(topic);
        } finally {
            bootstrapArmLock.unlock();
        }
        labelZeroStreakByTopic.remove(topic);
        if (relayPendingBootstrap.isEmpty()) {
            dualLeaderYielding = false; // same as a completed bootstrap (completeBootstrapPromotion)
        }
        followerAheadDetector.reset(topic);
        relayFetchPendingUntilByTopic.put(topic, 0L);
        signalFetch(topic);
        signalRelay(topic);
        return true;
    }

    /** {@code NGRID_LEADER_MISSING_TOPIC} in SEVERE, at most once per interval per topic and leader unless forced. */
    private void logLeaderMissingTopic(String topic, NodeId leader, long local, String action, String reason,
                                       int count, boolean force) {
        long now = System.currentTimeMillis();
        String key = topic + "::" + leader;
        Long last = lastLeaderMissingTopicLogMs.get(key);
        if (!force && last != null && now - last < LEADER_MISSING_TOPIC_LOG_INTERVAL_MS) {
            return;
        }
        lastLeaderMissingTopicLogMs.put(key, now);
        LOGGER.severe(() -> "NGRID_LEADER_MISSING_TOPIC topic=" + topic + " leader=" + leader + " local=" + local
                + " action=" + action + " reason=" + reason + " labelZeroAnswers=" + count);
    }

    /** Invalidates first; rollback work is always dispatched off transport/heartbeat threads. */
    private void abandonSyncChain(String topic) {
        snapshotLifecycleLock.lock();
        try {
            SnapshotInstall install = snapshotInstalls.remove(topic);
            snapshotRequests.remove(topic);
            syncChainSource.remove(topic);
            syncChainNextChunk.remove(topic);
            if (install == null || !install.started) {
                syncingTopics.remove(topic);
                return;
            }
            failedSnapshotInstalls.add(topic);
            try {
                executor.submit(() -> {
                    ReentrantLock lock = snapshotInstallLocks.computeIfAbsent(topic, ignored -> new ReentrantLock());
                    lock.lock();
                    try {
                        restoreSnapshotInstallation(topic, install);
                    } catch (Exception e) {
                        LOGGER.log(Level.SEVERE, "Cannot restore abandoned snapshot for " + topic, e);
                    } finally {
                        lock.unlock();
                    }
                });
            } catch (RejectedExecutionException e) {
                // Retain failed/bootstrap guards; permanent shutdown must remain unclean.
                LOGGER.log(Level.WARNING, "Cannot schedule abandoned snapshot restoration", e);
            }
        } finally {
            snapshotLifecycleLock.unlock();
        }
    }

    /**
     * Caller owns the topic install lock. This restore does no I/O under the global lifecycle lock. The cutover does:
     * {@link #completeSnapshotCutover} empties the op-log, saves the sequence state and purges the relay under it.
     */
    private void restoreSnapshotInstallation(String topic, SnapshotInstall install) throws Exception {
        if (physicalSnapshotInstalls.get(topic) != install) return;
        ReplicationHandler handler = handlers.get(topic);
        if (!handler.usesTransactionalSnapshotInstallation() || !handler.onSnapshotAborted()) {
            // Legacy queue installation has no rollback guarantee. Retain unclean-shutdown evidence,
            // but do not introduce a permanent promotion gate into its existing failover behavior.
            install.failed = true;
        }
        physicalSnapshotInstalls.remove(topic, install);
        snapshotLifecycleLock.lock();
        try {
            if (!snapshotInstalls.containsKey(topic) && !physicalSnapshotInstalls.containsKey(topic)) {
                if (!install.failed) failedSnapshotInstalls.remove(topic);
                syncingTopics.remove(topic);
                if (!install.failed && !install.bootstrapBeforeInstall && !install.discardedLocalApplies) {
                    relayPendingBootstrap.remove(topic);
                }
            }
        } finally {
            snapshotLifecycleLock.unlock();
        }
    }

    /** Successful cutover must release the chain without rolling back its durable state. */
    private void finishSyncChain(String topic) {
        snapshotInstalls.remove(topic);
        snapshotRequests.remove(topic);
        syncChainSource.remove(topic);
        syncChainNextChunk.remove(topic);
        syncingTopics.remove(topic);
    }

    /** C5: relay entries moved out of the stream because they could not be applied. */
    public long getDeadLetteredCount() {
        return deadLetteredCount.get();
    }

    /**
     * @param handbackInstall whether the installed snapshot belongs to the current handback attempt
     *                        (8.11.2) — only those count toward the GRANT's required set; a bootstrap
     *                        armed for another reason may carry a label older than the frozen frontier
     */
    private boolean completeSnapshotCutover(String topic, long watermark, boolean handbackInstall) {
        // The installed snapshot REPLACES the local state (resetState + install), so every counter
        // re-anchors on the serving leader's lineage at the watermark — SET, not max (issue tems#9,
        // D8). The old max() kept the seeded frontier of a dead lineage (an unclean ex-leader whose
        // pre-crash applied was numerically above the incumbent's watermark), so the node kept
        // advertising — and later producing from — a counter the cluster history never contained.
        // Re-anchoring globalSequence/sequenceByTopic also makes a future promotion produce
        // contiguously with the lineage it actually holds (fixes the understated-watermark case the
        // supplier comment in start() documents). The active-leader path never gets here (role guard
        // in handleSyncResponse).
        // 8.10.1 (audit of downward SETs): this SET may lower the counters, and that is correct — the local
        // state was replaced by the snapshot. It is only as good as the served label; the leader's label is
        // now the frontier, not the raw counter (getSyncSequenceForTopic). A label coming from an older peer
        // is covered by the follower-ahead self-heal (checkFollowerAheadOfLeader).
        // 8.16.0: the op-log of the replaced lineage (issue tems#9, D8) goes before any counter moves. While a file of
        // it remains the install fails and the bootstrap stays armed: after a restart its numbers would come back.
        if (!restartTopicNumbering(topic, watermark, true)) {
            throw new IllegalStateException("Cannot empty the op-log during snapshot cutover for " + topic);
        }
        globalSequence.updateAndGet(current -> watermark);
        coordinator.noteLocalFrontierRegressed(); // A5: the reclaim latch of the old lineage is void
        // Now, not on the next periodic flush: until then a crash brings back the numbers of the replaced lineage. A
        // failure is retried by that flush.
        saveSequenceState();
        boolean completedBootstrap = relayPendingBootstrap.remove(topic);
        labelZeroStreakByTopic.remove(topic);
        emptyLeaderHoldByTopic.remove(topic);
        OperatorDiscard discard = operatorDiscardByTopic.remove(topic); // single use: consumed by the install
        if (discard != null) {
            LOGGER.severe(() -> "NGRID_TOPIC_LINEAGE_INSTALLED topic=" + topic + " leader=" + discard.leader()
                    + " label=" + watermark + " requestedBy=" + discard.requestedBy());
        }
        restoredTopics.remove(topic);
        if (handbackInstall && handbackRole.get() == HandbackRole.CANDIDATE_INSTALLING) {
            handbackInstalledTopics.add(topic); // 8.11.2: counts toward the GRANT's required set
        }

        // RELAY_STREAM: re-anchor the pull cursor at the snapshot watermark so the fetch loop resumes
        // streaming from watermark+1 instead of a stale pre-snapshot cursor (which would re-pull below
        // the retained window and bounce on needSnapshot). Purge + re-anchor run atomically under the
        // ingest lock (issue tems#9, D7): an in-flight pre-sync batch must not interleave with the
        // cursor reset (it could land its increments on the new anchor and punch a hole), and the old
        // relay content is dropped wholesale — everything ≥ watermark+1 is re-pulled in order anyway,
        // and anything ≤ watermark is stale by definition after the install.
        if (isStreamMode()) {
            java.util.concurrent.locks.ReentrantLock ingest = relayIngestLock(topic);
            ingest.lock();
            try {
                if (!purgeRelay(topic)) throw new IllegalStateException("Cannot purge relay during snapshot cutover for " + topic);
                relayStreamCursor(topic).set(watermark);
            } finally {
                ingest.unlock();
            }
        }
        relayFetchPendingUntilByTopic.put(topic, 0L);
        signalFetch(topic);
        signalRelay(topic);
        return completedBootstrap && relayPendingBootstrap.isEmpty();
    }

    private void completeBootstrapPromotion(String topic, long watermark) {
        dualLeaderYielding = false;
        if (handbackRole.get() == HandbackRole.CANDIDATE_INSTALLING) {
            // 8.11.2: the cutover is only complete once EVERY topic the GRANT named is installed. The
            // pending set covers the topics with a handler; a required topic whose handler has not
            // registered yet is not pending, so the set runs empty before the handback is done (the CTP
            // incident: only _ngrid-queue-offsets installed, cutover declared, catalog/nodes never
            // installed and their disk frontiers sent as the cutover vector).
            Set<String> missing = new TreeSet<>(handbackRequiredTopics);
            missing.removeAll(handbackInstalledTopics);
            if (!missing.isEmpty()) {
                LOGGER.info(() -> "Affinity handback: topic " + topic + " installed at " + watermark
                        + "; still waiting for " + missing + " before the cutover (8.11.2)");
                return;
            }
            completeHandbackAsCandidate(watermark);
        } else {
            coordinator.reevaluateLeadership();
        }
    }

    private boolean requestSync(String topic) {
        return requestSync(topic, 0);
    }

    /**
     * Sends a snapshot request for {@code topic} to the adopted leader and returns whether a request
     * was actually sent. Callers that arm the {@code syncingTopics} guard MUST release it when this
     * returns {@code false}: a guard armed with no request in flight parks the topic (no stream fetch,
     * no apply) until the stuck-sync watchdog releases it 16 s later — the "stuck without a chunk"
     * stall seen after a dual-leader yield, whose bootstrap is armed while this node still answers
     * {@code isLeader()} and therefore resolves the sync target to itself.
     *
     * @return {@code true} if the request was sent to a distinct leader
     */
    private boolean requestSync(String topic, int chunkIndex) {
        NodeInfo leader = coordinator.leaderInfo().orElse(null);
        if (leader == null) {
            return false; // no leader adopted yet: nothing to request from
        }
        if (leader.nodeId().equals(transport.local().nodeId())) {
            // Never self-sync (issue tems#9, D8): a continuation chunk requested after this node
            // got promoted would be addressed to itself and silently die in the transport
            // ("No route available"), leaving a half-installed state behind.
            return false;
        }
        if (chunkIndex == 0) {
            syncRequestCount.incrementAndGet();
            LOGGER.info(() -> "Lag detected (" + (coordinator.getTrackedLeaderHighWatermark() - getLastAppliedSequence())
                    + "). Requesting sync for " + topic);
        }
        SyncRequestPayload payload = new SyncRequestPayload(topic, chunkIndex);
        ClusterMessage request = ClusterMessage.request(MessageType.SYNC_REQUEST,
                "sync",
                transport.local().nodeId(),
                leader.nodeId(),
                payload);
        snapshotLifecycleLock.lock();
        try {
            snapshotRequests.put(topic, new SnapshotRequest(request.messageId(), leader.nodeId(), chunkIndex));
        } finally {
            snapshotLifecycleLock.unlock();
        }
        transport.send(request);
        return true;
    }

    // ── Relay-stream ingestion (RELAY_STREAM) ────────────────────────────────────

    /**
     * True when replication is configured (RELAY_STREAM, the only ingestion mode since 5.0.0). Acts
     * as the "replication configured" guard — the test {@link #ReplicationManager()} constructor
     * leaves {@code config} null.
     */
    private boolean isStreamMode() {
        return config != null && config.followerIngestMode() == FollowerIngestMode.RELAY_STREAM;
    }

    private NQueue<byte[]> relayFor(String topic) {
        RelayStore store = relayStore;
        if (store == null) {
            throw new IllegalStateException("Relay store not initialized");
        }
        return store.relayFor(topic);
    }

    /** The per-topic lock serializing relay ingestion and cursor re-anchoring (issue tems#9, D7). */
    private java.util.concurrent.locks.ReentrantLock relayIngestLock(String topic) {
        return relayIngestLockByTopic.computeIfAbsent(topic,
                k -> new java.util.concurrent.locks.ReentrantLock());
    }

    /**
     * Drops the whole on-disk relay content for {@code topic} (close + truncate + reopen, same NQueue
     * instance so every cached reference stays valid). Callers MUST hold the topic's ingest lock and
     * decide by the RESULT: on success the stream cursor is re-anchored and the dropped suffix is
     * re-pulled from the leader binlog; on failure the surviving relay content is still in place, so
     * a gap-fill re-pull would append the re-fetched frames BEHIND the old head and wedge the apply
     * loop on the same gap forever — that caller must fall back to a snapshot instead. (The snapshot
     * cutover caller tolerates a failed purge: everything left is ≤ the installed watermark and the
     * apply loop discards it as a stale prefix.)
     *
     * @return {@code true} when the relay is verifiably empty and reopened
     */
    private boolean purgeRelay(String topic) {
        try {
            NQueue<byte[]> relay = relayFor(topic);
            relay.close();
            relay.truncateAndReopen();
            return true;
        } catch (Exception e) {
            LOGGER.log(Level.WARNING, "Relay purge failed for topic " + topic, e);
            return false;
        }
    }

    private void signalRelay(String topic) {
        Object sig = relaySignals.get(topic);
        if (sig != null) {
            synchronized (sig) {
                sig.notifyAll();
            }
        }
    }

    /** Starts the per-topic apply consumer once (idempotent). */
    private synchronized void ensureRelayApplyLoop(String topic) {
        if (!running || relayStore == null) {
            return;
        }
        relaySignals.computeIfAbsent(topic, k -> new Object());
        relayApplyThreads.computeIfAbsent(topic, t -> {
            Thread thread = new Thread(() -> relayApplyLoop(topic), "ngrid-relay-apply-" + topic);
            thread.setDaemon(true);
            thread.start();
            return thread;
        });
    }

    /** Starts the per-topic RELAY_STREAM fetch loop once (idempotent). */
    private synchronized void ensureRelayFetchLoop(String topic) {
        if (!running || relayStore == null || !isStreamMode()) {
            return;
        }
        relayFetchSignals.computeIfAbsent(topic, k -> new Object());
        relayFetchThreads.computeIfAbsent(topic, t -> {
            Thread thread = new Thread(() -> relayFetchLoop(topic), "ngrid-relay-fetch-" + topic);
            thread.setDaemon(true);
            thread.start();
            return thread;
        });
    }

    /**
     * Per-topic IO loop (RELAY_STREAM): drives the pull of the leader op-log from this follower's
     * durable cursor. It issues a fetch when eligible, then waits — woken early when a batch arrives
     * (to pull the next run back-to-back) or on the poll interval (caught-up long-poll). Persisting
     * and ordering happen in {@link #handleRelayStreamBatch}; applying happens in the apply loop.
     */
    private void relayFetchLoop(String topic) {
        Object signal = relayFetchSignals.computeIfAbsent(topic, k -> new Object());
        long pollMs = Math.max(1L, config.relayStreamPollInterval().toMillis());
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                maybeSendFetch(topic);
                synchronized (signal) {
                    signal.wait(pollMs);
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            } catch (Throwable t) {
                LOGGER.log(Level.WARNING, "Relay fetch loop error for topic " + topic + "; retrying", t);
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /** Issues one RELAY_STREAM_FETCH when eligible (follower, leader known, not syncing, backlog ok). */
    private void maybeSendFetch(String topic) {
        if (coordinator.isLeader()) {
            return; // the leader serves the stream, it does not pull
        }
        if (syncingTopics.contains(topic) || relayPendingBootstrap.contains(topic)) {
            return; // a snapshot/bootstrap is installing; do not stream over it
        }
        if (hasPendingLaneApplies(topic)) {
            return; // 8.16.0: the cursor still moves with the operations this node accepted as leader
        }
        if (!seedTopicFromOpLog(topic, false)) {
            return; // 8.16.0: the cursor would be anchored below what this node already has
        }
        NodeId leaderId = coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
        if (leaderId == null) {
            return; // no leader known yet
        }
        if (getRelaySize(topic) >= config.relayMaxBacklog()) {
            return; // flow control: let the apply loop drain before pulling more
        }
        long now = System.currentTimeMillis();
        Long pendingUntil = relayFetchPendingUntilByTopic.get(topic);
        if (pendingUntil != null && now < pendingUntil) {
            return; // a fetch is in flight, or we are in the caught-up poll gap
        }
        long from = nextFetchSequence(topic);
        // One fetch in flight per topic: until its answer arrives (or relayStreamFetchTimeout gives it up as
        // lost) the gate above holds. Both are set BEFORE the send so a fast answer cannot be overwritten.
        RelayFetchInFlight previous = relayFetchInFlightFromByTopic.put(topic, new RelayFetchInFlight(from, false));
        if (previous != null && !previous.answered()) {
            LOGGER.fine(() -> "RELAY_STREAM_FETCH topic=" + topic + " from=" + previous.from()
                    + " unanswered within relayStreamFetchTimeout; re-sending from=" + from);
        }
        relayFetchPendingUntilByTopic.put(topic, now + config.relayStreamFetchTimeout().toMillis());
        transport.send(ClusterMessage.request(MessageType.RELAY_STREAM_FETCH, "stream",
                transport.local().nodeId(), leaderId,
                new RelayStreamFetchPayload(topic, from, config.relayStreamFetchBatch())));
    }

    /**
     * Whether a batch answers the fetch this follower has in flight for the topic (and, if so, marks it
     * answered, atomically: of any number of concurrent batches for the same fetch, exactly one gets
     * {@code true}). {@code true} as well when nothing is in flight (an unsolicited batch keeps the
     * pre-8.16.0 behavior). {@code false} for a late answer to a fetch already given up as lost and re-sent
     * (different {@code from}) and for a repeated answer to a fetch already answered: both are still
     * ingested, but must not release the gate (see {@link #relayFetchInFlightFromByTopic}).
     * The leader echoes {@code max(1, from)}, so both sides are compared normalized.
     */
    private boolean answersFetchInFlight(String topic, long batchFrom) {
        while (true) {
            RelayFetchInFlight inFlight = relayFetchInFlightFromByTopic.get(topic);
            if (inFlight == null) {
                return true;
            }
            if (Math.max(1L, inFlight.from()) != Math.max(1L, batchFrom)) {
                LOGGER.fine(() -> "Late RELAY_STREAM_BATCH topic=" + topic + " from=" + batchFrom
                        + " (fetch in flight from=" + inFlight.from() + "): ingested without releasing the fetch gate");
                return false;
            }
            if (inFlight.answered()) {
                LOGGER.fine(() -> "Repeated RELAY_STREAM_BATCH topic=" + topic + " from=" + batchFrom
                        + ": fetch already answered, ingested without releasing the fetch gate");
                return false;
            }
            if (relayFetchInFlightFromByTopic.replace(topic, inFlight, new RelayFetchInFlight(inFlight.from(), true))) {
                return true;
            }
            // Lost the race (another batch answered it, a new fetch went out or the map was cleared): re-evaluate.
        }
    }

    /** The fetch a follower has in flight for a topic: where it starts and whether a batch already answered it. */
    private record RelayFetchInFlight(long from, boolean answered) {
    }

    /** The next sequence to pull = one past the highest sequence already persisted to the relay. */
    private long nextFetchSequence(String topic) {
        return relayStreamCursor(topic).get() + 1L;
    }

    /**
     * The topic's pull cursor, anchored on first use. The anchor reads the relay tail (opening the relay
     * and reading the queue under its lock) and the sequence lock, so it is computed OUTSIDE the map's
     * {@code computeIfAbsent}: that would run the disk read and the park inside the bin's monitor, and on
     * JDK 21 every virtual thread waiting for the bin would pin its carrier. Concurrent first callers may
     * each compute an anchor; {@code putIfAbsent} keeps exactly one and every caller uses it (the anchor
     * is a read-only computation, nothing to release for the loser).
     */
    private java.util.concurrent.atomic.AtomicLong relayStreamCursor(String topic) {
        java.util.concurrent.atomic.AtomicLong cursor = relayStreamCursorByTopic.get(topic);
        if (cursor != null) {
            return cursor;
        }
        java.util.concurrent.atomic.AtomicLong anchored = new java.util.concurrent.atomic.AtomicLong(
                Math.max(currentNextExpected(topic) - 1L, relayTailSequence(topic)));
        java.util.concurrent.atomic.AtomicLong raced = relayStreamCursorByTopic.putIfAbsent(topic, anchored);
        return raced != null ? raced : anchored;
    }

    /**
     * Highest sequence currently persisted in the topic relay (0 if empty). On a clean restart the
     * relay durably holds the not-yet-applied tail; anchoring the cursor there resumes the stream from
     * tail+1 instead of re-pulling (and re-storing) entries already on disk.
     */
    private long relayTailSequence(String topic) {
        try {
            long size = getRelaySize(topic);
            if (size <= 0) {
                return 0L;
            }
            int last = (int) Math.min(Integer.MAX_VALUE - 1L, size - 1L);
            List<byte[]> tail = relayFor(topic).readRange(last, 1).items();
            if (tail.isEmpty()) {
                return 0L;
            }
            return RelayEntryCodec.decode(tail.get(0)).sequence();
        } catch (Exception e) {
            LOGGER.log(Level.FINE, "Could not read relay tail for topic " + topic, e);
            return 0L;
        }
    }

    private void signalFetch(String topic) {
        Object sig = relayFetchSignals.get(topic);
        if (sig != null) {
            synchronized (sig) {
                sig.notifyAll();
            }
        }
    }

    /** Stops all RELAY_STREAM fetch loops (interrupt + wake + join), before the apply loops quiesce. */
    private void stopRelayFetchLoops() {
        List<Thread> threads = new ArrayList<>(relayFetchThreads.values());
        for (Map.Entry<String, Thread> e : relayFetchThreads.entrySet()) {
            e.getValue().interrupt();
            signalFetch(e.getKey());
        }
        for (Thread t : threads) {
            try {
                t.join(2000);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
        relayFetchThreads.clear();
    }

    /**
     * Ingests a RELAY_STREAM_BATCH on the follower: persists the contiguous run to the relay IN ORDER
     * (advancing the durable cursor), wakes the apply loop, and pulls the next run. A need-snapshot
     * signal triggers a bootstrap. Because the leader only sends contiguous runs and the cursor only
     * advances on a durable append, re-fetching the same range is idempotent (duplicates are skipped).
     */
    private void handleRelayStreamBatch(ClusterMessage message) {
        RelayStreamBatchPayload batch = message.payload(RelayStreamBatchPayload.class);
        String topic = batch.topic();
        long epoch = coordinator.getLeaderEpoch(); // read before the leader; both are checked again at the ingestion
        // Fencing by leader IDENTITY (Fase 0.2): accept the stream only from the currently agreed
        // leader. An in-flight fetch can straddle a leadership change, and a delayed batch from a
        // superseded leader must NOT advance the cursor, update watermarks or apply stale ops. This
        // source check is the SOLE and authoritative fence — frames are NOT re-fenced by epoch
        // magnitude (which would wrongly drop the same leader's earlier-epoch ops after a convergence).
        NodeId agreedLeader = coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
        if (agreedLeader == null || !agreedLeader.equals(message.source())) {
            LOGGER.fine(() -> "Ignoring RELAY_STREAM_BATCH from non-leader " + message.source()
                    + " (agreed leader: " + agreedLeader + ")");
            return;
        }
        boolean answersFetch = answersFetchInFlight(topic, batch.fromSequence());
        if (batch.leaderUnavailable()) {
            // Our ADOPTED leader refuses leadership (issue tems#9, D9): it deferred to someone else
            // (or to us) and cannot serve the stream. Surface the refusal to the coordinator — if we
            // are not behind the refusing node, its escape takes leadership and breaks the mutual-
            // deferral stalemate; otherwise the next recompute re-adopts whoever can actually serve.
            // C6: exponential backoff per topic (poll interval → 1 s) instead of a hot 50 ms loop that
            // also forced ~20 leadership recomputes per second per topic; the recompute is surfaced
            // at most once per heartbeat interval per refusing node.
            long now = System.currentTimeMillis();
            long backoff = refusalBackoffMsByTopic.merge(topic, Math.max(1L, config.relayStreamPollInterval().toMillis()),
                    (cur, initial) -> Math.min(1_000L, cur * 2L));
            if (answersFetch) {
                relayFetchPendingUntilByTopic.put(topic, now + backoff);
            }
            Long lastNoted = lastRefusalNotedMs.get(message.source());
            if (lastNoted == null || now - lastNoted >= Math.max(50L, config.followerProgressInterval().toMillis())) {
                lastRefusalNotedMs.put(message.source(), now);
                coordinator.noteLeaderRefusal(message.source());
            }
            return;
        }
        // 8.16.0 (F7): a needSnapshot from a leader whose frontier for the topic is 0, while this node holds the
        // topic, can only be answered with a label-0 snapshot, which is never installed over a held topic
        // (I-R8a). Requesting it would only loop (an 8.15 leader answers every fetch this way): hold instead.
        long leaderHwm = batch.leaderHighWatermark();
        NodeId leader = message.source();
        // 8.16.0 (A3): an idle leader (empty batch, no needSnapshot) with frontier 0 holds the topic too, instead of
        // feeding the follower-ahead detector, but only when the leader advertises the frontier vector: before
        // 8.8.0 its watermark is the raw production counter, 0 on an idle topic after a promotion (#177).
        boolean emptyLeaderHold = leaderHwm == 0L && batch.frames().isEmpty()
                && (batch.needSnapshot() || coordinator.peerAdvertisesTopicFrontiers(leader))
                && localHasTopic(topic);
        // 8.16.0 (A2): with the mark standing for this leader, nothing of the topic is ingested from it. A
        // draining leader (-1) decides nothing; any sign of production (hwm > 0, frames, needSnapshot) diverged.
        EmptyLeaderHold mark = emptyLeaderHold ? null : emptyLeaderHoldFor(topic, leader);
        boolean markedDraining = mark != null && leaderHwm < 0L;
        boolean markedDiverged = mark != null && !markedDraining
                && (leaderHwm > 0L || !batch.frames().isEmpty() || batch.needSnapshot());
        if (!emptyLeaderHold && !markedDraining && !markedDiverged) {
            refusalBackoffMsByTopic.remove(topic);
        }
        // 8.10.1: a leader still draining its relay after promotion (leaderSyncing) advertises -1 ("unknown").
        // Keep the last known value for lag observability instead of replacing it with -1 during the drain
        // window.
        if (batch.leaderHighWatermark() >= 0L) {
            leaderHwmByTopic.put(topic, batch.leaderHighWatermark());
        }
        leaderOldestByTopic.put(topic, batch.oldestSequence());
        if (!batch.frames().isEmpty()) {
            long bytes = 0L;
            for (byte[] f : batch.frames()) {
                bytes += f.length;
            }
            streamBytesInByTopic.computeIfAbsent(topic, k -> new java.util.concurrent.atomic.AtomicLong())
                    .addAndGet(bytes);
        }

        if (emptyLeaderHold) {
            holdAgainstEmptyLeader(topic, leader, answersFetch, batch.needSnapshot() ? "needSnapshot" : REASON_IDLE_LEADER);
            return;
        }
        if (markedDraining) {
            if (answersFetch) {
                relayFetchPendingUntilByTopic.put(topic,
                        System.currentTimeMillis() + Math.max(1L, config.relayStreamPollInterval().toMillis()));
            }
            return;
        }
        if (markedDiverged) {
            noteEmptyLeaderHoldDiverged(topic, leader, leaderHwm);
            onEmptyLeaderHoldDiverged(topic, leader, mark, leaderHwm, answersFetch);
            return;
        }
        Runnable beforeFollowerAhead = BEFORE_FOLLOWER_AHEAD_SIGNAL_FOR_TEST;
        if (batch.needSnapshot() && beforeFollowerAhead != null) {
            beforeFollowerAhead.run();
        }
        if (batch.needSnapshot() && followerAheadSignaledByLeader(topic, message.source(), batch)) {
            return;
        }
        if (batch.needSnapshot()) {
            // Below the leader's retained window: bootstrap, then resume streaming from the watermark.
            relayFetchPendingUntilByTopic.put(topic,
                    System.currentTimeMillis() + config.relayStreamFetchTimeout().toMillis());
            // C6: a snapshot whose install keeps failing must not be re-requested on every fetch
            // (a full snapshot every ~2 s = a snapshot storm on the leader).
            long now = System.currentTimeMillis();
            Long last = lastSnapshotRequestMs.get(topic);
            if (last != null && now - last < SNAPSHOT_REQUEST_COOLDOWN_MS) {
                return;
            }
            if (syncingTopics.add(topic)) {
                if (requestSync(topic)) {
                    lastSnapshotRequestMs.put(topic, now);
                } else {
                    syncingTopics.remove(topic); // no request in flight: do not park the topic behind the guard
                }
            }
            return;
        }
        ReplicationHandler handler = handlers.get(topic);
        if (handler == null) {
            if (answersFetch) {
                relayFetchPendingUntilByTopic.remove(topic); // allow re-fetch once the handler registers
            }
            return;
        }
        // Serialize ingestion per topic (issue tems#9, D7): batches arrive on independent virtual
        // threads, and the per-frame check→offer→increment below is only correct single-writer. Two
        // overlapping batches (timeout re-fetch / pre-sync batch racing the cutover) interleaving here
        // used to double-approve a frame, advance the cursor twice and punch a durable hole in the relay.
        java.util.concurrent.locks.ReentrantLock ingest = relayIngestLock(topic);
        Runnable beforeIngestLock = BEFORE_RELAY_INGEST_LOCK_FOR_TEST;
        if (beforeIngestLock != null) {
            beforeIngestLock.run();
        }
        ingest.lock();
        int persisted = 0;
        try {
            NodeId currentLeader = coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
            if (!leader.equals(currentLeader) || coordinator.getLeaderEpoch() != epoch) {
                // 8.16.0: the leadership changed after the batch was classified. If this node leads now, the topic may
                // already have left the drain gate (see maybeReleaseRelayDrainGate), and the frames would be applied
                // over its own writes. The epoch here is the one this node sees, not the one of the frames: it tells a
                // leadership that went away and came back to the same node. Nothing moves, so the next fetch asks for
                // the same range.
                LOGGER.fine(() -> "Discarding in-flight relay-stream batch for topic " + topic + " from " + leader
                        + ": the leadership changed (now " + currentLeader + ")");
                releaseFetchOfDiscardedBatch(topic, answersFetch);
                return;
            }
            if (syncingTopics.contains(topic) || relayPendingBootstrap.contains(topic)) {
                // A snapshot is installing (or a bootstrap is pending): an in-flight batch must not
                // append around the cutover — it would land sequences past the new watermark before the
                // post-cutover refetch re-anchors. Everything is re-pulled from watermark+1 afterwards.
                LOGGER.fine(() -> "Discarding in-flight relay-stream batch for topic " + topic
                        + " while a snapshot install is in progress");
                return;
            }
            if (!batch.frames().isEmpty() && emptyLeaderHoldFor(topic, leader) != null) {
                // 8.16.0 (A2): re-checked under the ingest lock, where the mark is put. A batch that raced the
                // batch putting the mark never lands frames of the empty leader over the held topic.
                LOGGER.fine(() -> "Discarding relay-stream frames for topic " + topic + " from " + leader
                        + ": held against an empty leader");
                return;
            }
            java.util.concurrent.atomic.AtomicLong cursor = relayStreamCursor(topic);
            for (byte[] frame : batch.frames()) {
                RelayEntry entry;
                try {
                    entry = RelayEntryCodec.decode(frame);
                } catch (Exception e) {
                    LOGGER.log(Level.WARNING, "Failed to decode relay-stream frame for topic " + topic, e);
                    break;
                }
                // No epoch-magnitude fence here: the batch is already fenced by leader IDENTITY above
                // (Fase 0.2), so every frame is from the agreed leader. An earlier-epoch frame (the same
                // leader, before a convergence re-stamp) is legitimate and contiguous — fencing it by
                // magnitude would skip it without advancing the cursor and wedge the stream.
                long expected = cursor.get() + 1L;
                if (entry.sequence() < expected) {
                    continue; // duplicate / already persisted
                }
                if (entry.sequence() != expected) {
                    // A hole must not occur in stream mode (the leader sends contiguous runs). Stop and
                    // let the next fetch re-pull from the cursor.
                    long got = entry.sequence();
                    LOGGER.warning(() -> "Non-contiguous relay-stream frame topic=" + topic + " seq=" + got
                            + " expected=" + expected);
                    break;
                }
                try {
                    relayFor(topic).offer(frame);
                } catch (Exception e) {
                    LOGGER.log(Level.WARNING, "Relay offer failed topic=" + topic + " seq=" + entry.sequence()
                            + "; will re-fetch", e);
                    break; // cursor not advanced → the next fetch retries this sequence
                }
                cursor.incrementAndGet();
                persisted++;
            }
        } finally {
            ingest.unlock();
        }
        if (persisted > 0) {
            // Got data: allow the next fetch immediately and wake both loops. A late answer only wakes
            // the apply loop: the re-sent fetch is still pending and its answer releases the gate.
            followerAheadDetector.reset(topic);
            signalRelay(topic);
            if (answersFetch) {
                relayFetchPendingUntilByTopic.put(topic, 0L);
                signalFetch(topic);
            }
        } else {
            // Caught up: wait the poll interval before the next fetch to avoid busy-polling.
            if (answersFetch) {
                relayFetchPendingUntilByTopic.put(topic,
                        System.currentTimeMillis() + Math.max(1L, config.relayStreamPollInterval().toMillis()));
            }
            if (batch.frames().isEmpty()) {
                checkFollowerAheadOfLeader(topic, message.source(), batch.leaderHighWatermark());
            }
        }
    }

    /** Lets the next fetch go out at once, unless one sent after the discarded batch is already in flight. */
    private void releaseFetchOfDiscardedBatch(String topic, boolean answersFetch) {
        RelayFetchInFlight inFlight = relayFetchInFlightFromByTopic.get(topic);
        if (answersFetch && (inFlight == null || inFlight.answered())) {
            relayFetchPendingUntilByTopic.put(topic, 0L);
            signalFetch(topic);
        }
    }

    /**
     * Holds the topic against a leader that has none of it (8.16.0, F7 and A3): a {@code needSnapshot} with {@code
     * leaderHighWatermark == 0} while this node holds the topic ({@code reason=needSnapshot}), or an empty batch
     * with {@code leaderHighWatermark == 0} from a leader that advertises the frontier vector
     * ({@code reason=idleLeader}), which never reaches the follower-ahead detector. No {@code SYNC_REQUEST} goes out and no
     * bootstrap is armed; the next fetch waits the refusal backoff (poll interval doubling up to 1 s), and
     * {@code NGRID_LEADER_MISSING_TOPIC ... action=hold} is logged: in SEVERE at most once per interval for
     * {@code reason=needSnapshot}, and once in WARNING, when the mark is created, for {@code reason=idleLeader}.
     * The topic gets the empty-leader mark for this leader ({@link #emptyLeaderHoldByTopic}).
     */
    private void holdAgainstEmptyLeader(String topic, NodeId leader, boolean answersFetch, String reason) {
        long now = System.currentTimeMillis();
        long local = localTopicPosition(topic);
        // 8.16.0 (A2): the mark is put under the ingest lock, before the next fetch is released. A mark of the same
        // leader is kept as is (a GRANT mark is never downgraded to STREAM).
        boolean created;
        java.util.concurrent.locks.ReentrantLock ingest = relayIngestLock(topic);
        ingest.lock();
        try {
            EmptyLeaderHold current = emptyLeaderHoldByTopic.get(topic);
            created = current == null || !current.leader().equals(leader);
            boolean idle = REASON_IDLE_LEADER.equals(reason);
            if (created) {
                emptyLeaderHoldByTopic.put(topic, new EmptyLeaderHold(leader, local, now, EmptyLeaderHoldOrigin.STREAM,
                        0L, 0L, idle));
            } else if (!idle && current.ambiguous()) {
                emptyLeaderHoldByTopic.put(topic, current.confirmed());
            }
        } finally {
            ingest.unlock();
        }
        long backoff = refusalBackoffMsByTopic.merge(topic, Math.max(1L, config.relayStreamPollInterval().toMillis()),
                (cur, initial) -> Math.min(1_000L, cur * 2L));
        if (answersFetch) {
            relayFetchPendingUntilByTopic.put(topic, now + backoff);
        }
        followerAheadDetector.reset(topic);
        if (REASON_IDLE_LEADER.equals(reason)) {
            // 8.16.0 (r3.2): an idle batch with hwm 0 is ambiguous: the leader does not serve the topic at all, or
            // serves it empty and has not produced in its term yet. One WARNING when the mark is created, no repeats.
            if (created) {
                LOGGER.warning(() -> "NGRID_LEADER_MISSING_TOPIC topic=" + topic + " leader=" + leader + " local="
                        + local + " action=hold reason=" + REASON_IDLE_LEADER
                        + " (the leader does not serve the topic, or serves it empty)");
            }
            return;
        }
        logLeaderMissingTopic(topic, leader, local, "hold", reason, 0, false);
    }

    /**
     * The marked leader shows production in the held topic (8.16.0, A2): {@code leaderHighWatermark > 0},
     * frames or {@code needSnapshot}. Divergent hold: nothing of it is ingested nor installed, no bootstrap is
     * armed, no {@code SYNC_REQUEST} goes out and the mark stays. The local state is kept until the operator
     * decides (or the leader changes); the node stays eligible and advertising its own frontier. The next fetch
     * waits {@link #SNAPSHOT_REQUEST_COOLDOWN_MS}, so a leader that answers every fetch with frames costs one
     * discarded batch per cooldown. Logs {@code NGRID_LEADER_MISSING_TOPIC ... action=hold-diverged leaderHwm=}
     * at most once per interval.
     */
    private void onEmptyLeaderHoldDiverged(String topic, NodeId leader, EmptyLeaderHold mark, long leaderHwm,
                                           boolean answersFetch) {
        long now = System.currentTimeMillis();
        if (answersFetch) {
            relayFetchPendingUntilByTopic.put(topic, now + SNAPSHOT_REQUEST_COOLDOWN_MS);
        }
        followerAheadDetector.reset(topic);
        String key = topic + "::" + leader + "::diverged"; // own rate limit: the hold line must not hide it
        Long last = lastLeaderMissingTopicLogMs.get(key);
        if (last != null && now - last < LEADER_MISSING_TOPIC_LOG_INTERVAL_MS) {
            return;
        }
        lastLeaderMissingTopicLogMs.put(key, now);
        long local = localTopicPosition(topic);
        LOGGER.severe(() -> "NGRID_LEADER_MISSING_TOPIC topic=" + topic + " leader=" + leader + " local=" + local
                + " action=hold-diverged leaderHwm=" + leaderHwm + " localAtMark=" + mark.localAtMark());
    }

    /**
     * Follower side of the leader's follower-ahead detection (8.10.1, {@link #followerAheadOfServingLeader}):
     * a {@code needSnapshot} answered for a fetch whose start is above the advertised leader watermark
     * ({@code from - 1 > leaderHighWatermark}). A plain snapshot request would not do — the stale-sync guard
     * of {@link #handleSyncResponse} drops a snapshot labeled below the local frontier — so the topic arms
     * the bootstrap instead (the guard is skipped while it is pending), exactly like the follower's own
     * detector. A {@code needSnapshot} for a fetch below the leader's retained window never matches
     * ({@code from < oldest <= leaderHighWatermark}), and a leader older than 8.8.0 (raw watermark) is
     * ignored here, falling through to the plain path.
     *
     * @return {@code true} when the batch was handled as a follower-ahead signal
     */
    private boolean followerAheadSignaledByLeader(String topic, NodeId leader, RelayStreamBatchPayload batch) {
        long leaderHwm = batch.leaderHighWatermark();
        long cursor = batch.fromSequence() - 1L;
        if (leaderHwm < 0L || cursor <= leaderHwm || coordinator.isLeader()
                || !coordinator.peerAdvertisesTopicFrontiers(leader)) {
            return false;
        }
        EmptyLeaderHold mark = emptyLeaderHoldFor(topic, leader);
        if (mark != null) {
            // 8.16.0 (B3): the mark may have been put after this batch was classified. Never arm a bootstrap (and so
            // install the snapshot) from a leader marked as empty for the topic: held as a divergence instead.
            noteEmptyLeaderHoldDiverged(topic, leader, leaderHwm);
            onEmptyLeaderHoldDiverged(topic, leader, mark, leaderHwm, true);
            return true;
        }
        followerAheadDetector.reset(topic);
        relayFetchPendingUntilByTopic.put(topic,
                System.currentTimeMillis() + config.relayStreamFetchTimeout().toMillis());
        if (armBootstrap(topic, BootstrapReason.FOLLOWER_AHEAD)) {
            LOGGER.severe(() -> "NGRID_FOLLOWER_AHEAD_OF_LEADER topic=" + topic + " cursor=" + cursor
                    + " leaderHwm=" + leaderHwm + " leader=" + leader + " action=bootstrap detectedBy=leader");
            coordinator.reevaluateLeadership();
        }
        signalRelay(topic);
        return true;
    }

    /**
     * Follower-ahead self-heal (8.10.1). Called when a batch from the agreed leader arrives empty and
     * without {@code needSnapshot}: if the advertised {@code leaderHighWatermark} stays below the local
     * cursor persistently ({@link #FOLLOWER_AHEAD_CONFIRMATIONS} consecutive responses from the same
     * leader and term, for at least {@link #FOLLOWER_AHEAD_MIN_DURATION_MS}), the two numberings have
     * diverged and the stream never meets again: the follower would fetch {@code cursor+1} forever and,
     * once the leader produces again, discard every operation with a sequence up to the cursor as a
     * duplicate, with lag {@code 0}. The remedy is the same as for an unclean restart: arm {@code
     * relayPendingBootstrap} for the topic; the existing bootstrap path requests the leader's snapshot
     * ({@code drainRelayOnce}), installs it and re-anchors frontier, counter and cursor on its label
     * ({@link #completeSnapshotCutover}). The stale-sync guard does not apply while the bootstrap is
     * pending, so the lower label is accepted.
     *
     * <p>Accepted cost: operations that only existed on this follower (the tail above the leader) are lost —
     * the leader's snapshot replaces the local state. In exchange the replica converges to the leader
     * instead of diverging silently. A leader still draining its relay after promotion advertises {@code
     * -1}, which ends the streak; the minimum duration covers the remaining transient windows, and the
     * per-topic cooldown ({@link #FOLLOWER_AHEAD_COOLDOWN_MS}) prevents a snapshot loop if the source of
     * the condition persists.
     *
     * <p>Only reads and writes in-memory concurrent structures; the snapshot is requested by the apply
     * thread, outside any lock.
     */
    private void checkFollowerAheadOfLeader(String topic, NodeId leader, long leaderHwm) {
        if (coordinator.isLeader() || syncingTopics.contains(topic) || relayPendingBootstrap.contains(topic)
                || !coordinator.peerAdvertisesTopicFrontiers(leader)) {
            // 8.10.1 (mixed version window): a leader older than 8.8.0 advertises the RAW production
            // counter as its watermark (0 on an idle topic after a promotion, issue #177), which would read
            // as "behind" forever and turn the detector into a bootstrap every cooldown. The frontier
            // vector in the heartbeat is the existing signal that the leader's watermark is meaningful.
            followerAheadDetector.reset(topic);
            return;
        }
        long cursor = getRelayStreamCursor(topic);
        long epoch = coordinator.getTrackedLeaderEpoch();
        if (!followerAheadDetector.observe(topic, leader, epoch, cursor, leaderHwm, System.currentTimeMillis())) {
            return;
        }
        LOGGER.severe(() -> "NGRID_FOLLOWER_AHEAD_OF_LEADER topic=" + topic + " cursor=" + cursor
                + " leaderHwm=" + leaderHwm + " leader=" + leader + " action=bootstrap");
        if (armBootstrap(topic, BootstrapReason.FOLLOWER_AHEAD)) {
            // The node stays ineligible and non-advertising until the snapshot installs (same rule as D8).
            coordinator.reevaluateLeadership();
        }
        signalRelay(topic);
    }

    private void relayApplyLoop(String topic) {
        NQueue<byte[]> relay = relayFor(topic);
        Object signal = relaySignals.computeIfAbsent(topic, k -> new Object());
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                boolean progressed = drainRelayOnce(topic, relay);
                if (!progressed) {
                    synchronized (signal) {
                        signal.wait(100);
                    }
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            } catch (Throwable t) {
                LOGGER.log(Level.WARNING, "Relay apply loop error for topic " + topic + "; retrying head", t);
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * One drain step: discard any stale/duplicate prefix, then apply the contiguous run at the relay
     * head and advance the durable apply frontier. The RELAY_STREAM relay is contiguous by
     * construction (the fetch loop persists only contiguous runs and advances the cursor on durable
     * append), so the head is never a forward gap in steady state. Returns true when it made progress
     * (so the loop keeps going without waiting).
     */
    private boolean drainRelayOnce(String topic, NQueue<byte[]> relay) throws Exception {
        if (relayPendingBootstrap.contains(topic)) {
            // Unclean restart: do not apply this topic's relay until it is bootstrapped, or the decision
            // is made that no bootstrap is needed. A dual-leader yield (issue tems#9, D10c) arms the
            // pending BEFORE the demotion lands — the auto-disarm below must not undo it while this
            // node transiently still answers isLeader().
            if (coordinator.isLeader() && !dualLeaderYielding) {
                // Promoted/leader: there is no peer to bootstrap from; the failover drain-gate + sequence
                // fencing recover the backlog. (A lost frontier on a promoted-with-backlog node is the
                // residual edge case that needs crash-safe frontier co-location — out of scope here.)
                relayPendingBootstrap.remove(topic);
            } else if (coordinator.leaderInfo().isPresent()) {
                // Follower with a known leader: pull a fresh snapshot first (replaces local state, so a
                // stale/lost frontier cannot duplicate the non-idempotent queue OFFER). The pending
                // bootstrap is NOT removed here (issue tems#9, D8): it only clears when the snapshot
                // actually INSTALLS (completeSnapshotCutover). Removing it on the mere REQUEST re-armed
                // leadership eligibility and the advertised watermark while the sync could still die
                // silently (e.g. the targeted node stepped down and drops SYNC_REQUEST) — letting a
                // dead-lineage frontier win the reclaim gate at the end of the boot window.
                LabelZeroStreak streak = labelZeroStreakByTopic.get(topic);
                if (streak != null && System.currentTimeMillis() - streak.lastAtMs() < SNAPSHOT_REQUEST_COOLDOWN_MS) {
                    return false; // 8.16.0: the last answer was a refused label 0; re-ask only after the cooldown
                }
                if (syncingTopics.add(topic) && !requestSync(topic)) {
                    syncingTopics.remove(topic); // no request in flight: do not park the topic behind the guard
                }
                return false;
            } else {
                return false; // no leader known yet — wait before replaying anything
            }
        }
        if (syncingTopics.contains(topic)) {
            return false; // a sync/bootstrap is installing a snapshot for this topic; pause apply
        }
        if (!coordinator.isLeader() && hasPendingLaneApplies(topic)) {
            // 8.16.0: a demoted node finishes the operations it accepted as leader before it applies the new
            // leader's. It comes after the bootstrap and sync checks, so a snapshot can still replace the topic, and it
            // never holds a leader: that one must reach maybeReleaseRelayDrainGate, or a topic stopped by storage
            // would keep the write gate of every topic closed.
            return false;
        }
        if (!seedTopicFromOpLog(topic, false)) {
            // 8.16.0: without its numbers the topic cannot tell what it already applied. Nothing of it is, but a leader
            // must not keep the other topics waiting.
            maybeReleaseRelayDrainGate(topic);
            return false;
        }

        ReplicationHandler handler = handlers.get(topic);
        if (handler == null) {
            return false; // handler not ready (shutdown/registration race): retry later
        }

        if (discardStaleRelayPrefix(topic, relay)) {
            return true;
        }

        // CONSUME-AND-INSPECT (root-cause fix): drive consumption through peek + a VERIFIED poll, never
        // a readRange(0,N) peek followed by a blind poll(N). Under an active relay TTL
        // (relayExpireAfterWrite), readRange ignores expiry while poll() opportunistically expires the
        // head FIRST — so a poll can silently discard an aged head and consume the NEXT record. The old
        // peek(N)-then-poll(N) pattern thus desynced the apply frontier from the relay head (an entry
        // "applied" in the peek loop was never the entry actually removed), dropping one entry per
        // expired head from an otherwise contiguous relay and surfacing a phantom forward gap. Here we
        // remove the head with pollRecord() and VERIFY the removed sequence is the one we decided on; a
        // mismatch (expiry fired in the peek→poll window) is treated as a forward gap and recovered,
        // never silently absorbed.
        int batch = Math.max(1, config.relayApplyBatchSize());
        long nextExpected = nextExpectedSequenceByTopic.getOrDefault(topic, 1L);
        Exception applyError = null;
        boolean progressed = false;
        for (int i = 0; i < batch; i++) {
            // Peek the REAL (post-expiry) head; do not remove it until we have decided to.
            byte[] headFrame = relay.peek().orElse(null);
            if (headFrame == null) {
                break; // relay drained for now
            }
            RelayEntry entry;
            try {
                entry = RelayEntryCodec.decode(headFrame);
            } catch (Exception e) {
                // C5: an undecodable frame at the head would otherwise be retried every 50 ms forever,
                // blocking the topic. Count the failure; past the threshold, dead-letter the frame.
                if (noteRelayHeadFailure(topic, -1L)) {
                    deadLetterRelayHead(topic, relay, headFrame, null, e);
                    progressed = true;
                    continue;
                }
                throw e;
            }

            if (entry.sequence() < nextExpected) {
                // Duplicate/already-applied (re-peek after crash, or a resend copy): drop the real head.
                // Sequence-only dedup is what makes the non-idempotent queue OFFER effectively-once.
                if (!pollExpected(relay, entry.sequence())) {
                    break; // head moved under us (expiry); re-evaluate from the top
                }
                progressed = true;
                continue;
            }

            if (entry.sequence() == nextExpected) {
                try {
                    handler.apply(entry.operationId(), handler.decodePayload(entry.payloadBytes()));
                    relayHeadFailures.remove(topic);
                } catch (Exception e) {
                    // The failing entry stays at the relay head (not yet polled): rethrow so the apply
                    // loop backs off and retries it. Nothing was committed for it. C5: after
                    // RELAY_DEAD_LETTER_THRESHOLD consecutive failures of the SAME sequence the entry is
                    // dead-lettered (SEVERE + file under relay/dead-letter) and the frontier advances
                    // past it, so one poison entry cannot stall the topic forever.
                    if (noteRelayHeadFailure(topic, entry.sequence())) {
                        deadLetterRelayHead(topic, relay, headFrame, entry, e);
                        commitRelayBatch(topic, List.of(entry));
                        if (!pollExpected(relay, entry.sequence())) {
                            progressed = true;
                            break;
                        }
                        nextExpected++;
                        progressed = true;
                        continue;
                    }
                    applyError = e;
                    break;
                }
                // Frontier first, THEN remove from the relay: never poll an entry before its apply()
                // returned AND its frontier advance is committed (crash-safety of effectively-once).
                commitRelayBatch(topic, List.of(entry));
                if (!pollExpected(relay, entry.sequence())) {
                    // Expiry fired between our peek and the poll: the head we just applied/committed was
                    // itself aged out and the poll removed a newer entry. The frontier is at entry+1; the
                    // next iteration sees a forward gap and recovers. Stop this batch to re-evaluate.
                    progressed = true;
                    break;
                }
                nextExpected++;
                progressed = true;
                continue;
            }

            // entry.sequence() > nextExpected: a FORWARD GAP at the relay head. In steady state the
            // stream is contiguous, but the relay's write-time TTL (relayExpireAfterWrite) can age an
            // un-applied head entry out from under us, leaving a hole. Recover by role instead of
            // wedging — this is the relay-log-corruption / GTID-auto-position recovery of MySQL.
            recoverFromRelayForwardGap(topic, relay, nextExpected, entry.sequence());
            return true;
        }

        if (applyError != null) {
            throw applyError;
        }
        if (!progressed) {
            if (opLogOpenFailures.containsKey(topic) && relay.peek().isEmpty()) {
                opLogOpenFailures.remove(topic); // 8.16.0: usable again without waiting for a write to find out
            }
            // Relay fully drained for this topic — release the failover drain-gate if one is held
            // (no-op otherwise), so a promoted node can finish draining and activate leadership.
            maybeReleaseRelayDrainGate(topic);
        }
        return progressed;
    }

    /**
     * C5: records a failure of the relay head; returns {@code true} once the same head (by sequence,
     * {@code -1} for an undecodable frame) failed {@link #RELAY_DEAD_LETTER_THRESHOLD} times in a row.
     */
    private boolean noteRelayHeadFailure(String topic, long sequence) {
        long[] state = relayHeadFailures.compute(topic, (t, cur) -> {
            if (cur == null || cur[0] != sequence) {
                return new long[] { sequence, 1L };
            }
            cur[1]++;
            return cur;
        });
        return state[1] >= RELAY_DEAD_LETTER_THRESHOLD;
    }

    /** C5: moves the poison relay head to {@code relay/dead-letter/} and removes it from the relay. */
    private void deadLetterRelayHead(String topic, NQueue<byte[]> relay, byte[] frame, RelayEntry entry,
            Exception cause) {
        relayHeadFailures.remove(topic);
        deadLetteredCount.incrementAndGet();
        String name = (entry == null ? "undecodable" : Long.toString(entry.sequence())) + "-" + System.currentTimeMillis()
                + ".frame";
        try {
            Path dir = config.dataDirectory().resolve("relay").resolve("dead-letter")
                    .resolve(topic.replaceAll("[^A-Za-z0-9._-]", "_"));
            Files.createDirectories(dir);
            Files.write(dir.resolve(name), frame);
        } catch (Exception io) {
            LOGGER.log(Level.WARNING, "Failed to persist dead-lettered relay entry for topic " + topic, io);
        }
        LOGGER.log(Level.SEVERE, "Dead-lettering relay entry " + (entry == null ? "(undecodable)" : "seq " + entry.sequence())
                + " of topic " + topic + " after " + RELAY_DEAD_LETTER_THRESHOLD + " consecutive failures; the topic"
                + " resumes past it (frame saved as " + name + ")", cause);
        if (entry == null) {
            try {
                relay.poll(); // the undecodable frame cannot be verified by sequence: drop the head as is
            } catch (Exception io) {
                LOGGER.log(Level.WARNING, "Failed to drop dead-lettered relay head for topic " + topic, io);
            }
        }
    }

    /**
     * Removes the relay head and confirms it carried {@code expectedSequence}. Returns {@code false}
     * (without having advanced any apply state) when expiry fired in the peek→poll window and a
     * different (newer) record was removed, or the relay drained — letting the caller re-evaluate the
     * real head rather than silently trust a stale peek. This is the atomic guard that closes the
     * readRange↔poll divergence under {@code relayExpireAfterWrite}: {@link NQueue#poll()} expires the
     * aged head prefix FIRST and returns the actual surviving head frame, so a mismatch here is a
     * head-moved-under-us event we surface rather than absorb.
     */
    private boolean pollExpected(NQueue<byte[]> relay, long expectedSequence) throws Exception {
        Optional<byte[]> removed = relay.poll();
        if (removed.isEmpty()) {
            return false;
        }
        long got = RelayEntryCodec.decode(removed.get()).sequence();
        return got == expectedSequence;
    }

    /**
     * Recovers the apply loop from a forward gap at the relay head (a sequence above {@code want} when
     * the entry for {@code want} has been TTL-evicted from the relay). Recovery is by role, mirroring
     * the removed {@code skipEvictedGapAndDrain}/snapshot-bootstrap recovery:
     * <ul>
     * <li><b>Follower</b> (a leader is known): request a fresh snapshot ({@code requestSync}). This
     * re-bootstraps local state cleanly — the only way to recover the lost prefix — and re-anchors the
     * apply frontier and the relay cursor. Re-pulling from the cursor would NOT recover the evicted
     * entry (it is gone from the leader's retained window too), so a bootstrap is mandatory.</li>
     * <li><b>Promoted leader</b> (no peer to bootstrap from): SKIP the gap — advance {@code nextExpected}
     * to the head's sequence and continue draining. The skipped op's effect is re-derived idempotently
     * from the upstream source (e.g. Kafka), so async loss is acceptable; what is NOT acceptable is a
     * permanent wedge that keeps the node in STANDBY and never releases the failover drain-gate.</li>
     * </ul>
     */
    private void recoverFromRelayForwardGap(String topic, NQueue<byte[]> relay, long want, long got)
            throws Exception {
        if (coordinator.isLeader()) {
            // Promoted leader: skip the unrecoverable gap so the drain can finish and leadership activate.
            long skipped = got - want;
            evictedSkipCount.addAndGet(skipped);
            acquireSequenceLock();
            try {
                nextExpectedSequenceByTopic.merge(topic, got, (cur, cand) -> Math.max(cur, cand));
                sequenceStateDirty = true;
            } finally {
                sequenceBufferLock.unlock();
            }
            LOGGER.warning(() -> "Relay forward-gap on promoted leader topic=" + topic + " expected=" + want
                    + " head=" + got + "; skipping " + skipped
                    + " TTL-evicted sequence(s) and continuing drain (state re-derived idempotently upstream)");
            // Do NOT poll the head: it is now == nextExpected and will be applied on the next iteration.
            signalRelay(topic);
            return;
        }
        // Follower with a DISTINCT adopted leader (isLeader() was false above, but re-check: a promotion
        // landing between the two reads would otherwise address the recovery to this node itself).
        if (coordinator.leaderInfo().isPresent() && !coordinator.isLeader()) {
            if (config.relayExpireAfterWrite() == null || config.relayExpireAfterWrite().isZero()) {
                // Relay TTL OFF: a "TTL-evicted prefix" is impossible, so the hole is an ingestion
                // artifact (issue tems#9, D7) or legacy on-disk damage. The missing range still lives
                // in the leader's durable binlog, so the clean AND cheap recovery is a cursor re-pull:
                // drop the post-hole suffix (it is re-fetched in order right after) and re-anchor the
                // fetch cursor at the gap. If the leader no longer retains `want`, the next batch
                // answers needSnapshot and the bootstrap path still runs — correct floor, not fallback.
                java.util.concurrent.locks.ReentrantLock ingest = relayIngestLock(topic);
                boolean purged;
                ingest.lock();
                try {
                    purged = purgeRelay(topic);
                    if (purged) {
                        relayStreamCursor(topic).set(want - 1L);
                    }
                } finally {
                    ingest.unlock();
                }
                if (purged) {
                    relayRefetchCount.incrementAndGet();
                    LOGGER.warning(() -> "Relay forward-gap on follower topic=" + topic + " expected="
                            + want + " head=" + got + " with relay TTL off (ingestion hole); re-pulling"
                            + " from the leader binlog at " + want + " instead of snapshot");
                    relayFetchPendingUntilByTopic.put(topic, 0L);
                    signalFetch(topic);
                    return;
                }
                // Purge failed: the old suffix survives at the relay head, so a re-pull would append
                // the re-fetched frames BEHIND it and the apply loop would hit this same gap forever.
                // Fall through to the snapshot bootstrap (install replaces state and the cutover
                // re-anchors the cursor; its own purge failure is tolerated by stale-prefix discard).
                LOGGER.warning(() -> "Relay purge failed during gap re-pull for topic " + topic
                        + "; falling back to snapshot bootstrap");
            }
            // Relay TTL ON (or gap re-pull unavailable): the prefix may genuinely have aged out of the
            // leader's retained window too; the only clean recovery is a snapshot bootstrap. Pause
            // apply until it installs. Count and log the fallback only when a request actually went
            // out: when none can be sent (leadership flipped to this node between the checks above,
            // or the adopted leader vanished) the guard is released and this path re-enters on the
            // next tick — it must not spin the counter and the warning every ~100 ms meanwhile.
            if (syncingTopics.add(topic)) {
                if (requestSync(topic)) {
                    snapshotFallbackCount.incrementAndGet();
                    LOGGER.warning(() -> "Relay forward-gap on follower topic=" + topic + " expected=" + want
                            + " head=" + got + "; requesting snapshot bootstrap");
                } else {
                    syncingTopics.remove(topic); // no request in flight: do not park the topic behind the guard
                }
            }
            return;
        }
        // No leader known yet: leave the head in place and retry on the next tick.
        LOGGER.fine(() -> "Relay forward-gap topic=" + topic + " expected=" + want + " head=" + got
                + " but no leader known yet; deferring recovery");
    }

    private boolean discardStaleRelayPrefix(String topic, NQueue<byte[]> relay) throws Exception {
        long nextExpected = nextExpectedSequenceByTopic.getOrDefault(topic, 1L);
        int stale = 0;
        // Consume-and-inspect: poll the REAL head only while it is a stale duplicate, and VERIFY the
        // removed sequence is the stale one we peeked. A readRange(0,N) peek would ignore TTL expiry and
        // could desync from the subsequent polls; even peek+poll can race (expiry firing in between),
        // so the verified poll guards against discarding a needed (>= nextExpected) entry by accident.
        while (stale < RELAY_STALE_DISCARD_BATCH) {
            byte[] frame = relay.peek().orElse(null);
            if (frame == null) {
                break;
            }
            RelayEntry entry = RelayEntryCodec.decode(frame);
            // Sequence-only dedup (no epoch-magnitude fence): an earlier-epoch entry from the agreed
            // leader (after a convergence re-stamp) is legitimate and must not be skipped.
            if (entry.sequence() >= nextExpected) {
                break;
            }
            if (!pollExpected(relay, entry.sequence())) {
                break; // expiry advanced the head past the stale entry; re-evaluate the real head
            }
            stale++;
        }
        if (stale > 0) {
            int discarded = stale;
            LOGGER.fine(() -> "Discarded " + discarded + " stale relay entries for topic " + topic
                    + " below nextExpected=" + nextExpected);
        }
        return stale > 0;
    }

    /**
     * Advances the durable apply frontier for a batch of already-applied, strictly contiguous entries
     * (#128) under ONE lock acquisition — the throughput lever over the per-operation commit. The
     * entries must be in ascending, gap-free sequence order ending at the batch's last sequence.
     */
    private void commitRelayBatch(String topic, List<RelayEntry> entries) {
        RelayEntry last = entries.get(entries.size() - 1);
        acquireSequenceLock();
        try {
            nextExpectedSequenceByTopic.merge(topic, last.sequence() + 1,
                    (cur, candidate) -> Math.max(cur, candidate));
            for (RelayEntry e : entries) {
                applied.add(e.operationId());
            }
            trimApplied();
            // The applied progress is derived from nextExpected (issue #178): nothing else to count.
            sequenceStateDirty = true;
        } finally {
            sequenceBufferLock.unlock();
        }
        mirrorAppliedToOpLog(topic, entries);
    }

    /**
     * RELAY_STREAM: mirror an applied run into this node's own op-log (binlog) so that, if it is later
     * promoted to leader, it can serve the full history as a sequential stream instead of forcing
     * followers into a snapshot. Append-only and failure-tolerant — a miss only degrades a future
     * fetch into the existing snapshot path, never the commit.
     */
    private void mirrorAppliedToOpLog(String topic, List<RelayEntry> entries) {
        if (!isStreamMode()) {
            return;
        }
        ResendLogStore store = resendLogStore;
        if (store == null) {
            return;
        }
        long now = System.currentTimeMillis();
        for (RelayEntry e : entries) {
            try {
                store.append(topic, e.sequence(), now, RelayEntryCodec.encode(e));
            } catch (Exception ex) {
                LOGGER.log(Level.WARNING, "Op-log mirror append failed topic=" + topic
                        + " seq=" + e.sequence(), ex);
            }
        }
    }

    // ──────────────────────────────────────────────────────────
    // Leader op-log indexing (binlog) + resend
    // ──────────────────────────────────────────────────────────

    /**
     * Indexes a replication payload in the sequence-based log (leader-side).
     * Enforces retention by evicting oldest entries beyond the configured limit.
     */
    private void indexReplicationPayload(String topic, long sequence, ReplicationPayload payload) {
        long now = System.currentTimeMillis();
        java.util.NavigableMap<Long, TimedPayload> topicLog = replicationLogBySequence
                .computeIfAbsent(topic, k -> java.util.Collections.synchronizedNavigableMap(new java.util.TreeMap<>()));
        topicLog.put(sequence, new TimedPayload(payload, now));

        // Count-based retention (memory cap): evict oldest beyond the configured limit. In hybrid mode
        // (#127) this cap governs ONLY the heap hot cache — the deep window lives on disk below.
        int retention = config.replicationLogRetention();
        while (topicLog.size() > retention) {
            topicLog.pollFirstEntry();
        }
        // Time-based retention (backlog window): opportunistic head eviction on each commit.
        // Complementary to the count cap — whichever limit is reached first evicts.
        evictExpiredFromTopicLog(topicLog);
        // The durable op-log (binlog) disk tier is appended synchronously on the emission path
        // (appendStreamOpLog), so there is nothing to mirror here.
    }

    /**
     * Evicts the contiguous prefix of resend-log entries older than the configured temporal
     * retention window. Entries are inserted in (sequence, time)-monotonic order, so the head
     * (lowest sequence) is always the oldest — mirrors {@code NQueue.skipExpiredRecordsLocked}.
     * No-op when temporal retention is disabled ({@link Duration#ZERO}).
     *
     * @param topicLog the per-topic synchronized resend log
     * @return the number of entries evicted
     */
    private int evictExpiredFromTopicLog(java.util.NavigableMap<Long, TimedPayload> topicLog) {
        long retentionMillis = config.replicationLogRetentionTime().toMillis();
        if (retentionMillis <= 0) {
            return 0; // temporal eviction disabled
        }
        long now = System.currentTimeMillis();
        int evicted = 0;
        synchronized (topicLog) {
            java.util.Map.Entry<Long, TimedPayload> head;
            while ((head = topicLog.firstEntry()) != null
                    && now - head.getValue().indexedAtMillis() > retentionMillis) {
                topicLog.pollFirstEntry();
                evicted++;
            }
        }
        if (evicted > 0) {
            replicationLogTimeEvictedCount.addAndGet(evicted);
        }
        return evicted;
    }

    /**
     * Serves a follower's RELAY_STREAM_FETCH from the durable op-log (the leader's binlog): a
     * strictly contiguous run starting at the requested sequence, or a need-snapshot signal when the
     * follower is below the retained window. Only the leader answers; the op-log is the single source
     * of truth, so the response is driven by what is actually persisted (no separate high-watermark to
     * race the commit/append).
     */
    private void handleRelayStreamFetch(ClusterMessage message) {
        if (!coordinator.isLeader()) {
            // Issue tems#9, D9: NEVER refuse silently. A follower whose adopted leader refuses
            // leadership (a mutual-deferral stalemate) would starve forever waiting for a stream only
            // a leader serves — answer with leaderUnavailable so the requester's coordinator learns
            // the refusal and can break the stalemate (the ahead node takes over).
            RelayStreamFetchPayload request = message.payload(RelayStreamFetchPayload.class);
            long now = System.currentTimeMillis();
            if (now - lastFetchRefusalLogMs > 10_000L) {
                lastFetchRefusalLogMs = now;
                LOGGER.warning(() -> "[" + transport.local().nodeId() + "] Refusing RELAY_STREAM_FETCH from "
                        + message.source() + " (topic=" + request.topic() + "): this node is not the leader");
            }
            transport.send(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream",
                    transport.local().nodeId(), message.source(),
                    new RelayStreamBatchPayload(request.topic(), request.fromSequence(), List.of(),
                            -1L, -1L, false, true)));
            return;
        }
        ResendLogStore store = resendLogStore;
        if (store == null) {
            LOGGER.warning("RELAY_STREAM_FETCH received but the op-log is not initialized");
            return;
        }
        RelayStreamFetchPayload request = message.payload(RelayStreamFetchPayload.class);
        String topic = request.topic();
        long from = Math.max(1L, request.fromSequence());
        int maxBatch = Math.min(Math.max(1, request.maxBatch()), config.resendLogReadBatchMax());

        if (!seedTopicFromOpLog(topic, true)) {
            return; // 8.16.0: the requester repeats the fetch; the reason is in the log
        }
        ResendLog log = store.logFor(topic);
        long oldest = log.oldestSequence();
        long to = from + (long) maxBatch - 1L;
        List<RelayEntry> entries = log.read(from, to);
        List<byte[]> frames = takeContiguousFrames(entries, from);

        // Below the retained window with nothing contiguous to send → the follower must bootstrap.
        boolean needSnapshot = frames.isEmpty() && oldest > 0 && from < oldest;
        boolean leaderDetectedAhead = false;
        // 8.10.1: while this leader still drains the topic's own relay (the failover drain gate, or a topic
        // whose handler registered after the promotion), its frontier still rises without new production,
        // and a follower may legitimately be ahead of it. Advertise -1 ("unknown") then, so neither
        // follower-ahead detector mistakes the drain for a numbering divergence. Otherwise unchanged.
        boolean draining = topicStillDraining(topic);
        long hwm = draining ? -1L : currentLeaderTopicSequence(topic);
        if (!needSnapshot && frames.isEmpty() && !draining && followerAheadOfServingLeader(topic, from, hwm)) {
            needSnapshot = true;
            leaderDetectedAhead = true;
            noteFollowerAheadDetectedByLeader(message.source(), topic, from - 1L, hwm);
        }

        RelayStreamBatchPayload batch = new RelayStreamBatchPayload(topic, from, frames, hwm, oldest, needSnapshot);
        transport.send(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream",
                transport.local().nodeId(), message.source(), batch));
        if (needSnapshot || !frames.isEmpty()) {
            int sent = frames.size();
            String flag = leaderDetectedAhead ? " (needSnapshot, follower ahead)" : needSnapshot ? " (needSnapshot)" : "";
            LOGGER.fine(() -> String.format("Served RELAY_STREAM_FETCH from %s topic=%s from=%d: %d frames%s",
                    message.source(), topic, from, sent, flag));
        }
    }

    /**
     * Leader-side detection of a follower ahead of this leader (8.10.1): the follower fetches from a
     * cursor above everything this leader holds for the topic ({@code from - 1 > hwm}). Within one
     * lineage that is impossible, so the follower holds a tail of another lineage (a stale snapshot label,
     * a cross-topic re-anchor of an older version). Detected on the FIRST fetch, unlike the follower's own
     * detector, which needs an empty batch for {@link #FOLLOWER_AHEAD_MIN_DURATION_MS}: once this leader
     * produces past the follower's cursor the condition disappears from the follower's view and the
     * operations in (old hwm, cursor] would never be fetched.
     *
     * <p>Only once this leader produced in its current term ({@code producedSinceElection > 0}): until
     * then the fresh-leader yield (revisão #178) takes precedence — a peer holding state this leader lacks
     * may still take over without divergence, and this leader must not order it to discard that state.
     * The predicate is the same global one the yield uses ({@code safeLeaderHasProduced}), so exactly one
     * of the two mechanisms applies. Never while the topic is still draining ({@link #topicStillDraining},
     * {@code hwm == -1}): the frontier still rises then. Never for a topic without a registered handler: the
     * follower would arm a bootstrap whose {@code SYNC_REQUEST} this leader cannot answer, leaving it
     * ineligible and parked indefinitely.
     */
    private boolean followerAheadOfServingLeader(String topic, long from, long hwm) {
        return hwm >= 0L && handlers.containsKey(topic) && !topicStillDraining(topic)
                && producedSinceElection.get() > 0L && from - 1L > hwm;
    }

    /**
     * Whether this leader still drains relay content of the topic (8.10.1): the failover drain gate is held
     * ({@code leaderSyncing}), or the topic's relay holds entries above its applied frontier — a handler
     * registered after the promotion drains its relay outside the gate. Reads the relay tail only when the
     * relay is not empty (the steady state of a leader).
     */
    private boolean topicStillDraining(String topic) {
        if (leaderSyncing.get()) {
            return true;
        }
        if (!handlers.containsKey(topic) || getRelaySize(topic) <= 0L) {
            // No handler: nothing drains it (and opening a relay for an arbitrary requested topic would
            // create it on disk).
            return false;
        }
        return relayTailSequence(topic) > nextExpectedSequenceByTopic.getOrDefault(topic, 1L) - 1L;
    }

    /** Rate-limited WARNING (per follower and topic) for {@link #followerAheadOfServingLeader}. */
    private void noteFollowerAheadDetectedByLeader(NodeId follower, String topic, long cursor, long hwm) {
        long now = System.currentTimeMillis();
        String key = follower + "::" + topic;
        Long last = lastFollowerAheadWarnMs.get(key);
        if (last != null && now - last < 10_000L) {
            return;
        }
        lastFollowerAheadWarnMs.put(key, now);
        LOGGER.warning(() -> "NGRID_FOLLOWER_AHEAD_OF_LEADER topic=" + topic + " cursor=" + cursor
                + " leaderHwm=" + hwm + " follower=" + follower + " action=needSnapshot detectedBy=leader");
    }

    /** Takes the leading contiguous run of frames starting at {@code from} (stops at the first hole). */
    private List<byte[]> takeContiguousFrames(List<RelayEntry> entries, long from) {
        List<byte[]> out = new ArrayList<>(entries.size());
        long expected = from;
        for (RelayEntry entry : entries) {
            if (entry.sequence() < expected) {
                continue; // duplicate / below the cursor
            }
            if (entry.sequence() != expected) {
                break; // hole — a stream run must be contiguous
            }
            out.add(RelayEntryCodec.encode(entry));
            expected++;
        }
        return out;
    }

    /**
     * Best-effort highest sequence the leader holds for a topic (advisory lag metric carried to the
     * follower): the larger of the produced counter and the applied frontier ({@code nextExpected - 1}).
     *
     * <p>Issue #177: {@code sequenceByTopic} is only seeded on the first PRODUCTION of a topic
     * ({@link #nextSequenceForTopic}), so a freshly promoted leader that applied {@code N} ops as a
     * follower and has produced nothing yet advertised {@code 0} — followers then reported "lag unknown"
     * for as long as the topic stayed idle. The applied frontier is the same baseline the first
     * production seeds from, and on the normal path it matches what the op-log can serve: follower-era
     * applied runs are mirrored into it ({@link #mirrorAppliedToOpLog}) and a snapshot cutover/re-anchor
     * already sets the counter to the watermark. The exceptions (a failed mirror append, a promoted
     * leader skipping a TTL-evicted relay gap) leave op-log holes the first production would expose with
     * this very baseline anyway. {@code needSnapshot}/{@code oldest} are computed from the op-log itself,
     * so this value stays purely advisory.
     *
     * <p>The frontier is read lock-free, exactly as {@link #nextSequenceForTopic} reads the same
     * baseline: a single-key read of the {@link ConcurrentHashMap} is atomic and visible, and
     * {@link #sequenceBufferLock} only guards compound mutations. This keeps the RELAY_STREAM_FETCH
     * handler (transport thread) off that lock — no blocking behind an apply commit and no lock-ordering
     * exposure for any caller.
     */
    private long currentLeaderTopicSequence(String topic) {
        java.util.concurrent.atomic.AtomicLong counter = sequenceByTopic.get(topic);
        long produced = counter == null ? 0L : counter.get();
        long appliedFrontier = nextExpectedSequenceByTopic.getOrDefault(topic, 1L) - 1L;
        return Math.max(produced, appliedFrontier);
    }

    private long currentNextExpected(String topic) {
        acquireSequenceLock();
        try {
            return nextExpectedSequenceByTopic.getOrDefault(topic, 1L);
        } finally {
            sequenceBufferLock.unlock();
        }
    }

    /**
     * Janitor that releases a sync guard ({@link #syncingTopics}) that has been held without any
     * progress (no advance in {@code nextExpected}) for {@link #SYNC_STUCK_TIMEOUT_MS}. Without this,
     * a sync that never completes — a lost {@code SYNC_RESPONSE}, a silently dropped chunk, or a
     * stale-sync that keeps being ignored — would keep {@code syncingTopics.add(topic)} returning
     * {@code false} forever, so gap detection could never request a fresh sync and the follower
     * would loop logging "Large gap" without ever recovering.
     */
    private void checkStuckSyncs() {
        if (!running || coordinator.isLeader()) return;
        long now = System.currentTimeMillis();
        for (String topic : syncingTopics) {
            snapshotLifecycleLock.lock();
            try {
                if (!syncingTopics.contains(topic)) continue;
                // The checkpoint phase transition and this expiry decision use one lock.
                // A healthy checkpoint cannot be invalidated by a stale inactivity observation.
                if (isSnapshotCheckpointing(topic)) continue;
                long lastActivity = lastSyncActivityByTopic.computeIfAbsent(topic, k -> now);
                if (now - lastActivity > SYNC_STUCK_TIMEOUT_MS) {
                    long stuckMs = now - lastActivity;
                    LOGGER.warning(() -> String.format(
                            "Sync for topic=%s stuck without a chunk for %dms; releasing sync guard to allow a fresh sync.",
                            topic, stuckMs));
                    abandonSyncChain(topic);
                    lastSyncActivityByTopic.remove(topic);
                }
            } finally {
                snapshotLifecycleLock.unlock();
            }
        }
        lastSyncActivityByTopic.keySet().removeIf(t -> !syncingTopics.contains(t));
    }

    // ──────────────────────────────────────────────────────────
    // Metrics API
    // ──────────────────────────────────────────────────────────

    /**
     * Number of out-of-order gaps the follower detected. RELAY_STREAM pulls the op-log contiguously by
     * construction, so this is always {@code 0} — retained for the stable observability API.
     *
     * @return always {@code 0} since 5.0.0
     */
    public long getGapsDetected() {
        return gapsDetected.get();
    }

    /**
     * Total entries held in the legacy in-memory sequence buffer (the removed INLINE ingestion path).
     * RELAY_STREAM has no in-memory reorder/sequence buffer, so this is always {@code 0} — retained for
     * the stable observability API.
     *
     * @return always {@code 0} since 5.0.0
     */
    public long getInlineSequenceBufferSize() {
        return 0L;
    }

    public long getResendSuccessCount() {
        return resendSuccessCount.get();
    }

    public long getSnapshotFallbackCount() {
        return snapshotFallbackCount.get();
    }

    /**
     * Forward-gap recoveries resolved by a cursor re-pull from the leader binlog instead of a snapshot
     * bootstrap (issue tems#9, D7) — the path taken when the relay TTL is off, where a hole can only be
     * an ingestion artifact (or legacy on-disk damage) and the missing range is still durably retained
     * by the leader. A growing value with a flat {@link #getSnapshotFallbackCount()} means gaps are
     * being healed cheaply by the stream itself.
     *
     * @return the cumulative count of gap recoveries via binlog re-pull
     */
    public long getRelayRefetchCount() {
        return relayRefetchCount.get();
    }

    /**
     * Number of snapshot/sync requests this node has initiated. In RELAY_STREAM this stays flat in
     * regime under lag (the stream/relay absorbs it); a snapshot is only the cold-bootstrap path.
     *
     * @return the count of initiated sync requests
     */
    public long getSyncRequestCount() {
        return syncRequestCount.get();
    }

    /**
     * Number of relay sequences a PROMOTED LEADER has skipped past because the relay's write-time TTL
     * ({@link ReplicationConfig#relayExpireAfterWrite()}) aged an un-applied head entry out from under
     * the apply consumer, opening a forward gap the promoted node cannot bootstrap away (no peer). The
     * node skips the gap to finish draining and activate leadership; the skipped state is re-derived
     * idempotently from the upstream source. A non-zero, growing value signals async loss for those
     * sequences (recovered to eventual consistency). Stays {@code 0} for a follower (which recovers a
     * relay gap cleanly via snapshot bootstrap) and in steady state.
     *
     * @return total relay sequences skipped on promotion to recover a TTL-evicted forward gap
     */
    public long getEvictedSkipCount() {
        return evictedSkipCount.get();
    }

    /**
     * Number of resend-log entries evicted by the temporal retention window
     * ({@link ReplicationConfig#replicationLogRetentionTime()}). Complements the count-based
     * retention; zero when temporal retention is disabled.
     *
     * @return total entries evicted by time across all topics
     */
    public long getReplicationLogTimeEvictedCount() {
        return replicationLogTimeEvictedCount.get();
    }

    /**
     * Current number of entries in the leader-side in-heap replication-log index for the given topic
     * — the count-/time-governed window sized by {@link ReplicationConfig#replicationLogRetention()}
     * and {@link ReplicationConfig#replicationLogRetentionTime()}. The durable streamable op-log (the
     * binlog) is a separate, segment-governed store. Intended for testing and observability.
     *
     * @param topic the topic
     * @return the replication-log index size for the topic (0 if none)
     */
    public int getReplicationLogSize(String topic) {
        java.util.NavigableMap<Long, TimedPayload> topicLog = replicationLogBySequence.get(topic);
        return topicLog == null ? 0 : topicLog.size();
    }

    /**
     * Number of entries currently buffered in the follower relay-log for {@code topic} (#128). This is
     * the durable apply backlog: it grows when the leader produces faster than the follower applies and
     * shrinks as the apply consumer drains. {@code 0} when replication is not configured. Intended for
     * lag observability and alarming (the cardinal could only infer lag from sequence deltas before).
     *
     * @param topic the replication topic
     * @return the relay backlog size for the topic
     */
    public long getRelaySize(String topic) {
        RelayStore store = relayStore;
        if (store == null) {
            return 0L;
        }
        try {
            return store.relayFor(topic).size(true);
        } catch (Exception e) {
            LOGGER.log(Level.FINE, "Relay size read failed for topic " + topic, e);
            return 0L;
        }
    }

    /** RELAY_STREAM: highest sequence this follower has persisted to the topic relay (the pull cursor). */
    public long getRelayStreamCursor(String topic) {
        java.util.concurrent.atomic.AtomicLong cursor = relayStreamCursorByTopic.get(topic);
        return cursor == null ? 0L : cursor.get();
    }

    /**
     * Leader high-watermark for a topic: the highest sequence the leader holds (produced or applied,
     * see {@link #currentLeaderTopicSequence}), or the value a
     * follower learned from its last RELAY_STREAM_BATCH ({@code 0} if unknown yet).
     */
    public long getLeaderHighWatermark(String topic) {
        if (coordinator.isLeader()) {
            return currentLeaderTopicSequence(topic);
        }
        return leaderHwmByTopic.getOrDefault(topic, 0L);
    }

    /** Leader's retained-window floor for a topic (oldest sequence still streamable); {@code -1} if unknown. */
    public long getLeaderOldestSequence(String topic) {
        if (coordinator.isLeader()) {
            ResendLogStore store = resendLogStore;
            return store == null ? -1L : store.logFor(topic).oldestSequence();
        }
        return leaderOldestByTopic.getOrDefault(topic, -1L);
    }

    /** Replication lag for a topic on a follower: leader high-watermark minus the applied frontier. */
    public long getReplicationLag(String topic) {
        long hwm = getLeaderHighWatermark(topic);
        if (hwm <= 0L) {
            return 0L;
        }
        return Math.max(0L, hwm - (currentNextExpected(topic) - 1L));
    }

    /**
     * Sum of the per-topic replication lags over the topics whose leader high-watermark is known
     * (issue #178), or {@code -1} when no topic has a known leader HWM yet (nothing streamed).
     * Always {@code 0} on the leader.
     *
     * @return the total follower lag, or {@code -1} if unknown
     */
    public long getTotalReplicationLag() {
        if (coordinator.isLeader()) {
            return 0L;
        }
        long total = 0L;
        boolean known = false;
        for (String topic : handlers.keySet()) {
            if (getLeaderHighWatermark(topic) > 0L) {
                known = true;
                total += getReplicationLag(topic);
            }
        }
        return known ? total : -1L;
    }

    /** Cumulative stream bytes pulled for a topic (RELAY_STREAM throughput). */
    public long getStreamBytesIn(String topic) {
        java.util.concurrent.atomic.AtomicLong bytes = streamBytesInByTopic.get(topic);
        return bytes == null ? 0L : bytes.get();
    }

    /** True when this node is actively streaming the topic from the leader (RELAY_STREAM follower). */
    public boolean isStreaming(String topic) {
        return isStreamMode() && !coordinator.isLeader()
                && relayFetchThreads.containsKey(topic) && !syncingTopics.contains(topic);
    }

    /**
     * Age, in milliseconds, of the oldest unapplied relay entry for {@code topic} (#128) — i.e. how
     * long the follower's apply frontier has lagged the relay head. {@code 0} when the relay is empty
     * or replication is not configured. A growing head age signals the apply consumer is falling behind.
     *
     * @param topic the replication topic
     * @return the relay head age in milliseconds
     */
    public long getRelayHeadAgeMillis(String topic) {
        long headTimestamp = relayHeadTimestamp(topic);
        return headTimestamp == Long.MAX_VALUE ? 0L : Math.max(0L, System.currentTimeMillis() - headTimestamp);
    }

    /**
     * Relay backlog size per registered topic (#128). Snapshot map for dashboards; empty when
     * replication is not configured.
     *
     * @return a map of topic to relay backlog size
     */
    public Map<String, Long> getRelaySizes() {
        Map<String, Long> sizes = new java.util.HashMap<>();
        if (relayStore == null) {
            return sizes;
        }
        for (String topic : handlers.keySet()) {
            sizes.put(topic, getRelaySize(topic));
        }
        return sizes;
    }

    public Map<String, TopicReplicationStatus> getTopicReplicationStatuses() {
        Map<String, TopicReplicationStatus> statuses = new java.util.HashMap<>();
        for (String topic : handlers.keySet()) {
            statuses.put(topic, new TopicReplicationStatus(
                    topic,
                    currentNextExpected(topic),
                    relayHeadSequence(topic),
                    getRelaySize(topic),
                    syncingTopics.contains(topic),
                    relayPendingBootstrap.contains(topic),
                    false, // resendPending: RELAY_STREAM has no NAK/resend protocol (always false)
                    getRelayStreamCursor(topic),
                    getLeaderHighWatermark(topic),
                    getLeaderOldestSequence(topic),
                    getReplicationLag(topic),
                    getStreamBytesIn(topic),
                    isStreaming(topic),
                    coordinator.maxActivePeerTopicFrontier(topic)));
        }
        return statuses;
    }

    private long relayHeadSequence(String topic) {
        RelayStore store = relayStore;
        if (store == null) {
            return 0L;
        }
        try {
            return store.relayFor(topic).peekRecord()
                    .map(record -> RelayEntryCodec.decode(record.payload()).sequence())
                    .orElse(0L);
        } catch (Exception e) {
            LOGGER.log(Level.FINE, "Relay head sequence read failed for topic " + topic, e);
            return 0L;
        }
    }

    public double getAverageConvergenceTimeMs() {
        long count = convergenceCount.get();
        return count > 0 ? (double) totalConvergenceTimeMs.get() / count : 0.0;
    }

    /**
     * Returns the number of replication operations currently awaiting quorum
     * acknowledgement.
     *
     * @return pending operations count
     */
    public int getPendingOperationsCount() {
        return pending.size();
    }

    @Override
    public void close() throws IOException {
        stop();
        executor.shutdownNow();
        timeoutScheduler.shutdownNow();
        applyLanes.values().forEach(TopicApplyLane::shutdownNow);
        try {
            executor.awaitTermination(3, TimeUnit.SECONDS);
            // An apply that ignores the interruption and outlives close stays tracked.
            long lanesDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            for (TopicApplyLane lane : applyLanes.values()) {
                lane.awaitTermination(lanesDeadline);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            timeoutScheduler.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        RelayStore store = relayStore;
        if (store != null) {
            store.close();
            relayStore = null;
        }
        ResendLogStore resendStore = resendLogStore;
        if (resendStore != null) {
            resendStore.close();
            resendLogStore = null;
        }
    }

    private int reachableMembersCount() {
        int reachable = 1; // local node
        for (NodeInfo member : coordinator.activeMembers()) {
            NodeId id = member.nodeId();
            if (id.equals(transport.local().nodeId())) {
                continue;
            }
            if (transport.isReachable(id)) {
                reachable++;
            }
        }
        return reachable;
    }

    /**
     * Computes the effective quorum based on currently reachable members.
     * In non-strict consistency mode, this allows operations to complete
     * with a reduced quorum when peers disconnect (e.g., during failover).
     *
     * @param originalQuorum the originally requested quorum
     * @return the adjusted quorum, at least 1 and at most originalQuorum
     */
    private int computeQuorumForReachable(int originalQuorum) {
        if (config.strictConsistency()) {
            return originalQuorum;
        }
        int reachable = reachableMembersCount();
        return Math.max(1, Math.min(originalQuorum, reachable));
    }

    private void checkTimeouts() {
        try {
            if (!running) {
                return;
            }
            Duration timeout = config.operationTimeout();
            if (timeout.isZero() || timeout.isNegative()) {
                return;
            }
            Instant now = Instant.now();
            List<Failure> toFail = new ArrayList<>();
            for (PendingOperation operation : pending.values()) {
                if (operation.isDone()) {
                    continue;
                }
                if (operation.isExpired(now, timeout)) {
                    TimeoutException ex = new TimeoutException(String.format(
                            "Replication operation timed out operationId=%s timeout=%s%s",
                            operation.operationId,
                            timeout,
                            describeStall(operation.topic)));
                    toFail.add(new Failure(operation, ex));
                }
            }
            for (Failure failure : toFail) {
                failOperation(failure.operation(), failure.error());
            }
        } catch (Throwable t) {
            LOGGER.log(Level.SEVERE, "Unexpected error in checkTimeouts loop", t);
        }
    }

    private void failOperation(PendingOperation operation, Throwable error) {
        if (!pending.remove(operation.operationId, operation)) {
            return;
        }
        operation.fail(error);
        log.computeIfPresent(operation.operationId, (id, record) -> {
            record.status(OperationStatus.REJECTED);
            return record;
        });
    }

    @Override
    public void onLeaderChanged(NodeId newLeader) {
        long promotionGeneration = leadershipGeneration.incrementAndGet();
        // 8.16.0 (A2, B1): an empty-leader mark is only valid for the leader that produced it, and it leaves only when
        // a different, non-null leader is adopted. A leaderless instant (quorum lost, step-down: newLeader == null)
        // keeps it, or the same empty leader, re-adopted right after, would be ingested from or installed from.
        if (newLeader != null) {
            emptyLeaderHoldByTopic.values().removeIf(hold -> !hold.leader().equals(newLeader));
            revokeOperatorDiscards(newLeader);
        }
        NodeId localId = transport.local().nodeId();
        NodeId previousLeader = lastLeader.getAndSet(newLeader);
        if (!localId.equals(newLeader)) {
            for (var entry : snapshotInstalls.entrySet()) {
                if (!entry.getValue().source.equals(newLeader)) abandonSyncChain(entry.getKey());
            }
            // Orchestrated affinity handback backstop (issue tems#9, D11): if we are the interim leader
            // demoting to the candidate via its higher-epoch heartbeat (the HANDBACK_COMPLETE was lost or
            // raced this leadership change), re-anchor to the frozen per-topic frontiers here too. The COMPLETE path
            // already re-anchored and cleared the role before firing this, so this only runs when the
            // message did NOT arrive — closing the hole that would otherwise leave the demoted incumbent on
            // its pre-handback odometer base (the permanent lineage offset).
            if (handbackRole.get() == HandbackRole.LEADER_SERVING && Objects.equals(newLeader, handbackPeer)) {
                Map<String, Long> frozenByTopic = handoverFrozenByTopic;
                handoverFreezing.set(false);
                handoverFrozenWatermark = -1L;
                handoverFrozenByTopic = Map.of();
                handbackRole.set(HandbackRole.NONE);
                handbackPeer = null;
                reanchorAsDemotedIncumbent(frozenByTopic, frozenByTopic);
            }
            // C6: an in-flight fetch deadline against the OLD leader must not delay the first fetch to
            // the new one by a full relayStreamFetchTimeout; refusal backoffs restart as well.
            relayFetchPendingUntilByTopic.clear();
            relayFetchInFlightFromByTopic.clear();
            refusalBackoffMsByTopic.clear();
            handlers.keySet().forEach(this::signalFetch);
            if (previousLeader != null && previousLeader.equals(localId)) {
                leaderSyncing.set(false);
                leaderSyncTopics.clear();
                clearJoinQuiesce();
                // Handoff observed (issue tems#9, D10b): the reclaim-quiesce did its job — the
                // candidate paired up and took over. Resume production as a follower (forwarding).
                clearReclaimQuiesce();
            }
            failAllPending("Lost leadership to " + newLeader);
            return;
        }
        if (!snapshotInstalls.isEmpty() || !physicalSnapshotInstalls.isEmpty()) {
            leaderSyncing.set(true);
            Map<String, SnapshotInstall> interrupted = new HashMap<>(snapshotInstalls);
            interrupted.putAll(physicalSnapshotInstalls);
            interrupted.keySet().forEach(this::abandonSyncChain);
            executor.submit(() -> {
                try {
                    for (var entry : interrupted.entrySet()) {
                        ReentrantLock lock = snapshotInstallLocks.computeIfAbsent(entry.getKey(), ignored -> new ReentrantLock());
                        lock.lock();
                        try { restoreSnapshotInstallation(entry.getKey(), entry.getValue()); }
                        finally { lock.unlock(); }
                    }
                    if (running && coordinator.isLeader() && leadershipGeneration.get() == promotionGeneration
                            && snapshotInstalls.isEmpty() && physicalSnapshotInstalls.isEmpty()
                            && !hasTransactionalSnapshotFailures()) finishLeaderPromotion();
                } catch (Exception e) {
                    LOGGER.log(Level.SEVERE, "Promotion cannot restore trusted map state", e);
                }
            });
            return;
        }
        if (hasTransactionalSnapshotFailures()) {
            leaderSyncing.set(true);
            return;
        }
        finishLeaderPromotion();
    }

    private void finishLeaderPromotion() {
        producedSinceElection.set(0L); // revisão #178: a fresh leader may still yield to newer state
        normalizeProducedCountersOnPromotion();
        leaderSyncTopics.clear();
        leaderSyncTopics.addAll(handlers.keySet());
        leaderSyncing.set(!leaderSyncTopics.isEmpty());
        // Abandon any in-flight FOLLOWER-side bootstrap on promotion. A topic can be parked in
        // syncingTopics because, while still a follower, a relay forward-gap (TTL-evicted prefix)
        // requested a snapshot that the now-dead leader never served. A promoted node has no peer to
        // bootstrap from, and drainRelayOnce pauses apply while syncingTopics/relayPendingBootstrap hold
        // the topic — so without clearing them the relay never drains, the drain-gate never releases,
        // and the node wedges in STANDBY forever. Clearing here lets the apply loop drain its own relay
        // and recover any residual forward-gap via the promoted-leader skip path.
        syncingTopics.clear();
        relayPendingBootstrap.clear();
        labelZeroStreakByTopic.clear();
        emptyLeaderHoldByTopic.clear();
        operatorDiscardLock.lock();
        try {
            operatorDiscardByTopic.clear(); // a leader has nobody to take a lineage from
        } finally {
            operatorDiscardLock.unlock();
        }
        // A promotion supersedes any in-flight dual-leader yield (issue tems#9, D10c): the rival
        // died mid-yield and this node is the only lineage left — nothing to resync from.
        dualLeaderYielding = false;
        // Notify handlers of leadership promotion so they can clean up stale data
        // (e.g., truncate queues with persisted data from a previous epoch).
        for (ReplicationHandler handler : handlers.values()) {
            try {
                handler.onBecameLeader();
            } catch (Exception e) {
                LOGGER.log(Level.SEVERE, "Handler onBecameLeader failed", e);
            }
        }
        // RELAY_STREAM failover drain-gate (generalizes the #123 sync-before-lead): the promoted node
        // holds writes (leaderSyncing) until its relay backlog is fully applied. The per-topic apply
        // consumers drain and release the gate (maybeReleaseRelayDrainGate) — release depends on
        // "relay drained", not on a peer snapshot, so a node promoted without a reachable peer (and
        // with a full relay) stays gated until it drains rather than leading with a stale state. The
        // promoted node serves the stream from its own op-log; it never pulls a snapshot to lead.
    }

    /**
     * On promotion to leader (8.10.1), raises the produced counter of every known topic to its applied
     * frontier: {@code sequenceByTopic[t] = max(counter, nextExpected - 1)}.
     *
     * <p>The counter only advances when the node produces; as a follower it stays at the value of the last
     * term in which the node led the topic (the {@code _topic:} key persisted in {@code sequence-
     * state.dat}), while the frontier advances with the apply. Every reader that treats the value as a
     * frontier already uses the max of both ({@link #topicFrontier}, {@link #currentLeaderTopicSequence},
     * {@link #nextSequenceForTopic}, {@link #getSyncSequenceForTopic}); normalizing here is defense in
     * depth, so the persisted raw counter and any future reader of the map see the same numbering the
     * leader will continue. The adjustment only goes up (never lowers), is monotonic and does no I/O
     * (persistence is coalesced by the periodic flush); no concurrent emission can run before the
     * promotion, and even then {@code getAndAccumulate(max)} would not lose an increment.
     */
    private void normalizeProducedCountersOnPromotion() {
        Set<String> topics = new HashSet<>(handlers.keySet());
        topics.addAll(sequenceByTopic.keySet());
        for (String topic : nextExpectedSequenceByTopic.keySet()) {
            if (!TopicFrontiers.isSyntheticKey(topic)) {
                topics.add(topic);
            }
        }
        for (String topic : topics) {
            long appliedFrontier = nextExpectedSequenceByTopic.getOrDefault(topic, 1L) - 1L;
            if (appliedFrontier <= 0L) {
                continue;
            }
            java.util.concurrent.atomic.AtomicLong counter = sequenceByTopic.computeIfAbsent(topic,
                    k -> new java.util.concurrent.atomic.AtomicLong());
            long before = counter.getAndAccumulate(appliedFrontier, Math::max);
            if (before < appliedFrontier) {
                sequenceStateDirty = true;
                LOGGER.info(() -> "Promotion: produced counter of topic " + topic + " raised from " + before
                        + " to the applied frontier " + appliedFrontier);
            }
        }
    }

    private boolean hasTransactionalSnapshotFailures() {
        return failedSnapshotInstalls.stream().anyMatch(this::isTransactionalSnapshotTopic);
    }

    private boolean isTransactionalSnapshotTopic(String topic) {
        ReplicationHandler handler = handlers.get(topic);
        return handler != null && handler.usesTransactionalSnapshotInstallation();
    }

    /**
     * Called by a topic's apply consumer when its relay has fully drained. While a failover drain-gate
     * is held (leaderSyncing), this releases the topic; once all gated topics have drained, the write
     * gate opens and the promoted node may lead.
     *
     * <p><b>Invariant (8.16.0).</b> Once a topic leaves the gate, no batch of a former leader enters its relay, even
     * while other topics still drain. The gate is raised by the promotion callback, which the coordinator runs after it
     * changed the leader, so the new role is visible before the first topic is checked here. The relay is checked, and
     * the topic removed, under the ingest lock: a batch that took the lock first left the relay with something to
     * drain, and one that takes it later sees the new role in {@code handleRelayStreamBatch} and is discarded. The same
     * holds for a topic registered after the promotion, which never enters the gate: its batches reach the ingestion
     * only after the handler is there. The ingest lock is also taken under the coordinator lock, so nothing here may
     * wait for the coordinator while holding it.
     *
     * <p>A topic whose op-log does not open leaves the gate even with its relay not drained, because only that topic is
     * to refuse writes: {@link #refusalOfUnnumberedTopic} holds them until the relay is drained.
     */
    private void maybeReleaseRelayDrainGate(String topic) throws IOException {
        Runnable beforeGate = BEFORE_RELAY_DRAIN_GATE_FOR_TEST;
        if (beforeGate != null) {
            beforeGate.run();
        }
        if (hasTransactionalSnapshotFailures() || !physicalSnapshotInstalls.isEmpty()) return;
        if (!leaderSyncing.get()) {
            return;
        }
        if (isLoneBootLeadership()) {
            // Boot self-election guard (#129 3c): a node that self-elects alone in pair mode must not
            // advertise empty state as a ready, caught-up leadership by releasing the gate on an empty
            // relay. Hold the gate through the peer-discovery window; if a peer appears it will step this
            // node down to follower (clearing the gate) and the proactive cold-join sync (3a) converges
            // it — otherwise the window lapses and the gate releases below on the next drained tick.
            return;
        }
        ReentrantLock ingest = relayIngestLock(topic);
        ingest.lock();
        try {
            boolean toDrain = opLogSeededTopics.contains(topic) && relayFor(topic).peek().isPresent();
            if (toDrain || !leaderSyncTopics.remove(topic)) {
                return; // a batch landed after the apply loop saw the relay empty: drain it first
            }
        } finally {
            ingest.unlock();
        }
        if (leaderSyncTopics.isEmpty()) {
            leaderSyncing.set(false);
            LOGGER.info(() -> "Relay drained on promotion; releasing write gate for leadership.");
        }
    }

    /**
     * True while a fresh node that self-elected alone is still within the peer-discovery window
     * (#129 3c) — used to defer the empty-relay drain-gate release so a transient boot self-election
     * does not mark empty state as synced.
     */
    private boolean isLoneBootLeadership() {
        long window = config.joinPeerDiscoveryWindow().toMillis();
        return isStreamMode() && window > 0
                && (System.currentTimeMillis() - startedAtMillis) < window
                && coordinator.getActiveMembersCount() <= 1;
    }

    // ── Join convergence (#129) ──────────────────────────────────────────────────

    /** True while the leader is pausing production for a joining, not-caught-up follower (#129 3b). */
    public boolean isJoinQuiescing() {
        return joinQuiescing.get();
    }

    @Override
    public void onMembershipChanged() {
        if (!running || !config.leaderPauseOnJoin()) {
            return;
        }
        Set<NodeId> current = new HashSet<>();
        for (NodeInfo member : coordinator.activeMembers()) {
            current.add(member.nodeId());
        }
        NodeId localId = transport.local().nodeId();
        if (coordinator.isLeader()) {
            for (NodeId member : current) {
                if (member.equals(localId) || knownActiveMembers.contains(member)) {
                    continue; // only newly-joined members
                }
                // A rejoining node's progress from its PREVIOUS session says nothing about the new
                // one (issue tems#9, D10a) — and a kill -9 + fast reconnect may race the disconnect
                // cleanup. Drop any stale entry and hold the gate until a fresh post-join report.
                followerAppliedByNode.remove(member);
                quiescingFor.add(member);
            }
            if (!quiescingFor.isEmpty() && joinQuiescing.compareAndSet(false, true)) {
                joinQuiesceStartedMs = System.currentTimeMillis();
                LOGGER.info(() -> "Leader pausing production for joining follower(s) " + quiescingFor);
            }
        }
        // Drop wait-set entries for members that left, then re-evaluate the gate.
        quiescingFor.retainAll(current);
        knownActiveMembers.clear();
        knownActiveMembers.addAll(current);
        maybeReleaseJoinQuiesce();
    }

    private void handleFollowerProgress(ClusterMessage message) {
        if (!coordinator.isLeader()) {
            return; // only the leader tracks follower progress
        }
        FollowerProgressPayload payload = message.payload(FollowerProgressPayload.class);
        NodeId source = message.source();
        // Issue tems#9, D10a: a bootstrap-gated follower advertises -1 (no usable frontier) and a
        // follower still tracking another lineage's epoch reports progress on an incomparable
        // scale — releasing the quiesce against either value reopens the 1.5s-release hole.
        if (payload.appliedSequence() < 0 || payload.epoch() != coordinator.getLeaderEpoch()) {
            return;
        }
        FollowerProgress progress = new FollowerProgress(payload.appliedSequence(), payload.epoch(),
                System.currentTimeMillis(), TopicFrontiers.of(payload.topicFrontiers()));
        followerAppliedByNode.put(source, progress);
        if (quiescingFor.contains(source)) {
            if (followerCaughtUp(progress, config.joinSyncLagThreshold())) {
                quiescingFor.remove(source);
                maybeReleaseJoinQuiesce();
            }
        }
        if (reclaimQuiescing.get() && source.equals(reclaimQuiesceFor)
                && followerCaughtUp(progress, 0L)) {
            // The candidate paired up exactly against the frozen watermark (issue tems#9, D10b):
            // surface it to the coordinator NOW — waiting for the candidate's next heartbeat (up to
            // one interval stale) would stretch the pause for nothing. Gate B opens, recompute hands
            // leadership to the candidate, and onLeaderChanged releases this quiesce.
            coordinator.noteFollowerWatermark(source, payload.appliedSequence(), payload.topicFrontiers());
        } else if (config.leaderPauseOnReclaim() && !reclaimQuiescing.get()) {
            // Fresh progress is the approach signal — engaging here beats the 200ms tick.
            maybeEngageReclaimQuiesce();
        }
    }

    /** Follower-side: periodically report apply progress so the leader can release its join-quiesce. */
    private void sendFollowerProgress() {
        if (!running || coordinator.isLeader()) {
            return;
        }
        coordinator.leaderInfo().ifPresent(leader -> {
            // Report the advertised watermark (issue tems#9, D10a): -1 while the bootstrap gate is
            // engaged, so the leader never mistakes a pre-bootstrap frontier for catch-up progress.
            FollowerProgressPayload payload = new FollowerProgressPayload(advertisedLeaderHighWatermark(),
                    coordinator.getTrackedLeaderEpoch(), advertisedTopicFrontiers());
            transport.send(ClusterMessage.request(MessageType.FOLLOWER_PROGRESS, "follower-progress",
                    transport.local().nodeId(), leader.nodeId(), payload));
        });
    }

    /** Periodically bounds the join-quiesce: release on timeout (a joiner that died cannot freeze us). */
    private void checkJoinQuiesce() {
        if (!running || !joinQuiescing.get()) {
            return;
        }
        if (System.currentTimeMillis() - joinQuiesceStartedMs > config.joinQuiesceMaxDuration().toMillis()) {
            LOGGER.warning(() -> "Join-quiesce exceeded max duration; releasing write gate (joiner(s) "
                    + quiescingFor + " did not catch up in time)");
            clearJoinQuiesce();
            return;
        }
        // Drop joiners that have since caught up — judged only on a FRESH report from the current
        // epoch (issue tems#9, D10a): a stale entry must never release the gate.
        long threshold = config.joinSyncLagThreshold();
        long freshnessMs = followerProgressFreshnessMs();
        long now = System.currentTimeMillis();
        long currentEpoch = coordinator.getLeaderEpoch();
        quiescingFor.removeIf(node -> {
            FollowerProgress progress = followerAppliedByNode.get(node);
            return progress != null
                    && progress.epoch() == currentEpoch
                    && now - progress.atMillis() <= freshnessMs
                    && followerCaughtUp(progress, threshold);
        });
        maybeReleaseJoinQuiesce();
    }

    private void maybeReleaseJoinQuiesce() {
        if (joinQuiescing.get() && quiescingFor.isEmpty()) {
            joinQuiescing.set(false);
            LOGGER.info(() -> "Join-quiesce released; resuming production.");
        }
    }

    private void clearJoinQuiesce() {
        quiescingFor.clear();
        joinQuiescing.set(false);
    }

    /**
     * Leader-side catch-up target for the quiesce gates (issue tems#9, D10a): the same scale the
     * leader advertises in heartbeats. {@code globalSequence} alone understates the frontier of a
     * leader promoted without a snapshot cutover (it is a local production counter), which let the
     * join-quiesce release against a target the joiner had trivially passed (1.5s release while the
     * real catch-up took 64s).
     */
    private long leaderQuiesceTarget() {
        // Issue #178: the same derived total the leader advertises (see advertisedLeaderHighWatermark).
        return getLastAppliedSequence();
    }

    /** Max age for a follower progress report to count toward releasing a quiesce gate. */
    private long followerProgressFreshnessMs() {
        return Math.max(50L, config.followerProgressInterval().toMillis()) * 3L;
    }

    /** A follower's apply progress as last reported (issue tems#9, D10a). */
    private record FollowerProgress(long applied, long epoch, long atMillis, TopicFrontiers frontiers) {
    }

    /**
     * Whether a follower's reported progress has caught up with the leader's frontier (issue #178):
     * per topic when the follower reported a frontier vector and the leader has one (the follower is
     * caught up when it is not BEHIND the leader's vector within {@code threshold} on any topic),
     * else by the scalar total against {@link #leaderQuiesceTarget()}.
     */
    private boolean followerCaughtUp(FollowerProgress progress, long threshold) {
        if (progress == null || progress.applied() < 0L) {
            return false;
        }
        TopicFrontiers reported = progress.frontiers();
        TopicFrontiers local = appliedFrontiers();
        if (reported != null && !reported.isEmpty() && !local.isEmpty()) {
            return !reported.isBehind(local, threshold, config.priorityTopics());
        }
        return progress.applied() >= leaderQuiesceTarget() - Math.max(0L, threshold);
    }

    // ── Quiesce-assisted reclaim — "leader pause on reclaim" (issue tems#9, D10b) ───────────────

    /** True while the leader is pausing production for an approaching reclaim candidate. */
    public boolean isReclaimQuiescing() {
        return reclaimQuiescing.get();
    }

    /**
     * Periodic guard of the reclaim-quiesce: bounds the pause ({@code reclaimQuiesceMaxDuration}),
     * aborts when the candidate leaves, releases when leadership already changed hands, and
     * re-evaluates engagement otherwise.
     */
    private void checkReclaimQuiesce() {
        if (!running || !config.leaderPauseOnReclaim()) {
            return;
        }
        if (!reclaimQuiescing.get()) {
            maybeEngageReclaimQuiesce();
            return;
        }
        if (!coordinator.isLeader()) {
            // Handoff completed (or leadership otherwise changed) — onLeaderChanged also clears;
            // this is the belt for a missed listener tick.
            clearReclaimQuiesce();
            return;
        }
        NodeId candidate = reclaimQuiesceFor;
        if (System.currentTimeMillis() - reclaimQuiesceStartedMs > config.reclaimQuiesceMaxDuration().toMillis()) {
            LOGGER.warning(() -> "Reclaim-quiesce exceeded max duration; resuming production and"
                    + " retaining leadership (candidate " + candidate + " did not pair up in time)");
            abortReclaimQuiesce();
            return;
        }
        boolean candidateActive = candidate != null && coordinator.activeMembers().stream()
                .anyMatch(m -> candidate.equals(m.nodeId()));
        if (!candidateActive) {
            LOGGER.warning(() -> "Reclaim-quiesce candidate " + candidate
                    + " left the membership; resuming production and retaining leadership");
            abortReclaimQuiesce();
        }
    }

    /**
     * Engages the reclaim-quiesce when a HIGHER-affinity candidate (election order: priority, then
     * NodeId) has fresh, comparable progress within {@code reclaimQuiesceThreshold} of the local
     * watermark. Never engages for a lower-affinity peer (there is no handoff to assist), while the
     * join-quiesce is already pausing production, or during the post-abort cooldown.
     */
    private void maybeEngageReclaimQuiesce() {
        if (!running || !config.leaderPauseOnReclaim() || !coordinator.isLeader()
                || reclaimQuiescing.get() || isJoinQuiescing()
                || System.currentTimeMillis() < reclaimQuiesceCooldownUntilMs) {
            return;
        }
        NodeInfo local = transport.local();
        long target = leaderQuiesceTarget();
        long freshnessMs = followerProgressFreshnessMs();
        long now = System.currentTimeMillis();
        long currentEpoch = coordinator.getLeaderEpoch();
        for (NodeInfo member : coordinator.activeMembers()) {
            if (member.nodeId().equals(local.nodeId()) || member.port() <= 0
                    || !LeadershipAffinity.outranks(member, local)) {
                continue;
            }
            FollowerProgress progress = followerAppliedByNode.get(member.nodeId());
            if (progress == null || progress.applied() < 0 || progress.epoch() != currentEpoch
                    || now - progress.atMillis() > freshnessMs) {
                continue; // no fresh, comparable report — not an approach signal
            }
            long delta = target - progress.applied();
            if (delta >= 0 && delta <= config.reclaimQuiesceThreshold()) {
                reclaimQuiesceFor = member.nodeId();
                reclaimQuiesceStartedMs = now;
                if (reclaimQuiescing.compareAndSet(false, true)) {
                    LOGGER.info(() -> "Reclaim-quiesce engaged: pausing production so higher-affinity"
                            + " candidate " + member.nodeId() + " can pair up (delta=" + delta
                            + ", issue tems#9, D10b)");
                }
                return;
            }
        }
    }

    /**
     * Losing side of a dual-leader resolution (issue tems#9, D10c), invoked by the coordinator
     * BEFORE the demotion: everything this node produced during the dual window belongs to a
     * DIVERGENT lineage, so every registered topic is marked for bootstrap resync. The existing D8
     * machinery does the rest once the node is a follower of the winner — {@code drainRelayOnce}
     * requests the snapshot, {@code completeSnapshotCutover} installs it (resetState + counter SET +
     * local binlog truncate), and the bootstrap gate keeps the node non-advertisable/ineligible
     * until the install lands. The dual-window tail is discarded by design — the same outcome the
     * operational containment (wipe + cold bootstrap) produced manually, now automatic and bounded.
     */
    private void onDualLeaderYield() {
        if (!isStreamMode()) {
            return;
        }
        dualLeaderYielding = true;
        for (String topic : handlers.keySet()) {
            armBootstrap(topic, BootstrapReason.YIELD);
        }
        LOGGER.warning(() -> "Dual-leader yield: topics " + handlers.keySet() + " marked for"
                + " bootstrap resync; the locally produced dual-window tail will be discarded"
                + " (issue tems#9, D10c)");
    }

    /** Abort without handoff: release the pause and arm the re-engagement cooldown. */
    private void abortReclaimQuiesce() {
        clearReclaimQuiesce();
        reclaimQuiesceCooldownUntilMs = System.currentTimeMillis() + config.reclaimQuiesceCooldown().toMillis();
    }

    private void clearReclaimQuiesce() {
        reclaimQuiesceFor = null;
        if (reclaimQuiescing.compareAndSet(true, false)) {
            LOGGER.info(() -> "Reclaim-quiesce released; resuming production.");
        }
    }

    // ── Orchestrated affinity handback (issue tems#9, D11) ────────────────────────────────────────

    /** Registers a listener for the orchestrated handback choreography (idempotent). */
    public void addHandoverListener(HandoverListener listener) {
        handoverListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** True while this (interim leader) node has frozen production for an in-flight handback. */
    public boolean isHandoverFreezing() {
        return handoverFreezing.get();
    }

    /**
     * CANDIDATE side (scheduled): when this node is the returning highest-affinity follower and a
     * healthy incumbent exists, request an orchestrated handover instead of reclaiming via the
     * lineage-blind watermark gates. Engages at most one handback at a time, after any abort cooldown.
     */
    private void maybeInitiateHandback() {
        if (!running || !config.affinityHandbackMode() || !isStreamMode()) {
            return;
        }
        if (handbackRole.get() != HandbackRole.NONE
                || System.currentTimeMillis() < handbackCooldownUntilMs) {
            return;
        }
        // Must be a STABLE follower: not leader, not bootstrapping, not mid-sync, with handlers ready
        // (8.11.2: every configured handler registered, not merely the first one — see handlersReady).
        if (coordinator.isLeader() || bootstrapGateEngaged() || isLeaderSyncing()
                || !relayPendingBootstrap.isEmpty() || handlers.isEmpty() || !handlersReady) {
            return;
        }
        if (!coordinator.localIsPreferredLeader() || !coordinator.isAgreedLeaderHealthy()) {
            return; // not the preferred node, or no healthy distinct leader to hand back FROM
        }
        NodeId currentLeader = coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
        Set<String> heldAgainstLeader = currentLeader == null ? Set.of() : topicsHeldAgainst(currentLeader);
        if (!heldAgainstLeader.isEmpty()) {
            // 8.16.0 (A1-a, r3.1): this leader's GRANT froze at 0 a topic this node holds. Another handback would
            // freeze it again waiting for a topic it cannot serve (label 0, never installed here): do not ask again.
            // Stream marks do not count: a leader that does not serve a topic also answers hwm 0.
            logHandbackBlocked(currentLeader, heldAgainstLeader, false);
            return;
        }
        coordinator.leaderInfo().ifPresent(leader -> {
            NodeId localId = transport.local().nodeId();
            if (leader.nodeId().equals(localId)) {
                return;
            }
            if (!handbackRole.compareAndSet(HandbackRole.NONE, HandbackRole.CANDIDATE_REQUESTING)) {
                return;
            }
            handbackPeer = leader.nodeId();
            handbackStartedMs = System.currentTimeMillis();
            LOGGER.info(() -> "Affinity handback: requesting orchestrated handover from leader "
                    + leader.nodeId() + " (issue tems#9, D11)");
            transport.send(ClusterMessage.request(MessageType.HANDBACK_REQUEST, "handback", localId,
                    leader.nodeId(), new HandbackRequestPayload(localId, getLastAppliedSequence(),
                            coordinator.getTrackedLeaderHighWatermark())));
        });
    }

    /** INTERIM-LEADER side: accept a handback request — freeze production, then flush + grant async. */
    private void handleHandbackRequest(ClusterMessage message) {
        NodeId candidate = message.source();
        if (!config.affinityHandbackMode() || !isStreamMode() || !coordinator.isLeader()) {
            sendHandbackAbort(candidate, "not an eligible leader");
            return;
        }
        if (isLeaderSyncing()) {
            // 8.10.1: a leader still draining its relay after promotion holds a frontier that is still
            // rising; freezing and granting now would serve snapshots labeled below what it is about to
            // apply. The candidate retries after the cooldown, once the drain gate released.
            sendHandbackAbort(candidate, "leader still draining");
            return;
        }
        if (System.currentTimeMillis() < handbackCooldownUntilMs) {
            sendHandbackAbort(candidate, "handback cooling down");
            return;
        }
        NodeInfo local = transport.local();
        NodeInfo candidateInfo = coordinator.activeMembers().stream()
                .filter(m -> m.nodeId().equals(candidate)).findFirst().orElse(null);
        if (candidateInfo == null || !LeadershipAffinity.outranks(candidateInfo, local)) {
            sendHandbackAbort(candidate, "candidate is not higher-affinity");
            return;
        }
        Set<String> stalledTopics = topicsStalledOnStorage();
        if (!stalledTopics.isEmpty()) {
            // 8.16.0: the grant waits for the local applies, and these do not end until the storage is back. Refusing
            // here keeps the other topics producing, instead of freezing them all until the deadline at every request.
            sendHandbackAbort(candidate, "local apply stalled for " + stalledTopics);
            return;
        }
        Set<String> unusableTopics = topicsWithoutUsableOpLog();
        if (!unusableTopics.isEmpty()) {
            // 8.16.0: the snapshot request of such a topic is not answered, so the candidate could never install it and
            // every topic would stay frozen until handoverMaxDuration, at every request.
            sendHandbackAbort(candidate, NO_USABLE_OPLOG_REASON + unusableTopics);
            return;
        }
        if (!handbackRole.compareAndSet(HandbackRole.NONE, HandbackRole.LEADER_PREPARING)) {
            sendHandbackAbort(candidate, "handback already in progress");
            return;
        }
        handbackPeer = candidate;
        handbackStartedMs = System.currentTimeMillis();
        // Stop-the-world: freeze production immediately. replicate() now rejects, so nothing gets a
        // sequence above the watermark we capture after the app drains.
        handoverFreezing.set(true);
        LOGGER.info(() -> "Affinity handback: PREP for candidate " + candidate
                + "; production frozen (issue tems#9, D11)");
        // Flush + grant off the transport thread: onHandoverPrepare may block (bounded) while the app
        // drains its in-flight pipe, and that blocking IS the "frozen, snapshot-ready" signal.
        try {
            executor.submit(() -> prepareAndGrantHandback(candidate));
        } catch (java.util.concurrent.RejectedExecutionException e) {
            abortHandover("executor unavailable for PREP");
        }
    }

    private void prepareAndGrantHandback(NodeId candidate) {
        if (handbackRole.get() != HandbackRole.LEADER_PREPARING || !candidate.equals(handbackPeer)) {
            return; // aborted/superseded while queued
        }
        try {
            for (HandoverListener l : handoverListeners) {
                l.onHandoverPrepare();
            }
        } catch (Throwable t) {
            LOGGER.log(Level.WARNING, "Handback PREP flush failed; aborting handover", t);
            abortHandover("prep flush failed");
            return;
        }
        if (handbackRole.get() != HandbackRole.LEADER_PREPARING) {
            return; // aborted during the (possibly long) flush
        }
        if (!awaitLocalAppliesDrained()) {
            if (handbackRole.get() == HandbackRole.LEADER_PREPARING) {
                LOGGER.warning(() -> "Affinity handback: local applies still pending at the grant deadline;"
                        + " aborting and retaining leadership (issue tems#9, D11)");
                abortHandover("pending local applies");
            }
            return;
        }
        // Revisão #178 (C2): freeze EVERY topic's frontier, not an arbitrary "primary" one — the
        // demotion re-anchors each topic on its own watermark (backstop path) and the candidate
        // bootstraps all of them.
        // 8.11.2: only the topics this node SERVES (registered handler), including those at frontier 0.
        // appliedFrontiers() also lists topics that exist only in sequence-state.dat (a map removed from
        // the configuration): the candidate would require them, this node could not serve their snapshot
        // (handleSyncRequest ignores a topic without handler) and the handback would loop — INSTALLING
        // until the snapshot timeout, abort, cooldown, again — with production frozen on every attempt.
        Map<String, Long> frozenByTopic = new TreeMap<>();
        Set<String> unusableTopics = new TreeSet<>();
        for (String servedTopic : handlers.keySet()) {
            // 8.16.0: asked again for a topic registered after the request was accepted, and before its frontier is
            // read, because a topic that becomes usable in between may have moved it.
            if (!hasUsableOpLog(servedTopic)) {
                unusableTopics.add(servedTopic);
            }
            frozenByTopic.put(servedTopic, topicFrontier(servedTopic));
        }
        if (!unusableTopics.isEmpty()) {
            LOGGER.warning(() -> "Affinity handback: " + NO_USABLE_OPLOG_REASON + unusableTopics
                    + "; aborting and retaining leadership");
            abortHandover(NO_USABLE_OPLOG_REASON + unusableTopics);
            return;
        }
        long frozen = leaderQuiesceTarget();
        handoverFrozenWatermark = frozen;
        handoverFrozenByTopic = Collections.unmodifiableMap(frozenByTopic);
        handbackRole.set(HandbackRole.LEADER_SERVING);
        String topic = primaryTopic();
        LOGGER.info(() -> "Affinity handback: granting handover to " + candidate + " at W=" + frozen
                + " byTopic=" + frozenByTopic + " (issue tems#9, D11)");
        transport.send(ClusterMessage.request(MessageType.HANDBACK_GRANT, "handback",
                transport.local().nodeId(), candidate,
                new HandbackGrantPayload(topic, frozen, coordinator.getLeaderEpoch(), frozenByTopic)));
    }

    /**
     * INTERIM-LEADER side (8.10.1): with production frozen, waits until every operation already accepted
     * has its local apply done, so the frozen vector of the GRANT and the snapshot labels the candidate
     * installs are the same frontier. Without it, under a local-apply backlog the snapshot label (capped
     * below the oldest pending apply) came out below the frozen frontier: the candidate led from the lower
     * label while a third node had already pulled the range above it from this node's op-log, and could
     * later skip as many operations in silence.
     *
     * <p>Bounded by half of the candidate's request window ({@code handoverRequestTimeout}, counted from
     * this node's acceptance) — the GRANT must reach the candidate before it gives up — and by the
     * operation timeout. Short polling off the transport thread (this runs on the replication executor),
     * no monitor held.
     *
     * @return {@code true} when nothing is left to apply; {@code false} on the deadline, on interruption,
     *         or when the handback was aborted meanwhile
     */
    private boolean awaitLocalAppliesDrained() {
        long now = System.currentTimeMillis();
        long deadline = Math.min(handbackStartedMs + config.handoverRequestTimeout().toMillis() / 2L,
                now + config.operationTimeout().toMillis());
        while (hasPendingLocalApplies()) {
            if (handbackRole.get() != HandbackRole.LEADER_PREPARING || System.currentTimeMillis() >= deadline) {
                return false;
            }
            try {
                Thread.sleep(5L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return handbackRole.get() == HandbackRole.LEADER_PREPARING;
    }

    /** CANDIDATE side: handover granted — arm bootstrap for all topics and pull the full snapshot. */
    private void handleHandbackGrant(ClusterMessage message) {
        HandbackGrantPayload payload = message.payload(HandbackGrantPayload.class);
        if (handbackRole.get() != HandbackRole.CANDIDATE_REQUESTING
                || !message.source().equals(handbackPeer)) {
            return;
        }
        // 8.11.2: the GRANT's frozen vector is the contract — every topic it names must be installed
        // before the cutover. An incumbent older than 8.8.0 sends no vector: fall back to the local
        // handler set (the pre-8.11.2 behaviour). The required set is published under the lifecycle lock
        // BEFORE the role flips to INSTALLING, so no cutover can observe INSTALLING with an empty (or
        // stale) required set — a non-handback bootstrap finishing in that window would otherwise
        // promote this node with nothing installed for the handback.
        Set<String> required = payload.frozenByTopic().isEmpty()
                ? Set.copyOf(handlers.keySet())
                : Set.copyOf(payload.frozenByTopic().keySet());
        snapshotLifecycleLock.lock();
        try {
            handbackInstalledTopics.clear();
            handbackRequiredTopics = required;
            if (!handbackRole.compareAndSet(HandbackRole.CANDIDATE_REQUESTING, HandbackRole.CANDIDATE_INSTALLING)) {
                return;
            }
            handbackAttempt++;
            handbackGrantedEpoch = payload.leaderEpoch();
        } finally {
            snapshotLifecycleLock.unlock();
        }
        if (!transport.local().isLeaderEligible()) {
            // Defense in depth (M0 role safety): a leader-ineligible node must never assume
            // leadership, even via the orchestrated handback path. The incumbent should not have
            // sent a HANDBACK_REQUEST-driven grant to an ineligible candidate in the first place, but
            // this guard makes the invariant hold regardless of how the request was triggered.
            LOGGER.warning(() -> "Affinity handback: GRANT received but the local node is"
                    + " leader-ineligible; aborting instead of installing the snapshot and assuming"
                    + " leadership (issue tems#9, D11)");
            sendHandbackAbort(message.source(), "candidate is leader-ineligible");
            clearCandidateHandback("leader-ineligible", true);
            return;
        }
        if (handlers.isEmpty()) {
            sendHandbackAbort(message.source(), "candidate has no topics");
            clearCandidateHandback("no topics", true);
            return;
        }
        if (!handlersReady) {
            // 8.11.2: the owner is still registering handlers; the request should not have gone out
            // (maybeInitiateHandback gates on it), but a GRANT must never start a partial install.
            sendHandbackAbort(message.source(), "candidate handlers not ready");
            clearCandidateHandback("handlers not ready", true);
            return;
        }
        Set<String> missing = new TreeSet<>(required);
        missing.removeAll(handlers.keySet());
        if (!missing.isEmpty()) {
            // 8.11.2: the handlers are complete (readiness gate) and still a required topic has none —
            // this node does not replicate a topic the incumbent serves (configuration mismatch, or a map
            // the application opens lazily and has not opened here). Waiting for a registration that may
            // never come would hold the incumbent's production frozen until the snapshot timeout on every
            // attempt; abort at once, naming the topics, and let the next attempt follow the cooldown.
            LOGGER.severe(() -> "Affinity handback: GRANT names topics this node has no handler for "
                    + missing + "; aborting — the candidate must replicate every topic the incumbent serves"
                    + " (8.11.2)");
            sendHandbackAbort(message.source(), "candidate lacks handlers for " + missing);
            clearCandidateHandback("missing handlers " + missing, true);
            return;
        }
        Set<String> emptyAtIncumbent = new TreeSet<>();
        for (String topic : required) {
            Long frozen = payload.frozenByTopic().get(topic);
            if (frozen != null && frozen == 0L && localHasTopic(topic)) {
                emptyAtIncumbent.add(topic);
            }
        }
        if (!emptyAtIncumbent.isEmpty()) {
            // 8.16.0 (A1-b): the incumbent froze a topic this node holds at 0. Its snapshot would be label 0, which
            // is never installed over a held topic, so the install could never complete: abort before arming
            // anything (the node keeps advertising and stays eligible) and mark the incumbent as empty for those
            // topics, so the next ticks do not ask again (A1-a).
            NodeId incumbent = message.source();
            long now = System.currentTimeMillis();
            for (String topic : emptyAtIncumbent) {
                java.util.concurrent.locks.ReentrantLock ingest = relayIngestLock(topic);
                ingest.lock();
                try {
                    emptyLeaderHoldByTopic.put(topic, new EmptyLeaderHold(incumbent, localTopicPosition(topic), now,
                            EmptyLeaderHoldOrigin.GRANT));
                } finally {
                    ingest.unlock();
                }
            }
            sendHandbackAbort(incumbent, "incumbent lacks topics " + emptyAtIncumbent);
            clearCandidateHandback("incumbent lacks topics " + emptyAtIncumbent, true);
            logHandbackBlocked(incumbent, emptyAtIncumbent, true);
            return;
        }
        LOGGER.info(() -> "Affinity handback: GRANT received (frozenWatermark=" + payload.frozenWatermark()
                + ", leaderEpoch=" + payload.leaderEpoch() + "); installing full snapshot of " + required
                + " (issue tems#9, D11)");
        // Arm bootstrap for every REQUIRED topic — the same machinery as the dual-leader yield: the
        // apply loop requests the snapshot, completeSnapshotCutover installs it (SET — lineage offset
        // zeroed), and the stale-sync guard is skipped while the bootstrap is pending so the incumbent's
        // snapshot replaces our (possibly numerically higher) stale frontier. When the last required
        // topic cuts over we assert leadership (completeSnapshotCutover tail → completeBootstrapPromotion
        // → completeHandbackAsCandidate). A local topic the incumbent does not serve is left alone: it
        // has no incumbent lineage to install, and a snapshot request for it would never be answered.
        for (String topic : required) {
            armHandbackBootstrap(topic);
        }
        coordinator.reevaluateLeadership();
    }

    /** CANDIDATE side: arms the full-snapshot bootstrap of one topic for the handback install. */
    private void armHandbackBootstrap(String topic) {
        abandonSyncChain(topic);
        armBootstrap(topic, BootstrapReason.HANDBACK);
        signalRelay(topic);
    }

    /** CANDIDATE side: snapshot installed and cut over — assert leadership above the granted epoch. */
    private void completeHandbackAsCandidate(long watermark) {
        long grantedEpoch = handbackGrantedEpoch;
        NodeId interimLeader = handbackPeer;
        // 8.11.2: keep the handback "in progress" through the promotion (CANDIDATE_PROMOTING). Clearing the
        // role here let the candidate tick observe "no handback, not leader yet" and send a second
        // REQUEST to the still-serving incumbent, aborted as "already in progress" with a full cooldown.
        if (!handbackRole.compareAndSet(HandbackRole.CANDIDATE_INSTALLING, HandbackRole.CANDIDATE_PROMOTING)) {
            return; // aborted or timed out meanwhile: the role owner already cleared the attempt
        }
        LOGGER.info(() -> "Affinity handback: cutover complete at " + watermark
                + "; asserting leadership above epoch " + grantedEpoch + " (issue tems#9, D11)");
        // 8.10.1: capture the cutover vector BEFORE assuming leadership. Read afterwards, it could include a
        // write this node already produced as leader (the application resumes writing the instant it is
        // promoted), and the demoted incumbent would SET its frontier above a sequence it never received —
        // silently losing that operation.
        // 8.11.2: only the topics INSTALLED in this attempt. appliedFrontiers() also carries the durable
        // frontiers of topics without a handler (loaded from sequence-state.dat); sending those made the
        // incumbent SET a topic the candidate never installed to the candidate's stale disk value.
        Map<String, Long> cutoverByTopic = new HashMap<>();
        appliedFrontiers().byTopic().forEach((topic, frontier) -> {
            if (handbackInstalledTopics.contains(topic)) {
                cutoverByTopic.put(topic, frontier);
            }
        });
        long newEpoch = coordinator.assumeLeadershipForHandback(grantedEpoch);
        if (interimLeader != null) {
            transport.send(ClusterMessage.request(MessageType.HANDBACK_COMPLETE, "handback",
                    transport.local().nodeId(), interimLeader,
                    new HandbackCompletePayload(watermark, newEpoch, cutoverByTopic)));
        }
        handbackRole.compareAndSet(HandbackRole.CANDIDATE_PROMOTING, HandbackRole.NONE);
        handbackPeer = null;
        handbackRequiredTopics = Set.of();
        handbackInstalledTopics.clear();
        try {
            executor.submit(() -> notifyPromotionComplete(newEpoch));
        } catch (RejectedExecutionException e) {
            // Notification rejection cannot undo an already committed handover.
            LOGGER.log(Level.WARNING, "Promotion completed but listener dispatch was rejected", e);
        }
    }

    private void notifyPromotionComplete(long promotedEpoch) {
        // Wait until the cutover's outer critical section has released the lifecycle lock.
        snapshotLifecycleLock.lock();
        snapshotLifecycleLock.unlock();
        // Notifications are asynchronous and become obsolete if leadership changed meanwhile.
        if (!running || !coordinator.isLeader() || coordinator.getLeaderEpoch() != promotedEpoch) return;
        for (HandoverListener l : handoverListeners) {
            try {
                l.onPromotionComplete();
            } catch (Throwable t) {
                LOGGER.log(Level.WARNING, "onPromotionComplete listener failed", t);
            }
        }
    }

    /** INTERIM-LEADER side: candidate finished cutover and asserted leadership — demote cleanly. */
    private void handleHandbackComplete(ClusterMessage message) {
        HandbackCompletePayload payload = message.payload(HandbackCompletePayload.class);
        if (handbackRole.get() != HandbackRole.LEADER_SERVING
                || !message.source().equals(handbackPeer)) {
            return;
        }
        NodeId newLeader = message.source();
        LOGGER.info(() -> "Affinity handback: candidate " + newLeader + " completed cutover at "
                + payload.cutoverWatermark() + " (epoch " + payload.newEpoch() + "); demoting (issue tems#9, D11)");
        // Re-anchor our counters to the cutover watermark BEFORE demoting (issue tems#9, D11): the
        // symmetric counterpart of the candidate's completeSnapshotCutover SET. Without it the demoted
        // incumbent keeps its pre-handback odometer base and reappears as a permanent lineage offset
        // (the counter-scale desync the new leader then logs forever). Runs before acceptHandbackWinner
        // so the first follower heartbeat already advertises W.
        reanchorAsDemotedIncumbent(payload.cutoverByTopic(), handoverFrozenByTopic);
        handoverFreezing.set(false);
        handoverFrozenWatermark = -1L;
        handoverFrozenByTopic = Map.of();
        handbackRole.set(HandbackRole.NONE);
        handbackPeer = null;
        // Step down to the winner promptly; the candidate's higher-epoch heartbeats are the backstop.
        coordinator.acceptHandbackWinner(newLeader, payload.newEpoch());
        for (HandoverListener l : handoverListeners) {
            try {
                l.onDemotedAfterHandover(newLeader);
            } catch (Throwable t) {
                LOGGER.log(Level.WARNING, "onDemotedAfterHandover listener failed", t);
            }
        }
    }

    /**
     * INTERIM-LEADER side of a handback (issue tems#9, D11): re-anchor this node's per-topic counters to
     * the candidate's cutover frontiers on demotion — the symmetric counterpart of the candidate's
     * {@link #completeSnapshotCutover} SET. The interim leader froze production, so it holds the canonical
     * lineage up to each frozen frontier; a hard SET (not max) of every topic's produced counter,
     * frontier and relay cursor makes it advertise, as a follower, the new leader's numbering instead of
     * its pre-handback base. It does NOT install a snapshot (the state is already canonical) and never
     * calls back into the coordinator, so it is safe to invoke under the coordinator's leadership lock
     * (the heartbeat-driven backstop path).
     *
     * <p>Every topic is re-anchored ONLY from its own entry of {@code byTopic}. Up to 8.10.0 an empty
     * vector (a pre-8.8.0 candidate, whose {@code HANDBACK_COMPLETE} only carries a scalar) fell back to
     * applying that scalar to an arbitrary "primary" topic — the first key of the handler map. The scalar
     * is the cutover watermark of whichever topic the candidate installed LAST, so a value of one topic was
     * SET as the produced counter, frontier and cursor of another (8.10.1, CTP incident: the catalog
     * counter took the queue-offsets value, 4462137 against ~13.58M, and a later snapshot of the catalog
     * served by this node was labeled with it). That fallback is gone: a scalar carries no topic identity,
     * so with an empty vector nothing is re-anchored. This is also correct for the mixed rolling-upgrade
     * window with 8.6/8.7 candidates: such a candidate installed the snapshot THIS node served, labeled
     * per topic with this node's own frontier ({@link #getSyncSequenceForTopic}), so its numbering already
     * equals ours topic by topic and there is nothing to align.
     *
     * <p>8.11.2: every entry is VALIDATED against the frontier this node froze for the topic before the
     * SET. The candidate installed the snapshot this node served, labeled with that frozen frontier
     * ({@link #getSyncSequenceForTopic}, after {@link #awaitLocalAppliesDrained}), so a correct cutover value
     * is exactly the frozen one, and only topics of the frozen vector (the topics this node serves) can
     * be re-anchored. Any other value, or a topic outside the frozen vector, means the candidate did NOT
     * install this node's snapshot of the topic — in the CTP incident the vector carried the candidate's
     * stale DISK frontier of a topic whose handler had not registered yet, and the SET renumbered the
     * incumbent downwards, truncating its op-log and purging its relay. Such an entry is skipped
     * (frontier, counter, op-log and relay kept) and logged with {@link #HANDBACK_VECTOR_MISMATCH_MARKER}.
     * With every node on 8.11.2 the candidate never sends such an entry (it installs every topic of the
     * GRANT or aborts); the check guards the mixed-version window. It does NOT repair the divergence: the
     * new leader holds an older state of the topic, and the follower-ahead self-heal later converges this
     * node to it — the operations between that older label and the frozen frontier are lost on the topic.
     * The marker is the signal to intervene (see the operations runbook) before accepting writes.
     *
     * @param byTopic       the candidate's cutover frontier per topic (the frozen vector on the backstop
     *                      path); empty from a pre-8.8.0 candidate
     * @param frozenByTopic the per-topic frontier this node froze at the GRANT, restricted to the topics it
     *                      serves
     */
    private void reanchorAsDemotedIncumbent(Map<String, Long> byTopic, Map<String, Long> frozenByTopic) {
        if (byTopic == null || byTopic.isEmpty()) {
            LOGGER.warning(() -> "Affinity handback: no per-topic cutover vector (candidate older than 8.8.0);"
                    + " keeping the per-topic frontiers, which already match the snapshot labels this node"
                    + " served — a scalar watermark carries no topic identity (issue tems#9, D11)");
            return;
        }
        Map<String, Long> frozen = frozenByTopic == null ? Map.of() : frozenByTopic;
        Map<String, Long> accepted = new TreeMap<>();
        byTopic.forEach((topic, cutover) -> {
            if (topic == null || topic.isEmpty()) {
                return;
            }
            Long frozenFrontier = frozen.get(topic);
            if (frozenFrontier == null) {
                // 8.11.2: not a topic this node served at the GRANT — nothing of ours was installed for it.
                LOGGER.severe(() -> HANDBACK_VECTOR_MISMATCH_MARKER + " topic=" + topic + " cutover=" + cutover
                        + " frozen=<not served> peer=" + handbackPeer
                        + " action=keep: the topic is not in this node's frozen vector; frontier, counter,"
                        + " op-log and relay kept (8.11.2)");
                return;
            }
            long expected = frozenFrontier;
            if (cutover == null || cutover != expected) {
                LOGGER.severe(() -> HANDBACK_VECTOR_MISMATCH_MARKER + " topic=" + topic + " cutover=" + cutover
                        + " frozen=" + expected + " peer=" + handbackPeer
                        + " action=keep: the candidate did not install this node's snapshot of the topic;"
                        + " frontier, counter, op-log and relay kept (8.11.2)");
                return;
            }
            accepted.put(topic, cutover);
        });
        // Revisão #178 (C2): every topic re-anchors on ITS OWN cutover frontier.
        accepted.forEach(this::reanchorTopicAsDemotedIncumbent);
        LOGGER.info(() -> "Affinity handback: demoted incumbent re-anchored per topic " + accepted
                + (accepted.size() == byTopic.size() ? "" : " (" + (byTopic.size() - accepted.size())
                        + " mismatching entries kept)") + " (issue tems#9, D11)");
    }

    /** Re-anchors one topic's produced counter, frontier, op-log and relay cursor at {@code watermark}. */
    private void reanchorTopicAsDemotedIncumbent(String topic, long watermark) {
        if (topic == null || topic.isEmpty() || watermark < 0L) {
            return;
        }
        {
            // 8.16.0: unlike the cutover, op-log files that remain do not stop the demotion, which already happened on
            // the candidate's side. This node froze its production at the watermark, so what remains ends there: a
            // restart that finds it numbers the topic no higher. The log refuses appends until the files are gone.
            if (!restartTopicNumbering(topic, watermark, false)) {
                LOGGER.severe(() -> "Affinity handback: the op-log of topic " + topic + " was not emptied on demotion"
                        + " at " + watermark + "; writes to it are refused until its old files are deleted");
            }
            saveSequenceState();
            // RELAY_STREAM: purge the stale relay and re-anchor the pull cursor at W so the fetch loop
            // resumes streaming the new leader's W+1.. in order instead of bouncing on a pre-handback cursor.
            if (isStreamMode()) {
                java.util.concurrent.locks.ReentrantLock ingest = relayIngestLock(topic);
                ingest.lock();
                try {
                    purgeRelay(topic);
                    relayStreamCursor(topic).set(watermark);
                } finally {
                    ingest.unlock();
                }
            }
            relayFetchPendingUntilByTopic.put(topic, 0L);
            signalFetch(topic);
        }
    }

    /**
     * Periodic guard of an in-flight handback (issue tems#9, D11): bounds the interim leader's freeze
     * (timeout / candidate gone → abort and RETAIN leadership) and the candidate's wait (timeout →
     * abandon and stay follower). Never leaves a leader stuck-frozen or a half-handover dangling.
     */
    private void checkHandover() {
        if (!running || !config.affinityHandbackMode()) {
            return;
        }
        HandbackRole role = handbackRole.get();
        if (role == HandbackRole.NONE) {
            return;
        }
        long now = System.currentTimeMillis();
        if (role == HandbackRole.LEADER_PREPARING || role == HandbackRole.LEADER_SERVING) {
            NodeId candidate = handbackPeer;
            if (now - handbackStartedMs > config.handoverMaxDuration().toMillis()) {
                LOGGER.warning(() -> "Affinity handback exceeded max duration; aborting and retaining"
                        + " leadership (candidate " + candidate + " did not complete in time)");
                abortHandover("handover timed out");
                return;
            }
            boolean candidateActive = candidate != null && coordinator.activeMembers().stream()
                    .anyMatch(m -> candidate.equals(m.nodeId()));
            if (!candidateActive) {
                LOGGER.warning(() -> "Affinity handback candidate " + candidate
                        + " left the membership; aborting and retaining leadership");
                abortHandover("candidate left");
            }
        } else if (role == HandbackRole.CANDIDATE_PROMOTING) {
            // 8.11.2: every required topic is installed and the promotion is running (under the lifecycle
            // lock, on the replication executor). Aborting here would send a HANDBACK_ABORT that can reach
            // the incumbent BEFORE the HANDBACK_COMPLETE: the incumbent un-freezes and keeps leading while
            // this node asserts leadership — a dual-leader whose loser's tail D10c discards. The promotion
            // is not a wait that can hang; it finishes and clears the role itself.
            return;
        } else { // CANDIDATE_REQUESTING / CANDIDATE_INSTALLING
            long bound = role == HandbackRole.CANDIDATE_REQUESTING
                    ? config.handoverRequestTimeout().toMillis()
                    : config.handoverSnapshotTimeout().toMillis();
            if (now - handbackStartedMs > bound) {
                NodeId peer = handbackPeer;
                Set<String> missing = new TreeSet<>(handbackRequiredTopics);
                missing.removeAll(handbackInstalledTopics);
                LOGGER.warning(() -> "Affinity handback (candidate) timed out in " + role
                        + (missing.isEmpty() ? "" : " with required topics not installed " + missing)
                        + "; abandoning attempt and staying follower (issue tems#9, D11)");
                // Tell the incumbent so it un-freezes promptly. If we already armed the bootstrap
                // (INSTALLING), leave it: the normal path still installs the incumbent's snapshot, and
                // with the role cleared completeSnapshotCutover will not assert leadership.
                if (peer != null) {
                    sendHandbackAbort(peer, "candidate timed out");
                }
                clearCandidateHandback("candidate-side timeout", true);
            }
        }
    }

    /** INTERIM-LEADER abort: un-freeze, resume production, retain leadership, arm cooldown, notify peer. */
    private void abortHandover(String reason) {
        finishHandoverAbort(reason, true);
    }

    private void finishHandoverAbort(String reason, boolean notifyPeer) {
        NodeId peer = handbackPeer;
        boolean wasFreezing = handoverFreezing.getAndSet(false);
        handoverFrozenWatermark = -1L;
        handbackRole.set(HandbackRole.NONE);
        handbackPeer = null;
        handbackCooldownUntilMs = System.currentTimeMillis() + config.handoverCooldown().toMillis();
        if (notifyPeer && peer != null) {
            sendHandbackAbort(peer, reason);
        }
        if (wasFreezing) {
            for (HandoverListener l : handoverListeners) {
                try {
                    l.onHandoverAborted(reason);
                } catch (Throwable t) {
                    LOGGER.log(Level.WARNING, "onHandoverAborted listener failed", t);
                }
            }
        }
    }

    private void clearCandidateHandback(String reason, boolean cooldown) {
        snapshotLifecycleLock.lock();
        try {
            handbackAttempt++;
            for (var entry : snapshotInstalls.entrySet()) {
                if (entry.getValue().handbackAttempt != 0L) abandonSyncChain(entry.getKey());
            }
            handbackRole.set(HandbackRole.NONE);
            handbackPeer = null;
            handbackRequiredTopics = Set.of();
            handbackInstalledTopics.clear();
        } finally {
            snapshotLifecycleLock.unlock();
        }
        if (cooldown) {
            handbackCooldownUntilMs = System.currentTimeMillis() + config.handoverCooldown().toMillis();
        }
        LOGGER.fine(() -> "Affinity handback (candidate) cleared: " + reason);
    }

    private void sendHandbackAbort(NodeId target, String reason) {
        transport.send(ClusterMessage.request(MessageType.HANDBACK_ABORT, "handback",
                transport.local().nodeId(), target, new HandbackAbortPayload(reason)));
    }

    private void handleHandbackAbort(ClusterMessage message) {
        HandbackAbortPayload payload = message.payload(HandbackAbortPayload.class);
        HandbackRole role = handbackRole.get();
        if (role == HandbackRole.NONE) {
            return;
        }
        String reason = payload.reason();
        LOGGER.warning(() -> "Affinity handback aborted by peer " + message.source() + ": " + reason
                + " (issue tems#9, D11)");
        if (role == HandbackRole.LEADER_PREPARING || role == HandbackRole.LEADER_SERVING) {
            finishHandoverAbort("aborted by candidate: " + reason, false); // do not echo an abort back
        } else {
            clearCandidateHandback("aborted by leader", true);
        }
    }

    private String primaryTopic() {
        return handlers.keySet().stream().findFirst().orElse("");
    }

    // ── User-level broadcast messaging (broadcastMessage API) ─────────────────────

    /**
     * Broadcasts a small, best-effort message to every node in the cluster, including this one
     * (loopback). Listeners registered via {@link #addBroadcastListener(BroadcastListener)} receive
     * it with the producer's {@link NodeId}. Fire-and-forget: not ordered, not durable, not
     * guaranteed — for guaranteed/ordered delivery use a replicated queue.
     *
     * @param message the message body (must not be {@code null})
     */
    public void broadcastMessage(String message) {
        Objects.requireNonNull(message, "message");
        NodeId local = transport.local().nodeId();
        transport.broadcast(ClusterMessage.request(MessageType.USER_BROADCAST, "broadcast", local, null,
                new BroadcastMessagePayload(message)));
        // Loopback: deliver to local listeners too, on a worker thread to mirror the remote path and
        // avoid invoking a user listener inline on the caller's thread.
        try {
            executor.submit(() -> dispatchBroadcast(local, message));
        } catch (java.util.concurrent.RejectedExecutionException ignored) {
            // shutting down — the remote sends already went out; skip local loopback
        }
    }

    /** Registers a listener for user-level broadcast messages (idempotent). */
    public void addBroadcastListener(BroadcastListener listener) {
        broadcastListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Removes a previously registered broadcast listener. */
    public void removeBroadcastListener(BroadcastListener listener) {
        broadcastListeners.remove(listener);
    }

    private void handleBroadcast(ClusterMessage message) {
        BroadcastMessagePayload payload = message.payload(BroadcastMessagePayload.class);
        dispatchBroadcast(message.source(), payload.body());
    }

    private void dispatchBroadcast(NodeId producer, String body) {
        for (BroadcastListener listener : broadcastListeners) {
            try {
                listener.onMsgBroadcasted(producer, body);
            } catch (Exception e) {
                LOGGER.log(Level.WARNING, "Broadcast listener failed", e);
            }
        }
    }

    private void failAllPending(String reason) {
        if (pending.isEmpty()) {
            return;
        }
        IllegalStateException ex = new IllegalStateException(reason);
        List<PendingOperation> toFail = new ArrayList<>(pending.values());
        for (PendingOperation op : toFail) {
            failOperation(op, ex);
        }
    }

    private static final class PendingOperation {
        private final UUID operationId;
        private final String topic;
        private final Object payload;
        /**
         * Payload used for the leader's own local apply. Defaults to {@link #payload}
         * (the wire payload). When a caller provides a distinct value — e.g. a
         * {@code DistributedMap} in leader-local by-reference mode passing the live
         * command object — the leader applies that instance locally while still
         * shipping {@link #payload} (the serialized form) to followers and the resend
         * log. See {@link ReplicationManager#replicate(String, Object, Object, Integer)}.
         */
        private final Object localApplyPayload;
        private final long epoch;
        private final int originalQuorum;
        private volatile int quorum;
        private volatile long sequence;
        /** 8.16.0: the sequence is assigned and the op-log holds the operation; set under the emission lock. */
        private volatile boolean emitted;
        private final Set<NodeId> acknowledgements = ConcurrentHashMap.newKeySet();
        private final CompletableFuture<ReplicationResult> future;
        private volatile OperationStatus status = OperationStatus.PENDING;
        private final Instant createdAt = Instant.now();
        private final java.util.concurrent.atomic.AtomicBoolean localApplied = new java.util.concurrent.atomic.AtomicBoolean(
                false);
        private final java.util.concurrent.atomic.AtomicBoolean commitStarted = new java.util.concurrent.atomic.AtomicBoolean(
                false);

        private PendingOperation(UUID operationId, String topic, Object payload, Object localApplyPayload,
                long epoch, int quorum, CompletableFuture<ReplicationResult> future) {
            this.operationId = operationId;
            this.topic = topic;
            this.payload = payload;
            this.localApplyPayload = localApplyPayload;
            this.epoch = epoch;
            this.originalQuorum = quorum;
            this.quorum = quorum;
            this.future = future;
        }

        /**
         * Updates the quorum to a new value, typically when peers disconnect.
         * The new quorum cannot exceed the original quorum and must be at least 1.
         */
        void updateQuorum(int newQuorum) {
            this.quorum = Math.max(1, Math.min(newQuorum, originalQuorum));
        }

        void ack(NodeId nodeId) {
            acknowledgements.add(nodeId);
        }

        int ackCount() {
            return acknowledgements.size();
        }

        Set<NodeId> acknowledgementsSnapshot() {
            return Set.copyOf(acknowledgements);
        }

        boolean isAcked(NodeId nodeId) {
            return acknowledgements.contains(nodeId);
        }

        boolean isLocallyApplied() {
            return localApplied.get();
        }

        void markEmitted() {
            emitted = true;
        }

        boolean isEmitted() {
            return emitted;
        }

        boolean isCommitted() {
            return status == OperationStatus.COMMITTED;
        }

        boolean isDone() {
            return future.isDone();
        }

        boolean markCommitStarted() {
            return commitStarted.compareAndSet(false, true);
        }

        void markLocalApplied() {
            localApplied.set(true);
        }

        void complete(OperationStatus status) {
            if (isCommitted()) {
                return;
            }
            this.status = status;
            future.complete(new ReplicationResult(operationId, status));
        }

        void fail(Throwable error) {
            if (future.isDone()) {
                return;
            }
            this.status = OperationStatus.REJECTED;
            future.completeExceptionally(error);
        }

        boolean isExpired(Instant now, Duration timeout) {
            return createdAt.plus(timeout).isBefore(now);
        }

        CompletableFuture<ReplicationResult> future() {
            return future;
        }
    }

    private long nextSequenceForTopic(String topic) {
        java.util.concurrent.atomic.AtomicLong counter = sequenceByTopic.computeIfAbsent(topic,
                key -> new java.util.concurrent.atomic.AtomicLong(0));
        long baseline = nextExpectedSequenceByTopic.getOrDefault(topic, 1L) - 1;
        counter.updateAndGet(current -> Math.max(current, baseline));
        return counter.incrementAndGet();
    }

    /**
     * Leader-side commit: advances the durable apply frontier and the RELAY_STREAM pull cursor of the
     * topic to the committed sequence (issue #178). A leader applies everything it produces, so its
     * frontier is {@code produced}; keeping {@code nextExpected}/cursor in step means (a) the
     * frontier vector has one definition for both roles, and (b) a LIVE demotion (step-down, reclaim,
     * preferred leader) resumes the stream at the new leader's next sequence instead of re-pulling —
     * and RE-APPLYING — the node's own produced tail from a stale cursor (a queue OFFER is not
     * idempotent: that replay duplicated items).
     */
    private void advanceLeaderFrontier(String topic, long sequence) {
        if (sequence <= 0L || topic == null) {
            return;
        }
        nextExpectedSequenceByTopic.merge(topic, sequence + 1L, Math::max);
        if (isStreamMode()) {
            relayStreamCursor(topic).accumulateAndGet(sequence, Math::max);
        }
        sequenceStateDirty = true;
    }

    /**
     * Evicts the oldest entries from the {@code applied} dedup set when it exceeds
     * {@link ReplicationConfig#appliedSetMaxSize()}.
     *
     * <p>
     * Must be called while {@link #sequenceBufferLock} is held.
     */
    private void trimApplied() {
        int maxSize = config.appliedSetMaxSize();
        while (applied.size() > maxSize) {
            Iterator<UUID> it = applied.iterator();
            if (it.hasNext()) {
                it.next();
                it.remove();
            } else {
                break;
            }
        }
    }

    /**
     * Removes committed entries from the operation audit log ({@code log}) when
     * its size exceeds {@link ReplicationConfig#operationLogMaxSize()}.
     * Scheduled periodically by the timeout scheduler.
     */
    private void trimLog() {
        try {
            trimOperationAuditLog();
            trimReplicationLogByTime();
        } catch (Throwable t) {
            LOGGER.log(Level.WARNING, "Unexpected error during trimLog", t);
        }
    }

    private void trimOperationAuditLog() {
        int maxSize = config.operationLogMaxSize();
        if (log.size() <= maxSize) {
            return;
        }
        // Remove only COMMITTED entries — PENDING entries must not be evicted
        log.entrySet().removeIf(e -> e.getValue().status() == OperationStatus.COMMITTED
                && log.size() > maxSize);
        LOGGER.fine(() -> "Operation log trimmed to " + log.size() + " entries");
    }

    /**
     * Sweeps every per-topic resend log for entries past the temporal retention window. This is the
     * eviction path for IDLE topics (no new commits to trigger the opportunistic eviction in
     * {@link #indexReplicationPayload}); without it a topic that stopped writing would never release
     * its backlog within the configured window. No-op when temporal retention is disabled.
     */
    private void trimReplicationLogByTime() {
        if (config.replicationLogRetentionTime().toMillis() <= 0) {
            return;
        }
        for (java.util.NavigableMap<Long, TimedPayload> topicLog : replicationLogBySequence.values()) {
            evictExpiredFromTopicLog(topicLog);
        }
    }

    /**
     * Label of the snapshot served for a {@code SYNC_REQUEST}: the sequence up to which the content
     * captured right after is guaranteed complete. The receiver SETs frontier, counter and cursor to this
     * value ({@link #completeSnapshotCutover}).
     *
     * <p>On the leader it follows the same rule as the advertised high watermark ({@link
     * #currentLeaderTopicSequence}): {@code max(produced, nextExpected - 1)}. Up to 8.10.0 the leader used
     * the raw production counter, which only advances when it PRODUCES on the topic. A freshly promoted
     * leader that applied {@code N} operations as a follower, without producing in this term yet, labeled
     * the snapshot with the counter of an old term, below {@code N}. The installer (a D11 handback
     * candidate, a node bootstrapping after an unclean restart, the loser of a dual-leader) dropped to
     * that value and, once leading, produced from it, while followers outside the exchange stayed on the
     * previous numbering and discarded the new operations as duplicates.
     *
     * <p>The label must be a safe LOWER bound of the content captured right after it (chunk 0): every
     * operation up to it already applied locally. On a follower serving a sync that is its applied
     * frontier (sequential apply). On the leader the local apply is asynchronous, so the value above is
     * further capped right below the oldest operation still pending local apply (8.10.1). Operations
     * applied between the label and the capture are in the snapshot too and are replayed by the stream in
     * order; map operations replayed in sequence converge to the same state.
     */
    private long getSyncSequenceForTopic(String topic) {
        if (coordinator.isLeader()) {
            // 8.10.1: under the topic's emission lock no sequence is being assigned or rolled back, so
            // every sequence up to the produced counter belongs to an operation that is either already
            // applied locally or still pending; the label stops right below the oldest pending one. With
            // the leader's ASYNCHRONOUS local apply the produced counter (and even nextExpected, advanced
            // by out-of-order completions) may run ahead of the content: labeling the snapshot with it
            // made the installer skip an operation its snapshot did not contain.
            ReentrantLock emissionLock = leaderEmissionLock(topic);
            emissionLock.lock();
            try {
                long label = Math.max(0L, currentLeaderTopicSequence(topic));
                for (PendingOperation operation : pending.values()) {
                    long sequence = operation.sequence;
                    if (sequence > 0L && topic.equals(operation.topic) && !operation.isLocallyApplied()) {
                        label = Math.min(label, sequence - 1L);
                    }
                }
                // An apply still running for an operation that already timed out (and left `pending`).
                java.util.NavigableSet<Long> inFlight = localAppliesInFlightByTopic.get(topic);
                if (inFlight != null) {
                    Long oldest = inFlight.ceiling(Long.MIN_VALUE);
                    if (oldest != null) {
                        label = Math.min(label, oldest - 1L);
                    }
                }
                return Math.max(0L, label);
            } finally {
                emissionLock.unlock();
            }
        }
        acquireSequenceLock();
        try {
            long next = nextExpectedSequenceByTopic.getOrDefault(topic, 1L);
            return Math.max(0L, next - 1L);
        } finally {
            sequenceBufferLock.unlock();
        }
    }

    /**
     * Loads the last saved sequence state from disk.
     */
    private void loadSequenceState() {
        if (!Files.exists(sequenceStatePath)) {
            LOGGER.info(() -> "No saved sequence state found, starting from sequence 1");
            return;
        }

        try (java.io.ObjectInputStream ois = new java.io.ObjectInputStream(
                Files.newInputStream(sequenceStatePath))) {
            @SuppressWarnings("unchecked")
            Map<String, Long> loaded = (Map<String, Long>) ois.readObject();
            loaded.forEach((topic, nextExpected) -> {
                if (!isSyntheticSequenceStateKey(topic)) {
                    nextExpectedSequenceByTopic.put(topic, nextExpected);
                }
            });

            // Load globalSequence (stored as "_global" key for compatibility)
            Long savedGlobal = loaded.get("_global");
            if (savedGlobal != null) {
                globalSequence.set(savedGlobal);
            }

            // Load per-topic sequences (keys starting with "_topic:")
            loaded.entrySet().stream()
                    .filter(e -> e.getKey().startsWith("_topic:"))
                    .forEach(e -> {
                        String topic = e.getKey().substring(7); // Remove "_topic:" prefix
                        sequenceByTopic.computeIfAbsent(topic,
                                k -> new java.util.concurrent.atomic.AtomicLong(0))
                                .set(e.getValue());
                    });

            LOGGER.info(() -> "Loaded sequence state: global=" + globalSequence.get() +
                    ", topics=" + sequenceByTopic.keySet());
        } catch (Exception e) {
            LOGGER.log(Level.WARNING, "Failed to load sequence state, starting from 1", e);
        }
    }

    private static boolean isSyntheticSequenceStateKey(String key) {
        return "_global".equals(key) || key.startsWith("_topic:");
    }

    /**
     * Scheduled flush of the coalesced sequence state. Runs OFF the replication lock; reads only
     * thread-safe concurrent structures. Clears the dirty flag before writing so a concurrent
     * dirty-mark during the write re-arms it for the next flush (no lost update).
     */
    private boolean flushSequenceStateIfDirty() {
        // 8.16.0: the flag is read under the lock too. Another flush clears it before its image is on disk, and stop()
        // would take that for "saved" and declare the shutdown clean over the old file.
        sequenceStateFileLock.lock();
        try {
            if (!sequenceStateDirty) {
                return true;
            }
            sequenceStateDirty = false;
            boolean saved = saveSequenceState();
            if (!saved) {
                sequenceStateDirty = true; // re-arm so the next periodic flush retries
            }
            return saved;
        } finally {
            sequenceStateFileLock.unlock();
        }
    }

    /**
     * Saves the current sequence state to disk.
     * Saves:
     * - nextExpectedSequenceByTopic (for followers)
     * - globalSequence (for leader, stored as "_global" key)
     * - sequenceByTopic (for leader, stored as "_topic:{topic}" keys)
     */
    private boolean saveSequenceState() {
        if (sequenceStatePath == null) {
            return true; // Test mode, no persistence
        }
        // 8.16.0: one writer at a time, state read inside. The periodic flush and the save of a cutover share the
        // temporary file, and the older image must not be the last one written.
        sequenceStateFileLock.lock();
        try {
            Files.createDirectories(sequenceStatePath.getParent());
            Map<String, Long> toSave = new HashMap<>(nextExpectedSequenceByTopic);

            // Add global sequence
            toSave.put("_global", globalSequence.get());

            // Add per-topic sequences
            // 8.10.1 (audit): the counter is persisted raw on purpose — it is the "produced" value D9 uses on
            // restart to only RAISE the frontier (seedAppliedSequenceFromFrontier), never to lower it. On a
            // follower it stays at the last term it produced in; no reader treats it as a frontier without the max
            // with nextExpected, and promotion normalizes it.
            sequenceByTopic.forEach((topic, seq) -> toSave.put("_topic:" + topic, seq.get()));

            // Write-to-temp + atomic move (issue tems#9, D7/F3): the periodic flush (1s scheduler) and
            // the final flush in stop() may race on this path, and a crash mid-write must never leave a
            // torn sequence-state behind a clean-shutdown marker.
            Path tmp = sequenceStatePath.resolveSibling(sequenceStatePath.getFileName() + ".tmp");
            try (java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(
                    Files.newOutputStream(tmp))) {
                oos.writeObject(toSave);
            }
            try {
                Files.move(tmp, sequenceStatePath, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                Files.move(tmp, sequenceStatePath, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }
            return true;
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Failed to save sequence state", e);
            return false;
        } finally {
            sequenceStateFileLock.unlock();
        }
    }
}
