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

package dev.nishisan.utils.ngrid.metrics;

import java.time.Instant;
import java.util.Map;

/**
 * Immutable operational snapshot of an NGrid node, aggregating cluster state,
 * replication health, and I/O metrics for dashboards and alerting.
 *
 * <p>
 * Designed to be captured periodically via
 * {@code NGridNode.operationalSnapshot()}
 * and consumed by {@link NGridAlertEngine} and {@link NGridDashboardReporter}.
 * </p>
 *
 * @since 2.1.0
 *
 * @param localNodeId                the local node identifier
 * @param leaderId                   the current leader identifier
 * @param leaderEpoch                the leader epoch
 * @param trackedLeaderEpoch         the tracked leader epoch
 * @param activeMembersCount         the number of active cluster members
 * @param isLeader                   whether the local node is the leader
 * @param hasValidLease              whether the leader lease is valid
 * @param trackedLeaderHighWatermark the leader high watermark as seen by this node: on a follower,
 *                                   the value tracked from the leader's heartbeats; on the leader,
 *                                   its own advertised watermark (a node never receives its own
 *                                   heartbeat, so the tracked value would be stale there)
 * @param globalSequence             the global replication sequence
 * @param lastAppliedSequence        the last applied sequence
 * @param replicationLag             how far the applied frontier trails the leader watermark;
 *                                   always {@code 0} on the leader
 * @param gapsDetected               the number of gaps detected
 * @param resendSuccessCount         the number of successful resends
 * @param snapshotFallbackCount      the number of snapshot fallbacks
 * @param averageConvergenceTimeMs   the average convergence time in ms
 * @param pendingOperationsCount     the pending operations count
 * @param reachableNodesCount        the number of reachable nodes
 * @param totalNodesCount            the total number of nodes
 * @param outboundQueueDepthByNode   pending replication messages per node in the
 *                                   outbound queue (backpressure occupancy)
 * @param outboundDroppedByNode      replication messages dropped by outbound
 *                                   backpressure per node (cumulative)
 * @param ioStats                    the I/O statistics snapshot
 * @param capturedAt                 the timestamp when the snapshot was taken
 * @param appliedByTopic             the applied frontier per replication topic (issue #178); the sum
 *                                   equals {@code lastAppliedSequence}
 * @param topicsHeldAgainstLeader    topics this node holds while its leader showed it has none of them
 *                                   (8.16.0), still only held: nothing of them is ingested from that leader. Also
 *                                   counts a topic armed by {@code acceptLeaderLineage} until its snapshot installs,
 *                                   and a topic armed to bootstrap for an untrusted reason (unclean restart, missing
 *                                   handler state, interrupted install), which keeps the node not eligible.
 *                                   Does not count a hold proven only by idle batches with frontier 0, which is
 *                                   also what a leader answers for a topic it does not serve
 * @param topicsHoldDiverged         held topics in which that leader then produced (8.16.0): the two lineages
 *                                   diverged and the operator must decide ({@code acceptLeaderLineage} or
 *                                   replacing the leader)
 * @param handbackBlocked            whether this preferred node does not ask for the affinity handback because the
 *                                   current leader's GRANT froze at 0 a topic it holds (8.16.0)
 */
public record NGridOperationalSnapshot(
                // ── Cluster ──
                String localNodeId,
                String leaderId,
                long leaderEpoch,
                long trackedLeaderEpoch,
                int activeMembersCount,
                boolean isLeader,
                boolean hasValidLease,
                long trackedLeaderHighWatermark,

                // ── Replication ──
                long globalSequence,
                long lastAppliedSequence,
                long replicationLag,
                long gapsDetected,
                long resendSuccessCount,
                long snapshotFallbackCount,
                double averageConvergenceTimeMs,
                int pendingOperationsCount,

                // ── Health ──
                int reachableNodesCount,
                int totalNodesCount,

                // ── Transport (outbound backpressure, issue #113) ──
                Map<String, Integer> outboundQueueDepthByNode,
                Map<String, Long> outboundDroppedByNode,

                // ── I/O Stats ──
                NGridStatsSnapshot ioStats,

                // ── Timestamp ──
                Instant capturedAt,

                // ── Per-topic applied frontiers (issue #178) ──
                Map<String, Long> appliedByTopic,

                // ── Topics held against the leader (8.16.0) ──
                int topicsHeldAgainstLeader,
                int topicsHoldDiverged,
                boolean handbackBlocked) {

    /** Compatibility constructor (pre-8.16.0): no topic held against the leader, handback not blocked. */
    public NGridOperationalSnapshot(String localNodeId, String leaderId, long leaderEpoch, long trackedLeaderEpoch,
            int activeMembersCount, boolean isLeader, boolean hasValidLease, long trackedLeaderHighWatermark,
            long globalSequence, long lastAppliedSequence, long replicationLag, long gapsDetected,
            long resendSuccessCount, long snapshotFallbackCount, double averageConvergenceTimeMs,
            int pendingOperationsCount, int reachableNodesCount, int totalNodesCount,
            Map<String, Integer> outboundQueueDepthByNode, Map<String, Long> outboundDroppedByNode,
            NGridStatsSnapshot ioStats, Instant capturedAt, Map<String, Long> appliedByTopic) {
        this(localNodeId, leaderId, leaderEpoch, trackedLeaderEpoch, activeMembersCount, isLeader, hasValidLease,
                trackedLeaderHighWatermark, globalSequence, lastAppliedSequence, replicationLag, gapsDetected,
                resendSuccessCount, snapshotFallbackCount, averageConvergenceTimeMs, pendingOperationsCount,
                reachableNodesCount, totalNodesCount, outboundQueueDepthByNode, outboundDroppedByNode, ioStats,
                capturedAt, appliedByTopic, 0, 0, false);
    }

    /** Compatibility constructor (pre-#178): no per-topic frontiers. */
    public NGridOperationalSnapshot(String localNodeId, String leaderId, long leaderEpoch, long trackedLeaderEpoch,
            int activeMembersCount, boolean isLeader, boolean hasValidLease, long trackedLeaderHighWatermark,
            long globalSequence, long lastAppliedSequence, long replicationLag, long gapsDetected,
            long resendSuccessCount, long snapshotFallbackCount, double averageConvergenceTimeMs,
            int pendingOperationsCount, int reachableNodesCount, int totalNodesCount,
            Map<String, Integer> outboundQueueDepthByNode, Map<String, Long> outboundDroppedByNode,
            NGridStatsSnapshot ioStats, Instant capturedAt) {
        this(localNodeId, leaderId, leaderEpoch, trackedLeaderEpoch, activeMembersCount, isLeader, hasValidLease,
                trackedLeaderHighWatermark, globalSequence, lastAppliedSequence, replicationLag, gapsDetected,
                resendSuccessCount, snapshotFallbackCount, averageConvergenceTimeMs, pendingOperationsCount,
                reachableNodesCount, totalNodesCount, outboundQueueDepthByNode, outboundDroppedByNode, ioStats,
                capturedAt, Map.of(), 0, 0, false);
    }

    public NGridOperationalSnapshot {
        appliedByTopic = appliedByTopic == null ? Map.of() : Map.copyOf(appliedByTopic);
    }
}
