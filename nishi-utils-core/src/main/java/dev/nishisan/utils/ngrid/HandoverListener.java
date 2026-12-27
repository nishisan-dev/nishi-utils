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

package dev.nishisan.utils.ngrid;

import dev.nishisan.utils.ngrid.common.NodeId;

/**
 * Application-facing hooks for the orchestrated automatic affinity handback (issue tems#9, D11).
 * The embedding application (e.g. Cardinal, whose authoritative state is fed by an external Kafka
 * firehose) implements this to participate in the stop-the-world choreography that the replication
 * library drives: the interim leader stops consuming and flushes its in-flight pipe so the frozen
 * snapshot is consistent, and the returning leader resumes consuming only after it has cut over.
 *
 * <p>All methods have a no-op default so backends that do not gate an external input source are
 * unaffected. Callbacks are invoked on library worker/scheduler threads — keep them prompt;
 * {@link #onHandoverPrepare()} may block (bounded) while it drains, as that blocking IS the
 * "production frozen, snapshot ready" signal back to the library.</p>
 *
 * <p><b>Known limit.</b> A handback may end with no callback at all on the interim leader: when the candidate's
 * completion message is lost and this node steps down on the candidate's heartbeat, neither
 * {@link #onDemotedAfterHandover} nor {@link #onHandoverAborted} is called. The application must therefore also react to
 * the ordinary loss of leadership ({@link LeaderElectionListener}), and not wait for one of these callbacks to leave the
 * state {@link #onHandoverPrepare()} put it in.</p>
 */
public interface HandoverListener {

    /**
     * Invoked on the INTERIM LEADER when a handback request has been accepted and production has
     * been frozen at the handover watermark. The application must stop consuming its external input
     * and drain any in-flight work so that every already-ingested item has produced its op-log delta
     * (≤ the frozen watermark). Returning from this method is the synchronous "flushed and ready"
     * signal: the library then serves the full snapshot. Throwing aborts the handback.
     */
    default void onHandoverPrepare() {
    }

    /**
     * Invoked on the (former) INTERIM LEADER once leadership has been handed to {@code newLeader}.
     * This node is now a follower; the application should ensure its external consumer stays
     * stopped (it is no longer the leader).
     *
     * <p>Not called when the candidate's completion message is lost and this node steps down on the candidate's
     * heartbeat: see the known limit in the description of this interface.
     *
     * @param newLeader the node that took over leadership via the handback
     */
    default void onDemotedAfterHandover(NodeId newLeader) {
    }

    /**
     * Invoked on the CANDIDATE once it has installed the snapshot, cut over, and asserted leadership.
     * The normal leadership-activation path (drain gate → resume) also runs; this is an explicit
     * completion signal for observability/metrics.
     */
    default void onPromotionComplete() {
    }

    /**
     * Invoked once on the INTERIM LEADER when an in-flight handback ends without the candidate taking over (timeout,
     * candidate left, flush failure), so that the application leaves the paused state, if it is in it. Leadership was
     * usually retained, and the application resumes consuming.
     *
     * <p>It does not pair up with {@link #onHandoverPrepare()}. It may come without that method having run, when the
     * handback ends before its turn, and it may come while that method is still running, on another thread. So the
     * handling must be idempotent and must not count pauses: it sets the application to "not paused", whatever the state
     * was. An {@link #onHandoverPrepare()} still running at that point must not leave the application paused when it
     * returns, as no other notice follows. This was already so up to 8.15.0, for instance when the candidate gave up.
     *
     * <p>Leadership may also have been lost to another node meanwhile; {@code reason} then says so. The application
     * still leaves the paused state, but behaves as on any other follower, as when leadership is lost outside a handback.
     *
     * @param reason a short human-readable abort reason
     */
    default void onHandoverAborted(String reason) {
    }
}
