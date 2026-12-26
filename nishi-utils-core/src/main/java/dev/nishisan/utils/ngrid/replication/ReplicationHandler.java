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

import java.util.UUID;

/**
 * Callback invoked to apply a replicated operation locally or manage state
 * snapshots.
 */
public interface ReplicationHandler {
    /**
     * Whether this handler restored its state on startup, so a saved replication frontier can be
     * reused after a clean shutdown. Volatile handlers and durable handlers with no recovery files
     * must return {@code false}; they need a peer snapshot when the manager restores prior progress.
     * The default preserves the durable-state contract of existing handlers.
     *
     * @return whether the handler restored its local state
     */
    default boolean hasRestoredState() {
        return true;
    }

    /**
     * Applies a single replicated operation.
     *
     * <p>The operations of one topic are applied one at a time, in sequence order. On the leader, this method may start
     * another write, which is accepted and applied in its turn, but since 8.16.0 it must not wait, directly or
     * indirectly, for the result of a write of the same topic: that write is applied only after this method returns.
     * Waiting on the calling thread for the future that {@link ReplicationManager#replicate(String, Object)} returned
     * fails at once with an {@link IllegalStateException}. So does {@code get(timeout, unit)}, however short the
     * timeout: it does not wait for it to end with a {@link java.util.concurrent.TimeoutException}. Waiting for a write
     * of another topic is allowed, as long as the topics do not end up waiting for each other. A wait through another
     * thread, through {@link java.util.concurrent.CompletableFuture#allOf}, {@code anyOf} of two or more futures or
     * {@code minimalCompletionStage()}, and a cycle between topics, are not detected: they hold the topic until the
     * operation times out, and an apply that takes too long is logged as {@code NGRID_APPLY_LANE_STALLED
     * reason=slow-apply}.
     *
     * <p>What this method throws on the leader fails the operation for whoever wrote it, but not for the followers: the
     * op-log has the operation and they apply it. The leader is left without it, and logs {@code
     * NGRID_LEADER_APPLY_FAILED} with the topic and the sequence. A storage failure (an {@link java.io.IOException},
     * wrapped or not) is the exception: the leader repeats the operation until it goes through, so this method may run
     * more than once for it. A repeated attempt may write to its own topic, unless an earlier one already did: then the
     * write is refused. An attempt that already wrote to another topic is not repeated, since each attempt would write
     * there again: the operation fails on the leader. The leader only sees the writes this method makes on the calling
     * thread; those made by another thread are repeated with it.
     *
     * @param operationId the operation identifier
     * @param payload     the operation payload
     * @throws Exception if the operation cannot be applied
     */
    void apply(UUID operationId, Object payload) throws Exception;

    /**
     * Encodes a live operation payload (as delivered to {@link #apply}) into the durable
     * bytes persisted in a follower's relay-log (#124). The default treats the payload as
     * the wire form — already a {@code byte[]} — and returns it unchanged, which is correct
     * for handlers whose replicated data is byte-encoded (e.g. the map). Handlers whose data
     * is a live typed command (e.g. the queue) override this to serialize it with type
     * fidelity.
     *
     * @param payload the operation payload as passed to {@link #apply}
     * @return the encoded payload bytes (never {@code null})
     */
    default byte[] encodePayload(Object payload) {
        if (payload instanceof byte[] bytes) {
            return bytes;
        }
        throw new IllegalArgumentException(
                "Default encodePayload expects a byte[] wire payload but got "
                        + (payload == null ? "null" : payload.getClass().getName())
                        + "; override encodePayload for typed commands");
    }

    /**
     * Decodes the durable relay bytes produced by {@link #encodePayload(Object)} back into
     * the payload object handed to {@link #apply}. The default returns the bytes unchanged
     * (the wire form that {@link #apply} decodes itself). Handlers that override
     * {@link #encodePayload} override this symmetrically.
     *
     * @param payloadBytes the encoded payload bytes
     * @return the payload object to pass to {@link #apply}
     */
    default Object decodePayload(byte[] payloadBytes) {
        return payloadBytes;
    }

    /**
     * Returns a snapshot chunk.
     * 
     * @param chunkIndex Index of the chunk requested.
     * @return A SnapshotChunk or null if no handler.
     */
    default SnapshotChunk getSnapshotChunk(int chunkIndex) {
        Object data = (chunkIndex == 0) ? getSnapshot() : null;
        return (data != null) ? new SnapshotChunk(data, false) : null;
    }

    /**
     * Returns a chunk of the snapshot served to one sync session (8.10.1). The serving
     * {@link ReplicationManager} passes a session identifier stable across the chunks of one transfer
     * (requester and topic) and calls {@link #releaseSnapshotSession(String)} once the transfer ends.
     * Handlers whose state can change between two chunks must capture a consistent view on chunk
     * {@code 0} and slice THAT view in the following chunks: re-reading live state per chunk and slicing
     * it by position shifts the positions under concurrent writes (removals, rehashing) and silently
     * skips entries that existed during the whole transfer. The default delegates to
     * {@link #getSnapshotChunk(int)}.
     *
     * @param sessionId  identifier of the sync session (stable across its chunks)
     * @param chunkIndex index of the chunk requested
     * @return a SnapshotChunk, or {@code null} when it cannot be served (e.g. the session expired)
     */
    default SnapshotChunk getSnapshotChunk(String sessionId, int chunkIndex) {
        return getSnapshotChunk(chunkIndex);
    }

    /**
     * Releases the resources held for a sync session opened by
     * {@link #getSnapshotChunk(String, int)} (8.10.1). Called by the serving {@link ReplicationManager}
     * when the last chunk was served or the transfer was abandoned; handlers must also expire idle
     * sessions on their own, since a requester may vanish mid-transfer. The default is a no-op.
     *
     * @param sessionId identifier of the sync session
     */
    default void releaseSnapshotSession(String sessionId) {
        // no-op by default
    }

    /**
     * Returns a full snapshot of the current state.
     *
     * @return the snapshot, or {@code null} if unavailable
     * @deprecated Use {@link #getSnapshotChunk(int)} for better scalability.
     */
    @Deprecated
    default Object getSnapshot() {
        return null;
    }

    /**
     * Resets the local state, typically before installing a multi-chunk snapshot.
     *
     * @throws Exception if the state cannot be reset
     */
    default void resetState() throws Exception {
        // no-op by default
    }

    /**
     * Installs a full snapshot or a chunk of it.
     *
     * @param snapshot the snapshot data to install
     * @throws Exception if the snapshot cannot be installed
     */
    default void installSnapshot(Object snapshot) throws Exception {
        // no-op by default
    }

    /**
     * Invoked once after the LAST chunk of a multi-chunk snapshot has been installed
     * ({@code installSnapshot} was called for every chunk, in order). Handlers that transport a
     * single large snapshot as byte-slices (because it exceeds the transport frame limit) should
     * reassemble and decode the accumulated bytes here, then repopulate their state. Single-chunk
     * handlers can ignore this (the default is a no-op).
     *
     * @throws Exception if the assembled snapshot cannot be applied
     */
    default void onSnapshotInstalled() throws Exception {
        // no-op by default
    }

    /**
     * Internal infrastructure callback after the manager accepts the checkpoint and its session fence.
     * Not a supported application extension point.
     * @throws Exception if installation commit cannot be completed
     * @since 8.11.1
     */
    default void onSnapshotCommitted() throws Exception { }

    /**
     * Internal infrastructure callback to restore the trusted state before an abandoned installation.
     * Not a supported application extension point.
     * @return true only when the complete prior trusted state was restored safely
     * @throws Exception if the prior trusted state cannot be restored safely
     * @since 8.11.1
     */
    default boolean onSnapshotAborted() throws Exception { return false; }

    /**
     * Internal infrastructure opt-in for transactional map snapshot installation and rollback.
     * Legacy queue handlers retain their existing failover behavior and do not opt in.
     * @return true when incomplete snapshot installation must block promotion until safely restored
     * @since 8.11.1
     */
    default boolean usesTransactionalSnapshotInstallation() { return false; }

    /**
     * Internal infrastructure marker for the Sync durable diagnostic, not an application API.
     * @return true only when snapshot installation includes a persistent durability barrier
     * @since 8.11.1
     */
    default boolean hasDurableSnapshotCheckpoint() { return false; }

    record SnapshotChunk(Object data, boolean hasMore) {
    }

    /**
     * Called when the local node is promoted to leader.
     * Handlers can use this callback to perform any necessary state cleanup
     * (e.g., truncating stale persistent data) or initialization required
     * exclusively by the leader.
     *
     * @throws Exception if an error occurs during the callback
     */
    default void onBecameLeader() throws Exception {
    }
}
