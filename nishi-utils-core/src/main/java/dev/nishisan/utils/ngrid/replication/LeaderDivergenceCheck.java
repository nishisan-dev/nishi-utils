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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Tells whether the last operation this follower held when it adopted a leader is the one the leader holds at the same
 * sequence (8.16.0). Two lineages may number different operations alike, and then every lag metric reads zero. Only
 * warns: nothing here moves a cursor, a frontier, the eligibility, a bootstrap or the pace of the normal stream.
 *
 * <p>Asks with a stream request of its own, for that single entry, once per topic and leader adopted. The wire has no
 * tag the leader echoes besides the topic and the first sequence, so the answer is recognized by them:
 * <ul>
 * <li>a normal request always starts one past the cursor, thus never at the sequence asked here unless the cursor moves
 * back;</li>
 * <li>the request only leaves after this leader advertised a watermark and an oldest sequence that cover the entry. It
 * can then neither look like a follower ahead of the leader nor, unless the entry is pruned meanwhile, be told to take
 * a snapshot;</li>
 * <li>requests not answered stay registered across leader changes (at most {@link #MAX_UNANSWERED} per topic), so a
 * late answer of a leader adopted again is still recognized.</li>
 * </ul>
 *
 * <p>Sees only the last sequence: a divergence older than it, followed by common operations, goes unnoticed.
 */
final class LeaderDivergenceCheck {

    private static final Logger LOGGER = Logger.getLogger(ReplicationManager.class.getName());

    static final int MAX_ATTEMPTS = 5;
    static final int MAX_UNANSWERED = 8;
    /** How long a check may stay pending before it is reported as not verified. Volatile only as a test seam. */
    static volatile long PENDING_NOTICE_MS = 60_000L;

    /** What the check needs from the follower. No method is called with the lock of this class held. */
    interface Follower {
        /** The entry this node holds at the sequence, or {@code null}. May read from disk. */
        RelayEntry localOperation(String topic, long sequence);

        /** Sends a stream request for that entry alone. */
        void requestOne(NodeId leader, String topic, long sequence);

        /** Whether the normal stream request in flight starts at the sequence and has no answer yet. */
        boolean awaitsStreamFrom(String topic, long sequence);

        /** Lets the normal stream request go out again right away. */
        void refetch(String topic);
    }

    private final NodeId localId;
    private final Follower follower;
    private final long retryNanos;
    private final AtomicLong divergences = new AtomicLong();
    private final Map<String, Check> checks = new ConcurrentHashMap<>();
    private final Map<String, Deque<Request>> unanswered = new ConcurrentHashMap<>();
    /** A leaf: no I/O, no logging and no call out of this class while it is held. */
    private final ReentrantLock lock = new ReentrantLock();

    LeaderDivergenceCheck(NodeId localId, long retryMs, Follower follower) {
        this.localId = localId;
        this.retryNanos = retryMs * 1_000_000L;
        this.follower = follower;
    }

    long divergences() {
        return divergences.get();
    }

    /** A normal request is about to go to the leader, by a follower that holds up to {@code lastSequence}. */
    void beforeFetch(String topic, NodeId leader, long lastSequence) {
        Check unverified = null;
        lock.lock();
        try {
            Check check = checks.get(topic);
            if (check == null || !check.leader.equals(leader)) {
                unverified = open(topic, leader, lastSequence);
            } else if (check.open && lastSequence < check.sequence && check.giveUp("localRewound")) {
                unverified = check;
            }
        } finally {
            lock.unlock();
        }
        if (unverified != null) {
            logUnverified(unverified);
        }
    }

    /**
     * Entries of the leader are about to be stored, by a follower that holds up to {@code lastSequence}. A batch asked
     * for in an earlier term of the same leader can arrive before the first request of this one, and would move the
     * last sequence past the one to compare. Does nothing when there is already a check with this leader.
     */
    void beforeIngest(String topic, NodeId leader, long lastSequence) {
        Check unverified = null;
        lock.lock();
        try {
            Check check = checks.get(topic);
            if (check == null || !check.leader.equals(leader)) {
                unverified = open(topic, leader, lastSequence);
            }
        } finally {
            lock.unlock();
        }
        if (unverified != null) {
            logUnverified(unverified);
        }
    }

    /** Replaces the check of the previous leader; returns it when it was still pending and has to be reported. */
    private Check open(String topic, NodeId leader, long lastSequence) {
        Check previous = checks.put(topic, new Check(topic, leader, lastSequence, lastSequence > 0L));
        return previous != null && previous.open && previous.giveUp(previous.reason) ? previous : null;
    }

    /** A copy served by {@code source} replaced the topic: what this node holds is the leader's, nothing to compare. */
    void replacedByCopyOf(String topic, NodeId source, long label) {
        lock.lock();
        try {
            checks.put(topic, new Check(topic, source, label, false));
        } finally {
            lock.unlock();
        }
    }

    /**
     * The leader changed, or this node is stopping ({@code null}): what is pending with another leader will not be
     * verified. A check already opened with the new one stays: the stream may see the new leader before this call.
     */
    void leaderChanged(NodeId newLeader) {
        List<Check> pending = new ArrayList<>();
        lock.lock();
        try {
            for (Check check : checks.values()) {
                if (check.leader.equals(newLeader)) {
                    continue;
                }
                if (check.open && check.giveUp(check.reason)) {
                    pending.add(check);
                }
                checks.remove(check.topic, check);
            }
        } finally {
            lock.unlock();
        }
        pending.forEach(this::logUnverified);
    }

    /**
     * Takes the batch when it answers a request of this check. The normal stream must not see it: a leader that pruned
     * the entry meanwhile answers "take a snapshot", which says nothing about the entries this follower still pulls.
     */
    boolean consumes(NodeId source, RelayStreamBatchPayload batch) {
        String topic = batch.topic();
        long sequence = batch.fromSequence();
        if (!unanswered.containsKey(topic) || batch.frames().size() > 1) {
            return false; // more than was asked for: the answer to a normal request
        }
        boolean awaited = follower.awaitsStreamFrom(topic, sequence);
        Check unverified = null;
        Check answered = null;
        lock.lock();
        try {
            if (awaited && !batch.frames().isEmpty() && isRegistered(topic, source, sequence)) {
                // The cursor moved back meanwhile and the stream asked for the very same entry: it is a valid answer.
                return false;
            }
            if (!unregister(topic, source, sequence)) {
                return false;
            }
            Check check = checks.get(topic);
            if (check != null && check.open && check.leader.equals(source) && check.sequence == sequence
                    && check.leaderOperation == null && !batch.leaderUnavailable()) {
                check.leaderOperation = decodeAt(batch, sequence);
                if (check.leaderOperation != null) {
                    answered = check;
                } else if (check.giveUp("leaderHasNoRecord")) {
                    unverified = check;
                }
            }
        } finally {
            lock.unlock();
        }
        if (awaited) {
            follower.refetch(topic); // cannot tell whose answer it was: ask again instead of waiting for the timeout
        }
        if (unverified != null) {
            logUnverified(unverified);
        }
        if (answered != null) {
            compare(answered);
        }
        return true;
    }

    /** A normal batch was handled: its watermarks say whether the leader can answer for the entry. */
    void observed(NodeId source, RelayStreamBatchPayload batch) {
        Check check = checks.get(batch.topic());
        if (check == null || !check.open || !check.leader.equals(source) || batch.leaderUnavailable()) {
            return;
        }
        boolean ask = false;
        boolean compare = false;
        boolean unverified = false;
        lock.lock();
        try {
            if (!isCurrent(check)) {
                return;
            }
            long now = System.nanoTime();
            if (check.leaderOperation != null) {
                compare = true;
            } else if (batch.leaderHighWatermark() < 0L) {
                check.reason = "leaderDraining";
            } else if (batch.leaderHighWatermark() < check.sequence) {
                check.reason = "leaderBehind";
            } else if (batch.oldestSequence() <= 0L || batch.oldestSequence() > check.sequence) {
                unverified = check.giveUp("leaderPruned");
            } else if (check.attempts == 0 || now - check.askedAt >= retryNanos) {
                check.reason = "noAnswer";
                if (check.attempts == MAX_ATTEMPTS) {
                    unverified = check.giveUp("noAnswer");
                } else {
                    check.attempts++;
                    check.askedAt = now;
                    register(check);
                    ask = true;
                }
            }
        } finally {
            lock.unlock();
        }
        if (ask) {
            follower.requestOne(check.leader, check.topic, check.sequence);
        }
        if (compare) {
            compare(check);
        }
        if (unverified) {
            logUnverified(check);
        }
        noticeIfPendingForLong(check);
    }

    private void compare(Check check) {
        RelayEntry local = null;
        try {
            local = follower.localOperation(check.topic, check.sequence);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Cannot read the local entry " + check.sequence + " of topic " + check.topic, e);
        }
        lock.lock();
        try {
            if (!isCurrent(check)) {
                return; // a copy replaced the topic, or the leader changed, while the entry was being read
            }
            if (local == null) {
                check.reason = "noLocalRecord"; // not applied yet, or gone: never a difference
                return;
            }
            check.open = false;
        } finally {
            lock.unlock();
        }
        if (local.operationId().equals(check.leaderOperation.operationId())) {
            return;
        }
        divergences.incrementAndGet();
        long localEpoch = local.epoch();
        UUID localOperation = local.operationId();
        LOGGER.warning(() -> "NGRID_LEADER_DIVERGENCE node=" + localId + " leader=" + check.leader + " topic="
                + check.topic + " seq=" + check.sequence + " localEpoch=" + localEpoch + " leaderEpoch="
                + check.leaderOperation.epoch() + " localOperationId=" + localOperation + " leaderOperationId="
                + check.leaderOperation.operationId() + " (the last operation this node held is not the one the leader"
                + " holds at that sequence, so their contents differ. This check only warns: it changes nothing here)");
    }

    /** Waiting for the leader to get there has no limit, but is not silent; anything else gives up here. */
    private void noticeIfPendingForLong(Check check) {
        lock.lock();
        try {
            if (!isCurrent(check) || check.noticed
                    || System.nanoTime() - check.startedAt < PENDING_NOTICE_MS * 1_000_000L) {
                return;
            }
            check.noticed = true;
            check.open = "leaderBehind".equals(check.reason) || "leaderDraining".equals(check.reason);
        } finally {
            lock.unlock();
        }
        logUnverified(check);
    }

    private void logUnverified(Check check) {
        LOGGER.info(() -> "NGRID_LEADER_DIVERGENCE_UNVERIFIED node=" + localId + " leader=" + check.leader + " topic="
                + check.topic + " seq=" + check.sequence + " reason=" + check.reason
                + ": the last operation of this node was not compared with the leader's; they may or may not differ");
    }

    private boolean isCurrent(Check check) {
        return check.open && checks.get(check.topic) == check;
    }

    private void register(Check check) {
        Deque<Request> requests = unanswered.computeIfAbsent(check.topic, ignored -> new ArrayDeque<>());
        if (requests.size() == MAX_UNANSWERED) {
            requests.removeFirst();
        }
        requests.addLast(new Request(check.leader, check.sequence));
    }

    private boolean isRegistered(String topic, NodeId leader, long sequence) {
        Deque<Request> requests = unanswered.get(topic);
        return requests != null && requests.contains(new Request(leader, sequence));
    }

    private boolean unregister(String topic, NodeId leader, long sequence) {
        Deque<Request> requests = unanswered.get(topic);
        if (requests == null || !requests.removeFirstOccurrence(new Request(leader, sequence))) {
            return false;
        }
        if (requests.isEmpty()) {
            unanswered.remove(topic);
        }
        return true;
    }

    private static RelayEntry decodeAt(RelayStreamBatchPayload batch, long sequence) {
        if (batch.frames().isEmpty()) {
            return null;
        }
        try {
            RelayEntry entry = RelayEntryCodec.decode(batch.frames().get(0));
            return entry.sequence() == sequence ? entry : null;
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Cannot decode the entry of the leader at " + sequence, e);
            return null;
        }
    }

    private record Request(NodeId leader, long sequence) {
    }

    /** One topic under one leader. Guarded by {@link #lock}; {@code open} is also read without it, as a hint. */
    private static final class Check {
        final String topic;
        final NodeId leader;
        final long sequence;
        final long startedAt = System.nanoTime();
        volatile boolean open;
        volatile String reason = "notAsked";
        volatile RelayEntry leaderOperation;
        boolean noticed;
        int attempts;
        long askedAt;

        Check(String topic, NodeId leader, long sequence, boolean open) {
            this.topic = topic;
            this.leader = leader;
            this.sequence = sequence;
            this.open = open;
        }

        /** Closes without a verdict; tells whether it still has to be reported, which happens once per check. */
        boolean giveUp(String why) {
            boolean first = !noticed;
            open = false;
            noticed = true;
            reason = why;
            return first;
        }
    }
}
