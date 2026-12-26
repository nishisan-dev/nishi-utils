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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Per topic, the writes this node produced as leader and which of them each follower confirmed to hold (8.16.0). Tells
 * the most that an installed copy may erase. Diagnostic and memory only: no decision reads it, nothing goes to disk or
 * to the wire, and a restart empties it.
 *
 * <p>Comparing frontiers does not work: another leader may have reused the sequences, so a copy above the local
 * position can still lack these writes. The confirmation used here is the follower's own stream request, received while
 * this node leads: asking for {@code n + 1} after being served up to {@code n} in the same term says it holds what it
 * was served, since a follower advances its cursor only after appending each entry to its relay, one request at a time.
 * It exists in every configuration, unlike {@code FOLLOWER_PROGRESS} (only sent with the quiesce options on) and the
 * heartbeat frontier (which may already be another leader's numbering). What was not confirmed counts as at risk, even
 * if the follower got it from another node; that excess has no fixed limit.
 *
 * <p>The bound can fall <b>below</b> the real loss when the follower no longer holds what it confirmed: its host lost
 * relay entries not yet synced to disk, the relay TTL discarded them before they were applied, or it installed the copy
 * of another leader in between. A follower that comes back asking for an older sequence while this node still leads has
 * its confirmation cut back. The request carries no lineage: a follower that advanced under another leader and comes
 * back with the same cursor is told apart only when this node saw it disconnect, reconnect or claim leadership.
 */
final class OwnWriteLedger {

    /** Bound per topic and per follower; one range per leadership term or per interruption of the stream. */
    private static final int MAX_RANGES = 256;

    private static final long UNKNOWN = -1L;

    private final Map<String, TopicLedger> byTopic = new ConcurrentHashMap<>();

    /** This node appended the sequence to its op-log as leader. */
    void produced(String topic, long sequence) {
        TopicLedger ledger = ledgerOf(topic);
        ledger.lock.lock();
        try {
            ledger.own.add(sequence, sequence);
            ledger.own.joinOldestBeyond(MAX_RANGES);
        } finally {
            ledger.lock.unlock();
        }
    }

    /** This node is about to send the op-log entries {@code first..last} to the follower. */
    void batchServed(NodeId follower, String topic, long first, long last) {
        TopicLedger ledger = ledgerOf(topic);
        ledger.lock.lock();
        try {
            Delivery delivery = ledger.deliveryTo(follower);
            delivery.served.add(first, last);
            delivery.served.dropOldestBeyond(MAX_RANGES);
        } finally {
            ledger.lock.unlock();
        }
    }

    /** This node is about to send the last chunk of a snapshot labeled {@code label} to the follower. */
    void snapshotServed(NodeId follower, String topic, long label) {
        TopicLedger ledger = ledgerOf(topic);
        ledger.lock.lock();
        try {
            ledger.deliveryTo(follower).snapshotLabel = label;
        } finally {
            ledger.lock.unlock();
        }
    }

    /** This node was elected: an answer pending from an earlier term proves nothing about what the follower holds. */
    void termStarted() {
        for (TopicLedger ledger : byTopic.values()) {
            ledger.lock.lock();
            try {
                ledger.deliveries.values().forEach(Delivery::forgetPending);
            } finally {
                ledger.lock.unlock();
            }
        }
    }

    /**
     * The follower disconnected, reconnected or claims to lead: it may have advanced under another leader meanwhile, so
     * its next request does not confirm what it had been served. Counts too much at worst.
     */
    void followerInterrupted(NodeId follower) {
        for (TopicLedger ledger : byTopic.values()) {
            ledger.lock.lock();
            try {
                Delivery delivery = ledger.deliveries.get(follower);
                if (delivery != null) {
                    delivery.forgetPending();
                }
            } finally {
                ledger.lock.unlock();
            }
        }
    }

    /**
     * This leader was asked for {@code from} onwards: the follower holds what it had been served below that, and
     * nothing from there on.
     */
    void fetchReceived(NodeId follower, String topic, long from) {
        TopicLedger ledger = byTopic.get(topic);
        if (ledger == null) {
            return;
        }
        ledger.lock.lock();
        try {
            Delivery delivery = ledger.deliveries.get(follower);
            if (delivery == null) {
                return;
            }
            // Not forgotten: the divergence check of a follower asks again for an entry it already holds, and the
            // next request of its stream confirms the rest.
            delivery.served.addAll(delivery.held.takeFrom(from));
            if (delivery.snapshotLabel > 0L && from == delivery.snapshotLabel + 1L) {
                delivery.held.add(1L, delivery.snapshotLabel);
                delivery.snapshotLabel = 0L;
            }
            // A cursor beyond what was served comes from another lineage and proves nothing.
            long first = delivery.served.firstOfRangeWith(from - 1L);
            if (first > 0L) {
                delivery.held.add(first, from - 1L);
                delivery.held.dropOldestBeyond(MAX_RANGES);
                delivery.served.remove(1L, from - 1L);
            }
        } finally {
            ledger.lock.unlock();
        }
    }

    /**
     * A copy served by {@code source} replaced the topic: returns the own writes the source never confirmed and
     * forgets the topic, whose numbering now belongs to another lineage. Reported once, therefore.
     */
    AtRisk replacedBySnapshotOf(NodeId source, String topic) {
        SequenceRanges sequences = new SequenceRanges();
        TopicLedger ledger = byTopic.remove(topic);
        if (ledger == null) {
            return new AtRisk(sequences, UNKNOWN);
        }
        ledger.lock.lock();
        try {
            sequences.addAll(ledger.own); // a copy: a late write may still hold this ledger
            Delivery delivery = ledger.deliveries.get(source);
            if (delivery == null || delivery.held.isEmpty()) {
                return new AtRisk(sequences, UNKNOWN);
            }
            sequences.removeAll(delivery.held);
            return new AtRisk(sequences, delivery.held.last());
        } finally {
            ledger.lock.unlock();
        }
    }

    /**
     * The new leader installed this node's own copy of the topic, taken at {@code watermark}: the own writes up to
     * there are in its lineage. One numbered above it (admitted before the freeze, emitted after) is not, and stays at
     * risk. The numbering restarts at the watermark, so what a follower confirmed above it no longer says anything.
     */
    void handedOver(String topic, long watermark) {
        TopicLedger ledger = byTopic.get(topic);
        if (ledger == null) {
            return;
        }
        ledger.lock.lock();
        try {
            ledger.own.remove(0L, watermark);
            for (Delivery delivery : ledger.deliveries.values()) {
                delivery.held.remove(watermark + 1L, Long.MAX_VALUE - 1L);
                delivery.forgetPending();
            }
        } finally {
            ledger.lock.unlock();
        }
    }

    private TopicLedger ledgerOf(String topic) {
        TopicLedger ledger = byTopic.get(topic);
        return ledger != null ? ledger : byTopic.computeIfAbsent(topic, ignored -> new TopicLedger());
    }

    /**
     * @param sequences          own writes the source never confirmed to hold
     * @param sourceReportedUpTo highest sequence the source confirmed, or negative when it confirmed none; the source
     *                           may lack some below it and hold others above it
     */
    record AtRisk(SequenceRanges sequences, long sourceReportedUpTo) {
    }

    /** Guarded by its own lock, a leaf: nothing is called and no I/O is done while it is held. */
    private static final class TopicLedger {
        final ReentrantLock lock = new ReentrantLock();
        final SequenceRanges own = new SequenceRanges();
        final Map<NodeId, Delivery> deliveries = new HashMap<>();

        Delivery deliveryTo(NodeId follower) {
            return deliveries.computeIfAbsent(follower, ignored -> new Delivery());
        }
    }

    private static final class Delivery {
        /** Sequences of this node's lineage the follower confirmed to hold. */
        final SequenceRanges held = new SequenceRanges();
        /** Entries served in this term and not yet acknowledged by a request past them. */
        SequenceRanges served = new SequenceRanges();
        /** Label of the last snapshot served, until the follower resumes the stream right after it. */
        long snapshotLabel;

        void forgetPending() {
            served = new SequenceRanges();
            snapshotLabel = 0L;
        }
    }
}
