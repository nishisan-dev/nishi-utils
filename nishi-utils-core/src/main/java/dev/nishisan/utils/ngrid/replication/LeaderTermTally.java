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

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Operations this node appended to its durable op-log during one leadership term, per topic (8.16.0). Diagnostic
 * only: no election, replication or ordering decision reads it.
 *
 * <p>The number is exact for "appended to the op-log in the term", which is only an <b>upper bound</b> of what a
 * dual-leader yield destroys: an operation counts before it is confirmed to the caller, and one that the rival had
 * already pulled before the dual window is counted too.
 */
final class LeaderTermTally {

    /** Topics detailed in one log line; the others only enter the total. */
    static final int MAX_TOPICS_IN_LINE = 10;

    private final Map<String, TopicTally> byTopic = new ConcurrentHashMap<>();

    /**
     * Records one appended operation. Called under the topic's emission lock (one writer per topic) and
     * <b>before</b> the operation is confirmed, so the count is never below the confirmations already delivered.
     */
    void record(String topic, long sequence) {
        TopicTally tally = byTopic.get(topic);
        if (tally == null) {
            tally = byTopic.computeIfAbsent(topic, ignored -> new TopicTally());
        }
        tally.add(sequence);
    }

    /** Lock-free snapshot, largest count first. */
    List<TopicTail> tails() {
        return byTopic.entrySet().stream()
                .map(entry -> entry.getValue().toTail(entry.getKey()))
                .filter(tail -> tail.operations() > 0L)
                .sorted(Comparator.comparingLong(TopicTail::operations).reversed()
                        .thenComparing(TopicTail::topic))
                .toList();
    }

    static long totalOperations(List<TopicTail> tails) {
        return tails.stream().mapToLong(TopicTail::operations).sum();
    }

    /**
     * Formats the count and the per-topic ranges: {@code discarded=0} when the term produced nothing, otherwise
     * {@code discarded<=N}, so an upper bound never reads as an exact figure.
     */
    static String describe(List<TopicTail> tails) {
        if (tails.isEmpty()) {
            return "discarded=0 topics=0 []: this node produced nothing in the term it ceded";
        }
        StringBuilder text = new StringBuilder("discarded<=").append(totalOperations(tails))
                .append(" topics=").append(tails.size()).append(" [");
        int shown = Math.min(tails.size(), MAX_TOPICS_IN_LINE);
        for (int i = 0; i < shown; i++) {
            TopicTail tail = tails.get(i);
            text.append(i == 0 ? "" : ", ").append(tail.topic()).append("<=").append(tail.operations())
                    .append(" seq=").append(tail.firstSequence()).append("..").append(tail.lastSequence());
        }
        if (tails.size() > shown) {
            text.append(", +").append(tails.size() - shown).append(" more topics");
        }
        return text.append("]: at most ").append(totalOperations(tails)).append(" locally confirmed writes MAY be")
                .append(" discarded (upper bound, not a count; the actual number may be zero, since the rival may")
                .append(" already hold them)").toString();
    }

    /** What the term appended to one topic. */
    record TopicTail(String topic, long operations, long firstSequence, long lastSequence) {
    }

    /** Single writer (the topic's emission lock), lock-free readers. */
    private static final class TopicTally {
        private volatile long operations;
        private volatile long firstSequence = Long.MAX_VALUE;
        private volatile long lastSequence;

        void add(long sequence) {
            firstSequence = Math.min(firstSequence, sequence);
            lastSequence = Math.max(lastSequence, sequence);
            operations++; // last: a reader that sees the count also sees a range that covers it
        }

        TopicTail toTail(String topic) {
            long count = operations; // first: see add
            return new TopicTail(topic, count, firstSequence, lastSequence);
        }
    }
}
