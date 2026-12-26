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

import java.util.Map;
import java.util.TreeMap;

/** Set of sequences kept as disjoint inclusive ranges, adjacent ones merged. Not thread-safe. */
final class SequenceRanges {

    /** Ranges written out by {@link #toString()}; the others are only counted. */
    static final int MAX_RANGES_IN_TEXT = 10;

    private final TreeMap<Long, Long> ranges = new TreeMap<>();

    void add(long first, long last) {
        if (last < first) {
            return;
        }
        long from = first;
        long to = last;
        Map.Entry<Long, Long> before = ranges.floorEntry(from);
        if (before != null && before.getValue() >= from - 1L) {
            from = before.getKey();
            to = Math.max(to, before.getValue());
        }
        for (Map.Entry<Long, Long> next = ranges.higherEntry(from); next != null && next.getKey() <= to + 1L;
                next = ranges.higherEntry(from)) {
            to = Math.max(to, next.getValue());
            ranges.remove(next.getKey());
        }
        ranges.put(from, to);
    }

    void addAll(SequenceRanges other) {
        other.ranges.forEach(this::add);
    }

    void remove(long first, long last) {
        if (last < first) {
            return;
        }
        Map.Entry<Long, Long> range = ranges.floorEntry(first);
        if (range == null || range.getValue() < first) {
            range = ranges.higherEntry(first);
        }
        while (range != null && range.getKey() <= last) {
            long from = range.getKey();
            long to = range.getValue();
            ranges.remove(from);
            if (from < first) {
                ranges.put(from, first - 1L);
            }
            if (to > last) {
                ranges.put(last + 1L, to);
            }
            range = ranges.higherEntry(first);
        }
    }

    /** Takes out, and returns, everything from {@code first} on. */
    SequenceRanges takeFrom(long first) {
        SequenceRanges taken = new SequenceRanges();
        for (Map.Entry<Long, Long> range : ranges.entrySet()) {
            taken.add(Math.max(first, range.getKey()), range.getValue());
        }
        taken.ranges.forEach(this::remove);
        return taken;
    }

    /** First sequence of the range that contains {@code sequence}, or {@code -1} if none does. */
    long firstOfRangeWith(long sequence) {
        Map.Entry<Long, Long> range = ranges.floorEntry(sequence);
        return range != null && range.getValue() >= sequence ? range.getKey() : -1L;
    }

    void removeAll(SequenceRanges other) {
        other.ranges.forEach(this::remove);
    }

    boolean isEmpty() {
        return ranges.isEmpty();
    }

    /** Highest sequence of a non-empty set. */
    long last() {
        return ranges.lastEntry().getValue();
    }

    long count() {
        long total = 0L;
        for (Map.Entry<Long, Long> range : ranges.entrySet()) {
            total += range.getValue() - range.getKey() + 1L;
        }
        return total;
    }

    /** Bounds the memory by joining the two oldest ranges, gap included: the set can only grow. */
    void joinOldestBeyond(int maxRanges) {
        while (ranges.size() > maxRanges) {
            Map.Entry<Long, Long> oldest = ranges.pollFirstEntry();
            ranges.put(oldest.getKey(), ranges.pollFirstEntry().getValue());
        }
    }

    /** Bounds the memory by forgetting the oldest ranges: the set can only shrink. */
    void dropOldestBeyond(int maxRanges) {
        while (ranges.size() > maxRanges) {
            ranges.pollFirstEntry();
        }
    }

    /** {@code 6431..6438, 6500..6501}, oldest first. */
    @Override
    public String toString() {
        StringBuilder text = new StringBuilder();
        int shown = 0;
        for (Map.Entry<Long, Long> range : ranges.entrySet()) {
            if (shown == MAX_RANGES_IN_TEXT) {
                text.append(", +").append(ranges.size() - shown).append(" more ranges");
                break;
            }
            text.append(shown == 0 ? "" : ", ").append(range.getKey()).append("..").append(range.getValue());
            shown++;
        }
        return text.toString();
    }
}
