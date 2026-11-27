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

package dev.nishisan.utils.oss.cluster.client;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Faixas de sequências em disco de uma rota do spill (K4). */
class SpillSequenceRangesTest {

    @Test
    void juntaSequenciasContiguasESeparaAoRemoverNoMeio() {
        NodeSpill.SequenceRanges ranges = new NodeSpill.SequenceRanges();
        for (long seq = 11; seq <= 20; seq++) {
            ranges.add(seq);
        }
        ranges.add(25);
        ranges.add(15);
        assertEquals(11L, ranges.count());
        assertRanges(ranges, new long[] {11, 20}, new long[] {25, 25});

        ranges.remove(11);
        ranges.remove(15);
        ranges.remove(30);
        assertEquals(9L, ranges.count());
        assertRanges(ranges, new long[] {12, 14}, new long[] {16, 20}, new long[] {25, 25});

        ranges.add(15);
        ranges.add(21);
        ranges.add(23);
        ranges.add(22);
        ranges.add(24);
        assertRanges(ranges, new long[] {12, 25});
        for (long seq = 12; seq <= 25; seq++) {
            ranges.remove(seq);
        }
        assertTrue(ranges.isEmpty());
        assertEquals(0L, ranges.count());
    }

    private static void assertRanges(NodeSpill.SequenceRanges ranges, long[]... expected) {
        List<long[]> actual = ranges.asList();
        assertEquals(expected.length, actual.size());
        for (int i = 0; i < expected.length; i++) {
            assertArrayEquals(expected[i], actual.get(i));
        }
    }
}
