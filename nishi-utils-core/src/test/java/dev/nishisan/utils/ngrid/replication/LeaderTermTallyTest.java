/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Texto e soma da contagem de operações de um mandato, por tópico. */
class LeaderTermTallyTest {

    @Test
    void mandatoSemOperacaoDizZeroExato() {
        assertEquals("discarded=0 topics=0 []: this node produced nothing in the term it ceded",
                LeaderTermTally.describe(new LeaderTermTally().tails()));
    }

    @Test
    void linhaLimitaOsTopicosMasOTotalSomaTodos() {
        LeaderTermTally tally = new LeaderTermTally();
        int topics = LeaderTermTally.MAX_TOPICS_IN_LINE + 2;
        long expectedTotal = 0L;
        for (int topic = 1; topic <= topics; topic++) {
            for (long sequence = 1; sequence <= topic; sequence++) {
                tally.record(String.format("t%02d", topic), 100L + sequence);
                expectedTotal++;
            }
        }

        List<LeaderTermTally.TopicTail> tails = tally.tails();
        assertEquals(topics, tails.size());
        assertEquals(expectedTotal, LeaderTermTally.totalOperations(tails));
        assertEquals("discarded<=78 topics=12 [t12<=12 seq=101..112, t11<=11 seq=101..111, t10<=10 seq=101..110,"
                + " t09<=9 seq=101..109, t08<=8 seq=101..108, t07<=7 seq=101..107, t06<=6 seq=101..106,"
                + " t05<=5 seq=101..105, t04<=4 seq=101..104, t03<=3 seq=101..103, +2 more topics]:"
                + " at most 78 locally confirmed writes MAY be discarded (upper bound, not a count; the actual number"
                + " may be zero, since the rival may already hold them)",
                LeaderTermTally.describe(tails));
    }
}
