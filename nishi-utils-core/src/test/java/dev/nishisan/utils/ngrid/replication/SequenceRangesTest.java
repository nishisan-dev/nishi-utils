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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Conjunto de sequências em faixas: junção, remoção, limites e texto. */
class SequenceRangesTest {

    @Test
    void juntaFaixasVizinhasESobrepostas() {
        SequenceRanges ranges = new SequenceRanges();
        ranges.add(5, 6);
        ranges.add(1, 2);
        ranges.add(9, 9);
        assertEquals("1..2, 5..6, 9..9", ranges.toString());
        ranges.add(3, 4);
        assertEquals("1..6, 9..9", ranges.toString());
        ranges.add(2, 12);
        assertEquals("1..12", ranges.toString());
        assertEquals(12L, ranges.count());
        assertEquals(12L, ranges.last());
    }

    @Test
    void removeDividindoEAtravessandoFaixas() {
        SequenceRanges ranges = new SequenceRanges();
        ranges.add(1, 10);
        ranges.add(20, 30);
        ranges.remove(4, 5);
        assertEquals("1..3, 6..10, 20..30", ranges.toString());
        ranges.remove(8, 22);
        assertEquals("1..3, 6..7, 23..30", ranges.toString());
        ranges.remove(1, 1);
        assertEquals("2..3, 6..7, 23..30", ranges.toString());
        ranges.remove(0, 100);
        assertEquals("", ranges.toString());
        assertEquals(0L, ranges.count());
    }

    @Test
    void retiraAPartirDeUmaSequenciaEDizOInicioDaFaixa() {
        SequenceRanges ranges = new SequenceRanges();
        ranges.add(1, 10);
        ranges.add(20, 30);
        assertEquals(20L, ranges.firstOfRangeWith(25));
        assertEquals(-1L, ranges.firstOfRangeWith(15));
        assertEquals(-1L, ranges.firstOfRangeWith(0));
        assertEquals("8..10, 20..30", ranges.takeFrom(8).toString());
        assertEquals("1..7", ranges.toString());
        assertEquals("", ranges.takeFrom(8).toString());
        assertEquals("1..7", ranges.toString());
    }

    @Test
    void limiteJuntaOuEsqueceAsMaisAntigas() {
        SequenceRanges joined = new SequenceRanges();
        SequenceRanges dropped = new SequenceRanges();
        for (long first = 10; first <= 40; first += 10) {
            joined.add(first, first);
            dropped.add(first, first);
        }
        joined.joinOldestBeyond(2);
        dropped.dropOldestBeyond(2);
        assertEquals("10..30, 40..40", joined.toString());
        assertEquals("30..30, 40..40", dropped.toString());
    }

    @Test
    void textoLimitaAsFaixas() {
        SequenceRanges ranges = new SequenceRanges();
        for (long first = 1; first <= SequenceRanges.MAX_RANGES_IN_TEXT + 3; first++) {
            ranges.add(first * 10, first * 10);
        }
        assertEquals("10..10, 20..20, 30..30, 40..40, 50..50, 60..60, 70..70, 80..80, 90..90, 100..100,"
                + " +3 more ranges", ranges.toString());
    }
}
