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

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Dimensionamento do teto do spill (D24/D29), com o disco simulado por números. */
class SpillSizingTest {

    private static final long GIB = 1L << 30;
    private static final Duration FIFTEEN_MINUTES = Duration.ofMinutes(15);

    @Test
    void autoSemTaxaFicaNoPisoDeUmGiB() {
        SpillSizing.NodeCeiling ceiling = SpillSizing.nodeCeiling(SpillSizing.AUTO, 0.0, FIFTEEN_MINUTES, 120.0,
                70.0, 1_000L * GIB);

        assertEquals(GIB, ceiling.bytes());
        assertFalse(ceiling.diskLimited());
    }

    @Test
    void autoPedeODobroDoVivoComORegistroDoNQueuePorAmostraEFolgaUmaVezSo() {
        // Blocos de 280 amostras: o registro de 70 B do NQueue rende 0,25 B por amostra. 20 mil amostras/s × 900 s ×
        // 2 (regra de admissão) × (120 + 0,25) B × 1,25 = 5,41 GB, o dobro dos 2,7 GB da conta sem o fator 2.
        SpillSizing.NodeCeiling ceiling = SpillSizing.nodeCeiling(SpillSizing.AUTO, 20_000.0, FIFTEEN_MINUTES,
                120.0, 70.0 / 280, 1_000L * GIB);

        assertEquals(5_411_250_000L, ceiling.bytes());
        assertFalse(ceiling.diskLimited());

        // Blocos de uma amostra: o registro inteiro por amostra. 20 mil × 900 × 2 × (120 + 70) × 1,25 = 8,55 GB.
        assertEquals(8_550_000_000L, SpillSizing.nodeCeiling(SpillSizing.AUTO, 20_000.0, FIFTEEN_MINUTES, 120.0,
                70.0, 1_000L * GIB).bytes());
        assertEquals(8_550_000_000.0, SpillSizing.autoNodeBytes(20_000.0, FIFTEEN_MINUTES, 120.0, 70.0), 1e-3);
    }

    @Test
    void autoECortadoEmVinteECincoPorCentoDoDiscoMesmoAbaixoDoPiso() {
        SpillSizing.NodeCeiling cut = SpillSizing.nodeCeiling(SpillSizing.AUTO, 20_000.0, FIFTEEN_MINUTES, 120.0,
                0.14, 8L * GIB);
        assertEquals(2L * GIB, cut.bytes());
        assertTrue(cut.diskLimited());

        // Disco pequeno: 25% fica abaixo do piso de 1 GiB, e vale o máximo.
        SpillSizing.NodeCeiling small = SpillSizing.nodeCeiling(SpillSizing.AUTO, 0.0, FIFTEEN_MINUTES, 120.0,
                0.14, 2L * GIB);
        assertEquals(GIB / 2, small.bytes());
        assertTrue(small.diskLimited());
    }

    @Test
    void valorFixoERespeitadoComoEstaMesmoAcimaDoDisco() {
        SpillSizing.NodeCeiling fixed = SpillSizing.nodeCeiling(4L * GIB, 20_000.0, FIFTEEN_MINUTES, 120.0, 0.14,
                GIB);

        assertEquals(4L * GIB, fixed.bytes());
        assertFalse(fixed.diskLimited());
        assertEquals(3L * GIB, SpillSizing.totalCeiling(3L * GIB, GIB));
    }

    @Test
    void tetoTotalAutoEMetadeDoDisco() {
        assertEquals(5L * GIB, SpillSizing.totalCeiling(SpillSizing.AUTO, 10L * GIB));
    }

    @Test
    void coberturaProjetadaUsaOEspacoQueARegraDeAdmissaoDeixaETaxaNulaEInfinita() {
        // 1 MB livres pela regra; cada amostra ocupa o físico e o vivo: 2 × (20 + 5) B, a 100 amostras/s.
        assertEquals(200.0, SpillSizing.projectedCoverageSeconds(2_000_000L, 1_000_000L, 100.0, 20.0, 5.0), 1e-9);
        assertEquals(0.0, SpillSizing.projectedCoverageSeconds(1_000L, 5_000L, 100.0, 20.0, 5.0), 1e-9);
        assertEquals(Double.POSITIVE_INFINITY, SpillSizing.projectedCoverageSeconds(1_000L, 0L, 0.0, 20.0, 5.0));
        // Com o spill vazio, o teto auto cobre o prazo com a folga de 1,25.
        double auto = SpillSizing.autoNodeBytes(100.0, FIFTEEN_MINUTES, 20.0, 5.0);
        assertEquals(900.0 * SpillSizing.SAFETY_FACTOR,
                SpillSizing.projectedCoverageSeconds((long) auto, 0L, 100.0, 20.0, 5.0), 1e-6);
    }

    /**
     * Teto pelo uso físico (D29) com uma compactação em curso simulada a cada gravação: o pico físico é o arquivo
     * atual mais a cópia da parte viva. Gravando sempre que {@link SpillSizing#admits} deixa, o pico nunca passa do
     * teto, e o contador lógico sozinho deixaria passar.
     */
    @Test
    void comCompactacaoEmCursoOUsoFisicoNuncaPassaDoTeto() {
        long ceiling = 100_000L;
        long block = 1_000L;
        long physical = 0L;
        long live = 0L;
        long writes = 0L;
        for (int round = 0; round < 1_000; round++) {
            if (SpillSizing.admits(physical, live, block, ceiling)) {
                physical += block;
                live += block;
                writes++;
            } else {
                // Consome metade do vivo: o arquivo não encolhe até a compactação, que copia a parte viva.
                live /= 2;
                long peakDuringCompaction = physical + live;
                assertTrue(peakDuringCompaction <= ceiling, "pico " + peakDuringCompaction + " > teto " + ceiling);
                physical = live;
            }
            assertTrue(physical + live <= ceiling, "físico + vivo passou do teto");
        }
        assertTrue(writes > 100);
        assertTrue(SpillSizing.exhausted(60_000L, 40_000L, ceiling));
        assertFalse(SpillSizing.exhausted(60_000L, 39_999L, ceiling));
    }

    @Test
    void warnDeCoberturaComAutoSoQuandoODiscoCortaEComValorFixoPeloTeto() {
        assertEquals("disco", SpillSizing.undersizedReason(SpillSizing.AUTO, true, false, 100.0, 900.0));
        assertNull(SpillSizing.undersizedReason(SpillSizing.AUTO, false, false, 100.0, 900.0),
                "auto sem corte do disco: cobertura menor é só o spill em uso");
        assertEquals("teto", SpillSizing.undersizedReason(GIB, false, false, 100.0, 900.0));
        assertNull(SpillSizing.undersizedReason(GIB, false, false, 900.0, 900.0));
        assertNull(SpillSizing.undersizedReason(SpillSizing.AUTO, true, false, 1_000.0, 900.0));
    }

    @Test
    void warnDeCoberturaComOTetoTotalCortandoONoTemMotivoTotal() {
        assertEquals("total", SpillSizing.undersizedReason(SpillSizing.AUTO, false, true, 100.0, 900.0));
        assertEquals("total", SpillSizing.undersizedReason(SpillSizing.AUTO, true, true, 100.0, 900.0),
                "o total corta abaixo do que o disco deixaria");
        assertEquals("total", SpillSizing.undersizedReason(GIB, false, true, 100.0, 900.0));
        assertNull(SpillSizing.undersizedReason(SpillSizing.AUTO, false, true, 900.0, 900.0),
                "o total corta o teto do nó, mas o que sobra ainda cobre o prazo");
    }

    @Test
    void tetoDaCoberturaEOMenorEntreONoEOQueOTotalDeixaDepoisDosOutrosSpills() {
        assertEquals(4L * GIB, SpillSizing.coverageCeiling(8L * GIB, 10L * GIB, 6L * GIB));
        assertEquals(8L * GIB, SpillSizing.coverageCeiling(8L * GIB, 10L * GIB, GIB));
        assertEquals(4L * GIB, SpillSizing.coverageCeiling(8L * GIB, 4L * GIB, 0L), "total fixo abaixo do nó");
        assertEquals(0L, SpillSizing.coverageCeiling(8L * GIB, 4L * GIB, 5L * GIB), "outros já passam do total");
        assertEquals(8L * GIB, SpillSizing.coverageCeiling(8L * GIB, 10L * GIB, -1L),
                "leituras fora de ordem não aumentam o espaço");
    }

    @Test
    void mediaDeBytesPorAmostraComecaNaPrimeiraMedicaoEDepoisSuaviza() {
        double first = SpillSizing.updateBytesPerSample(SpillSizing.DEFAULT_BYTES_PER_SAMPLE, 4_000L, 100L, false);
        assertEquals(40.0, first, 1e-9);
        double second = SpillSizing.updateBytesPerSample(first, 2_000L, 100L, true);
        assertEquals(40.0 + SpillSizing.BYTES_PER_SAMPLE_ALPHA * (20.0 - 40.0), second, 1e-9);
        assertEquals(second, SpillSizing.updateBytesPerSample(second, 10L, 0L, true), 1e-9);
    }

    @Test
    void mediaDoRegistroDoNQueuePorAmostraDivideORegistroPelasAmostrasDoBloco() {
        assertEquals(70.0, SpillSizing.DEFAULT_QUEUE_RECORD_BYTES_PER_SAMPLE, 1e-9);
        double first = SpillSizing.updateQueueRecordBytesPerSample(
                SpillSizing.DEFAULT_QUEUE_RECORD_BYTES_PER_SAMPLE, 10L, false);
        assertEquals(7.0, first, 1e-9);
        double second = SpillSizing.updateQueueRecordBytesPerSample(first, 1L, true);
        assertEquals(7.0 + SpillSizing.BYTES_PER_SAMPLE_ALPHA * (70.0 - 7.0), second, 1e-9);
        assertEquals(second, SpillSizing.updateQueueRecordBytesPerSample(second, 0L, true), 1e-9);
    }
}
