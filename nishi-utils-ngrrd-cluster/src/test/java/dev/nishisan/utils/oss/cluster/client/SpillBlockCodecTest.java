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

import dev.nishisan.utils.oss.cluster.client.SpillBlockCodec.Sample;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Codec do bloco do spill (D25/D31) e micro-benchmark de bytes por amostra (§5.3.4). */
class SpillBlockCodecTest {

    private static final long T0 = 1_764_000_000_000L;
    private static final String GENERATION = "0f8c2a1e-6b7d-4c3e-9a51-2d4b6e8f0a1c";
    private static final int BLOCK = 500;

    @Test
    void idaEVoltaPreservaOrdemValoresTimestampsEGeracaoNula() {
        List<Sample> samples = List.of(
                new Sample(new SeriesWrite("s1", "in", T0, 1.5, GENERATION), 0L),
                new Sample(new SeriesWrite("s2", "out", T0 - 5_000, -0.0, null), 0L),
                new Sample(new SeriesWrite("s1", "out", T0 + 3_600_000, Double.NaN, GENERATION), 0L),
                new Sample(new SeriesWrite("s1", "in", T0 + 1, Double.MAX_VALUE, GENERATION), 7L));

        List<Sample> decoded = SpillBlockCodec.decode(SpillBlockCodec.encode(samples));

        assertEquals(samples.size(), decoded.size());
        for (int i = 0; i < samples.size(); i++) {
            SeriesWrite expected = samples.get(i).write();
            SeriesWrite actual = decoded.get(i).write();
            assertEquals(expected.seriesKey(), actual.seriesKey());
            assertEquals(expected.dsName(), actual.dsName());
            assertEquals(expected.tsEpochMs(), actual.tsEpochMs());
            assertEquals(Double.doubleToRawLongBits(expected.value()), Double.doubleToRawLongBits(actual.value()));
            assertEquals(expected.generationId(), actual.generationId());
            assertEquals(samples.get(i).writerEpoch(), decoded.get(i).writerEpoch());
        }
        assertNull(decoded.get(1).write().generationId());
    }

    @Test
    void mesmaSerieComEpochsDiferentesNoMesmoBlocoViraDuasEntradasDoDicionario() {
        List<Sample> sameEpoch = List.of(
                new Sample(new SeriesWrite("s1", "in", T0, 1.0, GENERATION), 5L),
                new Sample(new SeriesWrite("s1", "in", T0, 2.0, GENERATION), 5L));
        List<Sample> twoEpochs = List.of(
                new Sample(new SeriesWrite("s1", "in", T0, 1.0, GENERATION), 5L),
                new Sample(new SeriesWrite("s1", "in", T0, 2.0, GENERATION), 7L));

        List<Sample> decoded = SpillBlockCodec.decode(SpillBlockCodec.encode(twoEpochs));

        assertEquals(5L, decoded.get(0).writerEpoch());
        assertEquals(7L, decoded.get(1).writerEpoch());
        // A segunda entrada repete chave (1 + 2), geração (1 + 36) e epoch (1): 41 bytes a mais.
        assertEquals(SpillBlockCodec.encode(sameEpoch).length + 3 + 37 + 1,
                SpillBlockCodec.encode(twoEpochs).length);
    }

    @Test
    void blocoDeOutraVersaoTruncadoOuComSobraERecusado() {
        byte[] block = SpillBlockCodec.encode(List.of(new Sample(new SeriesWrite("s1", "in", T0, 1.0, null), 0L)));

        byte[] otherVersion = block.clone();
        otherVersion[1] = 2;
        assertThrows(IllegalArgumentException.class, () -> SpillBlockCodec.decode(otherVersion));
        assertThrows(IllegalArgumentException.class,
                () -> SpillBlockCodec.decode(Arrays.copyOf(block, block.length - 1)));
        assertThrows(IllegalArgumentException.class,
                () -> SpillBlockCodec.decode(Arrays.copyOf(block, block.length + 1)));
        assertThrows(IllegalArgumentException.class, () -> SpillBlockCodec.encode(List.of()));
    }

    /**
     * Micro-benchmark do codec (§5.3.4): blocos de {@value #BLOCK} amostras, geração UUID de 36 caracteres, DS de 8
     * caracteres, todas as amostras do bloco com o mesmo timestamp (uma coleta) e epoch 0, para chaves de 32, 64 e
     * 128 caracteres com 1, 4 e 10 amostras (DS) por série em sequência. Os tamanhos são exatos (o codec é
     * determinístico), e os bytes por amostra ficam registrados nas asserções.
     */
    @Test
    void microBenchmarkDeBytesPorAmostraPorFormatoDeChaveEAmostrasPorSerie() {
        int[] keyLengths = {32, 64, 128};
        int[] perSeries = {1, 4, 10};
        long[][] expectedBytes = {
                {41_396L, 14_425L, 9_154L},    // chave de 32: 82,8 · 28,9 · 18,3 B/amostra
                {57_396L, 18_425L, 10_754L},   // chave de 64: 114,8 · 36,9 · 21,5 B/amostra
                {89_896L, 26_550L, 14_004L}};  // chave de 128: 179,8 · 53,1 · 28,0 B/amostra
        for (int k = 0; k < keyLengths.length; k++) {
            for (int p = 0; p < perSeries.length; p++) {
                byte[] block = SpillBlockCodec.encode(benchmarkBlock(keyLengths[k], perSeries[p], 0L));
                assertEquals(expectedBytes[k][p], block.length,
                        "chave " + keyLengths[k] + ", " + perSeries[p] + " amostra(s) por série: "
                                + (block.length / (double) BLOCK) + " B/amostra");
                assertEquals(BLOCK, SpillBlockCodec.decode(block).size());
            }
        }
        // Estimativas da spec para a chave típica (64): ~120 B no pior caso, ~41 B com 4 e ~25 B com 10 por série.
        assertTrue(57_396 / (double) BLOCK <= 120.0);
        assertTrue(18_425 / (double) BLOCK <= 41.0);
        assertTrue(10_754 / (double) BLOCK <= 25.0);
    }

    @Test
    void epochDaLibCustaOitoBytesPorEntradaDoDicionario() {
        long libEpoch = 1_800_000_000_000_000L; // piso de tempo now × 1000 (D23)
        byte[] withoutEpoch = SpillBlockCodec.encode(benchmarkBlock(64, 4, 0L));
        byte[] withEpoch = SpillBlockCodec.encode(benchmarkBlock(64, 4, libEpoch));

        // 125 entradas × 7 bytes a mais (varint de 8 bytes em vez de 1): 38,6 B/amostra em vez de 36,9.
        assertEquals(19_300, withEpoch.length);
        assertEquals(withoutEpoch.length + 125 * 7, withEpoch.length);
    }

    private static List<Sample> benchmarkBlock(int keyLength, int perSeries, long epoch) {
        List<Sample> samples = new ArrayList<>(BLOCK);
        int series = BLOCK / perSeries;
        for (int s = 0; s < series; s++) {
            String key = "k" + String.format("%0" + (keyLength - 1) + "d", s);
            for (int d = 0; d < perSeries; d++) {
                String ds = String.format("ds%06d", d);
                samples.add(new Sample(new SeriesWrite(key, ds, T0, s * 1.5 + d, GENERATION), epoch));
            }
        }
        return samples;
    }
}
