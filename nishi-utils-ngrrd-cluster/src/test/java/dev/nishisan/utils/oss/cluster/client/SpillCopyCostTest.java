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
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Custo de cópia da rotação (A2): o subconjunto regravado de um bloco, com a base de timestamp e a ordem do
 * dicionário do bloco de origem, cabe em {@code ceil(1,1·b) + registro}. O caso difícil é o que reordenaria o
 * dicionário: as primeiras amostras de X saem (entregues), e sem manter a ordem de origem X e a DS dela passariam
 * para depois de 128 entradas Y, com índices de 2 bytes.
 */
class SpillCopyCostTest {

    private static long copyCost(long bytes) {
        return (long) Math.ceil(bytes * NodeSpill.COPY_FACTOR) + NodeSpill.RECORD_OVERHEAD_BYTES;
    }

    /** Bloco com {@code k} séries X (1ª amostra entregue), {@code m} séries Y com DS próprias e o resto de X. */
    private static List<Sample> block(int samples, int k, int m) {
        List<Sample> original = new ArrayList<>();
        long route = 1;
        long[] xRoute = new long[k];
        long[] xSeq = new long[k];
        for (int j = 0; j < k; j++) {
            xRoute[j] = route++;
            xSeq[j] = 1;
            original.add(new Sample(new SeriesWrite("x" + j, "a", 1_000L, 1.0, null), 0, xRoute[j], xSeq[j]++));
        }
        for (int i = 0; i < m; i++) {
            original.add(new Sample(new SeriesWrite("y" + i, "d" + i, 1_000L, 2.0, null), 0, route++, 1));
        }
        int j = 0;
        while (original.size() < samples) {
            original.add(new Sample(new SeriesWrite("x" + j, "a", 1_000L, 3.0, null), 0, xRoute[j], xSeq[j]++));
            j = (j + 1) % k;
        }
        return original;
    }

    @Test
    void subconjuntoRegravadoNaOrdemDoDicionarioDeOrigemCabeNoCustoDeCopia() {
        StringBuilder report = new StringBuilder();
        for (int samples : new int[] {500, 1_000, 5_000}) {
            for (int k : new int[] {1, 4, 10, 30}) {
                for (int m : new int[] {1, 128, 300}) {
                    List<Sample> original = block(samples, k, m);
                    long tsBase = original.get(0).write().tsEpochMs();
                    byte[] source = SpillBlockCodec.encode(original, tsBase);
                    List<Sample> kept = new ArrayList<>(original.subList(k, original.size()));
                    byte[] rewritten = SpillBlockCodec.encode(kept, tsBase, original);
                    long consumed = rewritten.length + NodeSpill.RECORD_OVERHEAD_BYTES;
                    if (consumed > copyCost(source.length)) {
                        report.append("amostras=").append(samples).append(" k=").append(k).append(" m=").append(m)
                                .append(" b=").append(source.length).append(" regravado=").append(rewritten.length)
                                .append('\n');
                    }
                    assertTrue(rewritten.length * 12L <= source.length * 13L, "acima de 13/12 do bloco de origem");
                    assertEquals(kept.size(), SpillBlockCodec.decode(rewritten).size());
                }
            }
        }
        assertTrue(report.isEmpty(), "custo de cópia insuficiente:\n" + report);
    }

    @Test
    void subconjuntoComOrdemDeOrigemPreservaOsValoresEAsSequencias() {
        List<Sample> original = block(1_000, 4, 128);
        List<Sample> kept = new ArrayList<>(original.subList(4, original.size()));
        List<Sample> decoded = SpillBlockCodec.decode(SpillBlockCodec.encode(kept, 1_000L, original));
        for (int i = 0; i < kept.size(); i++) {
            assertEquals(kept.get(i).write(), decoded.get(i).write());
            assertEquals(kept.get(i).routeId(), decoded.get(i).routeId());
            assertEquals(kept.get(i).sequence(), decoded.get(i).sequence());
        }
    }

    /**
     * Propriedade: blocos com muitas entradas e DS, bases de sequência e de timestamp grandes, deltas negativos,
     * epochs e gerações variadas (inclusive nulas); qualquer subsequência regravada na ordem do dicionário de origem
     * fica em no máximo 13/12 da origem, cabe no custo de cópia e volta igual.
     */
    @Test
    void subconjuntoAleatorioCabeEmTrezeDozeAvos() {
        Random random = new Random(0x5EEDL);
        StringBuilder report = new StringBuilder();
        for (int round = 0; round < 500; round++) {
            int entries = 1 + random.nextInt(random.nextBoolean() ? 4 : 400);
            int dss = 1 + random.nextInt(random.nextBoolean() ? 2 : 300);
            int n = 1 + random.nextInt(random.nextBoolean() ? 50 : 3_000);
            long tsOrigin = random.nextLong() >>> 2;
            long[] seq = new long[entries];
            for (int e = 0; e < entries; e++) {
                seq[e] = random.nextBoolean() ? 1 + random.nextInt(100) : (random.nextLong() >>> (2 + random.nextInt(40)));
            }
            List<Sample> original = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                int e = random.nextInt(entries);
                String ds = "d" + random.nextInt(dss);
                long ts = tsOrigin + (random.nextBoolean() ? random.nextInt(1_000) : (random.nextLong() >> 20));
                seq[e] += random.nextBoolean() ? 1 : 1 + random.nextInt(1 << random.nextInt(30));
                original.add(new Sample(new SeriesWrite("s" + e, e % 3 == 0 ? null : ds, ts, random.nextDouble(),
                        e % 3 == 0 ? null : "g" + e), e % 5, 1 + e, seq[e]));
            }
            long tsBase = original.get(0).write().tsEpochMs();
            byte[] source = SpillBlockCodec.encode(original, tsBase);
            List<Sample> kept = new ArrayList<>();
            double keep = random.nextDouble();
            for (Sample sample : original) {
                if (random.nextDouble() < keep) {
                    kept.add(sample);
                }
            }
            if (kept.isEmpty()) {
                kept.add(original.get(random.nextInt(n)));
            }
            byte[] rewritten = SpillBlockCodec.encode(kept, tsBase, original);
            if (rewritten.length * 12L > source.length * 13L
                    || rewritten.length + NodeSpill.RECORD_OVERHEAD_BYTES > copyCost(source.length)) {
                report.append("round=").append(round).append(" n=").append(n).append(" kept=").append(kept.size())
                        .append(" b=").append(source.length).append(" regravado=").append(rewritten.length).append('\n');
            }
            assertEquals(kept, SpillBlockCodec.decode(rewritten), "round " + round);
        }
        assertTrue(report.isEmpty(), "acima de 13/12 ou do custo de cópia:\n" + report);
    }
}
