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
}
