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

package dev.nishisan.utils.oss.cluster.api;

import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** {@link RouteMetrics} em {@link ClientMetricsSnapshot} (8.17, §9.6): componente no fim e assinaturas antigas. */
class RouteMetricsTest {

    private static final RouteMetrics ZEROS = new RouteMetrics(0, 0, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0, 0, 0L, 0L, 0L, 0L);

    private static final Map<String, NodeBufferMetrics> BUFFER = Map.of();

    @Test
    void assinaturaDaOitoDezesseisContinuaEVemComMetricasDeRotaZeradas() {
        ClientMetricsSnapshot snapshot = new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5,
                LatencySnapshot.EMPTY, 6L, 7L, 8L, Map.of(), 9, 10L, 11, BUFFER, 12, 13L, 14L, 15L, 16);

        assertEquals(ZEROS, snapshot.routeMetrics());
        assertEquals(new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5, LatencySnapshot.EMPTY, 6L, 7L,
                8L, Map.of(), 9, 10L, 11, BUFFER, 12, 13L, 14L, 15L, 16, ZEROS), snapshot);
    }

    @Test
    void assinaturasMaisAntigasVemComMetricasDeRotaZeradas() {
        assertEquals(ZEROS, new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5, LatencySnapshot.EMPTY,
                6L, 7L, 8L, Map.of(), 9, 10L, 11).routeMetrics());
        assertEquals(ZEROS, new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5, LatencySnapshot.EMPTY,
                6L, 7L, 8L).routeMetrics());
        assertEquals(ZEROS, new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5, LatencySnapshot.EMPTY,
                6L).routeMetrics());
    }

    @Test
    void metricasDeRotaNulasViramZero() {
        assertEquals(ZEROS, new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5, LatencySnapshot.EMPTY,
                6L, 7L, 8L, Map.of(), 9, 10L, 11, BUFFER, 12, 13L, 14L, 15L, 16, null).routeMetrics());
    }
}
