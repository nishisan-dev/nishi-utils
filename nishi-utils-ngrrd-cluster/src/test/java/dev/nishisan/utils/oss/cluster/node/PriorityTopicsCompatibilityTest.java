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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.common.TopicFrontiers;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prova que {@link NgrrdStorageNode#PRIORITY_TOPICS} produz, no desempate real do core
 * ({@link TopicFrontiers}), o mesmo resultado da lista da 8.15 ({@code [catálogo]}): a lista precisa ser
 * idêntica na prática em todos os nós durante o rolling upgrade.
 */
class PriorityTopicsCompatibilityTest {

    private static final List<String> LIST_815 = List.of(MapClusterService.topicFor(CatalogService.CATALOG_MAP));

    @Test
    void ordemEfetivaDoDesempateIgualADa815EmTodosOsVetoresDeUmDominioPequeno() {
        List<String> topics = List.of(MapClusterService.topicFor(CatalogService.CATALOG_MAP),
                MapClusterService.topicFor(CatalogService.GEOMETRIES_MAP),
                MapClusterService.topicFor(CatalogService.NODES_MAP));
        assertEquals(topics, NgrrdStorageNode.PRIORITY_TOPICS);
        int max = 5;
        int pairs = 0;
        int incomparable = 0;
        for (long threshold : new long[] {0L, 1L}) {
            for (int x = 0; x < max * max * max; x++) {
                TopicFrontiers left = vector(topics, x, max);
                for (int y = 0; y < max * max * max; y++) {
                    TopicFrontiers right = vector(topics, y, max);
                    assertEquals(left.isAhead(right, threshold, LIST_815),
                            left.isAhead(right, threshold, NgrrdStorageNode.PRIORITY_TOPICS), left + " x " + right);
                    assertEquals(left.isBehind(right, threshold, LIST_815),
                            left.isBehind(right, threshold, NgrrdStorageNode.PRIORITY_TOPICS), left + " x " + right);
                    pairs++;
                    if (left.compare(right, threshold) == TopicFrontiers.Comparison.INCOMPARABLE
                            && left.total() == right.total()) {
                        incomparable++;
                    }
                }
            }
        }
        assertTrue(pairs > 30_000);
        assertTrue(incomparable > 500, "o domínio precisa exercitar o desempate por tópico: " + incomparable);
    }

    private static TopicFrontiers vector(List<String> topics, int code, int base) {
        return TopicFrontiers.of(Map.of(
                topics.get(0), (long) (code % base),
                topics.get(1), (long) ((code / base) % base),
                topics.get(2), (long) ((code / (base * base)) % base)));
    }
}
