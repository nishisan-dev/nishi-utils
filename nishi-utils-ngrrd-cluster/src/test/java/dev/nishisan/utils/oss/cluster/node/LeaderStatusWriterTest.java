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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.metrics.NGridMetrics;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link LeaderStatusWriter} sobre um nó real que lidera. A recusa fora do líder precisa de dois nós: ver
 * {@code LeaderStatusWriterClusterTest}.
 */
class LeaderStatusWriterTest {

    /** Nos dois modos do mapa, a gravação é lida de volta e conta nas métricas tanto quanto o {@code put}. */
    @ParameterizedTest(name = "por referência={0}")
    @ValueSource(booleans = {false, true})
    void noLiderGravaEContaNasMetricasComoOPut(boolean byReference) throws Exception {
        try (NGridCluster cluster = NGrid.local(1)
                .map(CatalogService.CATALOG_MAP)
                .map(CatalogService.NODES_MAP, byReference)
                .map(CatalogService.GEOMETRIES_MAP)
                .start()) {
            NGridNode node = cluster.node(0);
            CatalogService catalog = CatalogService.from(node);
            catalog.putNodeStatus(new StorageNodeStatus("storage-a", NodeState.ACTIVE, 1L, 0L, 0L, 1_000L));
            List<Long> before = writeCounters(node);

            StorageNodeStatus written = new StorageNodeStatus("storage-a", NodeState.DRAINING, 7L, 10L, 100L, 2_000L);
            LeaderStatusWriter.of(node).putNodeStatusAsLeader(written);

            assertEquals(written, catalog.nodeStatusLocal("storage-a").orElseThrow());
            assertEquals(before.stream().map(count -> count + 1).toList(), writeCounters(node));
        }
    }

    /** Os três contadores que o {@code put} do mapa incrementa no líder. */
    private static List<Long> writeCounters(NGridNode node) {
        NodeId self = node.transport().local().nodeId();
        List<Long> counters = new ArrayList<>();
        for (String name : List.of(NGridMetrics.ingressWrite(self), NGridMetrics.writeNode(self),
                NGridMetrics.mapPut(CatalogService.NODES_MAP, self))) {
            counters.add(node.stats().getCounterValueOrNull(name));
        }
        return counters;
    }
}
