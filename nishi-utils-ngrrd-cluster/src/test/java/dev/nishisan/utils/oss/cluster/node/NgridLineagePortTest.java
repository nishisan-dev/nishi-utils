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

import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link NgridLineagePort} (8.16.0): a contagem dos gauges e a leitura do nó do NGrid. */
class NgridLineagePortTest {

    private static ReplicationManager.TopicHoldStatus hold(ReplicationManager.TopicHoldState state) {
        return new ReplicationManager.TopicHoldStatus("map:x", "storage-lead", state, 5L, 5L, 0L, 1_000L, false, false, null);
    }

    @Test
    void gaugesContamHeldEDivergedSeparadosComoOSnapshotDoCore() {
        assertEquals(Map.of(NgridLineagePort.HELD_METRIC, 0L, NgridLineagePort.DIVERGED_METRIC, 0L,
                NgridLineagePort.HANDBACK_BLOCKED_METRIC, 0L), NgridLineagePort.holdMetrics(List.of(), false));
        assertEquals(Map.of(NgridLineagePort.HELD_METRIC, 2L, NgridLineagePort.DIVERGED_METRIC, 1L,
                NgridLineagePort.HANDBACK_BLOCKED_METRIC, 1L), NgridLineagePort.holdMetrics(List.of(
                        hold(ReplicationManager.TopicHoldState.HELD), hold(ReplicationManager.TopicHoldState.DIVERGED),
                        hold(ReplicationManager.TopicHoldState.HELD)), true));
    }

    @Test
    void portaDoNoLeORetratoDoTopicoSemEfeito() throws Exception {
        try (NGridCluster cluster = NGrid.local(1).map(CatalogService.CATALOG_MAP).start()) {
            NgridLineagePort port = NgridLineagePort.of(cluster.node(0));
            String topic = MapClusterService.topicFor(CatalogService.CATALOG_MAP);

            NgridLineagePort.TopicView known = port.view(topic);
            NgridLineagePort.TopicView unknown = port.view("map:inexistente");

            assertTrue(known.topicKnown());
            assertTrue(known.leader(), "o único nó lidera");
            assertNull(known.hold());
            assertTrue(known.localPosition() >= 0L);
            assertFalse(unknown.topicKnown());
            assertEquals(-1L, unknown.localPosition());
            assertEquals(-1L, port.frontier("map:inexistente"));
            assertEquals(Map.of(NgridLineagePort.HELD_METRIC, 0L, NgridLineagePort.DIVERGED_METRIC, 0L,
                    NgridLineagePort.HANDBACK_BLOCKED_METRIC, 0L), port.holdMetrics());
            assertNotEquals(ReplicationManager.LineageAcceptResult.ACCEPTED, port.accept(topic,
                    cluster.node(0).transport().local().nodeId(), known.localPosition(), "teste"),
                    "o líder não aceita linhagem de ninguém");
        }
    }
}
