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
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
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
        return hold(state, false, false);
    }

    private static ReplicationManager.TopicHoldStatus hold(ReplicationManager.TopicHoldState state, boolean ambiguous,
            boolean blocksHandback) {
        return new ReplicationManager.TopicHoldStatus("map:x", "storage-lead", state, 5L, 5L, 0L, 1_000L,
                blocksHandback, ambiguous, null);
    }

    private static Map<String, Long> metrics(long held, long diverged, long blocked, long acceptPending) {
        return metrics(held, diverged, blocked, acceptPending, 0L);
    }

    private static Map<String, Long> metrics(long held, long diverged, long blocked, long acceptPending,
            long bootstrapPending) {
        return Map.of(NgridLineagePort.HELD_METRIC, held, NgridLineagePort.DIVERGED_METRIC, diverged,
                NgridLineagePort.HANDBACK_BLOCKED_METRIC, blocked, NgridLineagePort.ACCEPT_PENDING_METRIC,
                acceptPending, NgridLineagePort.BOOTSTRAP_PENDING_METRIC, bootstrapPending);
    }

    @Test
    void gaugesContamHeldEDivergedSeparadosComoOSnapshotDoCore() {
        assertEquals(metrics(0L, 0L, 0L, 0L), NgridLineagePort.holdMetrics(List.of(), false));
        assertEquals(metrics(2L, 1L, 1L, 0L), NgridLineagePort.holdMetrics(List.of(
                hold(ReplicationManager.TopicHoldState.HELD), hold(ReplicationManager.TopicHoldState.DIVERGED),
                hold(ReplicationManager.TopicHoldState.HELD)), true));
    }

    @Test
    void holdAmbiguoFicaForaEAceitePendenteContaComoSeguradoEMaisNoGaugeProprio() {
        assertEquals(metrics(1L, 0L, 0L, 1L), NgridLineagePort.holdMetrics(List.of(
                hold(ReplicationManager.TopicHoldState.HELD, true, false),
                hold(ReplicationManager.TopicHoldState.ACCEPT_PENDING)), false));
    }

    @Test
    void bootstrapParadoContaComoSeguradoEMaisNoGaugeProprio() {
        assertEquals(metrics(3L, 1L, 0L, 1L, 2L), NgridLineagePort.holdMetrics(List.of(
                hold(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING),
                hold(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING),
                hold(ReplicationManager.TopicHoldState.ACCEPT_PENDING),
                hold(ReplicationManager.TopicHoldState.DIVERGED)), false));
    }

    /**
     * Trava a equivalência com o core: para toda combinação de até três tópicos (estado, ambíguo e bloqueio do
     * handback), os gauges de segurados e divergentes são exatamente os do {@code NGridNode.holdCounts} usado pelo
     * snapshot operacional, pelos alertas e pelos gauges do core. O método é package-private no core e é chamado por
     * reflexão: se ele mudar de nome ou de forma, este teste falha e obriga a revisar a contagem deste módulo.
     */
    @Test
    void contagemDosSinaisDoCoreEIgualAoNGridNodeHoldCounts() throws Exception {
        Method holdCounts = NGridNode.class.getDeclaredMethod("holdCounts", Collection.class);
        holdCounts.setAccessible(true);
        List<ReplicationManager.TopicHoldStatus> variants = new ArrayList<>();
        for (ReplicationManager.TopicHoldState state : ReplicationManager.TopicHoldState.values()) {
            for (boolean ambiguous : new boolean[] {false, true}) {
                for (boolean blocks : new boolean[] {false, true}) {
                    variants.add(hold(state, ambiguous, blocks));
                }
            }
        }
        List<List<ReplicationManager.TopicHoldStatus>> combinations = new ArrayList<>();
        combinations.add(List.of());
        for (int size = 1; size <= 3; size++) {
            List<List<ReplicationManager.TopicHoldStatus>> next = new ArrayList<>();
            for (List<ReplicationManager.TopicHoldStatus> prefix : combinations) {
                if (prefix.size() != size - 1) {
                    continue;
                }
                for (ReplicationManager.TopicHoldStatus variant : variants) {
                    List<ReplicationManager.TopicHoldStatus> extended = new ArrayList<>(prefix);
                    extended.add(variant);
                    next.add(extended);
                }
            }
            combinations.addAll(next);
        }
        for (List<ReplicationManager.TopicHoldStatus> holds : combinations) {
            Object counts = holdCounts.invoke(null, holds);
            Method heldAccessor = counts.getClass().getDeclaredMethod("held");
            Method divergedAccessor = counts.getClass().getDeclaredMethod("diverged");
            heldAccessor.setAccessible(true);
            divergedAccessor.setAccessible(true);
            Map<String, Long> ours = NgridLineagePort.holdMetrics(holds, false);
            assertEquals(((Number) heldAccessor.invoke(counts)).longValue(), ours.get(NgridLineagePort.HELD_METRIC),
                    "segurados divergem do core para " + holds);
            assertEquals(((Number) divergedAccessor.invoke(counts)).longValue(),
                    ours.get(NgridLineagePort.DIVERGED_METRIC), "divergentes divergem do core para " + holds);
        }
        int v = variants.size();
        assertEquals(4 * ReplicationManager.TopicHoldState.values().length, v);
        assertEquals(1 + v + v * v + v * v * v, combinations.size(), "todas as combinações percorridas");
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
            assertEquals(metrics(0L, 0L, 0L, 0L), port.holdMetrics());
            assertNotEquals(ReplicationManager.LineageAcceptResult.ACCEPTED, port.accept(topic,
                    cluster.node(0).transport().local().nodeId(), known.localPosition(), "teste"),
                    "o líder não aceita linhagem de ninguém");
        }
    }
}
