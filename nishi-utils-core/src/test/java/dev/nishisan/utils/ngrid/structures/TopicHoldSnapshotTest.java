/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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
package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.ngrid.metrics.NGridMetrics;
import dev.nishisan.utils.ngrid.metrics.NGridOperationalSnapshot;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * 8.16.0: o snapshot operacional e os três gauges do {@code NGridNode} refletem os tópicos segurados contra o
 * líder ({@code ReplicationManager.getTopicHoldStatuses()}) e o bloqueio do handback.
 */
class TopicHoldSnapshotTest {

    @Test
    void contagemSeparaSeguradosDeDivergentes() {
        NGridNode.HoldCounts counts = NGridNode.holdCounts(mixedHolds().values());
        assertEquals(2, counts.held(), "HELD confirmado e ACCEPT_PENDING contam; o ambíguo não");
        assertEquals(2, counts.diverged());
        assertEquals(new NGridNode.HoldCounts(0, 0), NGridNode.holdCounts(List.of()));
    }

    /** Mata o mutante Y10: o snapshot e os gauges de um nó real refletem holds diferentes de zero. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void noComHoldsPublicaAsContagensNoSnapshotENosGauges() throws Exception {
        try (NGridCluster cluster = NGrid.local(1).map("hold-gauges").start()) {
            NGridNode node = cluster.node(0);
            node.topicHoldStatusSourceForTest = TopicHoldSnapshotTest::mixedHolds;
            NGridOperationalSnapshot snapshot = node.operationalSnapshot();
            assertEquals(2, snapshot.topicsHeldAgainstLeader());
            assertEquals(2, snapshot.topicsHoldDiverged());
            assertEquals(2L, node.stats().getCurrentValueOrNull(NGridMetrics.TOPICS_HOLD_DIVERGED));
            assertEquals(2L, node.stats().getCurrentValueOrNull(NGridMetrics.TOPICS_HELD_AGAINST_LEADER));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void noSemHoldPublicaZerosNoSnapshotENosGauges() throws Exception {
        try (NGridCluster cluster = NGrid.local(1).map("hold-gauges").start()) {
            NGridNode node = cluster.node(0);
            NGridOperationalSnapshot snapshot = node.operationalSnapshot();
            assertEquals(0, snapshot.topicsHeldAgainstLeader());
            assertEquals(0, snapshot.topicsHoldDiverged());
            assertFalse(snapshot.handbackBlocked());
            assertEquals(0L, node.stats().getCurrentValueOrNull(NGridMetrics.TOPICS_HOLD_DIVERGED));
            assertEquals(0L, node.stats().getCurrentValueOrNull(NGridMetrics.TOPICS_HELD_AGAINST_LEADER));
            assertEquals(0L, node.stats().getCurrentValueOrNull(NGridMetrics.HANDBACK_BLOCKED));
        }
    }

    /** Um HELD confirmado, um HELD ambíguo (só lote ocioso), dois DIVERGED e um ACCEPT_PENDING. */
    private static Map<String, ReplicationManager.TopicHoldStatus> mixedHolds() {
        return Map.of(
                "map:a", status("map:a", ReplicationManager.TopicHoldState.HELD, false),
                "map:only-local", status("map:only-local", ReplicationManager.TopicHoldState.HELD, true),
                "map:b", status("map:b", ReplicationManager.TopicHoldState.DIVERGED, false),
                "map:c", status("map:c", ReplicationManager.TopicHoldState.DIVERGED, false),
                "map:d", status("map:d", ReplicationManager.TopicHoldState.ACCEPT_PENDING, false));
    }

    private static ReplicationManager.TopicHoldStatus status(String topic, ReplicationManager.TopicHoldState state,
                                                             boolean ambiguous) {
        return new ReplicationManager.TopicHoldStatus(topic, "leader", state, 8L, 8L, 0L, 1L, false, ambiguous);
    }
}
