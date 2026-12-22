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
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.metrics.NGridMetrics;
import dev.nishisan.utils.ngrid.replication.ReplicationHandler;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link LeaderStatusWriter} sobre um nó real que lidera, inclusive quando ele deixa de liderar durante a espera. A
 * recusa de um seguidor, sem encaminhar ao líder, precisa de dois nós: ver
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

    /**
     * Um líder de verdade perde a liderança enquanto a gravação espera a confirmação: a aplicação local fica presa
     * numa barreira e o coordenador é parado, o que o faz deixar a liderança e falhar as gravações pendentes. Com um
     * só nó, e parado, ninguém o reelege. O resultado é "não confirmado", e a gravação vale depois.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void liderancaPerdidaNaEsperaDaConfirmacaoViraNotLeaderComAGravacaoAindaEmCurso() throws Exception {
        try (NGridCluster cluster = NGrid.local(1)
                .map(CatalogService.CATALOG_MAP)
                .map(CatalogService.NODES_MAP)
                .map(CatalogService.GEOMETRIES_MAP)
                .start()) {
            NGridNode node = cluster.node(0);
            GatedHandler handler = new GatedHandler();
            node.replicationManager().registerHandler(MapClusterService.topicFor(CatalogService.NODES_MAP), handler);
            LeaderStatusWriter writer = LeaderStatusWriter.of(node);
            try {
                CompletableFuture<Void> write = CompletableFuture.runAsync(() -> writer.putNodeStatusAsLeader(
                        new StorageNodeStatus("storage-a", NodeState.ACTIVE, 1L, 0L, 0L, 1_000L)));
                assertTrue(handler.started.await(30, TimeUnit.SECONDS), "o líder aceitou a gravação");
                assertTrue(node.coordinator().isLeader());
                assertFalse(write.isDone(), "a gravação espera a aplicação");

                node.coordinator().stop();

                ExecutionException failure = assertThrows(ExecutionException.class,
                        () -> write.get(30, TimeUnit.SECONDS));
                LeaderStatusWriter.NotLeaderException refused = assertInstanceOf(
                        LeaderStatusWriter.NotLeaderException.class, failure.getCause());
                assertTrue(refused.getMessage().contains("não confirmado"), refused.getMessage());
                assertTrue(refused.getCause().getCause().getMessage().startsWith("Lost leadership"),
                        "falhou na espera, e não na entrada: " + refused.getCause().getCause());
            } finally {
                handler.release.countDown();
            }
            assertTrue(handler.finished.await(30, TimeUnit.SECONDS), "a gravação não confirmada foi aplicada");
        }
    }

    /** Segura a aplicação local da gravação até {@link #release}. */
    private static final class GatedHandler implements ReplicationHandler {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch finished = new CountDownLatch(1);

        @Override
        public void apply(UUID operationId, Object payload) throws Exception {
            started.countDown();
            if (!release.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("barreira não liberada");
            }
            finished.countDown();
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
