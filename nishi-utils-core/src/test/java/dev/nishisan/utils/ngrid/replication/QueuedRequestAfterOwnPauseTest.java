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
package dev.nishisan.utils.ngrid.replication;

import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.map.EncodedCommand;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.map.MapReplicationCodec;
import dev.nishisan.utils.ngrid.map.MapReplicationCommand;
import dev.nishisan.utils.ngrid.structures.DistributedMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.HOLD_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.INTERVAL_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.TIMEOUT_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.await;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.millisSince;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pedido de gravação de outro nó que ficou parado na conexão enquanto o líder estava parado (8.16.0). Quem o mandou já
 * desistiu e talvez tenha repetido no substituto; atendido por quem acabou de acordar, ele grava por cima. Tem de ser
 * recusado antes de o nó perceber a parada (ele ainda se diz líder) e depois (ele não pode já ter se reelegido).
 */
@Timeout(60)
class QueuedRequestAfterOwnPauseTest {

    private static final NodeInfo LOCAL = new NodeInfo(NodeId.of("queued-local"), "127.0.0.1", 1, Set.of(), 100);
    private static final NodeInfo SENDER = new NodeInfo(NodeId.of("queued-sender"), "127.0.0.1", 2, Set.of(), 50);
    private static final NodeInfo THIRD = new NodeInfo(NodeId.of("queued-third"), "127.0.0.1", 3, Set.of(), 10);
    private static final String PUT = "map.put:" + MapClusterService.DEFAULT_MAP_NAME;

    @TempDir
    Path directory;

    private CoordinatorHarness node;
    private ReplicationManager manager;
    private MapClusterService<String, String> service;

    @BeforeEach
    void setUp() throws Exception {
        node = new CoordinatorHarness(LOCAL, false, Duration.ofSeconds(30), SENDER, THIRD);
        manager = new ReplicationManager(node.transport, node.coordinator,
                ReplicationConfig.builder(1).strictConsistency(false)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(Duration.ofSeconds(5))
                        .dataDirectory(directory).build());
        service = new MapClusterService<>(manager);
        new DistributedMap<>(node.transport, node.coordinator, service);
        manager.start();
        node.start();
        node.say(SENDER, false, 0L, 1L);
        node.say(THIRD, false, 0L, 1L);
        await(() -> node.coordinator.isLeader() && !manager.isLeaderSyncing(), "deve liderar e servir");
        assertTrue(requestPut("antes").success(), "o líder saudável atende o pedido de outro nó");
        assertEquals(1L, manager.getGlobalSequence());
    }

    @AfterEach
    void tearDown() throws Exception {
        manager.close();
        node.close();
    }

    @Test
    void pedidoAtendidoAntesDePerceberAParadaERecusadoENaoEntraNoLog() throws Exception {
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(TIMEOUT_MS + 2L * INTERVAL_MS);
            assertTrue(node.coordinator.isLeader(), "ainda não percebeu a parada");
            assertFalse(requestPut("presa").success(), "gravou no mandato que já acabou");
            assertNotWritten("presa");
        }
    }

    @Test
    void pedidoAtendidoDepoisDaDescidaERecusadoPorqueONoNaoSeReelegeu() throws Exception {
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(TIMEOUT_MS + 2L * INTERVAL_MS);
        }
        long woke = System.nanoTime();
        await(() -> node.views.get(node.views.size() - 1).leader() == null || node.views.size() > 2, "deve descer ao acordar");
        node.hearLate(SENDER, false, 1L, 1L, 1L); // a fila: ninguém dizia liderar
        ClientResponsePayload response = requestPut("presa");
        assertTrue(millisSince(woke) < HOLD_MS, "o teste precisa caber na segura");
        assertFalse(response.success(), "gravou num mandato novo, tomado com a fila");
        assertEquals("Not the leader", response.error());
        assertNotWritten("presa");
    }

    // ------------------------------------------------------------------ apoio

    /** O pedido do outro nó, como chega da rede; devolve a resposta que o nó local mandou. */
    private ClientResponsePayload requestPut(String key) {
        ClusterMessage request = ClusterMessage.request(MessageType.CLIENT_REQUEST, PUT, SENDER.nodeId(), LOCAL.nodeId(),
                new ClientRequestPayload(UUID.randomUUID(), PUT,
                        new EncodedCommand(MapReplicationCodec.encode(MapReplicationCommand.put(key, "valor")))));
        node.transport.deliver(request);
        List<ClusterMessage> responses = node.transport.sentOfType(MessageType.CLIENT_RESPONSE).stream()
                .filter(sent -> sent.correlationId().equals(Optional.of(request.messageId()))).toList();
        assertEquals(1, responses.size(), "uma resposta por pedido");
        return responses.get(0).payload(ClientResponsePayload.class);
    }

    private void assertNotWritten(String key) {
        assertEquals(1L, manager.getGlobalSequence(), "a escrita recusada foi numerada");
        assertEquals(Optional.empty(), service.get(key));
    }
}
