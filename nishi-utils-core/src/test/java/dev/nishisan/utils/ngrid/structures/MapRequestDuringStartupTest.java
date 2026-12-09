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

import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A node that already accepts connections but is still registering its configured maps (the
 * {@code mapRegistrationBarrier} seam holds the registration indefinitely) must answer a map
 * {@code CLIENT_REQUEST}. Without an answer, whoever adopted it as leader hangs in
 * {@code DistributedMap.invokeLeader} until the transport request timeout.
 * <p>
 * During startup the answer must be "Not the leader", which the caller retries with backoff. "Map not
 * found" would make the strong read fall back to the caller's local replica. After startup the old
 * contract holds: an unknown map answers "Map not found".
 */
class MapRequestDuringStartupTest {

    private static final String CATALOG_MAP = "catalog";
    private static final String NODES_MAP = "nodes";
    /** Well below the transport request timeout: a real answer arrives in milliseconds. */
    private static final long ANSWER_TIMEOUT_SECONDS = 5;

    private final List<NGridNode> running = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (NGridNode node : running) {
            try {
                node.close();
            } catch (IOException | RuntimeException ignored) {
                // best-effort teardown
            }
        }
        running.clear();
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void pedidoDeMapaDuranteOStartRecebeNotTheLeaderEmVezDeFicarSemResposta() throws Exception {
        NodeInfo requesterInfo = new NodeInfo(NodeId.of("startup-a"), "127.0.0.1", allocateFreeLocalPort(), Set.of(), 10);
        NodeInfo startingInfo = new NodeInfo(NodeId.of("startup-b"), "127.0.0.1", allocateFreeLocalPort(), Set.of(), 100);
        Path base = Files.createTempDirectory("ngrid-map-request-startup");

        NGridNode requester = newNode(requesterInfo, Files.createDirectories(base.resolve("a")), name -> { },
                startingInfo);
        running.add(requester);
        requester.start();

        CountDownLatch registrationBlocked = new CountDownLatch(1);
        CountDownLatch releaseRegistration = new CountDownLatch(1);
        NGridNode starting = newNode(startingInfo, Files.createDirectories(base.resolve("b")), name -> {
            if (CATALOG_MAP.equals(name)) {
                registrationBlocked.countDown();
                awaitLatch(releaseRegistration);
            }
        }, requesterInfo);
        running.add(starting);
        AtomicReference<Throwable> startFailure = new AtomicReference<>();
        Thread starter = new Thread(() -> {
            try {
                starting.start();
            } catch (Throwable t) {
                startFailure.set(t);
            }
        }, "startup-b-start");
        starter.start();
        try {
            assertTrue(registrationBlocked.await(60, TimeUnit.SECONDS), "o seam deve prender o registro do catálogo");
            // The starting node's transport is already up. Wait for the link in both directions: the request
            // does not depend on dialing and the answer has a route back, so only the absence of a
            // responder leaves the request unanswered.
            awaitConnected(requester, startingInfo.nodeId());
            awaitConnected(starting, requesterInfo.nodeId());

            // A map whose registration is held and a map that has not started registering yet.
            for (String mapName : List.of(CATALOG_MAP, NODES_MAP)) {
                ClientResponsePayload answer = request(requester, startingInfo.nodeId(), "map.get:" + mapName,
                        "nó ainda registrando os mapas (" + mapName + ")");
                assertFalse(answer.success(), "nó ainda subindo não serve o mapa " + mapName);
                assertEquals("Not the leader", answer.error(),
                        "durante o start a resposta tem que ser a que o chamador repete, não 'Map not found'");
            }
        } finally {
            releaseRegistration.countDown();
        }
        starter.join(TimeUnit.SECONDS.toMillis(60));
        assertFalse(starter.isAlive(), "o start deve terminar depois de soltar o registro do catálogo");
        if (startFailure.get() != null) {
            throw new AssertionError("start falhou", startFailure.get());
        }

        // After startup the old contract holds: an unknown map answers "Map not found".
        ClientResponsePayload unknown = request(requester, startingInfo.nodeId(), "map.get:does-not-exist",
                "nó pronto, mapa desconhecido");
        assertFalse(unknown.success());
        assertEquals("Map not found: does-not-exist", unknown.error());
        // And a registered map is served by the map itself (leader or not, there is an answer).
        assertNotNull(request(requester, startingInfo.nodeId(), "map.get:" + CATALOG_MAP, "nó pronto, mapa registrado"));
    }

    // ---- helpers ----

    private static ClientResponsePayload request(NGridNode from, NodeId destination, String command, String context)
            throws InterruptedException {
        ClusterMessage request = ClusterMessage.request(MessageType.CLIENT_REQUEST, command,
                from.transport().local().nodeId(), destination,
                new ClientRequestPayload(UUID.randomUUID(), command, "any-key"));
        try {
            return from.transport().sendAndAwait(request).get(ANSWER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .payload(ClientResponsePayload.class);
        } catch (TimeoutException e) {
            return fail("pedido " + command + " ficou sem resposta por " + ANSWER_TIMEOUT_SECONDS + " s (" + context + ")");
        } catch (ExecutionException e) {
            return fail("pedido " + command + " falhou no transporte (" + context + ")", e.getCause());
        }
    }

    private static void awaitConnected(NGridNode from, NodeId peer) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            if (from.transport().isConnected(peer)) {
                return;
            }
            Thread.sleep(50);
        }
        fail("sem conexão com " + peer + " em 60 s");
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(120, TimeUnit.SECONDS)) {
                throw new IllegalStateException("seam latch not released in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted on the seam latch", e);
        }
    }

    private static NGridNode newNode(NodeInfo self, Path dir, Consumer<String> barrier, NodeInfo peer) {
        NGridConfig.Builder builder = NGridConfig.builder(self)
                .dataDirectory(dir)
                .replicationFactor(1)
                .heartbeatInterval(Duration.ofMillis(200))
                .minClusterSize(1)
                .addPeer(peer);
        for (String mapName : List.of(CATALOG_MAP, NODES_MAP)) {
            builder.addMap(MapConfig.builder(mapName).persistenceMode(NMapPersistenceMode.DISABLED).build());
        }
        return new NGridNode(builder.build(), barrier);
    }

    private static int allocateFreeLocalPort() throws IOException {
        try (ServerSocket socket = new ServerSocket()) {
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            return socket.getLocalPort();
        }
    }
}
