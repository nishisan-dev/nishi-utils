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
package dev.nishisan.utils.ngrid.replication;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.DistributedQueue;
import dev.nishisan.utils.ngrid.structures.NGridConfig;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Dois nós reais: quando terminam iguais, a conferência não avisa. Cada caso para a escrita antes do evento, porque
 * trocar de líder sob escrita diverge de verdade, e aí o aviso é o certo. A igualdade é provada antes, pelo
 * {@code operationId} de cada sequência dos dois logs em disco; só então um aviso é falso.
 */
@Timeout(value = 180, unit = TimeUnit.SECONDS)
class LeaderDivergenceNoFalseAlarmTest {

    private static final String QUEUE = "q";
    private static final String TOPIC = "queue:" + QUEUE;

    @TempDir
    Path tempDir;
    private NodeInfo preferredInfo;
    private NodeInfo otherInfo;
    private NGridNode preferred;
    private NGridNode other;
    private int written;
    private long alarms;
    private final List<String> warnings = new CopyOnWriteArrayList<>();
    private final Handler handler = new Handler() {
        @Override
        public void publish(LogRecord record) {
            if (record.getMessage() != null && record.getMessage().startsWith("NGRID_LEADER_DIVERGENCE ")) {
                warnings.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };
    private final Logger logger = Logger.getLogger(ReplicationManager.class.getName());

    @BeforeEach
    void setUp() throws Exception {
        logger.addHandler(handler);
        int port = freePort(0);
        preferredInfo = new NodeInfo(NodeId.of("node-1"), "127.0.0.1", port, Set.of(), 100);
        otherInfo = new NodeInfo(NodeId.of("node-2"), "127.0.0.1", freePort(port), Set.of(), 50);
        preferred = start(preferredInfo, otherInfo);
        awaitServing(preferred);
        other = start(otherInfo, preferredInfo);
        write(preferred, 30);
        awaitLevel();
    }

    @AfterEach
    void tearDown() throws Exception {
        logger.removeHandler(handler);
        stop(preferred);
        stop(other);
    }

    @Test
    void reinicioLimpoDoSeguidorNaoAvisa() throws Exception {
        stop(other);
        write(preferred, 10);
        other = start(otherInfo, preferredInfo);
        awaitLevel();
        assertEquals(0L, other.replicationManager().getSyncRequestCount(), "sem cópia, a conferência é que decide");
        write(preferred, 5);

        assertEqualAndSilent();
    }

    /** Depois de uma queda o seguidor sempre refaz o tópico por cópia, então não há o que comparar. */
    @Test
    void reinicioSujoDoSeguidorRefazPorCopiaSemAvisar() throws Exception {
        stop(other);
        assertTrue(Files.deleteIfExists(replicationDir(otherInfo).resolve("relay").resolve(RelayStore.CLEAN_MARKER)));
        write(preferred, 10);
        other = start(otherInfo, preferredInfo);
        awaitLevel();
        assertTrue(other.replicationManager().getSyncRequestCount() > 0L, "o tópico deveria vir de uma cópia");
        write(preferred, 5);

        assertEqualAndSilent();
    }

    /** Líder para em dia, o outro assume e escreve, o antigo volta, segue, recebe a devolução e volta a liderar. */
    @Test
    void trocaLimpaEDevolucaoConcluidaNaoAvisam() throws Exception {
        stop(preferred);
        awaitServing(other);
        write(other, 10);
        preferred = start(preferredInfo, otherInfo);
        awaitServing(preferred);
        awaitCondition(() -> !other.coordinator().isLeader(), 20_000, "o interino não deixou a liderança");
        write(preferred, 5);

        assertEqualAndSilent();
    }

    private void assertEqualAndSilent() throws Exception {
        awaitLevel();
        stop(preferred);
        stop(other);

        Map<Long, UUID> first = operations(preferredInfo);
        Map<Long, UUID> second = operations(otherInfo);
        first.keySet().retainAll(second.keySet());
        second.keySet().retainAll(first.keySet());
        assertTrue(first.size() >= 5, "os logs têm de se cruzar para provar alguma coisa: " + first.size());
        assertEquals(first, second, "os nós têm de terminar iguais para um aviso ser falso");
        assertEquals(List.of(), warnings);
        assertEquals(0L, alarms);
    }

    private Map<Long, UUID> operations(NodeInfo info) {
        ResendLogStore store = new ResendLogStore(replicationDir(info).resolve("resend-log"), 1_000, Duration.ZERO, 0L,
                Duration.ZERO, 1_000_000L, 0, false);
        try {
            return store.read(TOPIC, 1L, Long.MAX_VALUE).stream()
                    .collect(Collectors.toMap(RelayEntry::sequence, RelayEntry::operationId));
        } finally {
            store.close();
        }
    }

    private Path replicationDir(NodeInfo info) {
        return tempDir.resolve(info.nodeId().toString()).resolve("replication");
    }

    private NGridNode start(NodeInfo self, NodeInfo peer) throws IOException {
        NGridNode node = new NGridNode(NGridConfig.builder(self)
                .addPeer(peer)
                .dataDirectory(Files.createDirectories(tempDir.resolve(self.nodeId().toString())))
                .replicationFactor(1)
                .replicationOperationTimeout(Duration.ofSeconds(10))
                .heartbeatInterval(Duration.ofMillis(300))
                .pairMode(true)
                .minClusterSize(1)
                .bootDiscoveryWindow(Duration.ofSeconds(2))
                .affinityHandbackMode(true)
                .handoverMaxDuration(Duration.ofSeconds(20))
                .handoverRequestTimeout(Duration.ofSeconds(5))
                .handoverCooldown(Duration.ofSeconds(2))
                .build());
        node.start();
        node.getQueue(QUEUE, String.class);
        return node;
    }

    private void stop(NGridNode node) throws IOException {
        if (node == null) {
            return;
        }
        alarms += node.replicationManager().getLeaderDivergenceCount();
        node.close();
        if (node == preferred) {
            preferred = null;
        } else {
            other = null;
        }
    }

    private void write(NGridNode leader, int items) throws InterruptedException {
        DistributedQueue<String> queue = leader.getQueue(QUEUE, String.class);
        for (int i = 0; i < items; i++) {
            awaitCondition(() -> {
                try {
                    queue.offer("item-" + written);
                    return true;
                } catch (RuntimeException e) {
                    return false; // portão da promoção ou devolução em curso
                }
            }, 20_000, "a escrita não foi aceita");
            written++;
        }
    }

    private void awaitServing(NGridNode node) throws InterruptedException {
        awaitCondition(() -> node.coordinator().isLeader() && !node.replicationManager().isLeaderSyncing(), 60_000,
                "o nó não assumiu a liderança");
    }

    /** Os dois nós na mesma posição, com tudo o que foi escrito. */
    private void awaitLevel() throws InterruptedException {
        awaitCondition(() -> frontier(preferred.replicationManager(), TOPIC) >= written
                && frontier(preferred.replicationManager(), TOPIC) == frontier(other.replicationManager(), TOPIC),
                60_000, "os nós não ficaram na mesma posição");
    }

    private static int freePort(int avoid) throws IOException {
        while (true) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(true);
                socket.bind(new InetSocketAddress("127.0.0.1", 0));
                if (socket.getLocalPort() != avoid) {
                    return socket.getLocalPort();
                }
            }
        }
    }
}
