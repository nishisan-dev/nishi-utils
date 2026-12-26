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
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Dois nós reais que lideraram sem se ver: quando se encontram, um instala a cópia do outro e perde o que tinha
 * confirmado. A perda é provada pelo conteúdo da fila que restou, e o aviso tem de sair com ela.
 */
@Timeout(value = 180, unit = TimeUnit.SECONDS)
class LocalWritesDiscardedRealNodesTest {

    private static final String QUEUE = "q";
    private static final String MARKER = "NGRID_SNAPSHOT_MAY_DISCARD_LOCAL_WRITES";
    private static final int KEPT = 10;
    private static final int LOST = 30;

    @TempDir
    Path tempDir;
    private NGridNode winner;
    private NGridNode loser;
    private final List<String> markers = new CopyOnWriteArrayList<>();
    private final Logger logger = Logger.getLogger(ReplicationManager.class.getName());
    private final Handler handler = new Handler() {
        @Override
        public void publish(LogRecord record) {
            if (record.getMessage() != null && record.getMessage().startsWith(MARKER)
                    && record.getMessage().contains(" topic=queue:" + QUEUE + " ")) {
                markers.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };

    @BeforeEach
    void setUp() {
        logger.addHandler(handler);
    }

    @AfterEach
    void tearDown() throws IOException {
        logger.removeHandler(handler);
        if (loser != null) {
            loser.close();
        }
        if (winner != null) {
            winner.close();
        }
    }

    @Test
    void escritasPerdidasNoReencontroDeDoisLideresSaemNoAviso() throws Exception {
        int port = freePort(0);
        NodeInfo winnerInfo = new NodeInfo(NodeId.of("node-1"), "127.0.0.1", port, Set.of(), 100);
        NodeInfo loserInfo = new NodeInfo(NodeId.of("node-2"), "127.0.0.1", freePort(port), Set.of(), 50);
        winner = startAlone(winnerInfo);
        loser = startAlone(loserInfo);
        write(winner, "kept-", KEPT);
        write(loser, "lost-", LOST); // à frente: só uma cópia o traz de volta para a linhagem do vencedor

        loser.join(winnerInfo);

        awaitCondition(() -> !loser.coordinator().isLeader() && !markers.isEmpty()
                && frontier(loser.replicationManager(), "queue:" + QUEUE) == KEPT, 90_000,
                "o perdedor deveria instalar a cópia do vencedor");
        assertTrue(winner.coordinator().isLeader());
        List<String> expected = new ArrayList<>();
        for (int item = 0; item < KEPT; item++) {
            expected.add("kept-" + item);
        }
        assertEquals(expected, drain(winner), "as escritas do perdedor não estão em lugar nenhum");
        assertEquals(1, markers.size(), () -> "um aviso: " + markers);
        assertTrue(markers.get(0).contains(" node=node-2 "), markers.get(0));
        assertTrue(markers.get(0).contains(" source=node-1 "), markers.get(0));
        assertTrue(markers.get(0).contains(" atMost=" + LOST + " seq=[1.." + LOST + "] "), markers.get(0));
        assertTrue(markers.get(0).contains(" sourceReportedUpTo=unknown "), markers.get(0));
        assertTrue(loser.replicationManager().getLocalWritesDiscardedUpperBound() >= LOST);
        assertEquals(0L, winner.replicationManager().getLocalWritesDiscardedUpperBound());
    }

    private NGridNode startAlone(NodeInfo self) throws Exception {
        NGridNode node = new NGridNode(NGridConfig.builder(self)
                .dataDirectory(Files.createDirectories(tempDir.resolve(self.nodeId().toString())))
                .replicationFactor(1)
                .replicationOperationTimeout(Duration.ofSeconds(10))
                .heartbeatInterval(Duration.ofMillis(300))
                .pairMode(true)
                .minClusterSize(1)
                .bootDiscoveryWindow(Duration.ofSeconds(2))
                .build());
        node.start();
        node.getQueue(QUEUE, String.class);
        awaitCondition(() -> node.coordinator().isLeader() && !node.replicationManager().isLeaderSyncing(), 60_000,
                "o nó não assumiu a liderança sozinho");
        return node;
    }

    private static void write(NGridNode leader, String prefix, int items) {
        DistributedQueue<String> queue = leader.getQueue(QUEUE, String.class);
        for (int item = 0; item < items; item++) {
            queue.offer(prefix + item);
        }
    }

    private static List<String> drain(NGridNode leader) {
        DistributedQueue<String> queue = leader.getQueue(QUEUE, String.class);
        List<String> items = new ArrayList<>();
        for (Optional<String> item = queue.poll(); item.isPresent(); item = queue.poll()) {
            items.add(item.get());
        }
        return items;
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
