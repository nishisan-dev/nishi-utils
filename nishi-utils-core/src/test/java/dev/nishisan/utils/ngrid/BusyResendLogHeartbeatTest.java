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
package dev.nishisan.utils.ngrid;

import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.replication.FollowerIngestMode;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.structures.DistributedMap;
import dev.nishisan.utils.ngrid.structures.NGridConfig;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.testsupport.VirtualThreadCarriers;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regressão em cluster (perfil {@code -Presilience}) da inanição de carriers pelo {@code ResendLog}:
 * três nós em processo, {@code RELAY_STREAM}, paralelismo 2 do scheduler de virtual threads e o
 * ResendLog do líder ocupado por 5 s, como um I/O lento de segmento. Os fetches dos seguidores
 * esperam pelo log em virtual threads; com o monitor do JDK 21 elas prendiam as duas carriers e os
 * batimentos de todos os pares sumiam pela duração inteira da espera.
 * <p>
 * O dono do lock é uma thread de plataforma presa num latch: para quem espera, é o mesmo que um I/O
 * de arquivo lento sob o lock (o I/O em si é compensado pelo scheduler; a espera de entrada no
 * monitor, não).
 * <p>
 * Fica no pacote raiz do NGrid porque o perfil {@code -Presilience} só inclui as classes de teste
 * desse pacote; o {@code ResendLog} e o seu gancho de teste são package-private em
 * {@code replication} e são alcançados por reflexão.
 */
class BusyResendLogHeartbeatTest {

    private static final Duration HEARTBEAT = Duration.ofMillis(500);
    private static final long HOLD_MS = 5_000L;
    private static final String MAP = "busy-resend-map";

    static {
        VirtualThreadCarriers.limitParallelism(2);
    }

    private record Beat(String pair, long nanos) {
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    @DisplayName("Batimentos seguem com o ResendLog do líder ocupado e paralelismo 2")
    void batimentosSeguemComOResendLogDoLiderOcupado() throws Exception {
        assertTrue(VirtualThreadCarriers.observedCarriers() <= 2,
                "o paralelismo 2 precisa valer nesta fork, senão o teste não prova nada");
        Path base = Files.createTempDirectory("busy-resend-log");
        NodeInfo[] infos = new NodeInfo[3];
        Set<Integer> used = new HashSet<>();
        for (int i = 0; i < 3; i++) {
            int port = freePort(used);
            used.add(port);
            infos[i] = new NodeInfo(NodeId.of("busy-" + (char) ('a' + i)), "127.0.0.1", port);
        }
        NGridNode[] nodes = new NGridNode[3];
        for (int i = 0; i < 3; i++) {
            NGridConfig.Builder builder = NGridConfig.builder(infos[i])
                    .dataDirectory(base.resolve("n" + i))
                    .replicationFactor(1)
                    .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                    .replicationOperationTimeout(Duration.ofSeconds(10))
                    .heartbeatInterval(HEARTBEAT);
            for (int j = 0; j < 3; j++) {
                if (j != i) {
                    builder.addPeer(infos[j]);
                }
            }
            nodes[i] = new NGridNode(builder.build());
        }
        ConcurrentLinkedQueue<Beat> beats = new ConcurrentLinkedQueue<>();
        AtomicBoolean stop = new AtomicBoolean();
        CountDownLatch release = new CountDownLatch(1);
        Thread writer = null;
        Thread holder = null;
        try {
            for (NGridNode node : nodes) {
                node.start();
            }
            ClusterTestUtils.awaitClusterConsensus(nodes);
            for (NGridNode node : nodes) {
                node.getMap(MAP, String.class, String.class);
            }
            for (NodeInfo info : infos) {
                String receiver = info.nodeId().value();
                nodeOf(nodes, info).transport().addListener(new TransportListener() {
                    @Override
                    public void onPeerConnected(NodeInfo peer) {
                    }

                    @Override
                    public void onPeerDisconnected(NodeId peerId) {
                    }

                    @Override
                    public void onMessage(ClusterMessage message) {
                        if (message.type() == MessageType.HEARTBEAT && message.source() != null) {
                            beats.add(new Beat(receiver + "<-" + message.source().value(), System.nanoTime()));
                        }
                    }
                });
            }
            NGridNode leader = awaitLeader(nodes);
            DistributedMap<String, String> map = leader.getMap(MAP, String.class, String.class);
            writer = Thread.ofPlatform().daemon().name("busy-resend-writer").start(() -> {
                int k = 0;
                while (!stop.get()) {
                    try {
                        map.put("k-" + (k++ % 200), "v-" + k);
                        Thread.sleep(20);
                    } catch (InterruptedException e) {
                        return;
                    } catch (RuntimeException e) {
                        // a escrita pode falhar enquanto o log está ocupado; segue tentando
                        sleepQuietly(100);
                    }
                }
            });
            Thread.sleep(3_000); // os seguidores entram em regime de fetch contínuo

            Object leaderLog = resendLogOf(leader, MapClusterService.TOPIC_PREFIX + MAP);
            Method runLocked = leaderLog.getClass().getDeclaredMethod("runLockedForTest", Runnable.class);
            runLocked.setAccessible(true);
            CountDownLatch held = new CountDownLatch(1);
            Runnable hold = () -> {
                held.countDown();
                try {
                    release.await(HOLD_MS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };
            holder = Thread.ofPlatform().name("busy-resend-holder").start(() -> {
                try {
                    runLocked.invoke(leaderLog, hold);
                } catch (ReflectiveOperationException e) {
                    throw new IllegalStateException("gancho de teste do ResendLog indisponível", e);
                }
            });
            assertTrue(held.await(5, TimeUnit.SECONDS), "o dono do lock não entrou");
            long holdStart = System.nanoTime();
            holder.join(HOLD_MS + 5_000);
            long holdEnd = System.nanoTime();
            Thread.sleep(3_000); // recuperação: um batimento atrasado ainda cai dentro da janela

            long worstGapMs = worstGapMillis(beats, holdStart, holdEnd + TimeUnit.SECONDS.toNanos(3));
            long limitMs = HEARTBEAT.toMillis() * 3;
            assertTrue(worstGapMs <= limitMs, "intervalo máximo entre batimentos com o ResendLog do líder ocupado foi "
                    + worstGapMs + " ms (limite " + limitMs + " ms): as carriers ficaram presas");
        } finally {
            stop.set(true);
            release.countDown();
            if (holder != null) {
                holder.join(10_000);
            }
            if (writer != null) {
                writer.interrupt();
            }
            for (NGridNode node : nodes) {
                if (node != null) {
                    try {
                        node.close();
                    } catch (IOException e) {
                        // encerramento best-effort no teste
                    }
                }
            }
        }
    }

    /** Maior intervalo entre batimentos consecutivos de um mesmo par que termina dentro da janela. */
    private static long worstGapMillis(ConcurrentLinkedQueue<Beat> beats, long from, long to) {
        Map<String, List<Long>> byPair = new TreeMap<>();
        for (Beat beat : beats) {
            byPair.computeIfAbsent(beat.pair(), k -> new ArrayList<>()).add(beat.nanos());
        }
        assertTrue(byPair.size() >= 6, "esperados batimentos dos seis pares, vistos: " + byPair.keySet());
        long worst = 0L;
        for (List<Long> arrivals : byPair.values()) {
            arrivals.sort(Long::compare);
            long previous = -1L;
            for (long arrival : arrivals) {
                if (arrival > to) {
                    break;
                }
                if (previous >= 0 && arrival >= from) {
                    worst = Math.max(worst, arrival - previous);
                }
                previous = arrival;
            }
            if (previous >= 0 && previous < to) {
                // Sem batimento até o fim da janela: o intervalo aberto também conta.
                worst = Math.max(worst, to - previous);
            }
        }
        return TimeUnit.NANOSECONDS.toMillis(worst);
    }

    /** O {@code ResendLog} do tópico no nó (tipos package-private de {@code replication}, por reflexão). */
    private static Object resendLogOf(NGridNode node, String topic) throws ReflectiveOperationException {
        Field field = ReplicationManager.class.getDeclaredField("resendLogStore");
        field.setAccessible(true);
        Object store = field.get(node.replicationManager());
        assertNotNull(store, "o op-log do líder precisa existir em RELAY_STREAM");
        Method logFor = store.getClass().getDeclaredMethod("logFor", String.class);
        logFor.setAccessible(true);
        return logFor.invoke(store, topic);
    }

    private static NGridNode awaitLeader(NGridNode[] nodes) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            for (NGridNode node : nodes) {
                if (node.coordinator().isLeader()) {
                    return node;
                }
            }
            Thread.sleep(100);
        }
        throw new AssertionError("nenhum líder eleito");
    }

    private static NGridNode nodeOf(NGridNode[] nodes, NodeInfo info) {
        for (NGridNode node : nodes) {
            if (node.transport().local().nodeId().equals(info.nodeId())) {
                return node;
            }
        }
        throw new AssertionError("nó não encontrado: " + info.nodeId());
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static int freePort(Set<Integer> avoid) throws IOException {
        for (int attempt = 0; attempt < 50; attempt++) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(true);
                socket.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = socket.getLocalPort();
                if (port > 0 && !avoid.contains(port)) {
                    return port;
                }
            }
        }
        throw new IOException("nenhuma porta livre");
    }
}
