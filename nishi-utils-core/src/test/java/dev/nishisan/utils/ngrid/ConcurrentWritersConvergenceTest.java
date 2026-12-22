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

import dev.nishisan.utils.ngrid.structures.Consistency;
import dev.nishisan.utils.ngrid.structures.DistributedMap;
import dev.nishisan.utils.ngrid.structures.DistributedQueue;
import dev.nishisan.utils.ngrid.structures.DistributedQueueConsumer;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Dois nós reais: com escritas concorrentes, o estado do líder é o que resulta da ordem do op-log, a mesma que o
 * seguidor aplica.
 *
 * <p>Até a 8.15.0 o líder aplicava num pool, sem ordem por tópico, e os dois nós podiam ficar diferentes para sempre.
 * São testes de carga: sem a correção falham em parte das execuções, não em todas. A regressão determinística está em
 * {@code LeaderApplyOrderTest}.
 */
@Timeout(value = 180, unit = TimeUnit.SECONDS)
class ConcurrentWritersConvergenceTest {

    private static final String MAP = "profiles";
    private static final String QUEUE = "orders";
    private static final int WRITERS = 4;

    @TempDir
    Path tempDir;

    @Test
    void escritoresConcorrentesNasMesmasChavesDeixamOsDoisNosIguais() throws Exception {
        int keys = 50;
        int writesPerWriter = 1_000;
        String topic = "map:" + MAP;
        try (NGridCluster cluster = NGrid.local(2).map(MAP).dataDir(tempDir).start()) {
            NGridNode leader = readyLeader(cluster);
            NGridNode follower = followerOf(cluster, leader);
            DistributedMap<String, String> map = leader.getMap(MAP, String.class, String.class);
            DistributedMap<String, String> replica = follower.getMap(MAP, String.class, String.class);

            runWriters(writer -> {
                for (int i = 0; i < writesPerWriter; i++) {
                    map.put("key-" + (i % keys), writer + "-" + i);
                }
            });

            long total = (long) WRITERS * writesPerWriter;
            await(() -> appliedSequence(leader, topic) == total && appliedSequence(follower, topic) == total,
                    "os dois nós devem aplicar todas as escritas");
            assertEquals(localState(replica, keys), localState(map, keys), "líder e seguidor ficaram diferentes");
        }
    }

    @Test
    void ofertasDeThreadInterrompidaSaemDaFilaNaOrdemEmQueForamFeitas() throws Exception {
        int offersPerWriter = 150;
        try (NGridCluster cluster = NGrid.local(2).queue(QUEUE).dataDir(tempDir).start()) {
            NGridNode leader = readyLeader(cluster);
            DistributedQueue<String> queue = leader.getQueue(QUEUE, String.class);

            runWriters(writer -> {
                for (int i = 0; i < offersPerWriter; i++) {
                    // Interrompida, a chamada volta sem esperar a aplicação, e a próxima é emitida com esta por aplicar.
                    Thread.currentThread().interrupt();
                    try {
                        queue.offer(writer + "-" + i);
                    } catch (IllegalStateException e) {
                        assertEquals("Replication operation interrupted", e.getMessage());
                    } finally {
                        Thread.interrupted();
                    }
                }
            });

            int total = WRITERS * offersPerWriter;
            await(() -> appliedSequence(leader, "queue:" + QUEUE) == total, "o líder deve aplicar todas as ofertas");
            Map<String, List<Integer>> consumedByWriter = new TreeMap<>();
            DistributedQueueConsumer<String> consumer = queue.openConsumer("group", "consumer");
            for (int i = 0; i < total; i++) {
                String[] item = consumer.poll().orElseThrow().split("-");
                consumedByWriter.computeIfAbsent(item[0], ignored -> new ArrayList<>()).add(Integer.valueOf(item[1]));
            }
            List<Integer> inOrder = new ArrayList<>();
            for (int i = 0; i < offersPerWriter; i++) {
                inOrder.add(i);
            }
            assertEquals(WRITERS, consumedByWriter.size());
            consumedByWriter.forEach((writer, items) -> assertEquals(inOrder, items, "ordem do escritor " + writer));
        }
    }

    /** Roda os escritores ao mesmo tempo e repassa a primeira falha. */
    private static void runWriters(IntConsumer body) throws InterruptedException {
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        List<Thread> threads = new ArrayList<>();
        for (int w = 0; w < WRITERS; w++) {
            int writer = w;
            threads.add(Thread.ofPlatform().name("writer-" + w).start(() -> {
                try {
                    body.accept(writer);
                } catch (Throwable t) {
                    failures.add(t);
                }
            }));
        }
        for (Thread thread : threads) {
            thread.join();
        }
        assertEquals(List.of(), failures);
    }

    private static Map<String, String> localState(DistributedMap<String, String> map, int keys) {
        Map<String, String> state = new TreeMap<>();
        for (int i = 0; i < keys; i++) {
            String key = "key-" + i;
            state.put(key, map.getOptional(key, Consistency.EVENTUAL).orElse("(ausente)"));
        }
        return state;
    }

    private static NGridNode readyLeader(NGridCluster cluster) throws InterruptedException {
        await(() -> cluster.leader().filter(node -> !node.replicationManager().isLeaderSyncing()
                && !node.replicationManager().isJoinQuiescing()
                && node.coordinator().hasValidLease()).isPresent(), "nenhum líder pronto");
        return cluster.leader().orElseThrow();
    }

    private static NGridNode followerOf(NGridCluster cluster, NGridNode leader) {
        return cluster.nodes().stream().filter(node -> node != leader).findFirst().orElseThrow();
    }

    private static long appliedSequence(NGridNode node, String topic) {
        var status = node.replicationManager().getTopicReplicationStatuses().get(topic);
        return status == null ? 0L : status.nextExpectedSequence() - 1L;
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            Thread.sleep(20);
        }
    }
}
