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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regressão com dois nós reais: o líder grava o op-log do tópico na própria thread de quem chama
 * {@code put}/{@code offer}. Se essa thread chega interrompida, o tópico precisa seguir gravável.
 * Com E/S por {@code FileChannel}, a interrupção fechava o arquivo do segmento ativo e o líder
 * recusava toda escrita seguinte daquele tópico.
 * <p>
 * A própria escrita interrompida é gravada e replicada. Quem chama pode receber
 * {@code IllegalStateException("Replication operation interrupted")}, porque a espera pela
 * confirmação continua interrompível; nesse caso o resultado é indefinido para quem chama, mas a
 * escrita vale.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class InterruptedWriterOpLogTest {

    private static final String MAP = "profiles";
    private static final String QUEUE = "orders";

    @TempDir
    Path tempDir;

    /** O que quem chamou observou na escrita feita com a flag de interrupção ligada. */
    private record InterruptedCall(RuntimeException failure, boolean flagKept) {
    }

    @Test
    @DisplayName("put de thread interrompida não deixa o mapa do líder sem escrita")
    void putDeThreadInterrompidaNaoImpedeAsEscritasSeguintes() throws Exception {
        try (NGridCluster cluster = NGrid.local(2).map(MAP).dataDir(tempDir).start()) {
            NGridNode leader = readyLeader(cluster);
            NGridNode follower = followerOf(cluster, leader);
            DistributedMap<String, String> map = leader.getMap(MAP, String.class, String.class);
            DistributedMap<String, String> replica = follower.getMap(MAP, String.class, String.class);
            map.put("before", "0");
            await(() -> "0".equals(local(replica, "before")), "o seguidor não recebeu a escrita inicial");

            InterruptedCall call = callInterrupted(() -> map.put("interrupted", "1"));

            for (int i = 0; i < 5; i++) {
                map.put("after-" + i, "v" + i);
            }
            assertTrue(call.flagKept(), "a flag de interrupção de quem chamou precisa continuar ligada");
            assertOnlyTheWaitWasInterrupted(call);
            for (DistributedMap<String, String> copy : List.of(map, replica)) {
                await(() -> "1".equals(local(copy, "interrupted")), "a escrita interrompida foi perdida");
                for (int i = 0; i < 5; i++) {
                    String key = "after-" + i;
                    String expected = "v" + i;
                    await(() -> expected.equals(local(copy, key)), "escrita posterior ausente: " + key);
                }
                assertEquals("0", local(copy, "before"));
            }
        }
    }

    @Test
    @DisplayName("offer de thread interrompida não deixa a fila do líder sem escrita")
    void offerDeThreadInterrompidaNaoImpedeAsEscritasSeguintes() throws Exception {
        String topic = "queue:" + QUEUE;
        try (NGridCluster cluster = NGrid.local(2).queue(QUEUE).dataDir(tempDir).start()) {
            NGridNode leader = readyLeader(cluster);
            NGridNode follower = followerOf(cluster, leader);
            DistributedQueue<String> queue = leader.getQueue(QUEUE, String.class);
            queue.offer("before");
            await(() -> appliedSequence(follower, topic) == 1L, "o seguidor não recebeu a escrita inicial");

            InterruptedCall call = callInterrupted(() -> queue.offer("interrupted"));

            List<String> expected = new ArrayList<>(List.of("before", "interrupted"));
            for (int i = 0; i < 5; i++) {
                queue.offer("after-" + i);
                expected.add("after-" + i);
            }
            assertTrue(call.flagKept(), "a flag de interrupção de quem chamou precisa continuar ligada");
            assertOnlyTheWaitWasInterrupted(call);
            await(() -> appliedSequence(follower, topic) == expected.size(),
                    "o seguidor não aplicou todas as escritas da fila");
            DistributedQueueConsumer<String> consumer = queue.openConsumer("group", "consumer");
            List<String> consumed = new ArrayList<>();
            for (int i = 0; i < expected.size(); i++) {
                consumer.poll().ifPresent(consumed::add);
            }
            assertEquals(expected, consumed);
        }
    }

    /** A escrita interrompida ou retorna, ou falha só na espera; nunca na gravação do op-log. */
    private static void assertOnlyTheWaitWasInterrupted(InterruptedCall call) {
        if (call.failure() != null) {
            assertEquals("Replication operation interrupted", call.failure().getMessage());
        }
    }

    /** Executa {@code body} numa thread própria com a flag de interrupção já ligada. */
    private static InterruptedCall callInterrupted(Runnable body) throws InterruptedException {
        InterruptedCall[] result = new InterruptedCall[1];
        Thread caller = Thread.ofPlatform().name("interrupted-writer").start(() -> {
            Thread.currentThread().interrupt();
            RuntimeException failure = null;
            try {
                body.run();
            } catch (RuntimeException e) {
                failure = e;
            }
            result[0] = new InterruptedCall(failure, Thread.currentThread().isInterrupted());
        });
        caller.join(TimeUnit.SECONDS.toMillis(60));
        assertFalse(caller.isAlive(), "a chamada interrompida não retornou");
        return result[0];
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

    private static String local(DistributedMap<String, String> map, String key) {
        return map.getOptional(key, Consistency.EVENTUAL).orElse(null);
    }

    private static long appliedSequence(NGridNode node, String topic) {
        var status = node.replicationManager().getTopicReplicationStatuses().get(topic);
        return status == null ? 0L : status.nextExpectedSequence() - 1L;
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            Thread.sleep(20);
        }
    }
}
