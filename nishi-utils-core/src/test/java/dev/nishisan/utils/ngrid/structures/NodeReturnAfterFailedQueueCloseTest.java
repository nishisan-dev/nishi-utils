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
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.queue.QueueClusterService;
import dev.nishisan.utils.queue.NQueue;
import dev.nishisan.utils.queue.NQueueFaults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * O disco de uma fila falha num dos três nós, com itens confirmados só em memória, e o nó fecha. Quando volta, com o
 * disco bom, ele precisa buscar esses itens nos outros antes de liderar: a posição aplicada já os conta, e, se ele
 * confiasse nela, os itens sumiriam do cluster na hora em que assumisse.
 */
@Timeout(value = 300, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class NodeReturnAfterFailedQueueCloseTest {

    private static final String QUEUE = "orders";
    private static final String TOPIC = "queue:" + QUEUE;
    private static final int STAGED = 5;
    /** O nó que volta sem o encerramento limpo pode demorar a aceitar a liderança. */
    private static final Duration LONG_WAIT = Duration.ofSeconds(120);
    private static final Duration WAIT = Duration.ofSeconds(40);

    @TempDir
    Path tempDir;

    /** O último é o de maior id, que lidera quando está em dia. */
    private final NGridNode[] nodes = new NGridNode[3];
    private final int[] ports = new int[nodes.length];
    private final List<String> confirmed = new ArrayList<>();

    @AfterEach
    void closeNodes() {
        for (NGridNode node : nodes) {
            if (node != null) {
                try {
                    node.close();
                } catch (IOException | RuntimeException ignored) {
                    // Só interessa liberar as portas e o diretório.
                }
            }
        }
    }

    @Test
    void seguidorQueVoltaEAssumeTemOsItensQueSoEstavamEmMemoria() throws Exception {
        startCluster();
        closeWithItemsOnlyInMemory(1);

        restart(1);
        awaitSettled(2);
        offer("depois da volta");
        awaitSettled(2);
        nodes[2].close();
        nodes[2] = null;

        assertLeadsWithEverything(1);
    }

    @Test
    void liderQueVoltaEReassumeTemOsItensQueSoEstavamEmMemoria() throws Exception {
        startCluster();
        closeWithItemsOnlyInMemory(2);

        restart(2);

        assertLeadsWithEverything(2);
    }

    /** Sobe os três nós, com o último na liderança e todos com os mesmos itens. */
    private void startCluster() throws Exception {
        for (int i = 0; i < ports.length; i++) {
            ports[i] = freeLocalPort();
        }
        restart(0);
        restart(1);
        awaitSettled(1);
        for (int i = 0; i < 10; i++) {
            offer("antes-" + i);
        }
        // Entra depois: aplica como seguidor o que já existe e só então assume.
        restart(2);
        awaitSettled(2);
        for (int i = 10; i < 20; i++) {
            offer("antes-" + i);
        }
        awaitSettled(2);
    }

    private void closeWithItemsOnlyInMemory(int target) throws Exception {
        NQueue<Serializable> storage = storage(target);
        CountDownLatch diskFails = new CountDownLatch(1);
        NQueueFaults.failDataWritesAfter(storage, diskFails);
        NQueueFaults.stageInMemory(storage);
        try {
            for (int i = 0; i < STAGED; i++) {
                String item = "em memória-" + i;
                nodes[2].getQueue(QUEUE, String.class).offer(item);
                confirmed.add(item);
            }
            await("os nós aplicarem os itens", WAIT, this::caughtUp);
        } finally {
            diskFails.countDown();
        }

        IOException failure = assertThrows(IOException.class, nodes[target]::close);
        nodes[target] = null;
        assertTrue(failure.getMessage().startsWith(STAGED + " elements"), failure.getMessage());

        // O cluster segue sem ele.
        awaitSettled(target == 2 ? 1 : 2);
        for (int i = 0; i < 10; i++) {
            offer("sem o nó-" + i);
        }
    }

    private void assertLeadsWithEverything(int index) throws Exception {
        awaitSettled(index);
        List<String> missing = new ArrayList<>(confirmed);
        missing.removeAll(content(index));
        assertEquals(List.of(), missing, "itens confirmados que o líder não tem");
    }

    /** O líder pode mudar durante a chamada: só conta como confirmado o item cujo {@code offer} voltou. */
    private void offer(String item) throws Exception {
        await("o cluster aceitar " + item, WAIT, () -> {
            for (int i = 0; i < nodes.length; i++) {
                if (isLeader(i)) {
                    nodes[i].getQueue(QUEUE, String.class).offer(item);
                    return true;
                }
            }
            return false;
        });
        confirmed.add(item);
    }

    private void restart(int index) throws IOException {
        NGridConfig.Builder builder = NGridConfig.builder(info(index))
                .dataDirectory(tempDir.resolve("node-" + index))
                .mapPersistenceMode(NMapPersistenceMode.ASYNC_NO_FSYNC)
                .replicationFactor(2)
                .replicationOperationTimeout(Duration.ofSeconds(10))
                .heartbeatInterval(Duration.ofMillis(200))
                .addQueue(QueueConfig.builder(QUEUE)
                        .nqueueOptions(NQueue.Options.defaults().withMemoryBuffer(true)).build());
        for (int i = 0; i < nodes.length; i++) {
            if (i != index) {
                builder.addPeer(info(i));
            }
        }
        nodes[index] = new NGridNode(builder.build());
        nodes[index].start();
    }

    private NodeInfo info(int index) {
        return new NodeInfo(NodeId.of("return-node-" + index), "127.0.0.1", ports[index]);
    }

    private boolean isLeader(int index) {
        return nodes[index] != null && nodes[index].coordinator().isLeader()
                && !nodes[index].replicationManager().isLeaderSyncing();
    }

    /**
     * Espera o nó liderar, com todos de acordo, prontos para assumir e iguais, por várias conferências seguidas: logo
     * depois de um nó entrar, a liderança pode ir e voltar, e o que se grava nesse intervalo pode se perder.
     */
    private void awaitSettled(int leader) throws InterruptedException {
        int[] inARow = new int[1];
        await("o nó " + leader + " liderar um cluster estável", LONG_WAIT, () -> {
            inARow[0] = isSettled(leader) ? inARow[0] + 1 : 0;
            return inARow[0] == 30;
        });
    }

    private boolean isSettled(int leader) {
        for (NGridNode node : nodes) {
            if (node != null && (!node.replicationManager().isLeadershipEligible()
                    || !node.coordinator().leaderInfo().map(NodeInfo::nodeId).equals(Optional.of(info(leader).nodeId())))) {
                return false;
            }
        }
        return isLeader(leader) && caughtUp();
    }

    /** Se todos os nós no ar aplicaram a fila até o mesmo ponto. Não toca nela: a gravação pode estar presa. */
    private boolean caughtUp() {
        List<Long> frontiers = new ArrayList<>();
        for (NGridNode node : nodes) {
            if (node != null) {
                frontiers.add(node.replicationManager().appliedFrontiers().byTopic().getOrDefault(TOPIC, 0L));
            }
        }
        return frontiers.stream().distinct().count() == 1 && frontiers.get(0) >= confirmed.size();
    }

    private List<String> content(int index) throws Exception {
        NQueue<Serializable> storage = storage(index);
        List<String> items = new ArrayList<>();
        NQueue.IndexCursor cursor = storage.openIndexCursor();
        boolean more = true;
        while (more) {
            NQueue.IndexedRangeResult<Serializable> page = storage.readIndexRange(cursor, 1_000);
            page.items().forEach(item -> items.add((String) item));
            cursor = page.next();
            more = page.hasMore();
        }
        return items;
    }

    @SuppressWarnings("unchecked")
    private NQueue<Serializable> storage(int index) throws ReflectiveOperationException {
        Field field = NGridNode.class.getDeclaredField("queueServices");
        field.setAccessible(true);
        return ((Map<String, QueueClusterService<Serializable>>) field.get(nodes[index])).get(QUEUE).queue();
    }

    /** Uma falha durante a espera, como a troca de líder ou da fila sob a leitura, só adia a próxima tentativa. */
    private static void await(String what, Duration timeout, Callable<Boolean> condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                if (condition.call()) {
                    return;
                }
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                last = e;
            }
            Thread.sleep(50);
        }
        fail("tempo esgotado à espera de " + what, last);
    }

    private static int freeLocalPort() throws IOException {
        try (ServerSocket socket = new ServerSocket()) {
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            return socket.getLocalPort();
        }
    }
}
