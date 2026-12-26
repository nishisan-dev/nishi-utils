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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * O fechamento do nó informa a fila que não fechou direito e fecha todo o resto. Uma fila que falha não tira a marca
 * de encerramento limpo, como na v8.15.0: os itens dela que estavam só em memória não voltam. Sem a marca, o nó
 * descartaria também os mapas e as filas que fecharam bem e, com todos os nós em falha, não haveria de onde copiar.
 */
class NGridNodeCloseWithFailingQueueTest {

    private static final String MAP_NAME = "close-map";

    @TempDir
    Path tempDir;

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void filaQueFalhaNoMeioDaListaNaoImpedeOFechamentoDoResto() throws Exception {
        int port = freeLocalPort();
        NGridNode node = newNode(port);
        node.start();
        List<String> names;
        List<NQueue<Serializable>> storages = new ArrayList<>();
        try {
            awaitLeader(node);
            awaitBootstrapReleased(node);
            node.getMap(MAP_NAME, String.class, String.class).put("k", "v");
            // A ordem em que close() percorre as filas: a do meio é a que falha.
            names = new ArrayList<>(node.getQueueNames());
            assertEquals(3, names.size());
            for (String name : names) {
                node.getQueue(name, String.class).offer("item de " + name);
                storages.add(storage(node, name));
            }
            NQueueFaults.failDataWrites(storages.get(1));
            NQueueFaults.stageInMemory(storages.get(1));
            storages.get(1).offer("sem disco");
        } catch (RuntimeException | Error e) {
            node.close();
            throw e;
        }

        IOException failure = assertThrows(IOException.class, node::close);
        assertTrue(failure.getMessage().startsWith("1 elements"), failure.getMessage());
        assertTrue(Files.exists(cleanMarker()), "a fila que falhou não tira a marca de encerramento limpo");

        NQueueFaults.clear(storages.get(1));
        for (NQueue<Serializable> storage : storages) {
            assertThrows(ClosedChannelException.class, storage::sync, "toda fila precisa estar fechada");
        }
        awaitPortReleased(port);

        NGridNode restarted = newNode(freeLocalPort());
        restarted.start();
        try {
            awaitLeader(restarted);
            assertEquals(Optional.of("v"),
                    restarted.getMap(MAP_NAME, String.class, String.class).getOptional("k"));
            for (String name : names) {
                assertEquals(1L, storage(restarted, name).size(), "itens da fila " + name);
            }
            awaitBootstrapReleased(restarted);
        } finally {
            restarted.close();
        }
        assertTrue(Files.exists(cleanMarker()), "com todas as filas fechadas, o encerramento é limpo");
    }

    /** Fila grande no encerramento: a compactação não termina em 10 s, é cancelada, e isso não conta como falha. */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void compactacaoLongaNoFechamentoNaoTiraAMarcaDeEncerramentoLimpo() throws Exception {
        String name = "delta";
        NGridNode node = newNode(freeLocalPort());
        node.start();
        AtomicBoolean cancelled;
        try {
            awaitLeader(node);
            // Não declarada, nasce em DELETE_ON_CONSUME: o item consumido dá à compactação do fechamento o que fazer.
            DistributedQueue<String> queue = node.getQueue(name, String.class);
            for (int i = 0; i < 10; i++) {
                queue.offer("item-" + i);
            }
            assertEquals(Optional.of("item-0"), queue.poll());
            awaitBootstrapReleased(node);
            cancelled = NQueueFaults.outlastClose(storage(node, name));
        } catch (Exception | Error e) {
            node.close();
            throw e;
        }
        long start = System.nanoTime();
        node.close();
        assertTrue(cancelled.get(), "o fechamento não chegou a cancelar a compactação");
        assertTrue(System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(9), "o fechamento espera antes de desistir");
        assertTrue(Files.exists(cleanMarker()), "a compactação cancelada não perde nada: o encerramento é limpo");

        NGridNode restarted = newNode(freeLocalPort());
        restarted.start();
        try {
            awaitLeader(restarted);
            DistributedQueue<String> queue = restarted.getQueue(name, String.class);
            for (int i = 1; i < 10; i++) {
                assertEquals(Optional.of("item-" + i), queue.poll());
            }
            assertEquals(0L, storage(restarted, name).size());
        } finally {
            restarted.close();
        }
    }

    private Path cleanMarker() {
        return tempDir.resolve("replication").resolve("relay").resolve(".clean-shutdown");
    }

    private NGridNode newNode(int port) {
        NGridConfig.Builder builder = NGridConfig.builder(new NodeInfo(NodeId.of("close-node"), "127.0.0.1", port))
                .dataDirectory(tempDir)
                .mapPersistenceMode(NMapPersistenceMode.ASYNC_NO_FSYNC)
                .replicationFactor(1)
                .replicationOperationTimeout(Duration.ofSeconds(10))
                .heartbeatInterval(Duration.ofMillis(200));
        for (String name : List.of("alpha", "beta", "gamma")) {
            builder.addQueue(QueueConfig.builder(name)
                    .nqueueOptions(NQueue.Options.defaults().withMemoryBuffer(true)).build());
        }
        return new NGridNode(builder.build());
    }

    @SuppressWarnings("unchecked")
    private static NQueue<Serializable> storage(NGridNode node, String name) throws ReflectiveOperationException {
        Field field = NGridNode.class.getDeclaredField("queueServices");
        field.setAccessible(true);
        return ((Map<String, QueueClusterService<Serializable>>) field.get(node)).get(name).queue();
    }

    private static void awaitLeader(NGridNode node) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            if (node.coordinator().isLeader() && !node.replicationManager().isLeaderSyncing()) {
                return;
            }
            Thread.sleep(50);
        }
        fail("o nó não assumiu a liderança a tempo");
    }

    /**
     * Espera terminar a retomada de um nó que subiu sem o marcador, como na primeira subida. O nó recém-eleito só dispensa a busca do
     * estado na volta seguinte da aplicação de cada tópico (até 100 ms); fechado antes disso, ele não marca o
     * encerramento como limpo, de propósito, e o teste mediria essa janela em vez do fechamento das filas.
     */
    private static void awaitBootstrapReleased(NGridNode node) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            if (node.replicationManager().getTopicReplicationStatuses().values().stream()
                    .noneMatch(status -> status.relayPendingBootstrap())) {
                return;
            }
            Thread.sleep(20);
        }
        fail("a retomada não terminou a tempo");
    }

    /** O sistema só libera a porta quando a thread que aceita conexões sai do {@code accept}, pouco depois do close. */
    private static void awaitPortReleased(int port) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        IOException last = null;
        while (System.nanoTime() < deadline) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(true);
                socket.bind(new InetSocketAddress("127.0.0.1", port));
                return;
            } catch (IOException e) {
                last = e;
            }
            Thread.sleep(20);
        }
        fail("o transporte não soltou a porta", last);
    }

    private static int freeLocalPort() throws IOException {
        try (ServerSocket socket = new ServerSocket()) {
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            return socket.getLocalPort();
        }
    }
}
