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
package dev.nishisan.utils.ngrid.queue;

import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** No líder, um {@code poll()} destrutivo espera o anterior terminar, e o que acontece com quem está esperando. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class QueuePollTurnTest {

    @TempDir
    Path tempDir;

    private final CountDownLatch held = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    @Test
    void consumidorInterrompidoNaFilaDeEsperaRecebeOItemDeleEOSinal() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstRemovalHeld("a", "b")) {
            Poller first = startFirst(cluster);
            Poller second = Poller.start(cluster);
            second.thread.interrupt();
            Thread.sleep(200);
            assertTrue(second.thread.isAlive(), "o sinal não encerra a espera");
            release.countDown();
            assertEquals(Optional.of("a"), first.item());
            assertEquals(Optional.of("b"), second.item());
            assertTrue(second.interrupted, "o sinal de interrupção é devolvido");
            assertFalse(first.interrupted);
        }
    }

    /** Com a replicação parada, cada chamada termina no prazo dela, e quem esperava não removeu nada. */
    @Test
    void replicacaoParadaNaoPrendeQuemEspera() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstRemovalHeld("a", "b", "c")) {
            long start = System.nanoTime();
            List<Poller> pollers = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                pollers.add(Poller.start(cluster));
            }
            for (Poller poller : pollers) {
                poller.thread.join();
                assertTrue(poller.failure instanceof IllegalStateException, "recebeu " + poller.item);
            }
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsed < 3 * QueueLeaderHarness.OPERATION_TIMEOUT.toMillis(), "demorou " + elapsed + " ms");
            assertEquals(3, cluster.service.queue().getRecordCount());
            release.countDown();
            assertEquals(Optional.of("a"), cluster.queue.poll());
            assertEquals(Optional.of("b"), cluster.queue.poll());
            assertEquals(Optional.of("c"), cluster.queue.poll());
            assertEquals(Optional.empty(), cluster.queue.poll());
        }
    }

    /** Outro nó liderou enquanto o poll esperava: o que há aqui pode não ser mais o que a fila tem. */
    @Test
    void quemEsperavaNaoRemoveNadaDepoisDeOutroLider() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstRemovalHeld("a", "b")) {
            Poller first = startFirst(cluster);
            Poller second = Poller.start(cluster);
            cluster.service.onLeadershipLost();
            assertTrue(second.thread.isAlive());
            release.countDown();
            assertEquals(Optional.of("a"), first.item());
            second.thread.join();
            assertTrue(second.failure instanceof IllegalStateException, "recebeu " + second.item);
            assertEquals(Optional.of("b"), cluster.queue.poll(), "de volta à liderança, segue de onde parou");
        }
    }

    /** O fechamento não espera os consumidores, e nenhum deles fica preso nem leva um item. */
    @Test
    void fechamentoSoltaQuemEspera() throws Exception {
        List<Poller> pollers = new ArrayList<>();
        try (QueueLeaderHarness cluster = clusterWithFirstRemovalHeld("a", "b")) {
            for (int i = 0; i < 8; i++) {
                pollers.add(Poller.start(cluster));
            }
            long start = System.nanoTime();
            cluster.service.close();
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsed < QueueLeaderHarness.OPERATION_TIMEOUT.toMillis(), "demorou " + elapsed + " ms");
            release.countDown();
            for (Poller poller : pollers) {
                poller.thread.join();
                assertNull(poller.item);
                assertTrue(poller.failure instanceof IllegalStateException, "" + poller.failure);
            }
        }
        try (NQueue<String> reopened = NQueue.open(tempDir.resolve("queues"), "q",
                NQueue.Options.defaults().withFsync(false))) {
            assertEquals(List.of("a", "b"), reopened.readRange(0, 10).items());
        }
    }

    @Test
    void ofertaNaMesmaFilaNaoEsperaOPollEmCurso() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstRemovalHeld("a")) {
            Poller first = startFirst(cluster);
            cluster.queue.offer("b");
            assertEquals(2, cluster.service.queue().getRecordCount());
            assertTrue(first.thread.isAlive());
            release.countDown();
            assertEquals(Optional.of("a"), first.item());
            assertEquals(Optional.of("b"), cluster.queue.poll());
        }
    }

    /** O poll destrutivo encaminhado por um seguidor é recusado na entrada: não ocupa a vez nem quem o atende. */
    @Test
    void pedidoDeSeguidorERecusadoSemEsperarAVez() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstRemovalHeld("a")) {
            Poller first = startFirst(cluster);
            long start = System.nanoTime();
            assertThrows(IllegalStateException.class, () -> cluster.service.pollRecord("follower", null));
            assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(1));
            assertTrue(first.thread.isAlive());
            release.countDown();
            assertEquals(Optional.of("a"), first.item());
        }
    }

    /** Produtores e consumidores ao mesmo tempo, com a fila esvaziando: cada item chega uma vez. */
    @Test
    void consumidoresEProdutoresSimultaneosEntregamCadaItemUmaVez() throws Exception {
        int items = 500;
        release.countDown();
        try (QueueLeaderHarness cluster = clusterWithFirstRemovalHeld()) {
            List<String> received = Collections.synchronizedList(new ArrayList<>());
            ExecutorService workers = Executors.newFixedThreadPool(9);
            try {
                List<Future<?>> running = new ArrayList<>();
                running.add(workers.submit(() -> {
                    for (int i = 0; i < items; i++) {
                        cluster.queue.offer("item-" + i);
                    }
                }));
                for (int c = 0; c < 8; c++) {
                    running.add(workers.submit(() -> {
                        while (received.size() < items) {
                            cluster.queue.poll().ifPresent(received::add);
                        }
                    }));
                }
                for (Future<?> worker : running) {
                    worker.get(40, TimeUnit.SECONDS);
                }
            } finally {
                workers.shutdownNow();
            }
            Set<String> distinct = new HashSet<>(received);
            assertEquals(items, distinct.size());
            assertEquals(items, received.size());
            assertEquals(0, cluster.service.queue().getRecordCount());
        }
    }

    /** A aplicação da primeira remoção fica parada até {@link #release} abrir; as outras passam direto. */
    private QueueLeaderHarness clusterWithFirstRemovalHeld(String... items) throws Exception {
        QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir, NQueue.Options.defaults().withFsync(false));
        for (String item : items) {
            cluster.queue.offer(item);
        }
        AtomicBoolean first = new AtomicBoolean(true);
        cluster.queueHook = apply -> {
            if (first.getAndSet(false)) {
                held.countDown();
                release.await();
            }
            apply.run();
        };
        return cluster;
    }

    private Poller startFirst(QueueLeaderHarness cluster) throws InterruptedException {
        Poller first = Poller.start(cluster);
        assertTrue(held.await(10, TimeUnit.SECONDS));
        return first;
    }

    /** Uma thread que faz um único poll. */
    private static final class Poller {
        private final Thread thread;
        private volatile Optional<String> item;
        private volatile Throwable failure;
        private volatile boolean interrupted;

        private Poller(QueueLeaderHarness cluster) {
            thread = new Thread(() -> {
                try {
                    item = cluster.queue.poll();
                } catch (Throwable t) {
                    failure = t;
                }
                interrupted = Thread.interrupted();
            }, "poller");
        }

        /** Volta com a thread já parada à espera, da vez dela ou da replicação. */
        static Poller start(QueueLeaderHarness cluster) throws InterruptedException {
            Poller poller = new Poller(cluster);
            poller.thread.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (poller.thread.getState() != Thread.State.TIMED_WAITING) {
                assertTrue(System.nanoTime() < deadline, "estado " + poller.thread.getState());
                Thread.sleep(5);
            }
            return poller;
        }

        Optional<String> item() throws InterruptedException {
            thread.join();
            assertNull(failure);
            return item;
        }
    }
}
