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

import dev.nishisan.utils.ngrid.structures.DistributedQueue;
import dev.nishisan.utils.ngrid.structures.DistributedQueueConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** No líder, as chamadas de um grupo são atendidas uma por vez, e as dos outros grupos e os offers não esperam. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class QueueGroupTurnTest {

    @TempDir
    Path tempDir;

    private final CountDownLatch held = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    @Test
    void gravacaoPresaDeUmGrupoNaoSeguraAOferta() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstOffsetHeld("a")) {
            Call<Optional<String>> stuck = startFirst(cluster.queue.openConsumer("slow", "c")::poll);
            long start = System.nanoTime();
            cluster.queue.offer("b");
            assertFast(start);
            assertTrue(stuck.thread.isAlive());
            release.countDown();
            assertEquals(Optional.of("a"), stuck.result());
        }
    }

    @Test
    void gravacaoPresaDeUmGrupoNaoSeguraOsOutros() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstOffsetHeld("a", "b")) {
            Call<Optional<String>> stuck = startFirst(cluster.queue.openConsumer("slow", "c")::poll);
            DistributedQueueConsumer<String> other = cluster.queue.openConsumer("other", "c");
            long start = System.nanoTime();
            assertEquals(Optional.of("a"), other.peek());
            assertEquals(Optional.of("a"), other.poll());
            assertEquals(Optional.of("b"), other.poll());
            other.seek(2);
            assertFast(start);
            assertTrue(stuck.thread.isAlive());
            release.countDown();
            assertEquals(Optional.of("a"), stuck.result());
        }
    }

    /** Quem espera a vez não lê a posição que o anterior ainda está gravando. */
    @Test
    void doisPollsDoMesmoGrupoNaoLeemAMesmaPosicao() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstOffsetHeld("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            Call<Optional<String>> first = startFirst(consumer::poll);
            Call<Optional<String>> second = Call.start(consumer::poll);
            release.countDown();
            assertEquals(Optional.of("a"), first.result());
            assertEquals(Optional.of("b"), second.result());
        }
    }

    /** O seguidor guarda a posição que vem com o registro: ela não pode ser a do registro de outra chamada. */
    @Test
    void cadaRegistroVoltaComAPosicaoDele() throws Exception {
        int items = 400;
        try (QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir, QueueLeaderHarness.timeBased())) {
            for (int i = 0; i < items; i++) {
                cluster.service.queue().offer("" + i);
            }
            ThreadLocal<Boolean> polling = ThreadLocal.withInitial(() -> false);
            cluster.leaderCheckHook = () -> {
                // Uma pausa de vez em quando deixa outra chamada passar na frente de quem já saiu da vez.
                if (polling.get() && ThreadLocalRandom.current().nextInt(4) == 0) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(3));
                }
            };
            AtomicInteger delivered = new AtomicInteger();
            AtomicInteger misplaced = new AtomicInteger();
            ExecutorService workers = Executors.newFixedThreadPool(8);
            try {
                List<Future<?>> running = new ArrayList<>();
                for (int w = 0; w < 8; w++) {
                    running.add(workers.submit(() -> {
                        polling.set(true);
                        Optional<QueueClusterService.QueueRecord<String>> read;
                        while ((read = cluster.service.pollRecord("group:c", null)).isPresent()) {
                            delivered.incrementAndGet();
                            if (read.get().offset() != Long.parseLong(read.get().value())) {
                                misplaced.incrementAndGet();
                            }
                        }
                    }));
                }
                for (Future<?> worker : running) {
                    worker.get(50, TimeUnit.SECONDS);
                }
            } finally {
                workers.shutdownNow();
            }
            assertEquals(items, delivered.get());
            assertEquals(0, misplaced.get());
        }
    }

    /** O prazo acaba, o item é entregue de novo e o grupo segue; só então a primeira gravação chega. */
    @Test
    void gravacaoAtrasadaNaoLevaOGrupoParaTrasNemPulaItem() throws Exception {
        CountDownLatch applied = new CountDownLatch(1);
        try (QueueLeaderHarness cluster = clusterWithFirstOffsetHeld("a", "b", "c", "d")) {
            QueueLeaderHarness.ApplyHook holding = cluster.offsetHook;
            cluster.offsetHook = apply -> {
                boolean late = held.getCount() > 0;
                holding.around(apply);
                if (late) {
                    applied.countDown();
                }
            };
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            assertThrows(IllegalStateException.class, consumer::poll);
            assertEquals(Optional.of("a"), consumer.poll());
            assertEquals(Optional.of("b"), consumer.poll());
            release.countDown();
            assertTrue(applied.await(10, TimeUnit.SECONDS));
            assertEquals(2L, consumer.position());
            assertEquals(Optional.of("c"), consumer.poll());
            assertEquals(Optional.of("d"), consumer.poll());
            assertEquals(Optional.empty(), consumer.poll());
        }
    }

    @Test
    void quemEsperavaAVezERecusadoDepoisDeOutroLider() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstOffsetHeld("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            Call<Optional<String>> first = startFirst(consumer::poll);
            Call<Optional<String>> second = Call.start(consumer::poll);
            cluster.service.onLeadershipLost();
            release.countDown();
            assertEquals(Optional.of("a"), first.result());
            second.thread.join();
            assertTrue(second.failure instanceof IllegalStateException, "recebeu " + second.result);
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    /** O item que ficou para trás de um poll só vale enquanto este nó lidera, mesmo que a falha venha depois. */
    @Test
    void falhaQueChegaDepoisDeOutroLiderNaoDeixaItemPendente() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstOffsetHeld("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            Call<Optional<String>> first = startFirst(consumer::poll);
            cluster.service.onLeadershipLost();
            first.thread.join();
            assertTrue(first.failure instanceof IllegalStateException, "recebeu " + first.result);
            release.countDown();
            awaitPosition(consumer, 1L);
            assertEquals(Optional.of("b"), consumer.poll(), "vale o offset gravado");
        }
    }

    /** A posição é a do item que o próximo poll entrega, mesmo que a gravação que falhou tenha sido aplicada. */
    @Test
    void seekParaAPosicaoAtualNaoPulaOItemPendente() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstOffsetHeld("a", "b")) {
            DistributedQueueConsumer<String> consumer = failAfterWriting(cluster);
            assertEquals(0L, consumer.position());
            consumer.seek(consumer.position());
            assertEquals(Optional.of("a"), consumer.poll());
            assertEquals(1L, consumer.position());
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    @Test
    void seekQueFalhaNaoPerdeOItemPendente() throws Exception {
        try (QueueLeaderHarness cluster = clusterWithFirstOffsetHeld("a", "b", "c")) {
            DistributedQueueConsumer<String> consumer = failAfterWriting(cluster);
            cluster.offsetHook = apply -> {
                throw new IllegalStateException("falha simulada antes de aplicar");
            };
            assertThrows(IllegalStateException.class, () -> consumer.seek(2));
            cluster.offsetHook = QueueLeaderHarness.ThrowingRunnable::run;
            assertEquals(Optional.of("a"), consumer.poll());
        }
    }

    /** Sem o mapa de offsets do cluster, a posição pode voltar: é onde o poll em curso poderia desfazer o seek. */
    @Test
    void seekParaTrasNoMeioDoPollNaoEDesfeito() throws Exception {
        try (LocalOffsets local = new LocalOffsets(tempDir, 3)) {
            assertEquals(0, local.consumer.poll().orElseThrow().number);
            assertEquals(1, local.consumer.poll().orElseThrow().number);
            HeldItem.nextRead.set(this);
            Call<Optional<HeldItem>> poll = startFirst(local.consumer::poll);
            Call<Void> seek = Call.start(() -> {
                local.consumer.seek(0);
                return null;
            });
            // Entrou antes do seek acabar, e não pode levar a posição que valia nessa hora.
            Call<Optional<HeldItem>> next = Call.start(local.consumer::poll);
            release.countDown();
            assertEquals(2, poll.result().orElseThrow().number);
            seek.result();
            assertEquals(0, next.result().orElseThrow().number);
            assertEquals(1L, local.consumer.position());
            assertEquals(1, local.consumer.poll().orElseThrow().number);
        }
    }

    private static void assertFast(long start) {
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(elapsed < QueueLeaderHarness.OPERATION_TIMEOUT.toMillis() / 2, "demorou " + elapsed + " ms");
    }

    private static void awaitPosition(DistributedQueueConsumer<?> consumer, long position) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (consumer.position() != position) {
            assertTrue(System.nanoTime() < deadline, "posição " + consumer.position());
            Thread.sleep(10);
        }
    }

    /** Um poll que lança com o offset já gravado. */
    private DistributedQueueConsumer<String> failAfterWriting(QueueLeaderHarness cluster) {
        DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
        cluster.offsetHook = apply -> {
            apply.run();
            throw new IllegalStateException("falha simulada depois de aplicar");
        };
        assertThrows(IllegalStateException.class, consumer::poll);
        cluster.offsetHook = QueueLeaderHarness.ThrowingRunnable::run;
        return consumer;
    }

    /** A aplicação do primeiro offset fica parada até {@link #release} abrir; as outras passam direto. */
    private QueueLeaderHarness clusterWithFirstOffsetHeld(String... items) throws Exception {
        QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir, QueueLeaderHarness.timeBased());
        for (String item : items) {
            cluster.queue.offer(item);
        }
        AtomicBoolean first = new AtomicBoolean(true);
        cluster.offsetHook = apply -> {
            if (first.getAndSet(false)) {
                held.countDown();
                release.await();
            }
            apply.run();
        };
        return cluster;
    }

    private <R> Call<R> startFirst(Callable<R> operation) throws InterruptedException {
        Call<R> first = Call.start(operation);
        assertTrue(held.await(10, TimeUnit.SECONDS));
        return first;
    }

    /** Uma chamada numa thread própria. */
    private static final class Call<R> {
        private final Thread thread;
        private volatile R result;
        private volatile Throwable failure;

        private Call(Callable<R> operation) {
            thread = new Thread(() -> {
                try {
                    result = operation.call();
                } catch (Throwable t) {
                    failure = t;
                }
            }, "call");
        }

        /** Volta com a thread parada à espera de algo, ou já terminada. */
        static <R> Call<R> start(Callable<R> operation) throws InterruptedException {
            Call<R> call = new Call<>(operation);
            call.thread.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (call.thread.getState() != Thread.State.TIMED_WAITING
                    && call.thread.getState() != Thread.State.WAITING
                    && call.thread.getState() != Thread.State.TERMINATED) {
                assertTrue(System.nanoTime() < deadline, "estado " + call.thread.getState());
                Thread.sleep(5);
            }
            return call;
        }

        R result() throws InterruptedException {
            thread.join();
            assertNull(failure);
            return result;
        }
    }

    /** Fila cujo serviço guarda os offsets só neste nó, como a de quem configura {@code queueDirectory}. */
    private static final class LocalOffsets implements AutoCloseable {
        private final QueueLeaderHarness cluster;
        private final DistributedQueue<HeldItem> queue;
        private final DistributedQueueConsumer<HeldItem> consumer;

        LocalOffsets(Path dir, int items) throws Exception {
            cluster = new QueueLeaderHarness(dir, QueueLeaderHarness.timeBased());
            QueueClusterService<HeldItem> service = new QueueClusterService<>(
                    Files.createDirectories(dir.resolve("local")), "local", cluster.replicationManager,
                    QueueLeaderHarness.timeBased(), 1, null);
            queue = new DistributedQueue<>(cluster.transport, cluster.coordinator, service, "local");
            for (int i = 0; i < items; i++) {
                service.queue().offer(new HeldItem(i));
            }
            consumer = queue.openConsumer("group", "c");
        }

        @Override
        public void close() throws IOException {
            queue.close();
            cluster.close();
        }
    }

    /** Item cuja leitura pode parar no meio, com o poll já de posse do registro e o offset ainda por gravar. */
    private static final class HeldItem implements Serializable {
        private static final long serialVersionUID = 1L;
        /** O teste que segura a próxima leitura. */
        private static final AtomicReference<QueueGroupTurnTest> nextRead =
                new AtomicReference<>();
        private final int number;

        HeldItem(int number) {
            this.number = number;
        }

        private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
            in.defaultReadObject();
            QueueGroupTurnTest holder = nextRead.getAndSet(null);
            if (holder != null) {
                holder.held.countDown();
                try {
                    holder.release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
