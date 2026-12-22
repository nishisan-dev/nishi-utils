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

import dev.nishisan.utils.ngrid.structures.DistributedQueueConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Um {@code openConsumer().poll()} que não consegue confirmar o offset não pula o item. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class QueueGroupPollOffsetFailureTest {

    @TempDir
    Path tempDir;

    @Test
    void consumidorInterrompidoRecebeOItemEOSinal() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            Thread.currentThread().interrupt();
            Optional<String> item = consumer.poll();
            assertTrue(Thread.interrupted(), "o sinal de interrupção é devolvido");
            assertEquals(Optional.of("a"), item);
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    @Test
    void interrupcaoDuranteAGravacaoDoOffsetNaoPulaOItem() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            Thread poller = Thread.currentThread();
            AtomicBoolean first = new AtomicBoolean(true);
            cluster.offsetHook = apply -> {
                if (first.getAndSet(false)) {
                    poller.interrupt();
                    Thread.sleep(200);
                }
                apply.run();
            };
            Optional<String> item = consumer.poll();
            assertTrue(Thread.interrupted());
            assertEquals(Optional.of("a"), item);
            assertEquals(1L, consumer.position());
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    /** O offset foi gravado, mas quem esperava recebeu falha: era aqui que o item sumia. */
    @Test
    void falhaDepoisDeGravarOOffsetEntregaOMesmoItemNoPollSeguinte() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            AtomicBoolean first = new AtomicBoolean(true);
            cluster.offsetHook = apply -> {
                apply.run();
                if (first.getAndSet(false)) {
                    throw new IllegalStateException("falha simulada depois de aplicar");
                }
            };
            assertThrows(IllegalStateException.class, consumer::poll);
            assertEquals(Optional.of("a"), consumer.peek(), "peek mostra o item que o poll vai entregar");
            assertEquals(Optional.of("a"), consumer.poll());
            assertEquals(Optional.of("b"), consumer.poll());
            assertEquals(Optional.empty(), consumer.poll());
        }
    }

    @Test
    void falhaAntesDeGravarOOffsetEntregaOMesmoItemNoPollSeguinte() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            cluster.offsetHook = apply -> {
                throw new IllegalStateException("falha simulada antes de aplicar");
            };
            assertThrows(IllegalStateException.class, consumer::poll);
            assertThrows(IllegalStateException.class, consumer::poll);
            cluster.offsetHook = QueueLeaderHarness.ThrowingRunnable::run;
            assertEquals(Optional.of("a"), consumer.poll());
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    @Test
    void prazoEstouradoNaoAvancaParaOItemSeguinte() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            AtomicBoolean first = new AtomicBoolean(true);
            long delay = QueueLeaderHarness.OPERATION_TIMEOUT.toMillis() + 500;
            cluster.offsetHook = apply -> {
                if (first.getAndSet(false)) {
                    Thread.sleep(delay);
                }
                apply.run();
            };
            assertThrows(IllegalStateException.class, consumer::poll);
            Thread.sleep(1_000); // o offset atrasado chega a ser gravado
            assertEquals(Optional.of("a"), consumer.poll());
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    @Test
    void itemPendenteEDeUmGrupoSo() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            DistributedQueueConsumer<String> failing = cluster.queue.openConsumer("group-1", "c");
            DistributedQueueConsumer<String> other = cluster.queue.openConsumer("group-2", "c");
            assertEquals(Optional.of("a"), other.poll());
            failAfterApplying(cluster);
            assertThrows(IllegalStateException.class, failing::poll);
            cluster.offsetHook = QueueLeaderHarness.ThrowingRunnable::run;
            assertEquals(Optional.of("b"), other.poll());
            assertEquals(Optional.of("a"), failing.poll());
        }
    }

    @Test
    void seekDescartaOItemPendente() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b", "c")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            failAfterApplying(cluster);
            assertThrows(IllegalStateException.class, consumer::poll);
            cluster.offsetHook = QueueLeaderHarness.ThrowingRunnable::run;
            consumer.seek(2);
            assertEquals(Optional.of("c"), consumer.poll(), "quem reposicionou o grupo manda");
        }
    }

    /**
     * Limite conhecido: o item pendente vive só na memória do líder. Se a liderança muda antes do poll seguinte,
     * vale o offset que ficou gravado.
     */
    @Test
    void itemPendenteNaoSobreviveAPerdaDaLideranca() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            failAfterApplying(cluster);
            assertThrows(IllegalStateException.class, consumer::poll);
            cluster.offsetHook = QueueLeaderHarness.ThrowingRunnable::run;
            cluster.service.onLeadershipLost();
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    /** Promovido, o nó apaga os offsets distribuídos e mantém o offsets.dat: o grupo que ele atendia não relê. */
    @Test
    void promocaoNaoFazRelerOGrupoQueEsteNoJaAtendia() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            assertEquals(Optional.of("a"), consumer.poll());
            cluster.service.onBecameLeader();
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    @Test
    void acimaDoLimiteDePendentesOPollERecusadoSemMoverOOffset() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a")) {
            cluster.offsetHook = apply -> {
                throw new IllegalStateException("falha simulada antes de aplicar");
            };
            for (int i = 0; i < 1024; i++) {
                DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group-" + i, "c");
                assertThrows(IllegalStateException.class, consumer::poll);
            }
            cluster.offsetHook = QueueLeaderHarness.ThrowingRunnable::run;
            DistributedQueueConsumer<String> refused = cluster.queue.openConsumer("group-1024", "c");
            assertTrue(assertThrows(IllegalStateException.class, refused::poll).getMessage().contains("poll refused"));
            assertEquals(0L, refused.position());
            assertEquals(Optional.of("a"), cluster.queue.openConsumer("group-0", "c").poll());
            assertEquals(Optional.of("a"), refused.poll(), "com um pendente a menos, o grupo novo lê");
        }
    }

    /**
     * As aplicações de OFFER ocupam as quatro threads do líder que também aplicariam o offset. Se o poll as faz
     * esperar enquanto ele próprio espera o offset, ninguém anda até o prazo estourar. Não há interrupção aqui.
     */
    @Test
    void pollDeGrupoNaoTravaComMuitosProdutores() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a")) {
            CountDownLatch applying = new CountDownLatch(4);
            CountDownLatch release = new CountDownLatch(1);
            cluster.queueHook = apply -> {
                applying.countDown();
                release.await();
                apply.run();
            };
            ExecutorService producers = Executors.newFixedThreadPool(8);
            try {
                List<Future<?>> offers = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    int item = i;
                    offers.add(producers.submit(() -> cluster.queue.offer("item-" + item)));
                }
                assertTrue(applying.await(10, TimeUnit.SECONDS));
                CompletableFuture<Optional<String>> poll = CompletableFuture.supplyAsync(
                        () -> cluster.queue.openConsumer("group", "c").poll());
                Thread.sleep(300); // o poll leu o item e já espera a gravação do offset
                release.countDown();
                assertEquals(Optional.of("a"), poll.get(20, TimeUnit.SECONDS));
                for (Future<?> offer : offers) {
                    offer.get(20, TimeUnit.SECONDS);
                }
                assertEquals(9, cluster.service.queue().getRecordCount());
            } finally {
                release.countDown();
                producers.shutdownNow();
            }
        }
    }

    private static void failAfterApplying(QueueLeaderHarness cluster) {
        cluster.offsetHook = apply -> {
            apply.run();
            throw new IllegalStateException("falha simulada depois de aplicar");
        };
    }

    private QueueLeaderHarness cluster(String... items) throws Exception {
        QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir, QueueLeaderHarness.timeBased());
        for (String item : items) {
            cluster.queue.offer(item);
        }
        return cluster;
    }
}
