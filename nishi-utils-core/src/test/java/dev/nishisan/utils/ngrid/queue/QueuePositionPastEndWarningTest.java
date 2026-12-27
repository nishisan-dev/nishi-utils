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
import dev.nishisan.utils.queue.NQueue;
import dev.nishisan.utils.queue.NQueueFaults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Aviso de grupo com a posição além do fim da fila do líder: ele recebe vazio, e nada mais mostra o motivo. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class QueuePositionPastEndWarningTest {

    private static final Logger SERVICE_LOGGER = Logger.getLogger(QueueClusterService.class.getName());

    @TempDir
    Path tempDir;

    private final List<String> warnings = new CopyOnWriteArrayList<>();
    private final Handler collector = new Handler() {
        @Override
        public void publish(LogRecord record) {
            String message = record.getMessage();
            if (message != null && message.startsWith("NGRID_QUEUE_POSITION_PAST_END")) {
                warnings.add(message);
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
    void collectWarnings() {
        SERVICE_LOGGER.addHandler(collector);
    }

    @AfterEach
    void stopCollecting() {
        SERVICE_LOGGER.removeHandler(collector);
    }

    @Test
    void grupoAlemDoFimGeraAvisoENaoEReposicionado() throws Exception {
        try (QueueLeaderHarness cluster = cluster("0", "1", "2")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            consumer.seek(5);
            assertEquals(Optional.empty(), consumer.poll());
            assertWarning("queue=q group=group consumer=c position=5 end=2 skips=2:");
            assertTrue(warnings.get(0).contains("seek(3)"), warnings.get(0));

            assertEquals(5L, consumer.position());
            for (String item : List.of("3", "4", "5")) {
                cluster.queue.offer(item);
            }
            assertEquals(Optional.of("5"), consumer.poll(), "a posição continua a mesma: 3 e 4 são pulados");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 40})
    void avisoDizQuantosItensSaoPulados(int skipped) throws Exception {
        try (QueueLeaderHarness cluster = cluster("lido")) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            consumer.seek(1 + skipped);
            assertEquals(Optional.empty(), consumer.poll());
            assertWarning(" end=0 skips=" + skipped + ":");

            for (int i = 1; i <= skipped + 1; i++) {
                cluster.queue.offer("novo-" + i);
            }
            assertEquals(Optional.of("novo-" + (skipped + 1)), consumer.poll(),
                    "o primeiro que chega é o seguinte aos pulados");
        }
    }

    /** Com um item só, os passos da perda grande custam mais que o item: o aviso não manda segui-los. */
    @Test
    void avisoDeUmItemSoNaoMandaRecuperar() throws Exception {
        try (QueueLeaderHarness cluster = cluster("0")) {
            QueueConsumerCursor cursor = QueueConsumerCursor.of("group", "c");
            assertEquals(Optional.empty(), cluster.service.poll(cursor, 2L));
            assertWarning("the next record written is skipped");
            assertFalse(warnings.get(0).contains("To recover"), warnings.get(0));
            warnings.clear();
            cluster.service.warningClock = () -> System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
            assertEquals(Optional.empty(), cluster.service.poll(cursor, 3L));
            assertWarning("To recover");
        }
    }

    @Test
    void grupoEmDiaNaoGeraAviso() throws Exception {
        try (QueueLeaderHarness cluster = cluster()) {
            DistributedQueueConsumer<String> consumer = cluster.queue.openConsumer("group", "c");
            assertEquals(Optional.empty(), consumer.poll(), "fila que nunca recebeu nada");
            cluster.queue.offer("0");
            cluster.queue.offer("1");
            assertEquals(Optional.of("0"), consumer.poll());
            assertEquals(Optional.of("1"), consumer.poll());
            assertEquals(Optional.empty(), consumer.poll());
            assertEquals(Optional.empty(), consumer.peek());
            assertEquals(List.of(), warnings);
        }
    }

    /** O líder novo pode ter o item no buffer, ainda sem gravar: a posição não passou do fim. */
    @Test
    void itemAindaEmMemoriaContaParaOFim() throws Exception {
        try (QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir,
                QueueLeaderHarness.timeBased().withMemoryBuffer(true))) {
            NQueue<String> queue = cluster.service.queue();
            queue.offer("0");
            queue.flush();
            NQueueFaults.failDataWrites(queue);
            NQueueFaults.stageInMemory(queue);
            queue.offer("1");

            QueueConsumerCursor cursor = QueueConsumerCursor.of("group", "c");
            assertEquals(Optional.empty(), cluster.service.poll(cursor, 2L));
            assertEquals(List.of(), warnings);
            assertEquals(Optional.empty(), cluster.service.poll(cursor, 3L));
            assertWarning("position=3 end=1 skips=1:");
            NQueueFaults.clear(queue);
        }
    }

    /**
     * O operador usa o {@code end} no {@code seek(end + 1)}: acima do real, ele pula itens. A poda entra antes de cada
     * uma das vezes que o {@code poll()} pega o lock da fila.
     */
    @Test
    void podaDuranteOAvisoNaoAumentaOFim() throws Exception {
        try (QueueLeaderHarness cluster = cluster()) {
            NQueue<String> queue = cluster.service.queue();
            AtomicLong millis = new AtomicLong(System.currentTimeMillis());
            NQueueFaults.setClock(queue, millis::get);
            assertEndWhileQueueChanges(cluster, () -> {
            }, () -> {
                millis.addAndGet(TimeUnit.HOURS.toMillis(2));
                NQueueFaults.pruneAll(queue);
            });
        }
    }

    /** O mesmo com os itens indo da memória para o disco no meio: cada um conta uma vez só. */
    @Test
    void gravacaoDoBufferDuranteOAvisoNaoAumentaOFim() throws Exception {
        try (QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir,
                QueueLeaderHarness.timeBased().withMemoryBuffer(true))) {
            NQueue<String> queue = cluster.service.queue();
            assertEndWhileQueueChanges(cluster, () -> {
                NQueueFaults.failDataWrites(queue);
                NQueueFaults.stageInMemory(queue);
            }, () -> {
                NQueueFaults.clear(queue);
                try {
                    queue.flush();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
    }

    /** Roda {@code change} em cada ponto do {@code poll()} em que outra thread poderia mudar a fila. */
    private void assertEndWhileQueueChanges(QueueLeaderHarness cluster, Runnable beforeOffers, Runnable change)
            throws Exception {
        AtomicLong warningClock = new AtomicLong();
        cluster.service.warningClock = () -> warningClock.addAndGet(TimeUnit.MINUTES.toNanos(2));
        QueueConsumerCursor cursor = QueueConsumerCursor.of("group", "c");
        AtomicBoolean changed = new AtomicBoolean(true);
        int offered = 0;
        int point = 0;
        while (changed.get()) {
            changed.set(false);
            point++;
            beforeOffers.run();
            for (int i = 0; i < 5; i++) {
                cluster.service.queue().offer("item-" + offered++);
            }
            NQueueFaults.beforeLock(cluster.service.queue(), point, () -> {
                changed.set(true);
                change.run();
            });
            assertEquals(Optional.empty(), cluster.service.poll(cursor, 1_000L));
            assertWarning("position=1000 end=" + (offered - 1) + " skips=" + (1_000 - offered) + ":");
            warnings.clear();
        }
        assertTrue(point > 5, "o poll pegou o lock da fila só " + (point - 1) + " vezes");
    }

    /** O limite do aviso é um mapa comum: sem o lock, dois consumidores o corromperiam. */
    @Test
    void avisoSaiSempreComOLockDaOperacao() throws Exception {
        try (QueueLeaderHarness cluster = cluster("0")) {
            Field field = QueueClusterService.class.getDeclaredField("operationLock");
            field.setAccessible(true);
            ReentrantLock operationLock = (ReentrantLock) field.get(cluster.service);
            List<Boolean> held = new CopyOnWriteArrayList<>();
            cluster.service.warningClock = () -> {
                held.add(operationLock.isHeldByCurrentThread());
                return 0L;
            };
            QueueConsumerCursor cursor = QueueConsumerCursor.of("group", "c");
            cluster.service.seek(cursor, 7L);
            assertEquals(Optional.empty(), cluster.service.poll(cursor));
            assertEquals(Optional.empty(), cluster.service.peek(cursor));
            assertEquals(Optional.empty(), cluster.service.pollRecord(cursor.offsetStoreKey(), null));
            assertEquals(List.of(true, true, true), held);
        }
    }

    @Test
    void avisoTemLimiteDeFrequenciaPorConsumidor() throws Exception {
        try (QueueLeaderHarness cluster = cluster("0")) {
            AtomicLong clock = new AtomicLong();
            cluster.service.warningClock = clock::get;
            DistributedQueueConsumer<String> first = cluster.queue.openConsumer("group-1", "c");
            DistributedQueueConsumer<String> second = cluster.queue.openConsumer("group-2", "c");
            first.seek(9);
            second.seek(9);
            for (int i = 0; i < 5; i++) {
                first.poll();
            }
            assertEquals(1, warnings.size());
            second.poll();
            assertEquals(2, warnings.size(), "o limite de um grupo não cala o outro");

            clock.set(TimeUnit.SECONDS.toNanos(59));
            first.poll();
            assertEquals(2, warnings.size());
            clock.set(TimeUnit.SECONDS.toNanos(60));
            first.poll();
            first.poll();
            assertEquals(3, warnings.size());
        }
    }

    /** O pedido que vem de um seguidor só traz a chave codificada. */
    @Test
    void avisoDePedidoRemotoTrazOGrupoLegivel() throws Exception {
        try (QueueLeaderHarness cluster = cluster("0")) {
            String key = QueueConsumerCursor.of("pedidos:sul", "nó 1").offsetStoreKey();
            assertEquals(Optional.empty(), cluster.service.pollRecord(key, 7L));
            assertWarning("group=pedidos:sul consumer=nó 1 position=7 end=0 skips=6:");
            warnings.clear();
            assertEquals(Optional.empty(), cluster.service.pollRecord("node-2", 7L));
            assertWarning("node=node-2 position=7 end=0 skips=6:");
        }
    }

    /** As duas saídas que o aviso e o guia descrevem. */
    @Test
    void consumidorNovoSaiDoEstado() throws Exception {
        try (QueueLeaderHarness cluster = cluster("0", "1", "2")) {
            DistributedQueueConsumer<String> stuck = cluster.queue.openConsumer("group", "c");
            stuck.seek(9);
            assertEquals(Optional.empty(), stuck.poll());

            DistributedQueueConsumer<String> fromOldest = cluster.queue.openConsumer("group", "c-2");
            assertEquals(Optional.of("0"), fromOldest.poll());

            DistributedQueueConsumer<String> fromNow = cluster.queue.openConsumer("group", "c-3");
            fromNow.seek(3);
            assertEquals(Optional.empty(), fromNow.poll());
            cluster.queue.offer("3");
            assertEquals(Optional.of("3"), fromNow.poll());
        }
    }

    private void assertWarning(String expected) {
        assertEquals(1, warnings.size(), warnings::toString);
        assertTrue(warnings.get(0).contains(expected), warnings.get(0));
    }

    private QueueLeaderHarness cluster(String... items) throws Exception {
        QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir, QueueLeaderHarness.timeBased());
        for (String item : items) {
            cluster.queue.offer(item);
        }
        return cluster;
    }
}
