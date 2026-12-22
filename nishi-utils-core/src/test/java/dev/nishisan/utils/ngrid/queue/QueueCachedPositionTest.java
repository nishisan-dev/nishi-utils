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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O líder guarda a posição em bytes de onde cada grupo continua. A compactação desloca os registros, e a posição
 * guardada antes dela deixa de valer.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class QueueCachedPositionTest {

    private static final Duration RETENTION = Duration.ofSeconds(2);

    @TempDir
    Path tempDir;

    /** Registros antigos maiores que os novos: a posição velha cai no meio de um registro. */
    @Test
    void posicaoNoMeioDeUmRegistroNaoParaOGrupo() throws Exception {
        try (QueueLeaderHarness cluster = cluster()) {
            long stale = compactWhileReading(cluster, "antigo-", 6);
            assertThrows(IOException.class, () -> cluster.service.queue().readRecordAt(stale));
            assertEquals(List.of("n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "n9"), drain(cluster));
        }
    }

    /** Registros do mesmo tamanho: a posição velha cai no começo de outro registro, que não é o do grupo. */
    @Test
    void posicaoNoComecoDeOutroRegistroNaoPulaItens() throws Exception {
        try (QueueLeaderHarness cluster = cluster()) {
            long stale = compactWhileReading(cluster, "a", 6);
            assertNotEquals(6L, cluster.service.queue().readRecordAt(stale).orElseThrow()
                    .getRecord().meta().getIndex());
            assertEquals(List.of("n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "n9"), drain(cluster));
        }
    }

    /** A retenção descartou o item em que o grupo estava: ele segue do mais antigo que restou. */
    @Test
    void itemDescartadoPelaRetencaoLevaAoMaisAntigo() throws Exception {
        try (QueueLeaderHarness cluster = cluster()) {
            long stale = compactWhileReading(cluster, "antigo-", 2);
            assertThrows(IOException.class, () -> cluster.service.queue().readRecordAt(stale));
            assertEquals(List.of("n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "n9"), drain(cluster));
        }
    }

    /** Cobre a compactação que termina entre a conferência da posição e a leitura. */
    @Test
    void falhaSoNaPosicaoGuardadaProcuraPeloIndice() throws Exception {
        try (QueueLeaderHarness cluster = cluster()) {
            offer(cluster, "a", "b");
            DistributedQueueConsumer<String> consumer = consumer(cluster);
            assertEquals(Optional.of("a"), consumer.poll());
            NQueueFaults.failDataReads(cluster.service.queue(), 1);
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    @Test
    void registroIlegivelMantemOErroENaoEPulado() throws Exception {
        try (QueueLeaderHarness cluster = cluster()) {
            offer(cluster, "a", "b", "c");
            DistributedQueueConsumer<String> consumer = consumer(cluster);
            assertEquals(Optional.of("a"), consumer.poll());
            NQueueFaults.failDataReads(cluster.service.queue(), Integer.MAX_VALUE);
            assertThrows(IllegalStateException.class, consumer::poll);
            assertThrows(IllegalStateException.class, consumer::poll);
            assertEquals(1L, consumer.position());
            NQueueFaults.clear(cluster.service.queue());
            assertEquals(Optional.of("b"), consumer.poll());
        }
    }

    /**
     * Grava cinco itens que vencem a retenção e dez que ficam. O grupo lê os {@code reads} primeiros com a
     * compactação já em curso, e só então ela troca o arquivo.
     *
     * @return posição, no arquivo antigo, do item que o grupo leria em seguida
     */
    private long compactWhileReading(QueueLeaderHarness cluster, String oldPrefix, int reads) throws Exception {
        NQueue<String> queue = cluster.service.queue();
        CountDownLatch release = new CountDownLatch(1);
        NQueueFaults.holdCompaction(queue, release);
        try {
            for (int i = 0; i < 5; i++) {
                offer(cluster, oldPrefix + i);
            }
            Thread.sleep(RETENTION.toMillis() + 200);
            long generation = queue.openIndexCursor().generation();
            for (int i = 0; i < 10; i++) {
                offer(cluster, "n" + i);
            }
            DistributedQueueConsumer<String> consumer = consumer(cluster);
            for (int i = 0; i < reads; i++) {
                assertEquals(Optional.of(i < 5 ? oldPrefix + i : "n" + (i - 5)), consumer.poll());
            }
            long next = queue.readRecordAtIndex(reads).orElseThrow().getOffset();
            assertEquals(generation, queue.openIndexCursor().generation(), "a compactação ainda não trocou o arquivo");
            release.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (queue.openIndexCursor().generation() == generation) {
                assertTrue(System.nanoTime() < deadline, "a compactação não terminou");
                Thread.sleep(2);
            }
            assertEquals(5L, queue.peekRecord().orElseThrow().meta().getIndex(), "só os antigos foram descartados");
            return next;
        } finally {
            release.countDown();
        }
    }

    private static List<String> drain(QueueLeaderHarness cluster) {
        List<String> items = new ArrayList<>();
        DistributedQueueConsumer<String> consumer = consumer(cluster);
        for (Optional<String> item = consumer.poll(); item.isPresent(); item = consumer.poll()) {
            items.add(item.get());
        }
        return items;
    }

    private static DistributedQueueConsumer<String> consumer(QueueLeaderHarness cluster) {
        return cluster.queue.openConsumer("group", "c");
    }

    private static void offer(QueueLeaderHarness cluster, String... items) {
        for (String item : items) {
            cluster.queue.offer(item);
        }
    }

    private QueueLeaderHarness cluster() throws IOException {
        return new QueueLeaderHarness(tempDir, QueueLeaderHarness.timeBased().withRetentionTime(RETENTION));
    }
}
