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
package dev.nishisan.utils.queue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O índice dos registros é contínuo e segue a ordem do log. Quem lê por índice procura o número exato: um número
 * pulado faz esse leitor receber vazio para sempre.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class NQueueIndexContiguityTest {

    @TempDir
    Path tempDir;

    @ParameterizedTest
    @CsvSource({ "DATA_WRITE,false", "DATA_WRITE,true", "DATA_SYNC,false", "META_WRITE,false", "META_WRITE,true" })
    void falhaERepeticaoNoOfferDiretoNaoPulamIndice(QueueIoProbe.Step step, boolean completed) throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options())) {
            for (int i = 0; i < 5; i++) {
                String item = "item-" + i;
                queue.testSetIoHook(NQueueFaults.fail(step, completed, 1));
                assertThrows(IOException.class, () -> queue.offer(item));
                queue.offer(item);
            }
            queue.testSetIoHook(null);
            assertContiguous(queue, List.of("item-0", "item-1", "item-2", "item-3", "item-4"));
        }
    }

    @ParameterizedTest
    @CsvSource({ "DATA_WRITE,false", "DATA_WRITE,true", "META_WRITE,false", "META_WRITE,true" })
    void loteDrenadoQueFalhaERepeteNaoPulaIndice(QueueIoProbe.Step step, boolean completed) throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options().withMemoryBuffer(true))) {
            queue.testSetIoHook(NQueueFaults.fail(step, completed, 1));
            NQueueFaults.stageInMemory(queue);
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                expected.add("item-" + i);
                queue.offer("item-" + i);
            }
            awaitRecords(queue, expected.size());
            queue.testSetIoHook(null);
            assertContiguous(queue, expected);
        }
    }

    /**
     * Com o buffer, o índice era reservado antes da gravação: dois produtores podiam gravar fora da ordem, e o
     * índice de uma oferta recusada só voltava se ninguém tivesse reservado o seguinte.
     */
    @Test
    void produtoresSimultaneosComBufferEFalhasNaoPulamIndice() throws Exception {
        AtomicInteger confirmed = new AtomicInteger();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        try (NQueue<String> queue = NQueue.open(tempDir, "q",
                options().withMemoryBuffer(true).withMemoryBufferSize(8))) {
            queue.testSetIoHook((step, completed) -> {
                if (step == QueueIoProbe.Step.DATA_WRITE && !completed
                        && ThreadLocalRandom.current().nextInt(10) == 0) {
                    throw new IOException("falha simulada");
                }
            });
            NQueueFaults.stageInMemory(queue);
            List<Thread> producers = new ArrayList<>();
            for (int p = 0; p < 4; p++) {
                int producer = p;
                producers.add(new Thread(() -> {
                    for (int i = 0; i < 300; i++) {
                        try {
                            queue.offer(producer + ":" + i);
                            confirmed.incrementAndGet();
                        } catch (IOException e) {
                            // Recusado: não pode deixar marca na numeração.
                        } catch (Throwable t) {
                            failures.add(t);
                        }
                    }
                }));
            }
            producers.forEach(Thread::start);
            for (Thread producer : producers) {
                producer.join();
            }
            queue.testSetIoHook(null);
            queue.flush();
            assertEquals(List.of(), failures);
            assertTrue(confirmed.get() > 0);
            assertContiguous(queue, queue.readRange(0, 10_000).items());
            assertEquals(confirmed.get(), queue.getRecordCount());
        }
    }

    @Test
    void numeracaoContinuaDepoisDeFalharFecharEReabrir() throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options())) {
            queue.offer("a");
            NQueueFaults.failNextDataWrite(queue);
            assertThrows(IOException.class, () -> queue.offer("recusado"));
        }
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options())) {
            queue.offer("b");
            assertContiguous(queue, List.of("a", "b"));
        }
    }

    private static void assertContiguous(NQueue<String> queue, List<String> expected) throws IOException {
        assertEquals(expected, queue.readRange(0, 10_000).items());
        long offset = 0;
        for (int i = 0; i < expected.size(); i++) {
            NQueueReadResult inOrder = queue.readRecordAt(offset).orElseThrow();
            assertEquals(i, inOrder.getRecord().meta().getIndex(), "índice do registro " + i + " do log");
            offset = inOrder.getNextOffset();
        }
        for (int i = 0; i < Math.min(50, expected.size()); i++) {
            assertTrue(queue.readRecordAtIndex(i).isPresent(), "índice " + i + " não encontrado");
        }
        assertTrue(queue.readRecordAtIndex(expected.size()).isEmpty());
    }

    private static void awaitRecords(NQueue<?> queue, long count) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (queue.getRecordCount() < count && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(count, queue.getRecordCount());
    }

    private static NQueue.Options options() {
        return NQueue.Options.defaults().withShortCircuit(false).withCompactionWasteThreshold(1.0d);
    }
}
