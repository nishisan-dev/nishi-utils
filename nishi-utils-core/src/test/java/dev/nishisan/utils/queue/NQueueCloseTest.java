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
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** O close() da {@link NQueue} não deixa para trás item confirmado nem compactação em andamento. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class NQueueCloseTest {

    private static final String NAME = "q";

    @TempDir
    Path tempDir;

    // ── Compactação ───────────────────────────────────────────────────────

    /** Interrompido, o close() voltava na hora, e a compactação trocava o arquivo depois da reabertura. */
    @Test
    void closeInterrompidoEsperaACompactacao() throws Exception {
        List<String> steps = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch copying = new CountDownLatch(1);
        NQueue<String> queue = compacting((step, completed) -> {
            if (step == QueueIoProbe.Step.COMPACTION_COPY && !completed) {
                copying.countDown();
                sleep(500);
            }
            if (step == QueueIoProbe.Step.DATA_SWAP && completed) {
                steps.add(step.name());
            }
        });
        assertTrue(copying.await(10, TimeUnit.SECONDS));

        Thread.currentThread().interrupt();
        queue.close();
        assertTrue(Thread.interrupted(), "o sinal de interrupção é devolvido a quem chamou");
        assertEquals(List.of("DATA_SWAP"), steps, "a troca termina antes de o close() voltar");
        assertRemaining();
    }

    /** Passada a espera de 10 s, a compactação é cancelada: não pode trocar o arquivo depois do close(). */
    @Test
    void closeCancelaACompactacaoQueNaoTerminaATempo() throws Exception {
        List<String> steps = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch copying = new CountDownLatch(1);
        AtomicReference<NQueue<String>> opened = new AtomicReference<>();
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean copyOver = new AtomicBoolean();
        NQueue<String> queue = compacting((step, completed) -> {
            if (step == QueueIoProbe.Step.COMPACTION_COPY && !completed) {
                copying.countDown();
                // Sem depender do relógio: a cópia só anda depois do cancelamento, e ainda demora um pouco.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
                while (!cancelled.get() && System.nanoTime() < deadline) {
                    sleep(20);
                    cancelled.set(opened.get() != null && opened.get().testIsCompactionCancelled());
                }
                sleep(300);
                copyOver.set(true);
            }
            if (step == QueueIoProbe.Step.DATA_SWAP) {
                steps.add(step.name());
            }
        });
        opened.set(queue);
        assertTrue(copying.await(10, TimeUnit.SECONDS));

        queue.close();
        assertTrue(cancelled.get(), "o close() desiste de esperar e cancela a compactação");
        assertTrue(copyOver.get(), "o close() espera a tarefa cancelada terminar");
        assertEquals(List.of(), steps, "a troca é proibida depois do cancelamento");
        assertFalse(Files.exists(tempDir.resolve(NAME).resolve("data.log.compacting")));
        assertRemaining();
    }

    // ── Itens em memória ──────────────────────────────────────────────────

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void todoOfferConfirmadoDuranteOCloseFicaGravado(boolean buffer) throws Exception {
        for (int round = 0; round < 20; round++) {
            String name = "round-" + round;
            NQueue<String> queue = NQueue.open(tempDir, name, options().withMemoryBuffer(buffer)
                    .withMemoryBufferSize(16));
            Set<String> confirmed = Collections.synchronizedSet(new HashSet<>());
            Set<String> refused = Collections.synchronizedSet(new HashSet<>());
            List<Throwable> failures = new CopyOnWriteArrayList<>();
            CountDownLatch started = new CountDownLatch(3);
            List<Thread> producers = new ArrayList<>();
            for (int p = 0; p < 3; p++) {
                int producer = p;
                producers.add(new Thread(() -> {
                    for (int i = 0;; i++) {
                        String item = producer + ":" + i;
                        try {
                            queue.offer(item);
                            confirmed.add(item);
                            started.countDown();
                        } catch (ClosedChannelException e) {
                            refused.add(item);
                            return;
                        } catch (Throwable t) {
                            failures.add(t);
                            return;
                        }
                    }
                }));
            }
            producers.forEach(Thread::start);
            assertTrue(started.await(10, TimeUnit.SECONDS));
            if (buffer) {
                NQueueFaults.stageInMemory(queue);
            }
            Thread.sleep(5);
            queue.close();
            for (Thread producer : producers) {
                producer.join(10_000);
                assertFalse(producer.isAlive(), "um produtor ficou preso depois do close()");
            }
            assertEquals(List.of(), failures);
            List<String> stored = NQueueFaults.reopenAndDrain(tempDir, name);
            assertEquals(confirmed, new HashSet<>(stored), "confirmado e não gravado, ou recusado e gravado");
            assertEquals(confirmed.size(), stored.size(), "item gravado duas vezes");
            assertEquals(3, refused.size());
        }
    }

    @Test
    void falhaPassageiraNoDrenoNaoPerdeItens() throws Exception {
        NQueue<String> queue = NQueue.open(tempDir, NAME, options().withMemoryBuffer(true));
        // A thread de dreno falha sempre, e o primeiro dreno do close() também; o último grava.
        AtomicBoolean firstDrain = new AtomicBoolean(true);
        queue.testSetIoHook((step, completed) -> {
            boolean closer = Thread.currentThread().getName().equals("closer");
            if (step == QueueIoProbe.Step.DATA_WRITE && !completed
                    && (!closer || firstDrain.getAndSet(false))) {
                throw new IOException("falha simulada");
            }
        });
        NQueueFaults.stageInMemory(queue);
        queue.offer("a");
        Thread closer = new Thread(() -> {
            try {
                queue.close();
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }, "closer");
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        closer.setUncaughtExceptionHandler((thread, failure) -> failures.add(failure));
        closer.start();
        closer.join(20_000);
        assertEquals(List.of(), failures);
        assertFalse(firstDrain.get());
        assertEquals(List.of("a"), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    @Test
    void closeQueNaoConsegueGravarOBufferDizQuantosItensSePerderam() throws Exception {
        NQueue<String> queue = NQueue.open(tempDir, NAME, options().withMemoryBuffer(true));
        queue.offer("em-disco");
        queue.testSetIoHook(NQueueFaults.fail(QueueIoProbe.Step.META_WRITE, false, Integer.MAX_VALUE));
        NQueueFaults.stageInMemory(queue);
        queue.offer("em-memória");

        IOException failure = assertThrows(IOException.class, queue::close);
        assertTrue(failure.getMessage().startsWith("1 "), failure.getMessage());
        queue.testSetIoHook(null);
        queue.close();
        assertThrows(ClosedChannelException.class, queue::sync);
        assertThrows(ClosedChannelException.class, () -> queue.offer("depois"));
        assertEquals(List.of("em-disco"), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    /** Um {@link Error} no dreno também não pode interromper o close() com os arquivos abertos. */
    @Test
    void errorNoDrenoNaoDeixaOsArquivosAbertos() throws Exception {
        NQueue<String> queue = NQueue.open(tempDir, NAME, options().withMemoryBuffer(true));
        queue.offer("em-disco");
        queue.testSetIoHook((step, completed) -> {
            if (step == QueueIoProbe.Step.DATA_WRITE && !completed) {
                throw new OutOfMemoryError("simulado");
            }
        });
        NQueueFaults.stageInMemory(queue);
        queue.offer("em-memória");

        IOException failure = assertThrows(IOException.class, queue::close);
        assertTrue(failure.getMessage().startsWith("1 "), failure.getMessage());
        assertInstanceOf(OutOfMemoryError.class, failure.getCause());
        queue.testSetIoHook(null);
        assertThrows(ClosedChannelException.class, queue::sync, "os arquivos foram fechados na mesma chamada");
        queue.close();
        assertEquals(List.of("em-disco"), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    // ── Apoio ─────────────────────────────────────────────────────────────

    private static NQueue.Options options() {
        return NQueue.Options.defaults().withFsync(false).withShortCircuit(false)
                .withCompactionWasteThreshold(1.0d).withLockTryTimeout(Duration.ofMillis(10));
    }

    /** Dez itens, cinco consumidos: a compactação acabou de ser disparada com {@code hook} instalado. */
    private NQueue<String> compacting(QueueIoProbe.Hook hook) throws IOException {
        NQueue<String> queue = NQueue.open(tempDir, NAME, options().withCompactionWasteThreshold(0.5d));
        for (int i = 0; i < 10; i++) {
            queue.offer("item-" + i);
        }
        queue.testSetIoHook(hook);
        for (int i = 0; i < 5; i++) {
            assertEquals("item-" + i, queue.poll().orElseThrow());
        }
        return queue;
    }

    private void assertRemaining() throws IOException {
        assertEquals(List.of("item-5", "item-6", "item-7", "item-8", "item-9"),
                NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    private static void sleep(long millis) throws IOException {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IOException(e);
        }
    }
}
