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

import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** O buffer em memória não confirma o que não pode gravar nem descarta o que confirmou. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class NQueueMemoryBufferFailureTest {

    private static final String NAME = "q";

    @TempDir
    Path tempDir;

    /** Serializável na declaração, mas não na prática: falha só quando é gravado. */
    private static final class Broken implements Serializable {
        private static final long serialVersionUID = 1L;
        private final RuntimeException failure;

        private Broken(RuntimeException failure) {
            this.failure = failure;
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            if (failure != null) {
                throw failure;
            }
            throw new IOException("não serializável");
        }
    }

    @Test
    void itemQueNaoSerializaERecusadoENaoTravaOsOutros() throws Exception {
        try (NQueue<Object> queue = NQueue.open(tempDir, NAME, options(100))) {
            stageInMemory(queue);
            queue.offer("a");
            assertThrows(IOException.class, () -> queue.offer(new Broken(null)));
            assertThrows(IllegalStateException.class,
                    () -> queue.offer(new Broken(new IllegalStateException("falha não verificada"))));
            assertThrows(NullPointerException.class, () -> queue.offer(anonymous()));
            queue.offer("b");
            awaitRecords(queue, 2);
            assertEquals(1L, queue.readRecordAtIndex(1).orElseThrow().getRecord().meta().getIndex(),
                    "o recusado não deixa lacuna no índice");
            assertEquals(List.of("a", "b"), NQueueFaults.drain(queue));
        }
    }

    @Test
    void excecaoNaoVerificadaNoDrenoNaoDescartaOLote() throws Exception {
        AtomicBoolean failing = new AtomicBoolean(true);
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options(100))) {
            queue.testSetIoHook((step, completed) -> {
                if (step == QueueIoProbe.Step.DATA_WRITE && !completed && failing.getAndSet(false)) {
                    throw new IllegalStateException("falha não verificada");
                }
            });
            stageInMemory(queue);
            queue.offer("a");
            awaitRecords(queue, 1);
            assertEquals(List.of("a"), NQueueFaults.drain(queue));
            queue.testSetIoHook(null);
        }
    }

    @Test
    void comODiscoFalhandoOOfferRecusaEOsConfirmadosSaemQuandoOEspacoVolta() throws Exception {
        AtomicBoolean failing = new AtomicBoolean(true);
        Path log = tempDir.resolve(NAME).resolve("data.log");
        List<String> confirmed = new ArrayList<>();
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options(100))) {
            queue.testSetIoHook((step, completed) -> {
                if (failing.get() && step == QueueIoProbe.Step.META_WRITE && !completed) {
                    throw new IOException("No space left on device");
                }
            });
            stageInMemory(queue);
            // O primeiro é aceito; a partir da falha do dreno, nenhum outro pode ser.
            queue.offer("item-000");
            confirmed.add("item-000");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            boolean refused = false;
            for (int i = 1; !refused && System.nanoTime() < deadline && i < 100; i++) {
                String item = String.format("item-%03d", i);
                try {
                    queue.offer(item);
                    confirmed.add(item);
                    Thread.sleep(5);
                } catch (IOException e) {
                    refused = true;
                }
            }
            assertTrue(refused, "com o disco cheio, o offer precisa parar de confirmar");
            for (int i = 0; i < 20; i++) {
                assertThrows(IOException.class, () -> queue.offer("recusado"));
            }
            assertThrows(IOException.class, queue::poll);
            assertEquals(confirmed.size(), queue.size());

            failing.set(false);
            queue.offer("depois");
            confirmed.add("depois");
            awaitRecords(queue, confirmed.size());
            long total = 0;
            for (Optional<NQueueReadResult> record = queue.readRecordAt(0); record.isPresent();
                    record = queue.readRecordAt(total)) {
                total = record.get().getNextOffset();
            }
            assertEquals(total, Files.size(log), "as tentativas não podem fazer o arquivo crescer");
            assertEquals(confirmed, NQueueFaults.drain(queue));
            queue.testSetIoHook(null);
        }
    }

    /** O lote que falhava ganhava mais 256 itens a cada tentativa, até estourar a capacidade do dreno. */
    @Test
    void drenoRepetidoNaoPassaDaCapacidadeDoBuffer() throws Exception {
        AtomicBoolean failing = new AtomicBoolean(true);
        try (NQueue<Integer> queue = NQueue.open(tempDir, NAME, options(4))) {
            queue.testSetIoHook((step, completed) -> {
                if (failing.get() && step == QueueIoProbe.Step.DATA_WRITE && !completed) {
                    throw new IOException("falha simulada");
                }
            });
            stageInMemory(queue);
            int accepted = 0;
            for (int i = 0; i < 50; i++) {
                try {
                    queue.offer(accepted);
                    accepted++;
                } catch (IOException e) {
                    Thread.sleep(5);
                }
            }
            for (int i = 0; i < 5; i++) {
                assertInstanceOf(IOException.class, assertThrows(Exception.class, queue::flush),
                        "a falha é a do disco, não a de um buffer cheio");
            }
            failing.set(false);
            queue.flush();
            List<Integer> expected = new ArrayList<>();
            for (int i = 0; i < accepted; i++) {
                expected.add(i);
            }
            assertEquals(expected, NQueueFaults.drain(queue));
            queue.testSetIoHook(null);
        }
    }

    @Test
    void produtorEsperandoEspacoERecusadoQuandoODiscoFalha() throws Exception {
        AtomicBoolean failing = new AtomicBoolean(true);
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options(1))) {
            queue.testSetIoHook((step, completed) -> {
                if (failing.get() && step == QueueIoProbe.Step.DATA_WRITE && !completed) {
                    throw new IOException("falha simulada");
                }
            });
            stageInMemory(queue);
            CompletableFuture<Integer> producer = CompletableFuture.supplyAsync(() -> {
                int accepted = 0;
                try {
                    while (accepted < 10) {
                        queue.offer("item-" + accepted);
                        accepted++;
                    }
                } catch (IOException e) {
                    return accepted;
                }
                return -1;
            });
            int accepted;
            try {
                accepted = producer.get(10, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                throw new AssertionError(e.getCause());
            }
            assertTrue(accepted >= 0, "o produtor não pode seguir confirmando nem ficar preso");
            failing.set(false);
            queue.flush();
            assertEquals(accepted, NQueueFaults.drain(queue).size());
            queue.testSetIoHook(null);
        }
    }

    @Test
    void syncEmFilaFechadaLanca() throws Exception {
        NQueue<String> queue = NQueue.open(tempDir, NAME, NQueue.Options.defaults());
        queue.offer("a");
        queue.close();
        assertThrows(ClosedChannelException.class, queue::sync);
    }

    /** Sem nome canônico, o registro não tem como ser descrito no cabeçalho. */
    private static Object anonymous() {
        return new Serializable() {
            private static final long serialVersionUID = 1L;
        };
    }

    private static NQueue.Options options(int bufferSize) {
        return NQueue.Options.defaults().withFsync(false).withShortCircuit(false)
                .withCompactionWasteThreshold(1.0d)
                .withMemoryBuffer(true).withMemoryBufferSize(bufferSize)
                .withLockTryTimeout(Duration.ofMillis(10)).withRevalidationInterval(Duration.ofSeconds(30));
    }

    private static void stageInMemory(NQueue<?> queue) {
        queue.testActivateMemoryMode(System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
    }

    private static void awaitRecords(NQueue<?> queue, long count) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (queue.getRecordCount() < count && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(count, queue.getRecordCount());
    }
}
