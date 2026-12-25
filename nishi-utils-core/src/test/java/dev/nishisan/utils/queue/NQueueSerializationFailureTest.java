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
import java.io.NotSerializableException;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamException;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Um objeto mutável alterado por outra thread enquanto é serializado: só o {@code offer} dele falha, com
 * {@link IOException}, e a fila segue como se ele não tivesse sido oferecido.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class NQueueSerializationFailureTest {

    private static final String NAME = "fila";
    private static final int PRODUCERS = 4;
    private static final int ITEMS_PER_PRODUCER = 300;

    @TempDir
    Path tempDir;

    /** Lista que outra thread altera no meio da serialização. */
    private static final class Message implements Serializable {
        private static final long serialVersionUID = 1L;
        private final int producer;
        private final int sequence;
        private final ArrayList<Object> fields = new ArrayList<>();
        /** Quantas vezes a serialização foi tentada. */
        private final transient AtomicInteger attempts = new AtomicInteger();

        private Message(int producer, int sequence, boolean changedMeanwhile) {
            this.producer = producer;
            this.sequence = sequence;
            fields.add("campo");
            if (changedMeanwhile) {
                fields.add(new ConcurrentChange(this));
            }
        }

        @Override
        public String toString() {
            return producer + ":" + sequence;
        }
    }

    /** Ao ser serializado, faz outra thread alterar a lista que o contém, e só segue depois. */
    private static final class ConcurrentChange implements Serializable {
        private static final long serialVersionUID = 1L;
        private final transient Message owner;

        private ConcurrentChange(Message owner) {
            this.owner = owner;
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            owner.attempts.incrementAndGet();
            CompletableFuture.runAsync(() -> owner.fields.add("alterado")).join();
            out.defaultWriteObject();
        }
    }

    /** Serializável na declaração; o que lança é escolhido por quem testa. */
    private static final class Broken implements Serializable {
        private static final long serialVersionUID = 1L;
        private final transient Throwable failure;

        private Broken(Throwable failure) {
            this.failure = failure;
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            if (failure instanceof IOException e) {
                throw e;
            }
            throw (Error) failure;
        }
    }

    @ParameterizedTest(name = "buffer={0} em memória={1} fsync={2}")
    @CsvSource({ "true,true,false", "true,true,true", "true,false,false", "true,false,true",
            "false,false,false", "false,false,true" })
    void itemAlteradoDuranteOOfferLancaIOExceptionENaoDeixaRastro(boolean buffer, boolean staged, boolean fsync)
            throws Exception {
        Path directory = tempDir.resolve(NAME);
        List<LogRecord> warnings = new CopyOnWriteArrayList<>();
        Logger logger = Logger.getLogger("dev.nishisan.utils.queue");
        Handler handler = capture(warnings);
        logger.addHandler(handler);
        NQueue.Options options = NQueue.Options.defaults().withFsync(fsync).withMemoryBuffer(buffer)
                .withCompactionWasteThreshold(1.0d);
        try (NQueue<Object> queue = NQueue.open(tempDir, NAME, options)) {
            List<String> steps = Collections.synchronizedList(new ArrayList<>());
            queue.testSetIoHook((step, completed) -> steps.add(step + "/" + completed));
            offer(queue, new Message(0, 0, false), staged, 1);
            steps.clear();
            offer(queue, new Message(0, 1, false), staged, 2);
            // O que um offer normal faz no disco, para comparar com o seguinte ao que falhou.
            List<String> usual = List.copyOf(steps);
            byte[] log = Files.readAllBytes(directory.resolve("data.log"));
            byte[] meta = Files.readAllBytes(directory.resolve("queue.meta"));
            steps.clear();

            Message bad = new Message(0, 2, true);
            if (staged) {
                NQueueFaults.stageInMemory(queue);
            }
            IOException failure = assertThrows(IOException.class, () -> queue.offer(bad));

            assertInstanceOf(ObjectStreamException.class, failure, "distingue o item ruim da falha de disco");
            assertInstanceOf(ConcurrentModificationException.class, failure.getCause());
            assertNull(failure.getCause().getCause(), "embrulhada uma vez só");
            assertTrue(failure.getMessage().contains(NAME), failure.getMessage());
            assertTrue(failure.getMessage().contains(Message.class.getName()), failure.getMessage());
            assertEquals(List.of(), steps, "nada chega ao disco");
            assertArrayEquals(log, Files.readAllBytes(directory.resolve("data.log")));
            assertArrayEquals(meta, Files.readAllBytes(directory.resolve("queue.meta")));
            // De outra thread: com o lock preso, não voltaria.
            assertEquals(2L, CompletableFuture.supplyAsync(queue::size).get(10, TimeUnit.SECONDS));
            assertEquals(2L, queue.size(true));
            assertEquals(2L, queue.getRecordCount());

            offer(queue, new Message(0, 3, false), staged, 3);
            assertEquals(usual, steps, "o offer seguinte não faz nada além do usual");
            assertEquals(1, bad.attempts.get(), "o item ruim não é tentado de novo");
            queue.testSetIoHook(null);
            for (int index = 0; index < 3; index++) {
                assertTrue(queue.readRecordAtIndex(index).isPresent(), "a falha não consome o índice " + index);
            }
            assertTrue(queue.readRecordAtIndex(3).isEmpty());
        } finally {
            logger.removeHandler(handler);
        }
        assertEquals(List.of(), warnings.stream().map(LogRecord::getMessage).toList());

        // Sem os metadados, a reabertura reconstrói pelo log: qualquer sobra do item ruim apareceria.
        Files.delete(directory.resolve("queue.meta"));
        try (NQueue<Object> queue = NQueue.open(tempDir, NAME, options)) {
            assertEquals(List.of("0:0", "0:1", "0:3"),
                    NQueueFaults.drain(queue).stream().map(Object::toString).toList());
        }
    }

    @ParameterizedTest(name = "buffer={0} fsync={1}")
    @CsvSource({ "true,false", "true,true", "false,false", "false,true" })
    void itensRuinsEntreProdutoresSimultaneosNaoAtingemOsOutros(boolean buffer, boolean fsync) throws Exception {
        // As opções de uma fila local com buffer: 10000 itens, entrega direta ligada, um consumidor.
        NQueue.Options options = NQueue.Options.defaults().withFsync(fsync).withMemoryBuffer(buffer);
        List<List<String>> confirmed = new ArrayList<>();
        List<Message> refused = Collections.synchronizedList(new ArrayList<>());
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        List<String> received = new ArrayList<>();
        AtomicBoolean producing = new AtomicBoolean(true);
        try (NQueue<Object> queue = NQueue.open(tempDir, NAME, options)) {
            List<Thread> producers = new ArrayList<>();
            for (int p = 0; p < PRODUCERS; p++) {
                int producer = p;
                List<String> mine = new ArrayList<>();
                confirmed.add(mine);
                producers.add(new Thread(() -> {
                    for (int i = 0; i < ITEMS_PER_PRODUCER; i++) {
                        Message message = new Message(producer, i, i % 7 == 3);
                        try {
                            queue.offer(message);
                            mine.add(message.toString());
                        } catch (ObjectStreamException e) {
                            refused.add(message);
                        } catch (Throwable t) {
                            failures.add(t);
                        }
                    }
                }));
            }
            Thread consumer = new Thread(() -> {
                try {
                    while (producing.get() || !queue.isEmpty()) {
                        queue.poll(5, TimeUnit.MILLISECONDS).ifPresent(item -> received.add(item.toString()));
                    }
                } catch (Throwable t) {
                    failures.add(t);
                }
            });
            producers.forEach(Thread::start);
            consumer.start();
            for (Thread producer : producers) {
                producer.join();
            }
            producing.set(false);
            consumer.join();

            assertEquals(List.of(), failures);
            assertTrue(refused.size() > 0, "nenhum item ruim chegou a ser serializado");
            for (Message message : refused) {
                assertEquals(3, message.sequence % 7, "só o item ruim é recusado: " + message);
                assertEquals(1, message.attempts.get(), "tentado de novo: " + message);
            }
            for (int p = 0; p < PRODUCERS; p++) {
                String prefix = p + ":";
                assertEquals(confirmed.get(p), received.stream().filter(id -> id.startsWith(prefix)).toList(),
                        "os confirmados do produtor " + p + ", uma vez e na ordem");
            }
            Set<String> ghosts = new HashSet<>(received);
            ghosts.retainAll(refused.stream().map(Message::toString).toList());
            assertEquals(Set.of(), ghosts, "recusado e entregue");

            if (buffer) {
                // O dreno continua vivo: grava sem que ninguém leia nem force.
                NQueueFaults.stageInMemory(queue);
                for (int i = 0; i < 5; i++) {
                    assertEquals(-1L, queue.offer("depois-" + i));
                }
                awaitRecords(queue, 5);
            }
        }
    }

    @ParameterizedTest(name = "buffer em memória={0}")
    @CsvSource({ "true", "false" })
    void oQueNaoERuntimeExceptionDaSerializacaoSobeComoEsta(boolean staged) throws Exception {
        try (NQueue<Object> queue = NQueue.open(tempDir, NAME, NQueue.Options.defaults().withMemoryBuffer(staged))) {
            if (staged) {
                NQueueFaults.stageInMemory(queue);
            }
            IOException io = new IOException("da serialização");
            assertSame(io, assertThrows(IOException.class, () -> queue.offer(new Broken(io))));
            Error error = new StackOverflowError("da serialização");
            assertSame(error, assertThrows(StackOverflowError.class, () -> queue.offer(new Broken(error))));
            NotSerializableException notSerializable = assertThrows(NotSerializableException.class,
                    () -> queue.offer(new ArrayList<>(List.of(new Object()))));
            assertEquals("java.lang.Object", notSerializable.getMessage());
            // Erro de argumento, e não da serialização: sem nome canônico, o cabeçalho não tem como descrever o item.
            assertThrows(NullPointerException.class, () -> queue.offer(anonymous()));
            queue.offer("a");
            assertEquals(Optional.of("a"), queue.poll(10, TimeUnit.SECONDS));
        }
    }

    /** A entrega direta não serializa: um item que não poderia ser gravado chega assim mesmo, sem cópia. */
    @Test
    void entregaDiretaPassaOProprioObjetoSemSerializar() throws Exception {
        try (NQueue<Object> queue = NQueue.open(tempDir, NAME,
                NQueue.Options.defaults().withFsync(false).withMemoryBuffer(true))) {
            CompletableFuture<Optional<Object>> received = new CompletableFuture<>();
            Thread consumer = new Thread(() -> {
                try {
                    received.complete(queue.poll());
                } catch (Throwable t) {
                    received.completeExceptionally(t);
                }
            });
            consumer.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (consumer.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            Message message = new Message(0, 0, true);
            assertEquals(NQueue.OFFSET_HANDOFF, queue.offer(message));
            assertSame(message, received.get(10, TimeUnit.SECONDS).orElseThrow());
            assertEquals(0, message.attempts.get());
        }
    }

    /** O que vale é o objeto na hora do {@code offer}, também para o que ainda espera em memória. */
    @Test
    void alterarOObjetoDepoisDoOfferNaoMudaOQueEGravado() throws Exception {
        AtomicBoolean writing = new AtomicBoolean();
        try (NQueue<Object> queue = NQueue.open(tempDir, NAME,
                NQueue.Options.defaults().withFsync(false).withMemoryBuffer(true))) {
            CompletableFuture<Void> release = new CompletableFuture<>();
            queue.testSetIoHook((step, completed) -> {
                if (step == QueueIoProbe.Step.DATA_WRITE && !completed) {
                    writing.set(true);
                    release.join();
                }
            });
            NQueueFaults.stageInMemory(queue);
            Message message = new Message(0, 0, false);
            assertEquals(-1L, queue.offer(message));
            message.fields.add("alterado depois");
            release.complete(null);
            Message read = (Message) queue.poll(10, TimeUnit.SECONDS).orElseThrow();
            assertTrue(writing.get());
            assertEquals(Arrays.asList("campo"), read.fields);
        }
    }

    /** Oferece e espera chegar ao disco, para os passos de cada item ficarem separados. */
    private static void offer(NQueue<Object> queue, Object item, boolean staged, long expectedRecords)
            throws Exception {
        if (staged) {
            NQueueFaults.stageInMemory(queue);
            assertEquals(-1L, queue.offer(item), "este item deveria ter ido para o buffer");
        } else {
            assertTrue(queue.offer(item) >= 0, "este item deveria ter ido direto para o disco");
        }
        awaitRecords(queue, expectedRecords);
    }

    private static Object anonymous() {
        return new Serializable() {
            private static final long serialVersionUID = 1L;
        };
    }

    private static void awaitRecords(NQueue<?> queue, long count) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (queue.getRecordCount() < count && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertEquals(count, queue.getRecordCount());
    }

    private static Handler capture(List<LogRecord> records) {
        return new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                    records.add(record);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
    }
}
