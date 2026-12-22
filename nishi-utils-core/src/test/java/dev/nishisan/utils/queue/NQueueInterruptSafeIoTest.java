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
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A interrupção da thread não altera o resultado da E/S da {@link NQueue}, não fecha os arquivos e continua
 * visível para quem chamou; e o formato em disco é o mesmo de antes da troca da E/S.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class NQueueInterruptSafeIoTest {

    @TempDir
    Path tempDir;

    // ── Sinal de interrupção em cada operação pública ─────────────────────

    @ParameterizedTest
    @CsvSource({ "true,false", "false,false", "true,true", "false,true" })
    void operacoesEmThreadInterrompidaConcluemEPreservamOSinal(boolean fsync, boolean memoryBuffer) throws Exception {
        NQueue.Options options = NQueue.Options.defaults().withFsync(fsync).withMemoryBuffer(memoryBuffer)
                .withShortCircuit(false).withCompactionWasteThreshold(1.0d);
        try (NQueue<String> queue = NQueue.open(tempDir, "ops", options)) {
            queue.offer("a");
            queue.offer("b");
            queue.offer("c");
            queue.offer("d");

            assertEquals(Optional.of("a"), interrupted(queue::peek));
            assertEquals("a", interrupted(queue::peekRecord).map(NQueueInterruptSafeIoTest::text).orElseThrow());
            assertEquals(List.of("a", "b", "c", "d"), interrupted(() -> queue.readRange(0, 10)).items());
            assertEquals(Optional.of("a"), interrupted(() -> queue.readAt(0)));
            assertTrue(interrupted(() -> queue.readRecordAt(0)).isPresent());
            assertEquals("c", interrupted(() -> queue.readRecordAtIndex(2))
                    .map(result -> text(result.getRecord())).orElseThrow());
            assertEquals(List.of("a", "b", "c", "d"),
                    interrupted(() -> queue.readIndexRange(queue.openIndexCursor(), 10)).items());
            long expired = interrupted(queue::flushExpired);
            assertEquals(0L, expired);
            interrupted(() -> {
                queue.sync();
                queue.flush();
                return null;
            });
            long size = interrupted(() -> queue.size());
            assertEquals(4L, size);
            assertEquals(Optional.of("a"), interrupted(() -> queue.poll()));
            assertEquals(Optional.of("b"), interrupted(() -> queue.poll(1, TimeUnit.SECONDS)));
            assertEquals("c", interrupted(queue::pollRecord).map(NQueueInterruptSafeIoTest::text).orElseThrow());
            if (!memoryBuffer) {
                interrupted(() -> queue.offer("e"));
            } else {
                queue.offer("e");
            }

            // A fila segue servindo as outras threads.
            assertEquals(Optional.of("d"), queue.poll());
            assertEquals(Optional.of("e"), queue.poll());
            assertEquals(0L, queue.size());
        }
    }

    @Test
    void openEmThreadInterrompidaAbreEReconstroi() throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "open", durable())) {
            queue.offer("a");
            queue.offer("b");
        }
        NQueue<String> reopened = interrupted(() -> NQueue.<String>open(tempDir, "open", durable()));
        assertEquals(2L, reopened.size());
        reopened.close();

        Files.delete(tempDir.resolve("open").resolve("queue.meta"));
        NQueue<String> rebuilt = interrupted(() -> NQueue.<String>open(tempDir, "open", durable()));
        assertEquals(List.of("a", "b"), rebuilt.readRange(0, 10).items());
        rebuilt.close();
    }

    @Test
    void pollComPrazoSemItemDevolveVazioComOSinal() throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "empty", durable())) {
            assertEquals(Optional.empty(), interrupted(() -> queue.poll(30, TimeUnit.SECONDS)));
            queue.offer("a");
            assertEquals(Optional.of("a"), queue.poll());
        }
    }

    // ── Interrupção que chega no meio da E/S ──────────────────────────────

    @ParameterizedTest
    @ValueSource(strings = { "DATA_READ", "META_WRITE" })
    void interrupcaoNoMeioDoPollEntregaOItem(String stepName) throws Exception {
        QueueIoProbe.Step target = QueueIoProbe.Step.valueOf(stepName);
        try (NQueue<String> queue = NQueue.open(tempDir, "mid-poll", durable())) {
            queue.offer("a");
            queue.offer("b");
            queue.testSetIoHook((step, completed) -> {
                if (step == target && !completed) {
                    Thread.currentThread().interrupt();
                }
            });
            assertEquals(Optional.of("a"), queue.poll());
            assertTrue(Thread.interrupted(), "o sinal precisa voltar para quem chamou");
            queue.testSetIoHook(null);
            assertEquals(Optional.of("b"), queue.poll());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "DATA_WRITE", "DATA_SYNC", "META_WRITE" })
    void interrupcaoNoMeioDoOfferGravaUmItemSo(String stepName) throws Exception {
        QueueIoProbe.Step target = QueueIoProbe.Step.valueOf(stepName);
        try (NQueue<String> queue = NQueue.open(tempDir, "mid-offer", durable())) {
            queue.testSetIoHook((step, completed) -> {
                if (step == target && !completed) {
                    Thread.currentThread().interrupt();
                }
            });
            queue.offer("a");
            assertTrue(Thread.interrupted(), "o sinal precisa voltar para quem chamou");
            queue.testSetIoHook(null);
            queue.offer("b");
        }
        try (NQueue<String> queue = NQueue.open(tempDir, "mid-offer", durable())) {
            assertEquals(List.of("a", "b"), queue.readRange(0, 10).items());
        }
    }

    // ── Compactação e leitura ─────────────────────────────────────────────

    /** A espiada da retenção por tempo abria um canal na thread do chamador e falhava em silêncio. */
    @Test
    void chamadorSempreInterrompidoAindaAgendaCompactacaoPorTempo() throws Exception {
        NQueue.Options options = NQueue.Options.defaults().withFsync(false).withShortCircuit(false)
                .withRetentionPolicy(NQueue.Options.RetentionPolicy.TIME_BASED)
                .withRetentionTime(Duration.ofHours(1)).withCompactionInterval(Duration.ZERO);
        AtomicLong now = new AtomicLong(System.currentTimeMillis());
        try (NQueue<String> queue = NQueue.open(tempDir, "retention", options)) {
            queue.testSetClock(now::get);
            queue.offer("velho");
            now.addAndGet(Duration.ofHours(2).toMillis());
            interrupted(() -> queue.offer("novo"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (queue.getRecordCount() != 1L && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals(List.of("novo"), queue.readRange(0, 10).items(),
                    "a compactação pedida pela thread interrompida precisa descartar o item vencido");
        }
    }

    @Test
    void leiturasNaoEnxergamSobraDepoisDoFimConfirmado() throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "leftover", durable())) {
            long first = queue.offer("a");
            long second = queue.offer("b");
            Path log = tempDir.resolve("leftover").resolve("data.log");
            byte[] ghost = record(2, "fantasma");
            Files.write(log, ghost, StandardOpenOption.APPEND);

            assertEquals(Optional.empty(), queue.readRecordAtIndex(2), "registro que nunca foi confirmado");
            assertEquals(Optional.empty(), queue.readAt(Files.size(log) - ghost.length));
            assertEquals(Optional.of("a"), queue.readAt(first));
            assertEquals(Optional.of("b"), queue.readAt(second));
            assertEquals(List.of("a", "b"), queue.readRange(0, 10).items());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 200, 4000, 4096, 12_000, 65_536, 300_000 })
    void registrosDeQualquerTamanhoVoltamIguais(int size) throws Exception {
        byte[] key = new byte[size > 60_000 ? 60_000 : size];
        Arrays.fill(key, (byte) 7);
        NQueueHeaders headers = NQueueHeaders.of("h", new byte[Math.min(size, 5_000)]);
        String big = "x".repeat(size);
        try (NQueue<String> queue = NQueue.open(tempDir, "sizes", durable())) {
            queue.offer(key, headers, big);
            queue.offer("fim");
            NQueueRecord head = queue.peekRecord().orElseThrow();
            assertEquals(big, text(head));
            assertEquals(size > 0, head.meta().hasKey());
            assertTrue(Arrays.equals(key, head.meta().getKey()));
        }
        try (NQueue<String> queue = NQueue.open(tempDir, "sizes", durable())) {
            assertEquals(Optional.of(big), queue.poll());
            assertEquals(Optional.of("fim"), queue.poll());
        }
    }

    /** Uma leitura que falha não é registro partido: cortar o log ali destruiria itens legíveis. */
    @Test
    void falhaDeLeituraNaReconstrucaoNaoCortaOLog() throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "rebuild", durable())) {
            queue.offer("a");
            queue.offer("b");
        }
        Path dir = tempDir.resolve("rebuild");
        Files.delete(dir.resolve("queue.meta"));
        byte[] before = Files.readAllBytes(dir.resolve("data.log"));
        QueueIoProbe probe = new QueueIoProbe();
        probe.install((step, completed) -> {
            throw new IOException("setor ilegível");
        });

        assertThrows(IOException.class, () -> NQueue.open(tempDir, "rebuild", durable(), probe));

        assertTrue(Arrays.equals(before, Files.readAllBytes(dir.resolve("data.log"))));
        try (NQueue<String> queue = NQueue.open(tempDir, "rebuild", durable())) {
            assertEquals(List.of("a", "b"), queue.readRange(0, 10).items());
        }
    }

    // ── Formato em disco ──────────────────────────────────────────────────

    /** Diretório montado byte a byte no formato da 8.15.0, sem passar pelo código de gravação novo. */
    @Test
    void abreDiretorioNoFormatoAnterior() throws Exception {
        Path dir = Files.createDirectories(tempDir.resolve("old"));
        byte[] a = record(0, "a");
        byte[] b = record(1, "b");
        ByteArrayOutputStream log = new ByteArrayOutputStream();
        log.write(a);
        log.write(b);
        Files.write(dir.resolve("data.log"), log.toByteArray());
        Files.write(dir.resolve("queue.meta"), meta(a.length, log.size(), 1, 1));

        try (NQueue<String> queue = NQueue.open(tempDir, "old", durable())) {
            assertEquals(1L, queue.size());
            assertEquals(Optional.of("b"), queue.poll());
            queue.offer("c");
            assertEquals(2L, queue.peekRecord().orElseThrow().meta().getIndex());
        }
    }

    /** O que a versão nova grava é lido pelos leitores públicos por canal, que não mudaram desde a 8.15.0. */
    @Test
    void gravaNoFormatoAnterior() throws Exception {
        Path dir = tempDir.resolve("new");
        long secondOffset;
        try (NQueue<String> queue = NQueue.open(tempDir, "new", durable().withShutdownCompaction(false))) {
            queue.offer("a");
            secondOffset = queue.offer("b");
            assertEquals(Optional.of("a"), queue.poll());
        }
        byte[] log = Files.readAllBytes(dir.resolve("data.log"));
        List<Long> indexes = new ArrayList<>();
        try (FileChannel channel = FileChannel.open(dir.resolve("data.log"), StandardOpenOption.READ)) {
            long offset = 0;
            while (offset < channel.size()) {
                NQueueRecordMetaData.HeaderPrefix prefix = NQueueRecordMetaData.readPrefix(channel, offset);
                NQueueRecordMetaData meta = NQueueRecordMetaData.fromBuffer(channel, offset, prefix.headerLen);
                byte[] expected = record(meta.getIndex(), meta.getTimestamp(), meta.getIndex() == 0 ? "a" : "b");
                assertTrue(Arrays.equals(expected,
                        Arrays.copyOfRange(log, (int) offset, (int) offset + expected.length)));
                indexes.add(meta.getIndex());
                offset += expected.length;
            }
        }
        assertEquals(List.of(0L, 1L), indexes);
        assertTrue(Arrays.equals(meta(secondOffset, log.length, 1, 1), Files.readAllBytes(dir.resolve("queue.meta"))));
        assertFalse(Files.exists(dir.resolve("queue.meta.tmp")));
    }

    // ── Apoio ─────────────────────────────────────────────────────────────

    /** Com fsync, sem handoff e sem compactação enquanto houver item na fila. */
    private static NQueue.Options durable() {
        return NQueue.Options.defaults().withShortCircuit(false).withCompactionWasteThreshold(1.0d);
    }

    /** Executa numa thread já interrompida e exige que o sinal continue armado na volta. */
    private static <R> R interrupted(Callable<R> operation) throws Exception {
        AtomicReference<R> result = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean stillInterrupted = new AtomicBoolean();
        Thread thread = new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                result.set(operation.call());
            } catch (Throwable t) {
                failure.set(t);
            }
            stillInterrupted.set(Thread.currentThread().isInterrupted());
        }, "interrupted-caller");
        thread.setDaemon(true);
        thread.start();
        thread.join(20_000);
        assertFalse(thread.isAlive(), "a operação não voltou");
        if (failure.get() != null) {
            throw new AssertionError("a operação falhou em thread interrompida", failure.get());
        }
        assertTrue(stillInterrupted.get(), "o sinal de interrupção se perdeu");
        return result.get();
    }

    private static String text(NQueueRecord record) {
        try (java.io.ObjectInputStream in = new java.io.ObjectInputStream(
                new java.io.ByteArrayInputStream(record.payload()))) {
            return (String) in.readObject();
        } catch (IOException | ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] record(long index, String value) throws IOException {
        return record(index, System.currentTimeMillis(), value);
    }

    /** Codifica um registro V3 sem chave nem headers, conforme o layout de {@link NQueueRecordMetaData}. */
    private static byte[] record(long index, long timestamp, String value) throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(payload)) {
            out.writeObject(value);
        }
        byte[] type = "java.lang.String".getBytes(StandardCharsets.UTF_8);
        int headerLength = 8 + 8 + 4 + 2 + 4 + 2 + type.length;
        return ByteBuffer.allocate(9 + headerLength + payload.size())
                .putInt(0x4E514D44).put((byte) 3).putInt(headerLength)
                .putLong(index).putLong(timestamp).putInt(0).putShort((short) 0)
                .putInt(payload.size()).putShort((short) type.length).put(type)
                .put(payload.toByteArray()).array();
    }

    private static byte[] meta(long consumerOffset, long producerOffset, long recordCount, long lastIndex) {
        return ByteBuffer.allocate(38).putInt(0x4E514D54).putShort((short) 1)
                .putLong(consumerOffset).putLong(producerOffset).putLong(recordCount).putLong(lastIndex).array();
    }
}
