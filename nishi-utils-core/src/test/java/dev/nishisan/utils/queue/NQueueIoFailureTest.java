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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Uma operação da {@link NQueue} que lança por falha de E/S não aconteceu: o {@code poll} seguinte devolve o
 * mesmo item e o {@code offer} pode ser repetido sem duplicar. Uma queda em qualquer passo deixa a fila antes ou
 * depois da operação, nunca no meio.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class NQueueIoFailureTest {

    private static final String NAME = "q";

    @TempDir
    Path tempDir;

    // ── poll ──────────────────────────────────────────────────────────────

    @ParameterizedTest
    @CsvSource({ "DATA_READ,false", "DATA_READ,true", "META_WRITE,false", "META_WRITE,true" })
    void pollQueFalhaDevolveOMesmoItemNaRepeticao(QueueIoProbe.Step step, boolean completed) throws Exception {
        try (NQueue<String> queue = filled(options(), "a", "b", "c")) {
            queue.testSetIoHook(NQueueFaults.fail(step, completed, 3));

            assertThrows(IOException.class, queue::poll);
            assertThrows(IOException.class, () -> queue.poll(1, TimeUnit.SECONDS));
            assertThrows(IOException.class, queue::pollRecord);
            assertEquals(3L, queue.size());
            assertEquals(3L, queue.size(true), "o tamanho aproximado também não muda");

            assertEquals(Optional.of("a"), queue.poll());
            assertEquals(List.of("b", "c"), NQueueFaults.drain(queue));
        }
        assertEquals(List.of(), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    /** O cursor avançado pode ter chegado ao disco; o close() precisa regravar o anterior. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void pollQueFalhaNaoPerdeOItemAoFecharEReabrir(boolean completed) throws Exception {
        try (NQueue<String> queue = filled(options().withShutdownCompaction(false), "a", "b")) {
            queue.testSetIoHook(NQueueFaults.fail(QueueIoProbe.Step.META_WRITE, completed, 1));
            assertThrows(IOException.class, queue::poll);
        }
        assertEquals(List.of("a", "b"), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    /** Relay do seguidor: retenção por tempo, sem fsync e sem descartar o que não foi consumido. */
    @Test
    void pollQueFalhaNaRetencaoPorTempoDevolveOMesmoItem() throws Exception {
        NQueue.Options options = options().withFsync(false)
                .withRetentionPolicy(NQueue.Options.RetentionPolicy.TIME_BASED)
                .withRetentionTime(Duration.ofHours(1)).withRetentionClampToConsumer(true);
        try (NQueue<String> queue = filled(options, "a", "b")) {
            queue.testSetIoHook(NQueueFaults.fail(QueueIoProbe.Step.META_WRITE, true, 1));
            assertThrows(IOException.class, queue::poll);
            assertEquals(Optional.of("a"), queue.peek());
            assertEquals(List.of("a", "b"), NQueueFaults.drain(queue));
            assertEquals(1L, queue.readRecordAtIndex(1).orElseThrow().getRecord().meta().getIndex(),
                    "o log retido continua legível por índice");
        }
    }

    @Test
    void falhaAoGravarNaoAlcancaAsLeituras() throws Exception {
        try (NQueue<String> queue = filled(options(), "a", "b")) {
            queue.testSetIoHook(NQueueFaults.fail(QueueIoProbe.Step.META_WRITE, false, Integer.MAX_VALUE));
            assertThrows(IOException.class, queue::poll);

            assertEquals(Optional.of("a"), queue.peek());
            assertEquals(List.of("a", "b"), queue.readRange(0, 10).items());
            assertEquals(List.of("a", "b"), queue.readIndexRange(queue.openIndexCursor(), 10).items());
            queue.testSetIoHook(null);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void quedaDuranteOPollDeixaOSaldoInteiro(boolean completed) throws Exception {
        Path copies = tempDir.resolve("copies");
        try (NQueue<String> queue = filled(options(), "a", "b", "c")) {
            queue.testSetIoHook(NQueueFaults.crash(QueueIoProbe.Step.META_WRITE, completed, tempDir.resolve(NAME),
                    copies.resolve(NAME)));
            assertEquals(Optional.of("a"), queue.poll());
        }
        assertEquals(completed ? List.of("b", "c") : List.of("a", "b", "c"),
                NQueueFaults.reopenAndDrain(copies, NAME));
    }

    // ── Expiração ─────────────────────────────────────────────────────────

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void expiracaoQueFalhaNaoAvancaOCursor(boolean completed) throws Exception {
        NQueue.Options options = options().withExpireAfterWrite(Duration.ofHours(1));
        try (NQueue<String> queue = filled(options, "a", "b")) {
            long later = System.currentTimeMillis() + Duration.ofHours(2).toMillis();
            queue.testSetClock(() -> later);
            queue.testSetIoHook(NQueueFaults.fail(QueueIoProbe.Step.META_WRITE, completed, 1));
            assertThrows(IOException.class, queue::flushExpired);
            assertEquals(2L, queue.size());
            assertEquals(2L, queue.size(true));
            assertEquals(2L, queue.flushExpired());
            assertEquals(0L, queue.size());
        }
    }

    // ── offer ─────────────────────────────────────────────────────────────

    @ParameterizedTest
    @CsvSource({ "DATA_WRITE,false", "DATA_WRITE,true", "DATA_SYNC,false", "DATA_SYNC,true", "META_WRITE,false",
            "META_WRITE,true" })
    void offerQueFalhaNaoEnfileiraEPodeSerRepetido(QueueIoProbe.Step step, boolean completed) throws Exception {
        Path log = tempDir.resolve(NAME).resolve("data.log");
        try (NQueue<String> queue = filled(options(), "a")) {
            long sizeBefore = Files.size(log);
            queue.testSetIoHook(NQueueFaults.fail(step, completed, 2));
            assertThrows(IOException.class, () -> queue.offer("b"));
            assertThrows(IOException.class, () -> queue.offer("b"));
            assertEquals(1L, queue.size());
            assertEquals(1L, queue.size(true));

            assertEquals(sizeBefore, queue.offer("b"), "a repetição grava no lugar do que falhou");
            assertEquals(1L, queue.readRecordAtIndex(1).orElseThrow().getRecord().meta().getIndex(),
                    "uma lacuna no índice faria o leitor por índice parar ali");
            assertEquals(2 * sizeBefore, Files.size(log), "o arquivo não cresce com as tentativas");
            queue.testSetIoHook(null);
        }
        assertEquals(List.of("a", "b"), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    @ParameterizedTest
    @CsvSource({ "DATA_WRITE,true", "DATA_SYNC,false", "META_WRITE,false", "META_WRITE,true" })
    void offerRecusadoNaoApareceDepoisDeReabrir(QueueIoProbe.Step step, boolean completed) throws Exception {
        try (NQueue<String> queue = filled(options(), "a")) {
            queue.testSetIoHook(NQueueFaults.fail(step, completed, 1));
            assertThrows(IOException.class, () -> queue.offer("recusado"));
        }
        // Sem o meta, a reconstrução vale pelo que está no log: a sobra precisa ter saído de lá.
        Files.delete(tempDir.resolve(NAME).resolve("queue.meta"));
        assertEquals(List.of("a"), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    /**
     * O corte da sobra também falhou, e o registro seguinte é menor que ela: os outros dois do lote recusado
     * continuariam inteiros e alinhados no arquivo, e a reconstrução pelo log os traria de volta.
     */
    @Test
    void sobraQueNaoPodeSerCortadaNaoEEsquecidaDepoisDeUmaGravacaoMenor() throws Exception {
        NQueue.Options options = options().withResetOnRestart(true);
        Path log = tempDir.resolve(NAME).resolve("data.log");
        try (NQueue<String> queue = filled(options, "a")) {
            long recordSize = Files.size(log);
            queue.testSetIoHook(NQueueFaults.fail(QueueIoProbe.Step.META_WRITE, false, 1));
            assertThrows(IOException.class, () -> queue.offerBatchLocked(
                    List.of(pending("x"), pending("y"), pending("z")), true));
            assertEquals(4 * recordSize, Files.size(log), "o lote chegou ao log antes de falhar");

            queue.testSetIoHook(NQueueFaults.fail(QueueIoProbe.Step.DATA_TRUNCATE, false, 1));
            queue.offer("b");
            assertEquals(4 * recordSize, Files.size(log), "o corte falhou, e o offer não depende dele");
            queue.sync();
            assertEquals(2 * recordSize, Files.size(log), "a operação seguinte corta o que restou");
            queue.testSetIoHook(null);
        }
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options)) {
            assertEquals(List.of("a", "b"), NQueueFaults.drain(queue));
        }
    }

    @ParameterizedTest
    @CsvSource({ "DATA_WRITE,false", "DATA_WRITE,true", "DATA_SYNC,false", "DATA_SYNC,true", "META_WRITE,false",
            "META_WRITE,true" })
    void quedaDuranteOOfferPreservaOQueJaEstavaConfirmado(QueueIoProbe.Step step, boolean completed) throws Exception {
        Path copies = tempDir.resolve("copies");
        try (NQueue<String> queue = filled(options(), "a", "b")) {
            assertEquals(Optional.of("a"), queue.poll());
            queue.testSetIoHook(NQueueFaults.crash(step, completed, tempDir.resolve(NAME), copies.resolve(NAME)));
            queue.offer("c");
            queue.testSetIoHook(null);
        }
        boolean committed = step == QueueIoProbe.Step.META_WRITE && completed;
        assertEquals(committed ? List.of("b", "c") : List.of("b"), NQueueFaults.reopenAndDrain(copies, NAME));
    }

    /** O dado precisa estar durável antes do meta que aponta para ele. */
    @Test
    void offerSincronizaODadoAntesDeGravarOMetaEUmaVezCada() throws Exception {
        List<String> steps = new ArrayList<>();
        try (NQueue<String> queue = filled(options())) {
            queue.testSetIoHook((step, completed) -> {
                if (!completed) {
                    steps.add(step.name());
                }
            });
            queue.offer("a");
            assertEquals(List.of("DATA_WRITE", "DATA_SYNC", "META_WRITE"), steps);
            queue.offer("b");
            steps.clear();
            queue.poll();
            assertEquals(List.of("DATA_READ", "META_WRITE"), steps);
            queue.testSetIoHook(null);
        }
    }

    @Test
    void syncRegravaOMetaPendente() throws Exception {
        Path copies = tempDir.resolve("copies");
        try (NQueue<String> queue = filled(options(), "a", "b")) {
            queue.testSetIoHook(NQueueFaults.fail(QueueIoProbe.Step.META_WRITE, true, 1));
            assertThrows(IOException.class, queue::poll);
            queue.sync();
            NQueueFaults.copyDirectory(tempDir.resolve(NAME), copies.resolve(NAME));
        }
        assertEquals(List.of("a", "b"), NQueueFaults.reopenAndDrain(copies, NAME));
    }

    // ── Lotes do buffer em memória ────────────────────────────────────────

    @ParameterizedTest
    @CsvSource({ "DATA_WRITE,false", "DATA_WRITE,true", "META_WRITE,false", "META_WRITE,true" })
    void loteRepetidoPeloDrenoSaiUmaVezEmOrdem(QueueIoProbe.Step step, boolean completed) throws Exception {
        NQueue.Options options = options().withFsync(false).withMemoryBuffer(true).withMemoryBufferSize(100);
        Path log = tempDir.resolve(NAME).resolve("data.log");
        List<String> expected = new ArrayList<>();
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options)) {
            for (int i = 0; i < 40; i++) {
                expected.add(String.format("%03d", i));
            }
            queue.testActivateMemoryMode(System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
            queue.testSetIoHook(NQueueFaults.fail(step, completed, 1));
            for (String item : expected) {
                queue.offer(item);
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (queue.getRecordCount() < 40 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertEquals(40L, queue.getRecordCount());
            long recordSize = queue.readRecordAt(0).orElseThrow().getNextOffset();
            assertEquals(40 * recordSize, Files.size(log), "o lote repetido é gravado sempre na mesma posição");
            assertEquals(expected, queue.readRange(0, 100).items());
            queue.testSetIoHook(null);
        }
        assertEquals(expected, NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    // ── Falha contínua ────────────────────────────────────────────────────

    @Test
    void discoCheioNaoMudaAFilaEEsvaziaQuandoOEspacoVolta() throws Exception {
        try (NQueue<String> queue = filled(options(), "a", "b")) {
            queue.testSetIoHook((step, completed) -> {
                if (step != QueueIoProbe.Step.DATA_READ && !completed) {
                    throw new IOException("No space left on device");
                }
            });
            for (int i = 0; i < 20; i++) {
                assertThrows(IOException.class, () -> queue.offer("recusado"));
                assertThrows(IOException.class, queue::poll);
            }
            queue.testSetIoHook(null);
            queue.offer("c");
            assertEquals(List.of("a", "b", "c"), NQueueFaults.drain(queue));
        }
    }

    // ── Entrega direta ────────────────────────────────────────────────────

    @Test
    void entregaDiretaContinuaSemTocarODisco() throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, NQueue.Options.defaults())) {
            List<Optional<String>> received = new ArrayList<>();
            List<Throwable> failures = new ArrayList<>();
            Thread consumer = new Thread(() -> {
                try {
                    received.add(queue.poll());
                } catch (Throwable t) {
                    failures.add(t);
                }
            });
            consumer.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (consumer.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            queue.testSetIoHook((step, completed) -> {
                throw new IOException("a entrega direta não grava");
            });
            assertEquals(NQueue.OFFSET_HANDOFF, queue.offer("a"));
            consumer.join(10_000);
            assertEquals(List.of(), failures);
            assertEquals(List.of(Optional.of("a")), received);
            queue.testSetIoHook(null);
            assertTrue(queue.isEmpty());
        }
    }

    // ── Apoio ─────────────────────────────────────────────────────────────

    /** Sem compactação enquanto houver item: os passos observados são só os da operação. */
    private static NQueue.Options options() {
        return NQueue.Options.defaults().withShortCircuit(false).withCompactionWasteThreshold(1.0d);
    }

    private static NQueue.PendingItem<String> pending(String item) {
        return new NQueue.PendingItem<>(item, null, NQueueHeaders.empty(), NQueueFaults.serialize(item));
    }

    private NQueue<String> filled(NQueue.Options options, String... items) throws IOException {
        NQueue<String> queue = NQueue.open(tempDir, NAME, options);
        for (String item : items) {
            queue.offer(item);
        }
        return queue;
    }
}
