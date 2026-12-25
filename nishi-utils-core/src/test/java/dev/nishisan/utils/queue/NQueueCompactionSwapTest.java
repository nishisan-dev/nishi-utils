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
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Troca do {@code data.log} na compactação: a fila que falha ou cai em qualquer passo continua com todos os itens
 * não consumidos, e o meta do arquivo novo nunca chega ao disco antes da troca.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class NQueueCompactionSwapTest {

    private static final String NAME = "q";
    private static final List<String> ALL = List.of("item-0", "item-1", "item-2", "item-3", "item-4", "item-5",
            "item-6", "item-7", "item-8", "item-9");
    private static final List<String> REMAINING = ALL.subList(5, 10);

    @TempDir
    Path tempDir;

    private final List<String> steps = Collections.synchronizedList(new ArrayList<>());

    // ── Ordem ─────────────────────────────────────────────────────────────

    @Test
    void comFsyncSincronizaOCompactadoODiretorioESoEntaoGravaOMeta() throws Exception {
        try (NQueue<String> queue = filled(true)) {
            queue.testSetIoHook(onCompaction(record(null)));
            compact(queue);
            queue.testSetIoHook(null);
            assertEquals(List.of("COMPACTION_COPY", "COMPACTION_SYNC", "DATA_SWAP", "DIRECTORY_SYNC", "META_WRITE"),
                    steps);
            assertEquals(REMAINING, NQueueFaults.drain(queue));
        }
    }

    /** Sem fsync, a compactação não sincroniza nada; sync() faz isso na ordem segura. */
    @Test
    void semFsyncOSyncSincronizaOsDadosEODiretorioAntesDoMeta() throws Exception {
        try (NQueue<String> queue = filled(false)) {
            queue.testSetIoHook(onCompaction(record(null)));
            compact(queue);
            assertEquals(List.of("COMPACTION_COPY", "DATA_SWAP", "META_WRITE"), steps);
            steps.clear();
            queue.testSetIoHook(record(null));
            queue.sync();
            assertEquals(List.of("DATA_SYNC", "DIRECTORY_SYNC", "META_SYNC"), steps);
            steps.clear();
            queue.sync();
            assertEquals(List.of("DATA_SYNC", "META_SYNC"), steps, "o diretório só é sincronizado uma vez por troca");
            queue.testSetIoHook(null);
        }
    }

    // ── Falha antes da troca ──────────────────────────────────────────────

    @ParameterizedTest
    @CsvSource({ "COMPACTION_COPY,false", "COMPACTION_COPY,true", "COMPACTION_SYNC,false", "COMPACTION_SYNC,true",
            "DATA_SWAP,false" })
    void falhaAntesDaTrocaMantemOArquivoAntigo(QueueIoProbe.Step step, boolean completed) throws Exception {
        Path log = tempDir.resolve(NAME).resolve("data.log");
        try (NQueue<String> queue = filled(true)) {
            byte[] before = Files.readAllBytes(log);
            queue.testSetIoHook(onCompaction(NQueueFaults.fail(step, completed, 1)));
            compact(queue);
            queue.testSetIoHook(null);
            assertArrayEquals(before, Files.readAllBytes(log));
            assertEquals(5L, queue.size());
            queue.offer("item-x");
            assertEquals(plus(REMAINING, "item-x"), NQueueFaults.drain(queue));
        }
        assertEquals(List.of(), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    /**
     * O arquivo novo é aberto e contado antes da troca. Depois dela, a falha deixaria a fila gravando no arquivo
     * antigo, já sem nome, e tudo o que viesse a seguir sumiria ao fechar.
     */
    @Test
    void falhaAoLerOArquivoNovoMantemOAntigo() throws Exception {
        AtomicBoolean failed = new AtomicBoolean();
        try (NQueue<String> queue = filled(true)) {
            queue.testSetIoHook(onCompaction((step, completed) -> {
                if (step == QueueIoProbe.Step.DATA_READ && failed.compareAndSet(false, true)) {
                    throw new IOException("falha simulada");
                }
            }));
            compact(queue);
            queue.testSetIoHook(null);
            assertTrue(failed.get(), "a compactação não leu o arquivo novo");
            queue.offer("item-x");
        }
        assertEquals(plus(REMAINING, "item-x"), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    /** Uma cópia curta trocaria o arquivo por outro sem os últimos registros. */
    @Test
    void copiaIncompletaNaoTrocaOArquivo() throws Exception {
        Path log = tempDir.resolve(NAME).resolve("data.log");
        try (NQueue<String> queue = filled(true)) {
            byte[] whole = Files.readAllBytes(log);
            AtomicBoolean shortened = new AtomicBoolean();
            queue.testSetIoHook(onCompaction(record((step, completed) -> {
                if (step == QueueIoProbe.Step.COMPACTION_COPY && !completed && shortened.compareAndSet(false, true)) {
                    try (RandomAccessFile file = new RandomAccessFile(log.toFile(), "rw")) {
                        file.setLength(whole.length * 7L / 10);
                    }
                }
            })));
            consumeHalf(queue);
            awaitIdle(queue);
            queue.testSetIoHook(null);
            // Antes de qualquer leitura: a fila seguiu com o arquivo antigo, que ainda está cortado.
            try (RandomAccessFile file = new RandomAccessFile(log.toFile(), "rw")) {
                file.write(whole);
            }
            assertTrue(shortened.get());
            assertFalse(steps.contains("DATA_SWAP"), "trocou por uma cópia incompleta: " + steps);
            assertEquals(REMAINING, NQueueFaults.drain(queue));
        }
    }

    // ── Falha depois da troca ─────────────────────────────────────────────

    @ParameterizedTest
    @CsvSource({ "DATA_SWAP,true", "DIRECTORY_SYNC,false", "DIRECTORY_SYNC,true", "META_WRITE,false",
            "META_WRITE,true" })
    void falhaDepoisDaTrocaNaoPerdeItens(QueueIoProbe.Step step, boolean completed) throws Exception {
        try (NQueue<String> queue = filled(true)) {
            queue.testSetIoHook(onCompaction(NQueueFaults.fail(step, completed, 1)));
            compact(queue);
            queue.testSetIoHook(null);
            assertEquals(5L, queue.size());
            assertEquals(REMAINING, queue.readRange(0, 10).items());
            queue.offer("item-x");
        }
        assertEquals(plus(REMAINING, "item-x"), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    enum Operation {
        OFFER {
            @Override
            void run(NQueue<String> queue) throws IOException {
                queue.offer("item-x");
            }
        },
        POLL {
            @Override
            void run(NQueue<String> queue) throws IOException {
                queue.poll();
            }
        },
        SYNC {
            @Override
            void run(NQueue<String> queue) throws IOException {
                queue.sync();
            }
        },
        CLOSE {
            @Override
            void run(NQueue<String> queue) throws IOException {
                queue.close();
            }
        };

        abstract void run(NQueue<String> queue) throws IOException;
    }

    @ParameterizedTest
    @EnumSource(Operation.class)
    void operacaoSeguinteRepeteODiretorioEDepoisOMeta(Operation operation) throws Exception {
        try (NQueue<String> queue = filled(true)) {
            queue.testSetIoHook(onCompaction(record(NQueueFaults.fail(QueueIoProbe.Step.DIRECTORY_SYNC, false, 1))));
            compact(queue);
            assertEquals(List.of("COMPACTION_COPY", "COMPACTION_SYNC", "DATA_SWAP", "DIRECTORY_SYNC"), steps,
                    "o meta não pode ser gravado com o diretório pendente");
            steps.clear();
            queue.testSetIoHook(record(null));
            operation.run(queue);
            assertEquals(List.of("DIRECTORY_SYNC", "META_WRITE"), steps.subList(0, 2));
            queue.testSetIoHook(null);
        }
    }

    @Test
    void comODiretorioPendenteNadaGravaOMeta() throws Exception {
        try (NQueue<String> queue = filled(true)) {
            queue.testSetIoHook(record(
                    NQueueFaults.fail(QueueIoProbe.Step.DIRECTORY_SYNC, false, Integer.MAX_VALUE)));
            compact(queue);
            steps.clear();
            assertThrows(IOException.class, () -> queue.offer("recusado"));
            assertThrows(IOException.class, queue::poll);
            assertThrows(IOException.class, queue::pollRecord);
            assertThrows(IOException.class, queue::sync);
            assertEquals(REMAINING, queue.readRange(0, 10).items(), "as leituras não dependem do meta");
        }
        assertFalse(steps.contains("META_WRITE"), "gravou o meta antes do diretório: " + steps);
        assertEquals(REMAINING, NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    // ── Sistema de arquivos que não sincroniza diretório ──────────────────

    /** Recusado na abertura, o diretório não é exigido depois: a fila funciona como antes de existir a regra. */
    @Test
    void diretorioQueRecusaSincronizacaoNaoParaAFilaDepoisDeCompactar() throws Exception {
        QueueIoProbe probe = new QueueIoProbe();
        probe.install(record(NQueueFaults.fail(QueueIoProbe.Step.DIRECTORY_SYNC, false, Integer.MAX_VALUE)));
        try (NQueue<String> queue = NQueue.open(tempDir, NAME,
                options(true).withCompactionWasteThreshold(0.5d), probe)) {
            for (String item : ALL) {
                queue.offer(item);
            }
            compact(queue);
            assertTrue(steps.contains("DATA_SWAP"), "a compactação trocou o arquivo: " + steps);
            queue.offer("item-x");
            queue.sync();
            assertEquals(plus(REMAINING, "item-x"), NQueueFaults.drain(queue));
            // Uma cópia: esvaziar a fila pode disparar outra compactação, que ainda anota os passos dela.
            assertEquals(1, Collections.frequency(List.copyOf(steps), "DIRECTORY_SYNC"), "só a tentativa da abertura");
        }
    }

    // ── Queda ─────────────────────────────────────────────────────────────

    @ParameterizedTest
    @CsvSource({ "COMPACTION_COPY,false", "COMPACTION_COPY,true", "COMPACTION_SYNC,true", "DATA_SWAP,false",
            "DATA_SWAP,true", "DIRECTORY_SYNC,true", "META_WRITE,false", "META_WRITE,true" })
    void quedaEmCadaPassoPreservaItensENumeracao(QueueIoProbe.Step step, boolean completed) throws Exception {
        Path copies = tempDir.resolve("copies");
        try (NQueue<String> queue = filled(true)) {
            queue.testSetIoHook(onCompaction(
                    NQueueFaults.crash(step, completed, tempDir.resolve(NAME), copies.resolve(NAME))));
            compact(queue);
            queue.testSetIoHook(null);
        }
        try (NQueue<String> queue = NQueue.open(copies, NAME, options(true))) {
            assertEquals(5L, queue.size());
            queue.offer("item-x");
            assertTrue(queue.readRecordAtIndex(10).isPresent(), "a numeração continua de onde parou");
            assertEquals(plus(REMAINING, "item-x"), NQueueFaults.drain(queue));
        }
    }

    /** O log vazio não diz onde a numeração parou; sem o meta antigo, os índices recomeçariam do zero. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void quedaComAFilaVaziaNaoReiniciaANumeracao(boolean swapped) throws Exception {
        Path copies = tempDir.resolve("copies");
        try (NQueue<String> queue = filled(true, 1.0d)) {
            queue.testSetIoHook(onCompaction(NQueueFaults.crash(QueueIoProbe.Step.DATA_SWAP, swapped,
                    tempDir.resolve(NAME), copies.resolve(NAME))));
            assertEquals(ALL, NQueueFaults.drain(queue));
            awaitCompaction(queue);
            queue.testSetIoHook(null);
        }
        try (NQueue<String> queue = NQueue.open(copies, NAME, options(true))) {
            assertTrue(queue.isEmpty());
            queue.offer("item-x");
            assertEquals(10L, queue.peekRecord().orElseThrow().meta().getIndex());
        }
    }

    // ── Reconstrução ──────────────────────────────────────────────────────

    /** O log trocado antes da queda vem primeiro, e o meta reconstruído também é uma troca a tornar durável. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void reconstrucaoSincronizaODiretorioAntesEDepoisDeTrocarOMeta(boolean fsync) throws Exception {
        filled(fsync).close();
        Path meta = tempDir.resolve(NAME).resolve("queue.meta");
        Files.delete(meta);
        List<Boolean> metaExists = new ArrayList<>();
        QueueIoProbe probe = new QueueIoProbe();
        probe.install((step, completed) -> {
            if (step == QueueIoProbe.Step.DIRECTORY_SYNC && !completed) {
                metaExists.add(Files.exists(meta));
            }
        });
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options(fsync), probe)) {
            assertEquals(List.of(false, true), metaExists);
            assertEquals(ALL, NQueueFaults.drain(queue));
        }
        metaExists.clear();
        NQueue.open(tempDir, NAME, options(fsync), probe).close();
        assertEquals(List.of(true), metaExists, "sem reconstrução, só a sincronização da abertura");
    }

    @Test
    void falhaAoSincronizarOMetaReconstruidoImpedeAAbertura() throws Exception {
        filled(true).close();
        Files.delete(tempDir.resolve(NAME).resolve("queue.meta"));
        QueueIoProbe probe = new QueueIoProbe();
        AtomicBoolean opened = new AtomicBoolean();
        probe.install((step, completed) -> {
            // A primeira sincronização é aceita; a segunda, depois de trocar o meta, falha.
            if (step == QueueIoProbe.Step.DIRECTORY_SYNC && !completed && !opened.compareAndSet(false, true)) {
                throw new IOException("falha simulada");
            }
        });
        assertThrows(IOException.class, () -> NQueue.open(tempDir, NAME, options(true), probe));
        assertEquals(ALL, NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    @Test
    void resetOnRestartIgnoraANumeracaoDoMeta() throws Exception {
        Path dir = emptyLogWithMeta(0, 100, 1, 9);
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options(true).withResetOnRestart(true))) {
            queue.offer("item-x");
            assertEquals(0L, queue.peekRecord().orElseThrow().meta().getIndex());
        }
        assertTrue(Files.exists(dir));
    }

    @Test
    void metaIlegivelNaoImpedeAAbertura() throws Exception {
        Path dir = emptyLogWithMeta(0, 100, 1, 9);
        Files.write(dir.resolve("queue.meta"), new byte[] { 1, 2, 3 });
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options(true))) {
            queue.offer("item-x");
            assertEquals(0L, queue.peekRecord().orElseThrow().meta().getIndex());
        }
    }

    @Test
    void metaIncoerenteNaoDaANumeracao() throws Exception {
        emptyLogWithMeta(0, 100, 50, 9);
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options(true))) {
            queue.offer("item-x");
            assertEquals(0L, queue.peekRecord().orElseThrow().meta().getIndex());
        }
    }

    /**
     * O risco que a ordem de sincronização evita: {@code data.log} antigo com o meta do arquivo novo, o que uma
     * queda de energia pode deixar sem fsync. A abertura confia no meta, corta o fim do log e perde itens.
     */
    @Test
    void logAntigoComMetaNovoPerdeItens() throws Exception {
        Path dir = tempDir.resolve(NAME);
        Path mixed = tempDir.resolve("mixed");
        try (NQueue<String> queue = filled(true)) {
            NQueueFaults.copyDirectory(dir, mixed.resolve(NAME));
            compact(queue);
            Files.copy(dir.resolve("queue.meta"), mixed.resolve(NAME).resolve("queue.meta"),
                    StandardCopyOption.REPLACE_EXISTING);
        }
        assertEquals(ALL.subList(0, 5), NQueueFaults.reopenAndDrain(mixed, NAME),
                "voltam itens já consumidos e somem os cinco que faltavam");
    }

    // ── Apoio ─────────────────────────────────────────────────────────────

    private static NQueue.Options options(boolean fsync) {
        return NQueue.Options.defaults().withFsync(fsync).withShortCircuit(false).withCompactionWasteThreshold(1.0d);
    }

    /** Dez registros do mesmo tamanho: o consumo do quinto chega à metade do log e dispara a compactação. */
    private NQueue<String> filled(boolean fsync) throws IOException {
        return filled(fsync, 0.5d);
    }

    private NQueue<String> filled(boolean fsync, double threshold) throws IOException {
        NQueue<String> queue = NQueue.open(tempDir, NAME,
                options(fsync).withCompactionWasteThreshold(threshold));
        for (String item : ALL) {
            queue.offer(item);
        }
        return queue;
    }

    private static void compact(NQueue<String> queue) throws Exception {
        consumeHalf(queue);
        awaitCompaction(queue);
    }

    private static void consumeHalf(NQueue<String> queue) throws IOException {
        for (int i = 0; i < 5; i++) {
            assertEquals(ALL.get(i), queue.poll().orElseThrow());
        }
    }

    private static void awaitCompaction(NQueue<String> queue) throws Exception {
        awaitIdle(queue);
        // O estado volta a IDLE com o lock na mão; esta leitura espera a troca terminar.
        queue.peek();
    }

    private static void awaitIdle(NQueue<String> queue) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (queue.testGetCompactionState() != NQueue.CompactionState.IDLE && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertEquals(NQueue.CompactionState.IDLE, queue.testGetCompactionState());
    }

    private Path emptyLogWithMeta(long consumerOffset, long producerOffset, long recordCount, long lastIndex)
            throws IOException {
        Path dir = Files.createDirectories(tempDir.resolve(NAME));
        Files.createFile(dir.resolve("data.log"));
        NQueueQueueMeta.write(dir.resolve("queue.meta"), consumerOffset, producerOffset, recordCount, lastIndex);
        return dir;
    }

    /** Só os passos da thread de compactação: os do poll que a dispara ficam de fora. */
    private static QueueIoProbe.Hook onCompaction(QueueIoProbe.Hook hook) {
        return (step, completed) -> {
            if (Thread.currentThread().getName().startsWith("nqueue-compaction")) {
                hook.at(step, completed);
            }
        };
    }

    /** Anota o início de cada passo, menos as leituras, antes de repassar a {@code next}. */
    private QueueIoProbe.Hook record(QueueIoProbe.Hook next) {
        return (step, completed) -> {
            if (!completed && step != QueueIoProbe.Step.DATA_READ) {
                steps.add(step.name());
            }
            if (next != null) {
                next.at(step, completed);
            }
        };
    }

    private static List<String> plus(List<String> items, String last) {
        List<String> result = new ArrayList<>(items);
        result.add(last);
        return result;
    }
}
