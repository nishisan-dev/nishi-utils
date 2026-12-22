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

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Primeiro índice de uma fila recriada por {@code truncateAndReopen}, e continuação das filas que já existiam. */
class NQueueTruncateNumberingTest {

    @TempDir
    Path tempDir;

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void filaTruncadaNumeraComoFilaNova(boolean memoryBuffer) throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options().withMemoryBuffer(memoryBuffer))) {
            queue.offer("antigo-0");
            queue.offer("antigo-1");
            queue.close();
            queue.truncateAndReopen();
            assertEquals(List.of(), queue.readIndexRange(queue.openIndexCursor(), 10).items());

            queue.offer("a");
            queue.offer("b");
            queue.flush();
            assertNumbered(queue, 0, "a", "b");
            assertEquals(List.of("a", "b"), queue.readIndexRange(queue.openIndexCursor(), 10).items());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void filaVaziaReabertaLogoDepoisDeTruncadaNumeraComoFilaNova(boolean metadataLost) throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options())) {
            queue.offer("antigo");
            queue.close();
            queue.truncateAndReopen();
        }
        if (metadataLost) {
            Files.delete(tempDir.resolve("q").resolve("queue.meta"));
        }
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options())) {
            queue.offer("a");
            assertNumbered(queue, 0, "a");
        }
    }

    /**
     * Até a 8.15, a fila nova começava em 0 e a recriada por snapshot em 1. As duas continuam de onde estavam. O
     * diretório é o que a 8.15 deixa numa fila vazia: só o último índice gravado muda, -1 ou 0.
     */
    @ParameterizedTest
    @ValueSource(longs = { 0, 1 })
    void diretorioDaVersaoAnteriorContinuaASuaNumeracao(long first) throws Exception {
        Path meta = Files.createDirectories(tempDir.resolve("q")).resolve("queue.meta");
        NQueueQueueMeta.write(meta, 0, 0, 0, first - 1);

        try (NQueue<String> queue = NQueue.open(tempDir, "q", options())) {
            queue.offer("a");
            queue.offer("b");
            assertNumbered(queue, first, "a", "b");
        }
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options())) {
            queue.offer("c");
            assertNumbered(queue, first, "a", "b", "c");
        }
        Files.delete(meta);
        try (NQueue<String> queue = NQueue.open(tempDir, "q", options())) {
            queue.offer("d");
            assertNumbered(queue, first, "a", "b", "c", "d");
        }
    }

    private static void assertNumbered(NQueue<String> queue, long first, String... expected) throws IOException {
        assertEquals(List.of(expected), queue.readRange(0, 100).items());
        long offset = 0;
        for (int i = 0; i < expected.length; i++) {
            NQueueReadResult inOrder = queue.readRecordAt(offset).orElseThrow();
            assertEquals(first + i, inOrder.getRecord().meta().getIndex(), "índice do registro " + i + " do log");
            offset = inOrder.getNextOffset();
        }
        assertTrue(queue.readRecordAtIndex(first + expected.length).isEmpty());
    }

    private static NQueue.Options options() {
        return NQueue.Options.defaults().withShortCircuit(false).withCompactionWasteThreshold(1.0d);
    }
}
