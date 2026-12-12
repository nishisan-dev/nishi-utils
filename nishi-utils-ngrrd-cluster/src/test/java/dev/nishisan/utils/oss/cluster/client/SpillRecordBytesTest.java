/*
 *  Copyright (C) 2020-2025 Lucas Nishimura <lucas.nishimura at gmail.com>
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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Trava {@link NodeSpill#NQUEUE_RECORD_BYTES} contra o formato real do registro do NQueue: grava blocos de tamanhos
 * diferentes numa fila aberta como o segmento do spill e mede quanto o {@code data.log} cresce em cada um. Se o
 * prefixo, o cabeçalho ou a serialização do {@code byte[]} mudarem de tamanho, a regra do teto do spill deixa de
 * cobrir a cópia da compactação, e este teste falha.
 */
class SpillRecordBytesTest {

    private static final int[] BLOCK_SIZES = {1, 36, 225, 1_100, 7_000, 70_000};

    @TempDir
    Path tempDir;

    @Test
    void registroDoNQueuePorBlocoTemOTamanhoContadoNoTetoDoSpill() throws Exception {
        NQueue.Options options = NQueue.Options.defaults()
                .withFsync(false)
                .withShutdownCompaction(false);
        Path dataLog = tempDir.resolve("seg-0").resolve("data.log");
        try (NQueue<byte[]> queue = NQueue.open(tempDir, "seg-0", options)) {
            for (int size : BLOCK_SIZES) {
                long before = Files.exists(dataLog) ? Files.size(dataLog) : 0L;
                queue.offer(new byte[size]);
                long record = Files.size(dataLog) - before - size;
                assertEquals(NodeSpill.NQUEUE_RECORD_BYTES, record,
                        "registro do NQueue de um bloco de " + size + " B");
            }
        }
    }
}
