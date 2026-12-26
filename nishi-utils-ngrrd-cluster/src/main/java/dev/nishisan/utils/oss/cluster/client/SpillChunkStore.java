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

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.zip.CRC32C;

/**
 * Pedaços em disco do spill de um nó: arquivos sequenciais de registros {@code [tamanho: i32][crc: i32][bloco]}, com o
 * CRC-32C sobre o tamanho e o bloco. As posições de leitura e de escrita ficam só em memória, porque o spill é
 * efêmero: um pedaço nunca é reaberto por outro processo.
 *
 * <p><strong>Falhas.</strong> Um registro truncado, com tamanho impossível ou com CRC diferente faz a leitura lançar
 * {@link IOException}, sem devolver o bloco. Uma gravação que falha no meio não avança a posição de escrita e corta o
 * que chegou a sair, então o pedaço continua terminando no último registro inteiro.</p>
 *
 * <p><strong>Descritores.</strong> No máximo {@value #MAX_OPEN_FILES} arquivos abertos; o usado há mais tempo é
 * fechado e reaberto, quando preciso, na posição guardada. O acesso é por {@link RandomAccessFile}, que uma
 * interrupção de thread não fecha.</p>
 *
 * <p><strong>Uso físico.</strong> É contado a cada gravação e a cada pedaço apagado, e conferido com o diretório a cada
 * {@value #CHUNKS_PER_CHECK} pedaços criados: percorrê-lo a cada um custaria uma passada por bloco quando os blocos são
 * maiores que o pedaço. Um pedaço que não deu para apagar segue contado, e a exclusão é tentada de novo a cada pedaço
 * criado. Não é thread-safe: só a thread do spill usa esta classe.</p>
 */
final class SpillChunkStore {

    private static final Logger LOGGER = Logger.getLogger(SpillChunkStore.class.getName());

    /** Bytes de cada registro além do bloco. */
    static final int RECORD_BYTES = 2 * Integer.BYTES;
    /** Arquivos abertos ao mesmo tempo. */
    static final int MAX_OPEN_FILES = 8;
    /** Pedaços em que o teto do spill é dividido. */
    static final long CHUNKS_PER_CEILING = 1_024L;
    /** Maior pedaço, seja qual for o teto. */
    static final long MAX_CHUNK_BYTES = 16L << 20;
    /** Pedaços criados entre duas conferências do uso físico com o diretório. */
    static final long CHUNKS_PER_CHECK = 256L;

    /** Um pedaço: arquivo e posições. */
    static final class Chunk {
        private final Path file;
        private final long limit;
        private long readPosition;
        private long writePosition;
        private int unreadBlocks;

        private Chunk(Path file, long limit) {
            this.file = file;
            this.limit = limit;
        }

        /** O pedaço chegou ao tamanho dele: a próxima gravação abre outro. */
        boolean isFull() {
            return writePosition >= limit;
        }

        int unreadBlocks() {
            return unreadBlocks;
        }
    }

    private final Path dir;
    private final SpillSizing.Disk disk;
    private final LinkedHashMap<Chunk, RandomAccessFile> open = new LinkedHashMap<>(16, 0.75f, true);
    /** Pedaços lidos por inteiro cuja exclusão falhou: ainda ocupam o disco. */
    private final Deque<Chunk> undeleted = new ArrayDeque<>();
    private long physicalBytes;
    private int chunks;
    private int maxOpenFiles;
    private long created;

    SpillChunkStore(Path dir, SpillSizing.Disk disk) {
        this.dir = dir;
        this.disk = disk;
    }

    /** Tamanho de pedaço para um teto: {@code teto / 1024}, de um bloco (pedaço de um registro só) a 16 MiB. */
    static long chunkBytes(long ceiling) {
        return Math.min(MAX_CHUNK_BYTES, Math.max(1L, ceiling / CHUNKS_PER_CEILING));
    }

    /** Apaga o que uma execução anterior tenha deixado no diretório e o recria vazio. */
    void reset() throws IOException {
        NodeSpill.deleteRecursively(dir);
        Files.createDirectories(dir);
        physicalBytes = disk.directoryBytes(dir);
    }

    /** Abre um pedaço novo de {@code limit} bytes; de tempos em tempos, confere o uso contado com o do diretório. */
    Chunk create(long limit) throws IOException {
        while (!undeleted.isEmpty() && tryDelete(undeleted.peekFirst(), Level.FINE)) {
            undeleted.pollFirst();
        }
        if (created % CHUNKS_PER_CHECK == CHUNKS_PER_CHECK - 1L) {
            physicalBytes = disk.directoryBytes(dir);
        }
        Chunk chunk = new Chunk(dir.resolve("chunk-" + created++), limit);
        file(chunk);
        chunks++;
        return chunk;
    }

    /** Grava {@code block} no fim do pedaço; numa falha, a posição de escrita não anda. */
    void append(Chunk chunk, byte[] block) throws IOException {
        ByteBuffer record = ByteBuffer.allocate(RECORD_BYTES + block.length);
        record.putInt(block.length).putInt(checksum(block)).put(block);
        RandomAccessFile file = file(chunk);
        try {
            file.seek(chunk.writePosition);
            file.write(record.array());
        } catch (IOException | RuntimeException e) {
            try {
                file.setLength(chunk.writePosition);
            } catch (IOException truncation) {
                e.addSuppressed(truncation);
            }
            throw e;
        }
        chunk.writePosition += record.capacity();
        chunk.unreadBlocks++;
        physicalBytes += record.capacity();
    }

    /** Lê o próximo bloco do pedaço; numa falha, a posição de leitura não anda. */
    byte[] read(Chunk chunk) throws IOException {
        long remaining = chunk.writePosition - chunk.readPosition;
        RandomAccessFile file = file(chunk);
        file.seek(chunk.readPosition);
        byte[] header = new byte[RECORD_BYTES];
        file.readFully(header);
        ByteBuffer fields = ByteBuffer.wrap(header);
        int length = fields.getInt();
        int expected = fields.getInt();
        if (length <= 0 || length > remaining - RECORD_BYTES) {
            throw new IOException("registro do spill com tamanho inválido: " + length + " B, restam " + remaining
                    + " B em " + chunk.file.getFileName());
        }
        byte[] block = new byte[length];
        file.readFully(block);
        if (checksum(block) != expected) {
            throw new IOException("registro do spill com CRC inválido em " + chunk.file.getFileName() + ", posição "
                    + chunk.readPosition);
        }
        chunk.readPosition += RECORD_BYTES + (long) length;
        chunk.unreadBlocks--;
        return block;
    }

    /** Fecha e apaga um pedaço. Se não der para apagar, ele segue contado no uso físico até uma nova tentativa. */
    void delete(Chunk chunk) {
        closeQuietly(chunk, open.remove(chunk));
        chunks--;
        if (!tryDelete(chunk, Level.WARNING)) {
            undeleted.addLast(chunk);
        }
    }

    private boolean tryDelete(Chunk chunk, Level failureLevel) {
        try {
            Files.deleteIfExists(chunk.file);
        } catch (IOException e) {
            LOGGER.log(failureLevel, "Falha ao apagar o pedaço do spill " + chunk.file, e);
            return false;
        }
        physicalBytes = Math.max(0L, physicalBytes - chunk.writePosition);
        return true;
    }

    /** Fecha todos os arquivos; os pedaços continuam no disco até o diretório ser apagado. */
    void close() {
        for (Map.Entry<Chunk, RandomAccessFile> entry : open.entrySet()) {
            closeQuietly(entry.getKey(), entry.getValue());
        }
        open.clear();
        chunks = 0;
    }

    long physicalBytes() {
        return physicalBytes;
    }

    /** Pedaços existentes. */
    int chunks() {
        return chunks;
    }

    int openFiles() {
        return open.size();
    }

    /** Maior número de arquivos abertos ao mesmo tempo até agora. */
    int maxOpenFiles() {
        return maxOpenFiles;
    }

    private RandomAccessFile file(Chunk chunk) throws IOException {
        RandomAccessFile file = open.get(chunk);
        if (file != null) {
            return file;
        }
        if (open.size() >= MAX_OPEN_FILES) {
            Map.Entry<Chunk, RandomAccessFile> eldest = open.pollFirstEntry();
            closeQuietly(eldest.getKey(), eldest.getValue());
        }
        file = disk.openFile(chunk.file);
        open.put(chunk, file);
        maxOpenFiles = Math.max(maxOpenFiles, open.size());
        return file;
    }

    private static void closeQuietly(Chunk chunk, RandomAccessFile file) {
        if (file == null) {
            return;
        }
        try {
            file.close();
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Falha ao fechar o pedaço do spill " + chunk.file, e);
        }
    }

    private static int checksum(byte[] block) {
        CRC32C crc = new CRC32C();
        crc.update(ByteBuffer.allocate(Integer.BYTES).putInt(block.length).array());
        crc.update(block);
        return (int) crc.getValue();
    }
}
