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

package dev.nishisan.utils.queue;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Represents metadata for a queue system, providing access to the consumer offset, producer offset,
 * record count, and last index. This class is used to manage the metadata of a queue, typically for
 * persistence purposes. The metadata is stored and retrieved from a specified file path.
 *
 * This class includes methods to read metadata from a file and write metadata to a file, ensuring
 * consistency and integrity via specific validation mechanisms such as magic numbers and versioning.
 *
 * The metadata file format includes:
 * - A magic number to validate the file type.
 * - A version number for compatibility checks.
 * - Four long values: consumer offset, producer offset, record count, and last index.
 *
 * This class is immutable and thread-safe.
 */
final class NQueueQueueMeta {
    private static final int MAGIC = 0x4E_51_4D_54; // 'NQMT'
    private static final short VERSION = 1;
    private static final int SIZE = Integer.BYTES + Short.BYTES + Long.BYTES * 4;

    private final long consumerOffset;
    private final long producerOffset;
    private final long recordCount;
    private final long lastIndex;

    NQueueQueueMeta(long consumerOffset, long producerOffset, long recordCount, long lastIndex) {
        this.consumerOffset = consumerOffset;
        this.producerOffset = producerOffset;
        this.recordCount = recordCount;
        this.lastIndex = lastIndex;
    }

    long getConsumerOffset() {
        return consumerOffset;
    }

    long getProducerOffset() {
        return producerOffset;
    }

    long getRecordCount() {
        return recordCount;
    }

    long getLastIndex() {
        return lastIndex;
    }

    /**
     * Reads metadata from a specified file path and constructs an {@code NQueueQueueMeta} object.
     *
     * @param path the {@code Path} object pointing to the metadata file to read
     * @return an {@code NQueueQueueMeta} object containing metadata information read from the file
     * @throws IOException if an I/O error occurs while reading the file,
     *                     if the file is incomplete, or if the content is invalid
     */
    static NQueueQueueMeta read(Path path) throws IOException {
        try (QueueFile file = QueueFile.open(path, QueueFile.READ_ONLY)) {
            byte[] bytes = new byte[SIZE];
            if (file.read(0, bytes, 0, SIZE) < SIZE) {
                throw new EOFException("queue.meta incompleto");
            }
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            int magic = buf.getInt();
            if (magic != MAGIC) {
                throw new IOException("MAGIC inválido em queue.meta: " + Integer.toHexString(magic));
            }
            short version = buf.getShort();
            if (version != VERSION) {
                throw new IOException("Versão de queue.meta não suportada: " + version);
            }
            long consumerOffset = buf.getLong();
            long producerOffset = buf.getLong();
            long recordCount = buf.getLong();
            long lastIndex = buf.getLong();
            return new NQueueQueueMeta(consumerOffset, producerOffset, recordCount, lastIndex);
        }
    }

    /**
     * Writes queue metadata to a specified file path.
     * The metadata includes consumer offset, producer offset, record count, and the last index.
     * This method ensures atomic file replacement using a temporary file and atomic move.
     *
     * @param path           the {@code Path} object pointing to the file where the metadata will be written
     * @param consumerOffset the consumer offset to be stored in the metadata
     * @param producerOffset the producer offset to be stored in the metadata
     * @param recordCount    the record count to be stored in the metadata
     * @param lastIndex      the last index to be stored in the metadata
     * @throws IOException   if an I/O error occurs during file writing or directory creation
     */
    static void write(Path path, long consumerOffset, long producerOffset, long recordCount, long lastIndex) throws IOException {
        Path tmp = path.resolveSibling(path.getFileName().toString() + ".tmp");
        byte[] bytes = encode(consumerOffset, producerOffset, recordCount, lastIndex);

        Files.createDirectories(path.getParent());
        try (QueueFile file = QueueFile.open(tmp, QueueFile.READ_WRITE)) {
            file.truncate(0);
            file.write(0, bytes, 0, bytes.length);
            file.sync();
        }
        Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    /**
     * Overwrites the metadata in place with a single write. It is durable on return when {@code file} was
     * opened with {@link QueueFile#READ_WRITE_DURABLE}, at the cost of one sync, which is why there is no
     * separate sync here.
     *
     * @param file           the open metadata file
     * @param consumerOffset the consumer offset to be stored in the metadata
     * @param producerOffset the producer offset to be stored in the metadata
     * @param recordCount    the record count to be stored in the metadata
     * @param lastIndex      the last index to be stored in the metadata
     * @throws IOException   if writing fails; the new contents may have reached the disk even so
     */
    static void update(QueueFile file, long consumerOffset, long producerOffset, long recordCount, long lastIndex)
            throws IOException {
        file.write(0, encode(consumerOffset, producerOffset, recordCount, lastIndex), 0, SIZE);
    }

    private static byte[] encode(long consumerOffset, long producerOffset, long recordCount, long lastIndex) {
        return ByteBuffer.allocate(SIZE)
                .putInt(MAGIC)
                .putShort(VERSION)
                .putLong(consumerOffset)
                .putLong(producerOffset)
                .putLong(recordCount)
                .putLong(lastIndex)
                .array();
    }
}
