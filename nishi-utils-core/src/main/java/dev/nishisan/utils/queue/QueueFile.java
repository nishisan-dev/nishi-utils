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

import java.io.Closeable;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Long-lived file of an {@link NQueue} ({@code data.log} or {@code queue.meta}), read and written at
 * explicit positions.
 * <p>
 * Backed by {@link RandomAccessFile} on purpose, and its channel must never be obtained: a single
 * {@link FileChannel} operation on an interrupted thread closes the descriptor for every thread, while
 * the operations used here neither fail nor stop on interruption and leave the interrupt status alone.
 * <p>
 * Not thread-safe: an access is a seek followed by the transfer, so callers serialize through the queue lock.
 */
final class QueueFile implements Closeable {

    /** Read and write; the contents reach the disk on {@link #sync()}. */
    static final String READ_WRITE = "rw";
    /** Read and write; each write returns with its contents already on disk. */
    static final String READ_WRITE_DURABLE = "rwd";
    static final String READ_ONLY = "r";

    /**
     * Bound of directory sync attempts. Each retry needs a new interrupt to land inside the previous
     * attempt, so reaching it means the caller is being interrupted continuously.
     */
    private static final int MAX_DIRECTORY_SYNC_ATTEMPTS = 64;

    private final RandomAccessFile file;
    private volatile boolean closed;

    private QueueFile(RandomAccessFile file) {
        this.file = file;
    }

    static QueueFile open(Path path, String mode) throws IOException {
        return new QueueFile(new RandomAccessFile(path.toFile(), mode));
    }

    long length() throws IOException {
        ensureOpen();
        return file.length();
    }

    /**
     * Reads until {@code length} bytes were transferred or the file ended.
     *
     * @return bytes read; less than {@code length} only at the end of the file
     */
    int read(long position, byte[] target, int offset, int length) throws IOException {
        ensureOpen();
        file.seek(position);
        int total = 0;
        while (total < length) {
            int read = file.read(target, offset + total, length - total);
            if (read < 0) {
                break;
            }
            total += read;
        }
        return total;
    }

    void write(long position, byte[] source, int offset, int length) throws IOException {
        ensureOpen();
        file.seek(position);
        file.write(source, offset, length);
    }

    /** Forces contents and file metadata to disk. */
    void sync() throws IOException {
        ensureOpen();
        file.getFD().sync();
    }

    void truncate(long size) throws IOException {
        ensureOpen();
        if (file.length() > size) {
            file.setLength(size);
        }
    }

    boolean isOpen() {
        return !closed;
    }

    @Override
    public void close() throws IOException {
        closed = true;
        file.close();
    }

    private void ensureOpen() throws ClosedChannelException {
        if (closed) {
            throw new ClosedChannelException();
        }
    }

    /**
     * Syncs a directory, so a rename inside it survives a power loss. Only a channel can open a
     * directory, and an interrupt closes a channel that is blocked in I/O, so the interrupt status is
     * cleared during the sync and restored at the end. An interrupt that lands inside an attempt closes
     * that channel, and the sync is redone.
     */
    static void syncDirectory(Path directory) throws IOException {
        boolean interrupted = false;
        try {
            for (int attempt = 1;; attempt++) {
                interrupted |= Thread.interrupted();
                try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
                    channel.force(true);
                    return;
                } catch (ClosedByInterruptException e) {
                    if (attempt == MAX_DIRECTORY_SYNC_ATTEMPTS) {
                        throw e;
                    }
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
