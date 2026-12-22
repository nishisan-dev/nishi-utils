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

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Appends consecutive records to an {@link NQueue} log, grouping header, payload and neighbouring small
 * records into one write. Reuses an internal buffer; guarded by the queue lock.
 */
final class RecordAppender {

    private static final int INITIAL_CAPACITY = 1024;
    private static final int MAX_CAPACITY = 64 * 1024;

    private final QueueIoProbe probe;
    private byte[] buffer = new byte[INITIAL_CAPACITY];
    private int buffered;
    private QueueFile file;
    private long position;

    RecordAppender(QueueIoProbe probe) {
        this.probe = probe;
    }

    /** Starts a run of records at {@code startPosition}, dropping whatever a failed run left buffered. */
    void begin(QueueFile target, long startPosition) {
        this.file = target;
        this.position = startPosition;
        this.buffered = 0;
    }

    void append(ByteBuffer header, byte[] payload) throws IOException {
        int headerSize = header.remaining();
        long recordSize = (long) headerSize + payload.length;
        if (buffered + recordSize > MAX_CAPACITY) {
            flush();
        }
        if (recordSize > MAX_CAPACITY) {
            write(header.array(), header.arrayOffset() + header.position(), headerSize);
            write(payload, 0, payload.length);
            return;
        }
        ensureCapacity(buffered + (int) recordSize);
        header.get(buffer, buffered, headerSize);
        System.arraycopy(payload, 0, buffer, buffered + headerSize, payload.length);
        buffered += (int) recordSize;
    }

    /**
     * Writes what is still buffered.
     *
     * @return the position right after the last record of the run
     */
    long finish() throws IOException {
        flush();
        return position;
    }

    private void flush() throws IOException {
        if (buffered > 0) {
            int length = buffered;
            buffered = 0;
            write(buffer, 0, length);
        }
    }

    private void write(byte[] source, int offset, int length) throws IOException {
        probe.before(QueueIoProbe.Step.DATA_WRITE);
        file.write(position, source, offset, length);
        position += length;
        probe.after(QueueIoProbe.Step.DATA_WRITE);
    }

    private void ensureCapacity(int needed) {
        if (needed > buffer.length) {
            byte[] larger = new byte[Math.min(MAX_CAPACITY, Integer.highestOneBit(needed - 1) << 1)];
            System.arraycopy(buffer, 0, larger, 0, buffered);
            buffer = larger;
        }
    }
}
