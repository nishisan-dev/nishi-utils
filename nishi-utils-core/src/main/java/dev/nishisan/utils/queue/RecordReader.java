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
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;

/**
 * Reads records and headers of an {@link NQueue} log with as few reads as possible: prefix, header and a
 * small payload come in a single one.
 * <p>
 * Every method takes the end of the valid region ({@code limit}) instead of asking the file for its size;
 * bytes past it are leftovers of an append that did not complete. Reuses an internal buffer, so an instance
 * is not thread-safe: the one owned by the queue is guarded by the queue lock.
 */
final class RecordReader {

    /** Bytes that do not form a record. Unlike other I/O errors, reading again gives the same answer. */
    static final class CorruptRecordException extends IOException {
        private static final long serialVersionUID = 1L;

        CorruptRecordException(String message) {
            super(message);
        }

        CorruptRecordException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** First read when only the header matters. */
    private static final int HEADER_READ = 256;
    /** First read when the payload is wanted too. */
    private static final int RECORD_READ = 4096;

    private final QueueIoProbe probe;
    private final byte[] buffer = new byte[RECORD_READ];
    /** Holds the header after {@link #load}: {@link #buffer}, or a larger array for a large header. */
    private byte[] loaded = buffer;
    private int loadedLength;

    RecordReader(QueueIoProbe probe) {
        this.probe = probe;
    }

    /**
     * Reads the header of the record at {@code offset}.
     *
     * @return the header, or {@code null} when {@code limit} comes before its end
     * @throws CorruptRecordException if the bytes there are not a record header
     * @throws EOFException           if the file ends before {@code limit}
     * @throws IOException            if reading fails
     */
    NQueueRecordMetaData readHeader(QueueFile file, long offset, long limit) throws IOException {
        return load(file, offset, limit, HEADER_READ);
    }

    /**
     * Reads the complete record at {@code offset}.
     *
     * @return the record, or {@code null} when {@code limit} comes before its end
     * @throws CorruptRecordException if the bytes there are not a record
     * @throws EOFException           if the file ends before {@code limit}
     * @throws IOException            if reading fails
     */
    NQueueReadResult readRecord(QueueFile file, long offset, long limit) throws IOException {
        NQueueRecordMetaData meta = load(file, offset, limit, RECORD_READ);
        if (meta == null) {
            return null;
        }
        int payloadLength = meta.getPayloadLen();
        long payloadStart = offset + meta.totalHeaderSize();
        long payloadEnd = payloadStart + payloadLength;
        if (payloadEnd > limit) {
            return null;
        }
        byte[] payload = new byte[payloadLength];
        int headerSize = meta.totalHeaderSize();
        int buffered = Math.min(payloadLength, loadedLength - headerSize);
        System.arraycopy(loaded, headerSize, payload, 0, buffered);
        if (buffered < payloadLength) {
            readFully(file, payloadStart + buffered, payload, buffered, payloadLength - buffered);
        }
        return new NQueueReadResult(new NQueueRecord(meta, payload), offset, payloadEnd);
    }

    private NQueueRecordMetaData load(QueueFile file, long offset, long limit, int firstRead) throws IOException {
        int prefixSize = NQueueRecordMetaData.fixedPrefixSize();
        if (offset + prefixSize > limit) {
            return null;
        }
        loaded = buffer;
        loadedLength = (int) Math.min(firstRead, limit - offset);
        readFully(file, offset, loaded, 0, loadedLength);
        int headerLength = NQueueRecordMetaData.parsePrefix(ByteBuffer.wrap(loaded, 0, prefixSize), offset).headerLen;
        int headerSize = prefixSize + headerLength;
        if (offset + headerSize > limit) {
            return null;
        }
        if (headerSize > loadedLength) {
            if (headerSize > loaded.length) {
                byte[] larger = new byte[headerSize];
                System.arraycopy(loaded, 0, larger, 0, loadedLength);
                loaded = larger;
            }
            readFully(file, offset + loadedLength, loaded, loadedLength, headerSize - loadedLength);
            loadedLength = headerSize;
        }
        NQueueRecordMetaData meta;
        try {
            meta = NQueueRecordMetaData.parseHeader(ByteBuffer.wrap(loaded, prefixSize, headerLength), headerLength);
        } catch (BufferUnderflowException e) {
            throw new CorruptRecordException("Header fields at offset " + offset + " go past HEADER_LEN "
                    + headerLength, e);
        }
        if (meta.getPayloadLen() < 0) {
            throw new CorruptRecordException("Invalid PAYLOAD_LEN at offset " + offset + ": " + meta.getPayloadLen());
        }
        return meta;
    }

    private void readFully(QueueFile file, long position, byte[] target, int offset, int length) throws IOException {
        probe.before(QueueIoProbe.Step.DATA_READ);
        int read = file.read(position, target, offset, length);
        if (read < length) {
            throw new EOFException("Log ends at " + (position + read) + ", before the end of the valid region");
        }
        probe.after(QueueIoProbe.Step.DATA_READ);
    }
}
