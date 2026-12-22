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

package dev.nishisan.utils.ngrid.replication;

import java.io.Closeable;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Leader-side resend op-log for a single topic (#127): a purpose-built, segmented, append-only log
 * indexed by sequence. It backs the resend of committed operations to a catching-up follower without
 * keeping the (potentially large) payloads on the JVM heap.
 *
 * <p>Why a bespoke store instead of {@code NQueue}/{@code NMap}: the access pattern is exactly
 * <ul>
 *   <li><b>append</b> of committed operations, and</li>
 *   <li><b>random read</b> by sequence — {@link #get(long)} and {@link #read(long, long)} — which
 *       {@code NQueue} (FIFO, no random access) cannot serve and {@code NMap} would serve only with
 *       hand-rolled compound (count + time) eviction.</li>
 * </ul>
 * A segmented log gives random read via a compact primitive index and <b>auto-compaction by
 * whole-segment drop</b> (no rewrite): the oldest segment is deleted when the total count exceeds the
 * cap or when the segment's newest record is older than the temporal retention window.
 *
 * <p><b>Arrival order:</b> committed operations are indexed in commit order, which is NOT necessarily
 * sequence order (quorum can complete operation N+1 before N). The log therefore records data in the
 * file in arrival order but keeps each segment's in-memory {@code (sequence → offset)} index <b>sorted
 * by sequence</b> (binary insertion), and lookups scan the few segments whose {@code [minSeq, maxSeq]}
 * overlaps the query. With near-sorted arrival the per-segment insertions land at/near the tail, so the
 * cost stays close to a plain append.
 *
 * <p>On-disk record layout (big-endian), within a {@code seg-NNNNNNNNNN.dat} file (NNNN… = creation
 * order):
 * <pre>
 *   recordLen(4) · timestamp(8) · frame(recordLen-8)
 * </pre>
 * where {@code frame} is a {@link RelayEntryCodec}-encoded {@link RelayEntry} (the same compact frame
 * the follower relay uses — reused, not reinvented). The per-record timestamp drives temporal
 * retention and survives a restart (the in-memory index is rebuilt by scanning on {@link #open}).
 *
 * <p>Durability mirrors the relay: {@code fsync} is off by default — the small not-yet-flushed tail
 * is recovered by the follower falling into the existing snapshot path, never silent divergence.
 *
 * <p>Thread-safety: every operation runs under a single per-instance {@link ReentrantLock}, with the
 * same mutual exclusion the former instance monitor gave. A lock instead of {@code synchronized}
 * because the callers are virtual threads (the transport dispatches each message on its own): on
 * JDK 21 a virtual thread blocked entering a monitor pins its carrier, so a few fetch handlers waiting
 * behind a slow segment read starved the whole virtual-thread scheduler (heartbeats included). A
 * virtual thread waiting on the lock unmounts and frees its carrier.
 *
 * <p>Interruption: segment I/O goes through {@link RandomAccessFile}, never through a
 * {@code FileChannel} (not even {@link RandomAccessFile#getChannel()}). The leader appends on the
 * thread that called {@code put}/{@code offer}, and interruptible-channel I/O on an interrupted
 * thread closes the file: every later append to the active segment would fail, and a record already
 * written could be reported as refused. {@code RandomAccessFile} neither closes the file nor touches
 * the caller's interrupt flag. Its file pointer is shared, though, so every access runs under the
 * lock and a read must never displace the next append. Reads always seek. An append reuses the
 * pointer, saving a system call, only when it is known to be at the append position: right after
 * another append that succeeded. Every read, failed write and truncation makes it unknown.
 *
 * <p>Failed appends: a record whose write or {@code fsync} fails is refused, and the file is cut back
 * to where the record started, so a restart can neither bring the refused record back nor find its
 * remains behind a shorter one. If the cut fails too, it is retried before the next append (and before
 * the segment rolls), which is refused for as long as the cut does not succeed, and once more on
 * {@link #close}. Every refusal, whether the cut worked or not, goes to the log through the same
 * rate-limited {@value #WRITES_REFUSED_MARKER}, and the first append accepted again through
 * {@value #WRITES_RESUMED_MARKER}.
 */
final class ResendLog implements Closeable {

    private static final Logger LOGGER = Logger.getLogger(ResendLog.class.getName());

    private static final String SEGMENT_PREFIX = "seg-";
    private static final String SEGMENT_SUFFIX = ".dat";
    /** recordLen(4). The length prefix covers timestamp(8) + frame. */
    private static final int LEN_PREFIX = 4;
    private static final int TIMESTAMP_BYTES = 8;

    /** SEVERE marker: an append to the topic was refused; {@code tail=} says whether its record was cut. */
    static final String WRITES_REFUSED_MARKER = "NGRID_OPLOG_WRITES_REFUSED";
    /** INFO marker: the topic accepts appends again after {@link #WRITES_REFUSED_MARKER}. */
    static final String WRITES_RESUMED_MARKER = "NGRID_OPLOG_WRITES_RESUMED";
    /** SEVERE marker: the log, as found on disk, has two different operations under one sequence. */
    static final String SEQUENCE_REUSED_MARKER = "NGRID_OPLOG_SEQUENCE_REUSED";
    private static final long WRITES_REFUSED_LOG_INTERVAL_NANOS = 60_000_000_000L;

    /** Only for the log: the directory name is a sanitized, hashed form of it. */
    private final String topic;
    private final Path dir;
    private final int segmentMaxEntries;
    private final long segmentMaxAgeMillis;
    private final long segmentMaxBytes;
    private final long retentionMillis;
    private final long maxEntries;
    private final int maxSegments;
    private final boolean fsync;

    /** Segments in creation (arrival) order; head is the oldest, tail is the active one. */
    private final List<Segment> segments = new ArrayList<>();
    private Segment active;
    private long totalEntries;
    private long nextSegmentId;
    private boolean closed;
    /** Whether {@link #truncate} left segment files behind; appends are refused until they are gone. */
    private boolean truncationPending;
    /** Whether a {@link #WRITES_REFUSED_MARKER} line went out and still lacks its {@link #WRITES_RESUMED_MARKER}. */
    private boolean refusalLogged;
    /** Appends refused since the last {@link #WRITES_RESUMED_MARKER} line, those with no line of their own included. */
    private long refusedAppends;
    /** Never moved back, so the interval also holds between one refusal and the next. */
    private long lastRefusedLogNanos = System.nanoTime() - WRITES_REFUSED_LOG_INTERVAL_NANOS;
    /** Guards every field above; replaces the former instance monitor (see the class Javadoc). */
    private final ReentrantLock lock = new ReentrantLock();

    ResendLog(Path dir, int segmentMaxEntries, Duration segmentMaxAge, long segmentMaxBytes,
            Duration retentionTime, long maxEntries, int maxSegments, boolean fsync) {
        this(dir.getFileName().toString(), dir, segmentMaxEntries, segmentMaxAge, segmentMaxBytes,
                retentionTime, maxEntries, maxSegments, fsync);
    }

    ResendLog(String topic, Path dir, int segmentMaxEntries, Duration segmentMaxAge, long segmentMaxBytes,
            Duration retentionTime, long maxEntries, int maxSegments, boolean fsync) {
        this.topic = topic;
        this.dir = dir;
        this.segmentMaxEntries = Math.max(1, segmentMaxEntries);
        this.segmentMaxAgeMillis = segmentMaxAge == null ? 0L : Math.max(0L, segmentMaxAge.toMillis());
        this.segmentMaxBytes = Math.max(0L, segmentMaxBytes);
        this.retentionMillis = retentionTime == null ? 0L : Math.max(0L, retentionTime.toMillis());
        this.maxEntries = Math.max(1L, maxEntries);
        this.maxSegments = Math.max(0, maxSegments);
        this.fsync = fsync;
        open();
    }

    /** Scans existing segments on disk, rebuilding the in-memory index and truncating any torn tail. */
    private void open() {
        lock.lock();
        boolean opened = false;
        SequenceAudit audit = new SequenceAudit();
        try {
            Files.createDirectories(dir);
            for (Path file : segmentFiles()) {
                long id = segmentIdOf(file);
                Segment segment = Segment.recover(file, fsync, audit::inspect);
                if (segment.count == 0) {
                    segment.close();
                    Files.deleteIfExists(file);
                    continue;
                }
                segments.add(segment);
                totalEntries += segment.count;
                nextSegmentId = Math.max(nextSegmentId, id + 1);
            }
            active = segments.isEmpty() ? null : segments.get(segments.size() - 1);
            opened = true;
            audit.report();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open resend log at " + dir, e);
        } finally {
            if (!opened) {
                // The caller retries on every append and fetch: each attempt would leave these files open.
                segments.forEach(Segment::close);
            }
            lock.unlock();
        }
    }

    /**
     * Looks, while the log opens, for a sequence given to two different operations. Up to 8.15.0 a leader that
     * crashed could come back with its counter behind its own op-log and number new operations over the old ones. Only
     * a record that does not go up in write order is looked into, and the same operation written twice (a relay entry
     * applied again after a crash) is not reuse.
     */
    private final class SequenceAudit {
        private long highest = Long.MIN_VALUE;
        private long reusedSequence;
        private Path reusedIn;

        /** Called with each recovered record, in write order, before {@code segment} indexes it. */
        void inspect(Segment segment, RelayEntry entry) {
            if (entry.sequence() > highest) {
                highest = entry.sequence();
                return;
            }
            if (reusedIn != null) {
                return;
            }
            byte[] earlier = segment.readFrame(entry.sequence());
            for (int i = segments.size() - 1; earlier == null && i >= 0; i--) {
                earlier = segments.get(i).readFrame(entry.sequence());
            }
            if (earlier != null && !RelayEntryCodec.decode(earlier).operationId().equals(entry.operationId())) {
                reusedSequence = entry.sequence();
                reusedIn = segment.file;
            }
        }

        void report() {
            if (reusedIn == null) {
                return;
            }
            log(Level.SEVERE, SEQUENCE_REUSED_MARKER + " topic=" + topic + " seq=" + reusedSequence + " file="
                    + reusedIn + ": from this sequence on, the op-log has different operations under the same numbers,"
                    + " written before 8.16.0 by a leader that came back from a crash. A follower gets only one of"
                    + " each pair, so the nodes may differ on this topic. Nothing is changed: the records leave with"
                    + " the retention", null);
        }
    }

    private static long segmentIdOf(Path file) {
        String name = file.getFileName().toString();
        String digits = name.substring(SEGMENT_PREFIX.length(), name.length() - SEGMENT_SUFFIX.length());
        try {
            return Long.parseLong(digits);
        } catch (NumberFormatException e) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Appends a committed operation. Sequences may arrive in any order (commit order, not necessarily
     * sequence order); the in-memory index keeps them sorted.
     *
     * @param sequence  the per-topic sequence number
     * @param timestamp the leader-local commit timestamp (epoch millis) driving temporal retention
     * @param frame     the {@link RelayEntryCodec}-encoded entry
     */
    boolean append(long sequence, long timestamp, byte[] frame) {
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            return appendLocked(sequence, timestamp, frame);
        } finally {
            lock.unlock();
        }
    }

    private boolean appendLocked(long sequence, long timestamp, byte[] frame) {
        try {
            finishTruncation();
            if (active != null) {
                // Before the roll check: a segment that is no longer active is never cut again.
                active.dropRefusedTail();
            }
            if (active == null || active.count >= segmentMaxEntries
                    || active.shouldRollByAge(segmentMaxAgeMillis)
                    || active.shouldRollBySize(segmentMaxBytes)) {
                rollSegment();
            }
            active.append(sequence, timestamp, frame);
            totalEntries++;
            enforceRetention();
            if (refusalLogged) {
                reportWritesResumed();
            }
            return true;
        } catch (IOException e) {
            // The caller decides what an append failure means: best-effort for the push resend op-log
            // (only degrades a future resend into snapshot fallback), but load-bearing for RELAY_STREAM
            // (the binlog is the only delivery path — see ReplicationManager.appendStreamOpLog).
            reportWritesRefused(e);
            return false;
        }
    }

    /** Logs at most once per interval, even when accepted and refused appends alternate, with the count so far. */
    private void reportWritesRefused(IOException cause) {
        long now = System.nanoTime();
        refusedAppends++;
        if (now - lastRefusedLogNanos < WRITES_REFUSED_LOG_INTERVAL_NANOS) {
            return;
        }
        lastRefusedLogNanos = now;
        refusalLogged = true;
        boolean tailPending = active != null && active.refusedTail;
        log(Level.SEVERE, WRITES_REFUSED_MARKER + " topic=" + topic
                + " file=" + (active == null ? dir : active.file)
                + " position=" + (active == null ? 0L : active.writePosition)
                + " refused=" + refusedAppends + " tail=" + (tailPending ? "pending" : "cut") + " cause=" + cause
                + (tailPending
                        ? " action=refuse: a refused record could not be cut from the op-log; appends to the topic"
                                + " are refused until the cut succeeds, retried on each append."
                        : " action=refuse: nothing of the refused record is left in the op-log; the next append"
                                + " is tried as usual.")
                + " Check disk space and health", cause);
    }

    private void reportWritesResumed() {
        long refused = refusedAppends;
        refusalLogged = false;
        refusedAppends = 0L;
        log(Level.INFO, WRITES_RESUMED_MARKER + " topic=" + topic + " file=" + active.file
                + " position=" + active.writePosition + " refused=" + refused, null);
    }

    /**
     * Every log line of this class goes through here: a handler that throws must not turn an append already
     * written and indexed into a failure, because the caller would hand its sequence to another record.
     */
    private static void log(Level level, String message, Throwable cause) {
        try {
            LOGGER.log(level, message, cause);
        } catch (RuntimeException ignored) {
            // The handler is what failed, so there is nowhere to report it.
        }
    }

    private void rollSegment() throws IOException {
        long id = nextSegmentId++;
        Path file = dir.resolve(SEGMENT_PREFIX + String.format("%010d", id) + SEGMENT_SUFFIX);
        Segment segment = Segment.create(file, fsync);
        segments.add(segment);
        active = segment;
    }

    /**
     * Drops the whole oldest segment when any retention bound is exceeded: the total count cap
     * ({@code maxEntries}), the retained-segment-count cap ({@code maxSegments}, MySQL-style "keep N
     * binlog files"), or the temporal window. The active (tail) segment is never dropped.
     */
    private void enforceRetention() {
        long now = System.currentTimeMillis();
        // Never drop the active (tail) segment: it is still receiving appends.
        while (segments.size() > 1) {
            Segment oldest = segments.get(0);
            boolean overCount = totalEntries > maxEntries;
            boolean overSegments = maxSegments > 0 && segments.size() > maxSegments;
            boolean expired = retentionMillis > 0 && (now - oldest.maxTimestamp) > retentionMillis;
            if (!overCount && !overSegments && !expired) {
                break;
            }
            segments.remove(0);
            totalEntries -= oldest.count;
            oldest.delete();
        }
    }

    /** Returns the entry for {@code sequence}, or {@code null} if absent (never indexed or evicted). */
    RelayEntry get(long sequence) {
        lock.lock();
        try {
            if (closed) {
                return null;
            }
            for (Segment segment : segments) {
                if (segment.count == 0 || sequence < segment.minSequence || sequence > segment.maxSequence) {
                    continue;
                }
                byte[] frame = segment.readFrame(sequence);
                if (frame != null) {
                    return RelayEntryCodec.decode(frame);
                }
            }
            return null;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads all present entries with sequence in {@code [fromSequence, toSequence]}, in ascending
     * order. Sequences absent from the log (never indexed, or evicted by retention) are simply
     * omitted; the caller derives the missing set from the gap between the request and the result.
     */
    List<RelayEntry> read(long fromSequence, long toSequence) {
        List<RelayEntry> out = new ArrayList<>();
        lock.lock();
        try {
            if (closed || toSequence < fromSequence) {
                return out;
            }
            for (Segment segment : segments) {
                if (segment.count == 0 || segment.maxSequence < fromSequence || segment.minSequence > toSequence) {
                    continue;
                }
                segment.readRange(fromSequence, toSequence, out);
            }
        } finally {
            lock.unlock();
        }
        // Segments are arrival-ordered and may overlap slightly; sort the (small) result by sequence.
        out.sort((a, b) -> Long.compare(a.sequence(), b.sequence()));
        return out;
    }

    /** Total number of entries currently retained across all segments. */
    long size() {
        lock.lock();
        try {
            return totalEntries;
        } finally {
            lock.unlock();
        }
    }

    /** Total bytes on disk currently retained across all segments (sum of segment file sizes). */
    long totalBytes() {
        lock.lock();
        try {
            long bytes = 0L;
            for (Segment segment : segments) {
                bytes += segment.sizeBytes();
            }
            return bytes;
        } finally {
            lock.unlock();
        }
    }

    /** Number of segment files currently retained (the MySQL-style binlog "index" count). */
    int segmentCount() {
        lock.lock();
        try {
            return segments.size();
        } finally {
            lock.unlock();
        }
    }

    /** Lowest sequence still retained, or {@code -1} when empty. */
    long oldestSequence() {
        lock.lock();
        try {
            long min = Long.MAX_VALUE;
            for (Segment segment : segments) {
                if (segment.count > 0) {
                    min = Math.min(min, segment.minSequence);
                }
            }
            return min == Long.MAX_VALUE ? -1L : min;
        } finally {
            lock.unlock();
        }
    }

    /** Highest sequence still retained, or {@code -1} when empty. The active segment is never dropped by retention. */
    long newestSequence() {
        lock.lock();
        try {
            long max = -1L;
            for (Segment segment : segments) {
                max = Math.max(max, segment.maxSequence);
            }
            return max;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drops ALL segments and resets the log to empty, keeping it open for new appends (issue
     * tems#9, D8). Used when a snapshot install replaces the node's state: the local binlog still
     * holds the dead-lineage tail (sequences above the incumbent's watermark that were never
     * replicated) and must never be served to a follower after the cutover re-anchors the
     * counters on the new lineage.
     *
     * <p>The files go from the newest to the oldest, so a crash or a failure halfway leaves the beginning of the old
     * log, never its end alone. After a failure this log serves nothing and refuses appends until the files left are
     * deleted, which each append and each call here tries again. A reopening finds them, though.
     *
     * @return whether nothing of the log is left on disk
     */
    boolean truncate() {
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            for (Segment segment : segments) {
                segment.close();
            }
            segments.clear();
            active = null;
            totalEntries = 0;
            truncationPending = true;
            finishTruncation();
            return true;
        } catch (IOException e) {
            log(Level.WARNING, "Failed to drop the resend-log segments of topic " + topic, e);
            return false;
        } finally {
            lock.unlock();
        }
    }

    private void finishTruncation() throws IOException {
        if (!truncationPending) {
            return;
        }
        List<Path> files = segmentFiles();
        for (int i = files.size() - 1; i >= 0; i--) {
            Files.deleteIfExists(files.get(i));
        }
        truncationPending = false;
    }

    /** Segment files on disk, from the oldest to the newest. */
    private List<Path> segmentFiles() throws IOException {
        List<Path> files = new ArrayList<>();
        try (var stream = Files.newDirectoryStream(dir, SEGMENT_PREFIX + "*" + SEGMENT_SUFFIX)) {
            stream.forEach(files::add);
        } catch (DirectoryIteratorException e) {
            throw e.getCause();
        }
        files.sort((a, b) -> Long.compare(segmentIdOf(a), segmentIdOf(b)));
        return files;
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            if (active != null) {
                // Only the active segment can hold a refused tail: a roll requires the cut.
                try {
                    active.dropRefusedTail();
                } catch (IOException e) {
                    log(Level.WARNING, "Failed to cut a refused record from " + active.file
                            + " on close; if it is whole, it comes back when the log reopens", e);
                }
            }
            for (Segment segment : segments) {
                segment.close();
            }
            segments.clear();
            active = null;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Test hook (package-private): runs {@code body} while holding this log's lock, so a test can
     * keep the log busy, as a slow segment I/O would, and observe callers queued behind it.
     *
     * @param body what to run under the lock
     */
    void runLockedForTest(Runnable body) {
        lock.lock();
        try {
            body.run();
        } finally {
            lock.unlock();
        }
    }

    /**
     * One append-only segment file plus its compact, sequence-sorted in-memory index. Not thread-safe:
     * the file has a single pointer, so every method runs under the owning log's lock.
     */
    private static final class Segment {

        private static final long UNKNOWN = -1L;

        private final Path file;
        private final RandomAccessFile raf;
        private final boolean fsync;
        /** Sorted ascending by sequence (binary insertion on append). */
        private long[] sequences;
        /** Byte offset of each record's length prefix, parallel to {@link #sequences}. */
        private long[] offsets;
        /** Record length (timestamp + frame) of each entry, parallel to {@link #sequences}. */
        private int[] recordLengths;
        private int count;
        /** Where the file pointer is, or {@link #UNKNOWN} unless the last access was a whole append. */
        private long filePointer = UNKNOWN;
        /** End of the last accepted record; nothing past it belongs to the log. */
        private long writePosition;
        /** Whether the file may hold bytes of a refused record past {@link #writePosition}. */
        private boolean refusedTail;
        private long minSequence = Long.MAX_VALUE;
        private long maxSequence = Long.MIN_VALUE;
        private long maxTimestamp;
        private final long firstAppendMillis;

        private Segment(Path file, RandomAccessFile raf, boolean fsync) {
            this.file = file;
            this.raf = raf;
            this.fsync = fsync;
            this.sequences = new long[16];
            this.offsets = new long[16];
            this.recordLengths = new int[16];
            this.firstAppendMillis = System.currentTimeMillis();
        }

        static Segment create(Path file, boolean fsync) throws IOException {
            Segment segment = new Segment(file, new RandomAccessFile(file.toFile(), "rw"), fsync);
            try {
                if (segment.raf.length() > 0L) {
                    // Only for leftovers: ext4 answers a truncate to zero, even of an empty file, by flushing
                    // the whole segment when it is closed, which stalls the append that drops it.
                    segment.truncateFile(0L);
                }
                return segment;
            } catch (IOException e) {
                segment.close();
                throw e;
            }
        }

        /** @param onRecord called with each record found, in write order, before it is indexed */
        static Segment recover(Path file, boolean fsync, BiConsumer<Segment, RelayEntry> onRecord) throws IOException {
            Segment segment = new Segment(file, new RandomAccessFile(file.toFile(), "rw"), fsync);
            try {
                segment.scan(onRecord);
                return segment;
            } catch (IOException | RuntimeException e) {
                segment.close();
                throw e;
            }
        }

        /** Rebuilds the index from the file and cuts a torn trailing record. */
        private void scan(BiConsumer<Segment, RelayEntry> onRecord) throws IOException {
            long size = raf.length();
            long pos = 0;
            ByteBuffer lenBuf = ByteBuffer.allocate(LEN_PREFIX);
            while (pos + LEN_PREFIX <= size) {
                if (!readFully(lenBuf.array(), pos)) {
                    break;
                }
                int recordLen = lenBuf.getInt(0);
                if (recordLen < TIMESTAMP_BYTES || pos + LEN_PREFIX + recordLen > size) {
                    break; // torn tail
                }
                ByteBuffer record = ByteBuffer.allocate(recordLen);
                if (!readFully(record.array(), pos + LEN_PREFIX)) {
                    break;
                }
                long timestamp = record.getLong();
                byte[] frame = new byte[recordLen - TIMESTAMP_BYTES];
                record.get(frame);
                RelayEntry entry = RelayEntryCodec.decode(frame);
                onRecord.accept(this, entry);
                indexRecord(entry.sequence(), timestamp, pos, recordLen);
                pos += LEN_PREFIX + recordLen;
            }
            if (pos < size) {
                truncateFile(pos); // drop the torn trailing record
            }
            writePosition = pos;
        }

        boolean shouldRollByAge(long maxAgeMillis) {
            return maxAgeMillis > 0 && (System.currentTimeMillis() - firstAppendMillis) > maxAgeMillis;
        }

        boolean shouldRollBySize(long maxBytes) {
            return maxBytes > 0 && writePosition >= maxBytes;
        }

        long sizeBytes() {
            return writePosition;
        }

        void append(long sequence, long timestamp, byte[] frame) throws IOException {
            int recordLen = TIMESTAMP_BYTES + frame.length;
            ByteBuffer buf = ByteBuffer.allocate(LEN_PREFIX + recordLen);
            buf.putInt(recordLen);
            buf.putLong(timestamp);
            buf.put(frame);
            long startOffset = writePosition;
            refusedTail = true; // until the record is whole and, with fsync, durable
            try {
                write(buf.array(), startOffset);
                if (fsync) {
                    raf.getFD().sync();
                }
            } catch (IOException e) {
                try {
                    dropRefusedTail();
                } catch (IOException cutFailure) {
                    e.addSuppressed(cutFailure); // still marked: retried before the next append
                }
                throw e;
            }
            refusedTail = false;
            writePosition = startOffset + buf.capacity();
            indexRecord(sequence, timestamp, startOffset, recordLen);
        }

        /**
         * Cuts what a refused append left past {@link #writePosition}; does nothing if there is none.
         * With fsync on, the cut only counts once it is durable, as the record it removes would have.
         */
        void dropRefusedTail() throws IOException {
            if (!refusedTail) {
                return;
            }
            truncateFile(writePosition);
            if (fsync) {
                raf.getFD().sync();
            }
            refusedTail = false;
        }

        /** Inserts (sequence, offset, length) keeping {@link #sequences} sorted ascending. */
        private void indexRecord(long sequence, long timestamp, long offset, int recordLen) {
            if (count == sequences.length) {
                sequences = Arrays.copyOf(sequences, sequences.length * 2);
                offsets = Arrays.copyOf(offsets, offsets.length * 2);
                recordLengths = Arrays.copyOf(recordLengths, recordLengths.length * 2);
            }
            int pos = Arrays.binarySearch(sequences, 0, count, sequence);
            int insertAt = pos >= 0 ? pos : -(pos + 1);
            if (insertAt < count) {
                System.arraycopy(sequences, insertAt, sequences, insertAt + 1, count - insertAt);
                System.arraycopy(offsets, insertAt, offsets, insertAt + 1, count - insertAt);
                System.arraycopy(recordLengths, insertAt, recordLengths, insertAt + 1, count - insertAt);
            }
            sequences[insertAt] = sequence;
            offsets[insertAt] = offset;
            recordLengths[insertAt] = recordLen;
            count++;
            if (sequence < minSequence) {
                minSequence = sequence;
            }
            if (sequence > maxSequence) {
                maxSequence = sequence;
            }
            if (timestamp > maxTimestamp) {
                maxTimestamp = timestamp;
            }
        }

        byte[] readFrame(long sequence) {
            int idx = Arrays.binarySearch(sequences, 0, count, sequence);
            if (idx < 0) {
                return null;
            }
            return readFrameAt(idx);
        }

        void readRange(long fromSequence, long toSequence, List<RelayEntry> out) {
            int idx = Arrays.binarySearch(sequences, 0, count, fromSequence);
            if (idx < 0) {
                idx = -(idx + 1); // first index with sequence > fromSequence
            }
            for (int i = idx; i < count && sequences[i] <= toSequence; i++) {
                byte[] frame = readFrameAt(i);
                if (frame != null) {
                    out.add(RelayEntryCodec.decode(frame));
                }
            }
        }

        private byte[] readFrameAt(int index) {
            try {
                // The frame alone, in one read: its length comes from the index, not from the prefix on disk.
                byte[] frame = new byte[recordLengths[index] - TIMESTAMP_BYTES];
                return readFully(frame, offsets[index] + LEN_PREFIX + TIMESTAMP_BYTES) ? frame : null;
            } catch (IOException e) {
                log(Level.WARNING, "ResendLog read failed for index " + index + " in " + file, e);
                return null;
            }
        }

        /** Writes all of {@code bytes} at {@code position}, seeking unless the pointer is already there. */
        private void write(byte[] bytes, long position) throws IOException {
            boolean positioned = filePointer == position;
            filePointer = UNKNOWN; // a write that fails halfway leaves it anywhere
            if (!positioned) {
                raf.seek(position);
            }
            raf.write(bytes);
            filePointer = position + bytes.length;
        }

        /** Fills {@code bytes} from {@code position}, always seeking; false if EOF reached first. */
        private boolean readFully(byte[] bytes, long position) throws IOException {
            filePointer = UNKNOWN;
            raf.seek(position);
            int filled = 0;
            while (filled < bytes.length) {
                int read = raf.read(bytes, filled, bytes.length - filled);
                if (read < 0) {
                    return false;
                }
                filled += read;
            }
            return true;
        }

        private void truncateFile(long length) throws IOException {
            filePointer = UNKNOWN;
            raf.setLength(length);
        }

        void close() {
            try {
                raf.close();
            } catch (IOException e) {
                log(Level.WARNING, "Failed to close resend-log segment " + file, e);
            }
        }

        void delete() {
            close();
            try {
                Files.deleteIfExists(file);
            } catch (IOException e) {
                log(Level.WARNING, "Failed to delete resend-log segment " + file, e);
            }
        }
    }
}
