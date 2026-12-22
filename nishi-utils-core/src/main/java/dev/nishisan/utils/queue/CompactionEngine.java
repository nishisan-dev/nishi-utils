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
import java.io.RandomAccessFile;

import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * Manages background compaction for {@link NQueue}.
 * <p>
 * Compaction reclaims disk space by copying only the unconsumed segment of the
 * durable log into a fresh file, then atomically swapping it with the original.
 * The process never discards unconsumed data and is transparent to ongoing
 * producers and consumers.
 * <p>
 * This class is package-private and intended solely for use by {@link NQueue}.
 */
class CompactionEngine {

    /** Result of a successful compaction: the open handle of the new {@code data.log} and the state it holds. */
    record CompactionResult(QueueFile newFile, long newConsumerOffset, long newProducerOffset,
            long newRecordCount) {
    }

    /** Called when compaction finishes to let the stager reconcile its mode. */
    @FunctionalInterface
    interface CompactionFinishedCallback {
        void accept(boolean compactionStillRunning);
    }

    @FunctionalInterface
    interface StateSnapshotProvider {
        NQueue.QueueState get();
    }

    /** Timestamp of the first record in the log file; called under the queue lock. */
    @FunctionalInterface
    interface OldestRecordTimestampSupplier {
        OptionalLong get() throws IOException;
    }

    /** Queue side of the file swap; every method is called under the queue lock. */
    interface SwapHandler {
        /**
         * Rewrites whatever a failed operation left pending on disk.
         *
         * @throws IOException if it could not; the compaction is abandoned
         */
        void beforeSwap() throws IOException;

        /** Counts the records in {@code [start, end)} of a file that is not in place yet. */
        long countRecords(QueueFile file, long start, long end) throws IOException;

        /**
         * Adopts the file that has just replaced {@code data.log}. Must not fail: from the swap on, the
         * previous handle writes to a file that no longer has a name.
         */
        void adopt(CompactionResult result);
    }

    private final NQueue.Options options;
    private final Path dataPath;
    private final Path tempDataPath;
    private final ReentrantLock queueLock;
    private final QueueIoProbe ioProbe;
    /** Epoch millis, the same clock that stamps the records. */
    private final LongSupplier clock;
    private final StateSnapshotProvider snapshotProvider;
    private final OldestRecordTimestampSupplier oldestRecordTimestamp;
    private final SwapHandler swapHandler;
    private final CompactionFinishedCallback finishedCallback;

    /** Package-private so NQueue can expose it for testing. */
    volatile NQueue.CompactionState state = NQueue.CompactionState.IDLE;
    private long lastCompactionTimeNanos = System.nanoTime();

    private final ExecutorService compactionExecutor;
    /**
     * Set, under the queue lock, once close() gave up waiting: from then on the file must not be swapped.
     * Package-private so NQueue can expose it for testing.
     */
    volatile boolean cancelled;

    /** The copy checks for cancellation between blocks of this size. */
    private static final long COPY_BLOCK_BYTES = 8L * 1024 * 1024;

    CompactionEngine(NQueue.Options options, Path dataPath, Path tempDataPath, ReentrantLock queueLock,
            QueueIoProbe ioProbe,
            LongSupplier clock,
            StateSnapshotProvider snapshotProvider,
            OldestRecordTimestampSupplier oldestRecordTimestamp,
            SwapHandler swapHandler,
            CompactionFinishedCallback finishedCallback) {
        this.options = options;
        this.dataPath = dataPath;
        this.tempDataPath = tempDataPath;
        this.queueLock = queueLock;
        this.ioProbe = ioProbe;
        this.clock = clock;
        this.snapshotProvider = snapshotProvider;
        this.oldestRecordTimestamp = oldestRecordTimestamp;
        this.swapHandler = swapHandler;
        this.finishedCallback = finishedCallback;
        this.compactionExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "nqueue-compaction-worker");
            t.setDaemon(true);
            return t;
        });
    }

    // ── Compaction Trigger ───────────────────────────────────────────────────

    void maybeCompact(long consumerOffset, long producerOffset, long recordCount,
            boolean shutdownRequested) {
        if (state == NQueue.CompactionState.RUNNING || shutdownRequested)
            return;
        if (producerOffset <= 0)
            return;

        long now = System.nanoTime();
        boolean shouldCompact = false;

        if (options.retentionPolicy == NQueue.Options.RetentionPolicy.TIME_BASED) {
            if (options.retentionTimeNanos > 0 && recordCount > 0) {
                // Through the queue's own file: this runs on the caller's thread, where opening a channel
                // would fail under interruption and leave the queue without compaction.
                try {
                    OptionalLong oldest = oldestRecordTimestamp.get();
                    shouldCompact = oldest.isPresent() && clock.getAsLong()
                            - oldest.getAsLong() > TimeUnit.NANOSECONDS.toMillis(options.retentionTimeNanos);
                } catch (IOException | RuntimeException ignored) {
                    // Only delays the compaction; the caller's operation has already completed.
                }
            }
        } else {
            if (consumerOffset <= 0)
                return;
            if (((double) consumerOffset / (double) producerOffset) >= options.compactionWasteThreshold)
                shouldCompact = true;
        }

        if (!shouldCompact && options.compactionIntervalNanos > 0
                && (now - lastCompactionTimeNanos) >= options.compactionIntervalNanos && producerOffset > 0) {
            if (options.retentionPolicy == NQueue.Options.RetentionPolicy.TIME_BASED || consumerOffset > 0)
                shouldCompact = true;
        }

        if (shouldCompact) {
            submitCompaction();
            lastCompactionTimeNanos = now;
        }
    }

    /**
     * The state changes only once the task was accepted: left in {@code RUNNING} by a refused one, the queue
     * would never compact again. The task cannot finish in between, because it needs the queue lock, which
     * the caller holds.
     */
    private void submitCompaction() {
        NQueue.QueueState snap = snapshotProvider.get();
        compactionExecutor.submit(() -> runCompactionTask(snap));
        state = NQueue.CompactionState.RUNNING;
    }

    // ── Compaction Execution ─────────────────────────────────────────────────

    /**
     * Runs compaction in two phases:
     * <ol>
     * <li><b>Background copy</b> – copies the unconsumed region without holding the
     * queue lock (only a brief lock to read the snapshot offsets).</li>
     * <li><b>Finalize under lock</b> – appends any tail data written during the
     * background copy, closes the temp channel, opens the handle the queue will use
     * on the still temporary file, atomically swaps the files and hands that same
     * handle to the queue: it stays valid across the rename, so nothing that can
     * fail happens between the swap and its adoption. All of this happens under a
     * single lock hold so no data is lost.</li>
     * </ol>
     * <p>
     * The temporary file channel ({@code tmpCh}) is managed <em>manually</em>
     * rather than via try-with-resources to avoid double-close issues when the
     * channel is closed inside {@code finalizeCompaction} and then again by the
     * ARM block.
     * <p>
     * The copy uses {@link FileChannel} because it runs only on the compaction worker, which nobody
     * interrupts, and on files of its own.
     */
    private void runCompactionTask(NQueue.QueueState snap) {
        RandomAccessFile tmpRaf = null;
        FileChannel tmpCh = null;
        QueueFile newFile = null;
        try {
            Files.deleteIfExists(tempDataPath);

            // ── Phase 1: background copy (no lock held for the bulk transfer) ──

            long copyStartOffset;
            long copyEndOffset;

            tmpRaf = new RandomAccessFile(tempDataPath.toFile(), "rw");
            tmpCh = tmpRaf.getChannel();

            // Read snapshot offsets under lock.
            queueLock.lock();
            try {
                copyEndOffset = snap.producerOffset;
                copyStartOffset = (options.retentionPolicy == NQueue.Options.RetentionPolicy.DELETE_ON_CONSUME)
                        ? snap.consumerOffset
                        : 0L;
            } finally {
                queueLock.unlock();
            }

            // Open a separate read-only handle for the background copy so we don't
            // interfere with NQueue's own data file.
            try (RandomAccessFile srcRaf = new RandomAccessFile(dataPath.toFile(), "r");
                    FileChannel srcCh = srcRaf.getChannel()) {

                if (options.retentionPolicy == NQueue.Options.RetentionPolicy.TIME_BASED) {
                    long timeCutoff = findTimeBasedCutoff(srcCh, copyEndOffset);
                    // When clamping is enabled, never let the temporal cutoff advance past the
                    // consumer: retention then reclaims only the already-consumed prefix and never
                    // discards records the consumer has not yet read. A replay-log consumer relies
                    // on this guarantee — an over-retention backlog must be surfaced via head age
                    // and resolved by an explicit bootstrap, not silently truncated here.
                    copyStartOffset = options.retentionClampToConsumer
                            ? Math.min(timeCutoff, snap.consumerOffset)
                            : timeCutoff;
                }

                if (copyEndOffset > copyStartOffset) {
                    copyRegion(srcCh, copyStartOffset, copyEndOffset, tmpCh);
                }
            }

            // ── Phase 2: finalize under a single lock hold ─────────────────────
            // Everything from here (tail copy, close, move, wire) is atomic w.r.t.
            // the queue so no concurrent offer/poll can see an inconsistent state.

            queueLock.lock();
            try {
                checkNotCancelled();
                swapHandler.beforeSwap();
                NQueue.QueueState current = snapshotProvider.get();
                long currentProducer = current.producerOffset;
                long currentConsumer = current.consumerOffset;
                long recordCount = current.recordCount;

                // Append any records written since the snapshot.
                if (currentProducer > copyEndOffset) {
                    try (RandomAccessFile tailRaf = new RandomAccessFile(dataPath.toFile(), "r");
                            FileChannel tailCh = tailRaf.getChannel()) {
                        copyRegion(tailCh, copyEndOffset, currentProducer, tmpCh);
                    }
                }

                long newPO = tmpCh.position();
                long newCO = Math.max(0L, currentConsumer - copyStartOffset);

                if (recordCount == 0) {
                    newCO = 0L;
                    newPO = 0L;
                    tmpCh.truncate(0);
                }
                if (newCO > newPO)
                    newCO = newPO;

                if (options.withFsync) {
                    ioProbe.before(QueueIoProbe.Step.COMPACTION_SYNC);
                    tmpCh.force(true);
                    ioProbe.after(QueueIoProbe.Step.COMPACTION_SYNC);
                }

                tmpCh.close();
                tmpRaf.close();
                tmpCh = null;
                tmpRaf = null;

                newFile = QueueFile.open(tempDataPath, QueueFile.READ_WRITE);
                CompactionResult result = new CompactionResult(newFile, newCO, newPO,
                        swapHandler.countRecords(newFile, newCO, newPO));

                ioProbe.before(QueueIoProbe.Step.DATA_SWAP);
                // Atomic or not at all: a move that replaces in two steps could leave no data.log.
                Files.move(tempDataPath, dataPath, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
                state = NQueue.CompactionState.IDLE;
                newFile = null;
                swapHandler.adopt(result);
            } finally {
                queueLock.unlock();
            }

        } catch (Throwable t) {
            // Close temp resources if they're still open.
            closeQuietly(tmpCh);
            closeQuietly(tmpRaf);
            closeQuietly(newFile);

            queueLock.lock();
            try {
                state = NQueue.CompactionState.IDLE;
            } finally {
                queueLock.unlock();
            }
            try {
                Files.deleteIfExists(tempDataPath);
            } catch (IOException ignored) {
            }
        } finally {
            finishedCallback.accept(state == NQueue.CompactionState.IDLE);
        }
    }

    private long findTimeBasedCutoff(FileChannel dataChannel, long limitOffset) throws IOException {
        long offset = 0;
        long retentionMillis = TimeUnit.NANOSECONDS.toMillis(options.retentionTimeNanos);
        long cutoffTime = clock.getAsLong() - retentionMillis;

        while (offset < limitOffset) {
            checkNotCancelled();
            try {
                NQueueRecordMetaData.HeaderPrefix pref = NQueueRecordMetaData.readPrefix(dataChannel, offset);
                NQueueRecordMetaData meta = NQueueRecordMetaData.fromBuffer(dataChannel, offset, pref.headerLen);
                if (meta.getTimestamp() >= cutoffTime)
                    return offset;
                offset += NQueueRecordMetaData.fixedPrefixSize() + pref.headerLen + meta.getPayloadLen();
            } catch (EOFException e) {
                break;
            }
        }
        return offset;
    }

    /** @throws EOFException if the region could not be copied whole; swapping then would drop records */
    private void copyRegion(FileChannel src, long start, long end, FileChannel dst) throws IOException {
        long pos = start, count = end - start;
        while (count > 0) {
            checkNotCancelled();
            ioProbe.before(QueueIoProbe.Step.COMPACTION_COPY);
            long t = src.transferTo(pos, Math.min(count, COPY_BLOCK_BYTES), dst);
            if (t <= 0)
                throw new EOFException("Copy stopped at " + pos + ", " + count + " bytes before the end");
            ioProbe.after(QueueIoProbe.Step.COMPACTION_COPY);
            pos += t;
            count -= t;
        }
    }

    private void checkNotCancelled() {
        if (cancelled)
            throw new CancellationException("The queue was closed before its compaction finished");
    }

    private static void closeQuietly(AutoCloseable c) {
        if (c != null) {
            try {
                c.close();
            } catch (Exception ignored) {
            }
        }
    }

    // ── State & Lifecycle ────────────────────────────────────────────────────

    NQueue.CompactionState getState() {
        return state;
    }

    /**
     * Schedules the shutdown compaction unless it was disabled through
     * {@link NQueue.Options#withShutdownCompaction(boolean)}. Returns {@code true} if scheduled.
     */
    boolean scheduleShutdownCompaction(long consumerOffset) {
        if (!options.shutdownCompaction) {
            return false;
        }
        if (state == NQueue.CompactionState.IDLE && consumerOffset > 0) {
            submitCompaction();
            return true;
        }
        return false;
    }

    /**
     * Waits for a running compaction, which is cancelled if it takes longer than {@code awaitSeconds}. Only
     * returns when it is over: a compaction left behind would replace {@code data.log} under whoever opens
     * the queue next. Interruption does not shorten the wait; the interrupt status is kept.
     */
    void shutdown(int awaitSeconds) {
        compactionExecutor.shutdown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(awaitSeconds);
        boolean interrupted = false, terminated = false;
        while (!terminated) {
            try {
                long wait = cancelled ? Long.MAX_VALUE : deadline - System.nanoTime();
                terminated = compactionExecutor.awaitTermination(wait, TimeUnit.NANOSECONDS);
                if (!terminated)
                    cancel();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted)
            Thread.currentThread().interrupt();
    }

    private void cancel() {
        queueLock.lock();
        try {
            cancelled = true;
        } finally {
            queueLock.unlock();
        }
    }
}
