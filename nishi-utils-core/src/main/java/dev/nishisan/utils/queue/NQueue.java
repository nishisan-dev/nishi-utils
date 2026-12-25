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

import dev.nishisan.utils.stats.StatsUtils;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamException;
import java.io.Serializable;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Persistent, thread-safe FIFO queue.
 * <p>
 * Responsibilities
 * - Provide a durable, append-only, file-backed queue that preserves record
 * order across process restarts.
 * - Support multiple concurrent producers and consumers with predictable
 * blocking semantics.
 * - Persist consumption progress so that already-consumed records are not
 * re-delivered after restart.
 * - Reclaim disk space transparently via background compaction without
 * interrupting producers/consumers.
 * - Optionally stage new records in memory to maintain throughput during high
 * contention or compaction.
 * <p>
 * Execution flow (high-level)
 * - Enqueue: New records are accepted in FIFO order. Under normal conditions
 * they are durably appended to
 * the queue log and the logical size is updated. If temporary in-memory staging
 * is enabled and the queue
 * detects contention or a maintenance window, records may be first placed in a
 * bounded in-memory buffer
 * and later drained to disk in batches while preserving order.
 * - Dequeue: Consumers obtain the next available record in FIFO order. A
 * blocking variant waits until a
 * record becomes available; a timed variant returns empty on timeout. A
 * non-destructive peek is also
 * available. Once a record is returned by a dequeue operation, the queue
 * advances its internal cursor and
 * persists that advancement, meaning the record will not be re-delivered after
 * a restart.
 * - Startup and recovery: On open, the queue reconstructs its state from
 * persisted metadata. If metadata is
 * unavailable or inconsistent, it recovers by scanning the log up to the last
 * complete record and discarding
 * any torn tail, ensuring the queue starts in a consistent state.
 * - Maintenance and compaction: When a configurable threshold of consumed data
 * accumulates, or after a
 * configured interval, the queue compacts the log in the background by
 * retaining only the unconsumed
 * segment. This process is atomic from the perspective of users and never
 * discards unconsumed data. Normal
 * enqueue/dequeue operations remain available during compaction; if in-memory
 * staging is enabled, the queue
 * may temporarily route new records through the memory buffer to minimize
 * interference.
 * - Shutdown: On close, the queue attempts to flush any staged records, may
 * perform a final compaction when
 * appropriate, and then closes resources.
 * <p>
 * Business rules and guarantees
 * - Ordering: Records are delivered strictly in FIFO order, including across
 * restarts. Batched draining from
 * the in-memory buffer, when enabled, preserves overall enqueue order.
 * - Delivery semantics: Dequeue is at-most-once from the queue's perspective.
 * After a record is returned to a
 * consumer, the queue advances and persists its position; the same record will
 * not be redelivered after
 * a crash or restart.
 * - Durability: With synchronous flushing enabled, records acknowledged by
 * enqueue are durable against process
 * crashes and OS-level failures subject to underlying storage guarantees. When
 * synchronous flushing is
 * disabled, a small window of most recent records may be lost on abrupt
 * termination or power failure.
 * - Capacity and backpressure: The on-disk queue grows with available disk
 * space. The optional in-memory
 * staging buffer is bounded; when it fills, producers may block until space
 * becomes available or until records
 * are drained to disk. Consumers may block when the queue is empty, depending
 * on the chosen API variant.
 * - Safety during compaction: Compaction never removes unconsumed data and
 * completes with an atomic file
 * replacement to avoid partial states. If compaction cannot complete, the
 * existing log remains intact.
 * - Concurrency: All public operations are thread-safe. Internal coordination
 * ensures that concurrent
 * producers and consumers observe consistent queue state and ordering.
 * - Compatibility: Queue elements must be serializable and readable with the
 * application's classpath on
 * subsequent runs; schema evolution and cross-version compatibility are the
 * responsibility of the caller.
 * <p>
 * Configuration overview
 * - Compaction behavior can be tuned by a waste threshold and/or time interval.
 * - Durability can trade throughput vs. safety by toggling synchronous flushes.
 * - In-memory staging can be enabled and sized to absorb bursts and reduce
 * producer contention during
 * maintenance.
 * <p>
 * This documentation intentionally focuses on observable behavior and
 * operational characteristics rather than
 * implementation specifics.
 *
 * @param <T> Serializable element type stored and retrieved in FIFO order.
 */
public class NQueue<T> implements Closeable {
    private static final Logger LOGGER = Logger.getLogger(NQueue.class.getName());
    private static final String DATA_FILE = "data.log";
    private static final String META_FILE = "queue.meta";
    /**
     * Sentinel offset returned when an element is handed off directly to a waiting
     * consumer, bypassing persistence and staging buffers.
     */
    public static final long OFFSET_HANDOFF = -2;
    private static final long SIDE_FAILURE_LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
    /**
     * How many records that did not expire {@link #removeDelivered} looks at. They only come before the delivered
     * one when it expires here later than in the other copy, by a delay or a clock difference, so they are few.
     */
    private static final int MAX_UNEXPIRED_SEARCHED = 1024;
    /** Average of records read per removal when {@link #removeDelivered} keeps not finding the delivered one. */
    private static final int READS_PER_REMOVAL = 8;

    private final StatsUtils statsUtils = new StatsUtils();
    private final Path dataPath, metaPath, tempDataPath;
    /** Accessed under {@code lock}. */
    private volatile QueueFile dataFile;
    /** Written under {@code lock} and {@link #metaWriteLock}. */
    private volatile QueueFile metaFile;
    private final QueueIoProbe ioProbe;
    /** Epoch millis of record timestamps, expiration and time-based retention; replaced by tests. */
    private volatile LongSupplier clock = System::currentTimeMillis;
    private final RecordReader recordReader;
    private final RecordAppender recordAppender;
    private final ReentrantLock lock;
    private final Condition notEmpty;
    /**
     * Serializes writes/forces of the meta file. A {@link ReentrantLock}, not a monitor: the meta I/O
     * runs under it, and on JDK 21 virtual threads waiting to enter a monitor pin their carriers.
     */
    private final ReentrantLock metaWriteLock = new ReentrantLock();
    private final Options options;
    private final AtomicLong approximateSize = new AtomicLong(0);
    /**
     * Index of the last record written or handed off. Only read and written under {@code lock}: a record gets
     * its index when it is written, so that the log holds consecutive indexes in order even when a write
     * fails and is repeated, or when staged and direct elements interleave. Direct hand-offs are the
     * exception: the index of an element handed off is never written, so it leaves a gap, and it is given
     * again after reopening. Whoever reads by index has to turn the short circuit off, as the distributed
     * queue does.
     */
    private final AtomicLong globalSequence;

    private long consumerOffset, producerOffset, recordCount, lastIndex;
    /** Calls of {@link #removeDelivered} that will not search, after one that searched in vain; guarded by {@code lock}. */
    private long removalsUntilNextSearch;
    /** Content of the last {@link #removeDelivered} that succeeded, or {@code null}; guarded by {@code lock}. */
    private byte[] lastDelivered;
    /**
     * Set while {@code queue.meta} may differ from the state in memory: a write that failed can still have
     * reached the disk. Guarded by {@code lock}; see {@link #settlePendingStateLocked()}.
     */
    private boolean metaDirty;
    /** Set while {@code data.log} may hold bytes of a failed append past {@code producerOffset}; guarded by {@code lock}. */
    private boolean tailDirty;
    /**
     * Set from a file swap until the queue directory is synced. Metadata of the new file must not become
     * durable before the swap does: after a power loss, the old and longer {@code data.log} would be
     * opened with offsets that do not belong to it. Guarded by {@code lock}; see {@link #writeMetaLocked}.
     */
    private boolean directoryDirty;
    /** Whether the file system accepted the directory sync made when opening; see {@link #tryDirectorySync}. */
    private final boolean directorySyncSupported;
    /** When the last failure outside an operation was logged, and how many were not since; guarded by {@code lock}. */
    private long lastSideFailureLogNanos, unloggedSideFailures;
    /** Bumped whenever byte offsets are invalidated (compaction, truncation); guarded by {@code lock}. */
    private long layoutGeneration;
    private long lastDeliveredIndex = -1;
    private long outOfOrderCount = 0;
    private final boolean orderDetectionEnabled;
    private volatile boolean closed, shutdownRequested;
    /** Held for the whole of {@link #close()}, which releases {@code lock} while the compaction finishes. */
    private final ReentrantLock closeLock = new ReentrantLock();
    private HandoffItem<T> handoffItem;

    // ── Collaborators ────────────────────────────────────────────────────────
    private final boolean enableMemoryBuffer;
    private MemoryStager<T> stager;
    private CompactionEngine compactionEngine;

    private final ScheduledExecutorService maintenanceExecutor;
    private volatile long lastSizeReconciliationTimeNanos = System.nanoTime();

    /**
     * Constructs a queue instance bound to the supplied directory and I/O handles,
     * restoring the persisted state and applying the chosen options.
     */
    private NQueue(Path queueDir, QueueFile dataFile, QueueFile metaFile, QueueState state, Options options,
            QueueIoProbe ioProbe, boolean directorySyncSupported) {

        this.dataPath = queueDir.resolve(DATA_FILE);
        this.metaPath = queueDir.resolve(META_FILE);
        this.tempDataPath = queueDir.resolve(DATA_FILE + ".compacting");
        this.dataFile = dataFile;
        this.metaFile = metaFile;
        this.ioProbe = ioProbe;
        this.directorySyncSupported = directorySyncSupported;
        this.recordReader = new RecordReader(ioProbe);
        this.recordAppender = new RecordAppender(ioProbe);

        this.lock = new ReentrantLock();
        this.notEmpty = this.lock.newCondition();
        this.consumerOffset = state.consumerOffset;
        this.producerOffset = state.producerOffset;
        this.recordCount = state.recordCount;
        this.lastIndex = state.lastIndex;
        this.globalSequence = new AtomicLong(state.lastIndex);
        this.approximateSize.set(state.recordCount);
        this.options = options;
        this.enableMemoryBuffer = options.enableMemoryBuffer;
        this.orderDetectionEnabled = options.enableOrderDetection;

        // Wire MemoryStager primeiro (se habilitado)
        if (enableMemoryBuffer) {
            this.stager = new MemoryStager<>(options, this.lock,
                    batch -> offerBatchLocked(batch, options.withFsync),
                    () -> this.compactionEngine != null
                            && this.compactionEngine.getState() == CompactionState.RUNNING);
        } else {
            this.stager = null;
        }

        // Wire CompactionEngine — a ref ao stager já existe no heap
        this.compactionEngine = new CompactionEngine(
                options,
                this.dataPath,
                this.tempDataPath,
                this.lock,
                this.ioProbe,
                () -> clock.getAsLong(),
                this::currentState,
                this::oldestRecordTimestampLocked,
                new CompactionSwapHandler(),
                compactionRunning -> {
                    if (this.stager != null) {
                        this.stager.onCompactionFinished(compactionRunning);
                    }
                });

        this.maintenanceExecutor = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "nqueue-maintenance-worker");
            t.setDaemon(true);
            return t;
        });
        this.maintenanceExecutor.scheduleWithFixedDelay(this::reconcileSize, options.maintenanceIntervalNanos,
                options.maintenanceIntervalNanos, TimeUnit.NANOSECONDS);
    }

    /** Queue side of the compaction file swap; called under the queue lock. */
    private final class CompactionSwapHandler implements CompactionEngine.SwapHandler {

        @Override
        public void beforeSwap() throws IOException {
            settlePendingStateLocked();
        }

        /**
         * TIME_BASED compaction may physically discard head records (those older than the retention
         * window), which the cursor-delta arithmetic alone cannot account for. Recounting keeps size(),
         * getRecordCount() and the persisted meta honest. Cheap: only the surviving live records are
         * scanned (headers only). Benign for DELETE_ON_CONSUME (it only reclaims the already-consumed
         * prefix, so the count is unchanged).
         */
        @Override
        public long countRecords(QueueFile file, long start, long end) throws IOException {
            return countRecordsInRange(file, start, end);
        }

        @Override
        public void adopt(CompactionEngine.CompactionResult result) {
            QueueFile previousFile = dataFile;
            dataFile = result.newFile();
            layoutGeneration++;
            consumerOffset = result.newConsumerOffset();
            producerOffset = result.newProducerOffset();
            recordCount = result.newRecordCount();
            approximateSize.set(recordCount);
            metaDirty = true;
            directoryDirty = true;
            tailDirty = false;
            try {
                previousFile.close();
            } catch (IOException ignored) {
                // Its contents were already superseded.
            }
            try {
                ioProbe.after(QueueIoProbe.Step.DATA_SWAP);
                settlePendingStateLocked();
            } catch (IOException e) {
                LOGGER.log(Level.WARNING, "Compaction of " + dataPath.getParent() + " replaced the log but could not"
                        + " record its new offsets; the next operation retries before going on", e);
            }
            if (stager != null) {
                stager.triggerDrainIfNeeded();
            }
        }
    }

    /**
     * Reconciles the optimistic approximate size with the exact size.
     */
    private void reconcileSize() {
        if (closed || shutdownRequested)
            return;

        long maxDelay = options.maxSizeReconciliationIntervalNanos;
        boolean forced = maxDelay > 0 && (System.nanoTime() - lastSizeReconciliationTimeNanos) > maxDelay;
        boolean locked = false;

        try {
            if (forced) {
                lock.lock();
                locked = true;
            } else {
                locked = lock.tryLock();
            }

            if (locked) {
                try {
                    long exactSize = recordCount;
                    if (enableMemoryBuffer && stager != null) {
                        exactSize += stager.size();
                    }
                    approximateSize.set(exactSize);
                    lastSizeReconciliationTimeNanos = System.nanoTime();
                } finally {
                    lock.unlock();
                }
            }
        } catch (Exception e) {
            // best-effort maintenance
        }
    }

    // ── Factory Methods ──────────────────────────────────────────────────────

    /**
     * Opens or creates a named queue under the given base directory using default
     * options.
     *
     * @param baseDir   base directory where the queue folder will reside
     * @param queueName logical queue name used as a directory under the base
     * @param <T>       serializable element type
     * @return an operational queue instance ready for concurrent producers and
     *         consumers
     * @throws IOException if the storage cannot be prepared or state cannot be
     *                     recovered
     */
    public static <T> NQueue<T> open(Path baseDir, String queueName) throws IOException {
        return open(baseDir, queueName, Options.defaults());
    }

    /**
     * Opens or creates a named queue under the given base directory with explicit
     * options.
     *
     * @param baseDir   base directory where the queue folder will reside
     * @param queueName logical queue name used as a directory under the base
     * @param options   operational configuration controlling durability,
     *                  compaction, and staging
     * @param <T>       serializable element type
     * @return an operational queue instance ready for concurrent producers and
     *         consumers
     * @throws IOException if the storage cannot be prepared or state cannot be
     *                     recovered
     */
    public static <T> NQueue<T> open(Path baseDir, String queueName, Options options)
            throws IOException {
        return open(baseDir, queueName, options, new QueueIoProbe());
    }

    /** Same as the public variant, with a probe that already observes the recovery steps. */
    static <T> NQueue<T> open(Path baseDir, String queueName, Options options, QueueIoProbe ioProbe)
            throws IOException {
        Objects.requireNonNull(baseDir);
        Objects.requireNonNull(queueName);
        Objects.requireNonNull(options);
        Path qDir = baseDir.resolve(queueName);
        Files.createDirectories(qDir);
        Path metaPath = qDir.resolve(META_FILE);
        QueueFile dataFile = QueueFile.open(qDir.resolve(DATA_FILE), QueueFile.READ_WRITE);
        try {
            // Before the recovery: a log swapped right before a crash becomes durable here, ahead of the
            // metadata rebuilt from it.
            boolean directorySyncSupported = tryDirectorySync(qDir, ioProbe);
            QueueState state = loadOrRebuildState(dataFile, metaPath, options, ioProbe, directorySyncSupported);
            if (dataFile.length() > state.producerOffset) {
                dataFile.truncate(state.producerOffset);
                dataFile.sync();
            }
            return new NQueue<>(qDir, dataFile, openMetaFile(metaPath, options), state, options, ioProbe,
                    directorySyncSupported);
        } catch (IOException | RuntimeException e) {
            try {
                dataFile.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    /**
     * Syncs the queue directory once, to find out whether the file system accepts it. Some refuse to sync a
     * directory, and requiring it there would make every operation fail for good after the first compaction.
     * Only a refusal here turns the sync off: once the directory accepted one, a later failure is a disk
     * failure and reaches the caller.
     */
    private static boolean tryDirectorySync(Path queueDir, QueueIoProbe ioProbe) {
        try {
            syncDirectory(queueDir, ioProbe);
            return true;
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "The file system refused to sync the directory " + queueDir + "; the queue works"
                    + " without it, and a power loss right after a compaction may bring the previous log back", e);
            return false;
        }
    }

    private static void syncDirectory(Path queueDir, QueueIoProbe ioProbe) throws IOException {
        ioProbe.before(QueueIoProbe.Step.DIRECTORY_SYNC);
        QueueFile.syncDirectory(queueDir);
        ioProbe.after(QueueIoProbe.Step.DIRECTORY_SYNC);
    }

    /** With fsync on, each write of the metadata returns already durable: a single sync per operation. */
    private static QueueFile openMetaFile(Path metaPath, Options options) throws IOException {
        return QueueFile.open(metaPath, options.withFsync ? QueueFile.READ_WRITE_DURABLE : QueueFile.READ_WRITE);
    }

    public StatsUtils getStats() {
        return statsUtils;
    }

    public Options.RetentionPolicy getRetentionPolicy() {
        return options.retentionPolicy;
    }

    // ── Public API ───────────────────────────────────────────────────────────

    /**
     * Enqueues a record without a key or headers.
     *
     * @param object element to append
     * @return logical offset of the appended record, or {@link #OFFSET_HANDOFF}
     * @throws IOException if persistence fails
     */
    public long offer(T object) throws IOException {
        return offer(null, NQueueHeaders.empty(), object);
    }

    /**
     * Enqueues a record with a routing key but no custom headers.
     *
     * @param key    optional routing/partitioning key ({@code null} = absent)
     * @param object element to append
     * @return logical offset of the appended record, or {@link #OFFSET_HANDOFF}
     * @throws IOException if persistence fails
     */
    public long offer(byte[] key, T object) throws IOException {
        return offer(key, NQueueHeaders.empty(), object);
    }

    /**
     * Enqueues a record with a routing key and custom headers.
     * <p>
     * Depending on configuration and current conditions, the record may be staged
     * in memory and durably appended later, or appended directly to the durable
     * log. Once staged records cannot be written, new ones are refused until they are.
     *
     * @param key     optional routing/partitioning key ({@code null} = absent)
     * @param headers record headers; use {@link NQueueHeaders#empty()} when none
     * @param object  element to append; must be non-null and serializable
     * @return logical offset of the appended record, or {@link #OFFSET_HANDOFF}
     *         when handed off directly to a waiting consumer
     * @throws ClosedChannelException if the queue is closed
     * @throws ObjectStreamException if the element cannot be serialized, with whatever its serialization threw
     *                     as cause (an {@link Error} is not wrapped); the element was not enqueued and
     *                     left nothing behind, and offering it again only helps once it has changed
     * @throws IOException if the enqueue cannot be acknowledged due to storage
     *                     errors; the element was not enqueued and may be offered again
     */
    public long offer(byte[] key, NQueueHeaders headers, T object) throws IOException {
        Objects.requireNonNull(object);
        Objects.requireNonNull(headers);

        if (enableMemoryBuffer) {
            stager.retryFailedDrain();
            if (stager.isMemoryModeActive())
                return offerViaStager(key, headers, object, true);
            if (lock.tryLock()) {
                try {
                    if (key == null && options.allowShortCircuit && recordCount == 0 && handoffItem == null
                            && stager.isEmpty() && lock.hasWaiters(notEmpty)) {
                        long seq = globalSequence.incrementAndGet();
                        handoffItem = new HandoffItem<>(object, seq);
                        notEmpty.signal();
                        notifyMetric(NQueueMetrics.OFFERED_EVENT);
                        return OFFSET_HANDOFF;
                    }
                    if (compactionEngine.getState() == CompactionState.RUNNING) {
                        stager.activateMemoryMode();
                        return offerViaStager(key, headers, object, false);
                    }
                    stager.drainSync();
                    long offset = offerDirectLocked(key, headers, object);
                    stager.triggerDrainIfNeeded();
                    return offset;
                } finally {
                    lock.unlock();
                }
            } else {
                stager.activateMemoryMode();
                return offerViaStager(key, headers, object, false);
            }
        } else {
            lock.lock();
            try {
                if (key == null && options.allowShortCircuit && recordCount == 0 && handoffItem == null
                        && lock.hasWaiters(notEmpty)) {
                    long seq = globalSequence.incrementAndGet();
                    handoffItem = new HandoffItem<>(object, seq);
                    notEmpty.signal();
                    notifyMetric(NQueueMetrics.OFFERED_EVENT);
                    return OFFSET_HANDOFF;
                }
                return offerDirectLocked(key, headers, object);
            } finally {
                lock.unlock();
            }
        }
    }

    /**
     * Routes an offer through the MemoryStager. When the stager returns a fallback
     * sentinel ({@link MemoryStager#DIRECT_OFFER}), we complete the direct offer inside this
     * method while still holding the stager's pre-check invariants.
     * <p>
     * The element is serialized here, before it is confirmed: failing in the drain would be too late to tell
     * the producer, and would keep the elements behind it from ever being written.
     */
    private long offerViaStager(byte[] key, NQueueHeaders headers, T object, boolean revalidateIfFull)
            throws IOException {
        byte[] payload = serializeOffered(object);
        new NQueueRecordMetaData(0L, 0L, key, headers, payload.length, object.getClass().getCanonicalName());
        PendingItem<T> pending = new PendingItem<>(object, key, headers, payload);
        long result = stager.offerToMemory(pending, revalidateIfFull);
        if (result == MemoryStager.DIRECT_OFFER) {
            // Stager signalled: go straight to disk, after whatever is staged.
            lock.lock();
            try {
                stager.drainSync();
                return offerBatchLocked(List.of(pending), true);
            } finally {
                lock.unlock();
            }
        }
        return result;
    }

    /**
     * Retrieves and removes the head of the queue, blocking until an element
     * becomes available.
     *
     * @return the next available element
     * @throws IOException if the queue cannot read or persist consumption progress; the element was not
     *                     consumed and the next call returns the same one
     */
    public Optional<T> poll() throws IOException {
        lock.lock();
        try {
            if (recordCount == 0 && handoffItem == null && enableMemoryBuffer) {
                stager.drainSync();
            }

            skipExpiredRecordsLocked();

            if (handoffItem != null) {
                long idx = handoffItem.index();
                recordDeliveryIndex(idx);
                T item = handoffItem.item();
                handoffItem = null;
                return Optional.of(item);
            }

            while (recordCount == 0) {
                notEmpty.awaitUninterruptibly();
                if (handoffItem != null) {
                    long idx = handoffItem.index();
                    recordDeliveryIndex(idx);
                    T item = handoffItem.item();
                    handoffItem = null;
                    return Optional.of(item);
                }
            }
            return consumeNextRecordLocked().map(this::safeDeserialize);
        } finally {
            notifyMetric(NQueueMetrics.POLL_EVENT);
            lock.unlock();
        }
    }

    /**
     * Retrieves and removes the head of the queue, waiting up to the specified time
     * if necessary.
     *
     * @param timeout maximum time to wait
     * @param unit    time unit for the timeout
     * @return the next available element or empty if the timeout elapses
     * @throws IOException if the queue cannot read or persist consumption progress; the element was not
     *                     consumed and the next call returns the same one
     */
    public Optional<T> poll(long timeout, TimeUnit unit) throws IOException {
        long nanos = unit.toNanos(timeout);
        lock.lock();
        try {
            if (recordCount == 0 && handoffItem == null && enableMemoryBuffer) {
                stager.drainSync();
            }

            skipExpiredRecordsLocked();

            if (handoffItem != null) {
                long idx = handoffItem.index();
                recordDeliveryIndex(idx);
                T item = handoffItem.item();
                handoffItem = null;
                return Optional.of(item);
            }

            while (recordCount == 0) {
                if (enableMemoryBuffer && stager.checkAndDrain(() -> recordCount))
                    break;

                if (nanos <= 0L)
                    return Optional.empty();
                try {
                    nanos = notEmpty.awaitNanos(nanos);
                    if (handoffItem != null) {
                        long idx = handoffItem.index();
                        recordDeliveryIndex(idx);
                        T item = handoffItem.item();
                        handoffItem = null;
                        return Optional.of(item);
                    }
                    if (enableMemoryBuffer && stager.checkAndDrain(() -> recordCount))
                        break;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    if (handoffItem != null) {
                        // Handed off to this thread as it was interrupted: nobody else was told about it, and
                        // it exists only in memory.
                        long idx = handoffItem.index();
                        recordDeliveryIndex(idx);
                        T item = handoffItem.item();
                        handoffItem = null;
                        return Optional.of(item);
                    }
                    if (enableMemoryBuffer)
                        stager.checkAndDrain(() -> recordCount);
                    return Optional.empty();
                }
            }
            return consumeNextRecordLocked().map(this::safeDeserialize);
        } finally {
            notifyMetric(NQueueMetrics.POLL_EVENT);
            lock.unlock();
        }
    }

    /**
     * Returns, without removing, the element at the head of the queue if present.
     *
     * @return the current head element or empty if the queue is logically empty
     * @throws IOException if the queue cannot access the stored data
     */
    public Optional<T> peek() throws IOException {
        lock.lock();
        try {
            skipExpiredRecordsLocked();

            if (handoffItem != null)
                return Optional.of(handoffItem.item());

            if (recordCount > 0)
                return readAtInternal(consumerOffset).map(res -> safeDeserialize(res.getRecord()));

            if (enableMemoryBuffer) {
                T first = stager.peekFirst();
                if (first != null)
                    return Optional.of(first);
            }

            return Optional.empty();
        } finally {
            notifyMetric(NQueueMetrics.PEEK_EVENT);
            lock.unlock();
        }
    }

    /**
     * Returns the current logical size of the queue using strong accounting.
     *
     * @return number of elements that would be observed across all sources
     */
    public long size() {
        lock.lock();
        try {
            long s = recordCount;
            if (handoffItem != null)
                s++;
            if (enableMemoryBuffer && stager != null)
                s += stager.size();
            return s;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the queue size, optionally using a fast, approximate counter.
     *
     * @param optimistic when true, returns a fast approximation
     * @return approximate or precise size depending on the chosen mode
     */
    public long size(boolean optimistic) {
        return optimistic ? approximateSize.get() : size();
    }

    /**
     * Indicates whether the queue is currently empty.
     *
     * @return true if no records are pending delivery; false otherwise
     */
    public boolean isEmpty() {
        return size() == 0;
    }

    /**
     * Returns the count of durable records strictly within the persistent log
     * segment awaiting consumption.
     *
     * @return durable record count pending delivery
     */
    public long getRecordCount() {
        lock.lock();
        try {
            return recordCount;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads a range of items from the queue without consuming them.
     *
     * @param startIndex zero-based logical index to start reading from
     * @param maxItems   maximum number of items to read
     * @return result containing the items and whether more items are available
     * @throws IOException if reading fails
     */
    public ReadRangeResult<T> readRange(int startIndex, int maxItems) throws IOException {
        lock.lock();
        try {
            List<T> items = new ArrayList<>();
            long offset = consumerOffset;
            int currentIndex = 0;

            while (currentIndex < startIndex && offset < producerOffset) {
                Optional<NQueueReadResult> result = readAtInternal(offset);
                if (result.isEmpty())
                    break;
                offset = result.get().getNextOffset();
                currentIndex++;
            }

            int readCount = 0;
            while (readCount < maxItems && offset < producerOffset) {
                Optional<NQueueReadResult> result = readAtInternal(offset);
                if (result.isEmpty())
                    break;
                items.add(safeDeserialize(result.get().getRecord()));
                offset = result.get().getNextOffset();
                readCount++;
            }

            boolean hasMore = offset < producerOffset;
            return new ReadRangeResult<>(items, hasMore, currentIndex + readCount);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Opens a cursor over the records currently durable in the log, bounded by the last durable logical
     * index at this moment (8.10.1). Records offered later are outside the cursor; records consumed
     * (polled) later are skipped when reached. Callers that need the staged records too must
     * {@link #flush()} first.
     *
     * <p><b>Internal:</b> used by the NGrid replication (snapshot transfer); no compatibility guarantee.
     *
     * @return a cursor positioned at the head of the queue
     */
    public IndexCursor openIndexCursor() {
        lock.lock();
        try {
            return new IndexCursor(0L, lastIndex, consumerOffset, layoutGeneration);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads, without consuming, the next records of an {@link IndexCursor} by LOGICAL index (8.10.1).
     * Unlike {@link #readRange(int, int)}, whose positions are relative to the current head and shift
     * when records are consumed between two calls, a cursor addresses records by their stable logical
     * index, so a paged traversal never skips a record that stayed in the queue. The byte offset kept in
     * the cursor makes each page O(page) while the log layout is unchanged; after a compaction or a
     * truncation the read restarts from the head and skips by index.
     *
     * <p><b>Internal:</b> used by the NGrid replication (snapshot transfer); no compatibility guarantee.
     *
     * @param cursor   the cursor returned by {@link #openIndexCursor()} or a previous read
     * @param maxItems maximum number of items to read
     * @return the items, whether more remain within the cursor bound, and the advanced cursor
     * @throws IOException if reading fails
     */
    public IndexedRangeResult<T> readIndexRange(IndexCursor cursor, int maxItems) throws IOException {
        Objects.requireNonNull(cursor, "cursor");
        lock.lock();
        try {
            long offset = cursor.generation() == layoutGeneration && cursor.offset() >= consumerOffset
                    && cursor.offset() <= producerOffset ? cursor.offset() : consumerOffset;
            long nextIndex = cursor.nextIndex();
            List<T> items = new ArrayList<>();
            boolean hasMore = false;
            while (offset < producerOffset) {
                Optional<NQueueReadResult> result = readAtInternal(offset);
                if (result.isEmpty()) {
                    break;
                }
                long index = result.get().getRecord().meta().getIndex();
                if (index < nextIndex) {
                    offset = result.get().getNextOffset();
                    continue;
                }
                if (index > cursor.toIndex()) {
                    break;
                }
                if (items.size() >= Math.max(1, maxItems)) {
                    hasMore = true;
                    break;
                }
                items.add(safeDeserialize(result.get().getRecord()));
                nextIndex = index + 1L;
                offset = result.get().getNextOffset();
            }
            return new IndexedRangeResult<>(items, hasMore,
                    new IndexCursor(nextIndex, cursor.toIndex(), offset, layoutGeneration));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Position of a paged read by logical index (see {@link #readIndexRange(IndexCursor, int)}).
     *
     * <p><b>Internal:</b> used by the NGrid replication (snapshot transfer); no compatibility guarantee.
     *
     * @param nextIndex  smallest logical index still to read
     * @param toIndex    last logical index included in the traversal
     * @param offset     byte offset where the next read resumes (a hint, validated by {@code generation})
     * @param generation log layout generation the offset belongs to
     */
    public record IndexCursor(long nextIndex, long toIndex, long offset, long generation) {
    }

    /**
     * Result of {@link #readIndexRange(IndexCursor, int)}.
     *
     * <p><b>Internal:</b> used by the NGrid replication (snapshot transfer); no compatibility guarantee.
     *
     * @param items   the items read
     * @param hasMore whether records within the cursor bound remain
     * @param next    the cursor to continue from
     * @param <T>     the element type
     */
    public record IndexedRangeResult<T>(List<T> items, boolean hasMore, IndexCursor next) {
    }

    /**
     * Result of a range read operation.
     *
     * @param items     the items read
     * @param hasMore   whether more items are available after this range
     * @param nextIndex the next index to continue reading from
     * @param <T>       the element type
     */
    public record ReadRangeResult<T>(List<T> items, boolean hasMore, int nextIndex) implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    /**
     * Forces any staged records in the memory buffer to be persisted to the durable
     * log.
     *
     * @throws IOException if persistence fails
     */
    public void flush() throws IOException {
        if (enableMemoryBuffer && stager != null) {
            lock.lock();
            try {
                stager.drainSync();
            } finally {
                lock.unlock();
            }
        }
    }

    /**
     * Forces the durable log and metadata to disk on demand, independent of the
     * per-operation {@link Options#withFsync(boolean)} setting. This enables a
     * group-commit durability policy — run with {@code withFsync(false)} for speed and
     * call {@code sync()} periodically — bounding the crash loss window without paying an
     * fsync on every {@code offer}. Records still staged in memory are not covered; call {@link #flush()}
     * first when {@link Options#withMemoryBuffer(boolean)} is on.
     *
     * @throws ClosedChannelException if the queue is closed; nothing was synced
     * @throws IOException            if forcing the files fails
     */
    public void sync() throws IOException {
        lock.lock();
        try {
            settlePendingStateLocked();
            syncDataLocked();
            if (directoryDirty)
                syncDirectoryLocked();
            // Still under the queue lock: a compaction in between would have its new offsets made durable
            // here before the file swap they belong to.
            metaWriteLock.lock();
            try {
                ioProbe.before(QueueIoProbe.Step.META_SYNC);
                metaFile.sync();
                ioProbe.after(QueueIoProbe.Step.META_SYNC);
            } finally {
                metaWriteLock.unlock();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Forces an immediate, on-demand expiration pass, discarding the contiguous
     * prefix of records whose age (since {@code offer}) exceeds the configured
     * {@link Options#withExpireAfterWrite(Duration) expireAfterWrite} duration.
     * <p>
     * Returns {@code 0} when expiration is disabled. Discarding only advances the
     * consumption cursor; the physical disk space is reclaimed later by the regular
     * compaction. Expiration applies solely to the durable log segment — in-memory
     * staged records and direct hand-offs are not affected.
     *
     * @return the number of records discarded by this call
     * @throws IOException if persisting the advanced cursor state fails
     */
    public long flushExpired() throws IOException {
        lock.lock();
        try {
            return skipExpiredRecordsLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Shuts down the queue gracefully, flushing staged records and closing all
     * resources. Elements offered meanwhile go straight to disk, or are refused once the files are closed;
     * a confirmed element is never left behind. It waits for a running compaction even if
     * the thread is interrupted; the interrupt status is kept. Closing a closed queue does nothing.
     *
     * @throws IOException if the underlying files cannot be closed cleanly, or if elements confirmed in memory
     *                     could not be written and are lost; the queue is closed in any case
     */
    public void close() throws IOException {
        closeLock.lock();
        try {
            if (!closed)
                closeOnce();
        } finally {
            closeLock.unlock();
        }
    }

    private void closeOnce() throws IOException {
        maintenanceExecutor.shutdownNow();
        statsUtils.shutdown();
        lock.lock();
        try {
            shutdownRequested = true;
            if (enableMemoryBuffer) {
                stager.beginClose();
                drainBeforeCloseLocked();
            }
            settleBeforeCloseLocked();
            try {
                compactionEngine.scheduleShutdownCompaction(consumerOffset);
            } catch (Throwable t) {
                sideFailure("Could not start the shutdown compaction", t);
            }
        } finally {
            lock.unlock();
        }
        compactionEngine.shutdown(10);
        if (enableMemoryBuffer) {
            stager.shutdown();
        }
        lock.lock();
        try {
            Throwable drainFailure = enableMemoryBuffer ? drainBeforeCloseLocked() : null;
            settleBeforeCloseLocked();
            closed = true;
            try {
                dataFile.close();
            } finally {
                metaFile.close();
            }
            if (drainFailure != null) {
                throw new IOException(stager.size() + " elements confirmed in memory could not be written to "
                        + dataPath.getParent() + " and are lost", drainFailure);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the failure that left elements in memory, or {@code null} if none was left. An {@link Error} is
     * returned as well: thrown from here, it would leave the files open with nobody to close them. The caller
     * reports it once they are closed.
     */
    private Throwable drainBeforeCloseLocked() {
        try {
            stager.drainSync();
            return null;
        } catch (Throwable t) {
            return t;
        }
    }

    private void settleBeforeCloseLocked() {
        if (!metaFile.isOpen())
            return;
        try {
            settlePendingStateLocked();
        } catch (Throwable t) {
            LOGGER.log(Level.WARNING, "Could not rewrite the metadata of " + dataPath.getParent()
                    + " before closing; the operation that failed may show up as completed after reopening", t);
        }
    }

    /**
     * Truncates all queue data and reopens with a clean state.
     * <p>
     * This is a destructive operation: all records, metadata, and consumer
     * progress are permanently lost. The queue is left open and ready for
     * new enqueues with indices starting from 1.
     * <p>
     * The queue <b>must</b> be closed (via {@link #close()}) before calling
     * this method. Intended for snapshot-install scenarios where the entire
     * queue content is replaced atomically.
     *
     * @throws IOException           if the files cannot be deleted or recreated
     * @throws IllegalStateException if the queue has not been closed first
     */
    public void truncateAndReopen() throws IOException {
        if (!closed) {
            throw new IllegalStateException("Queue must be closed before truncateAndReopen");
        }

        // Delete existing data files
        Files.deleteIfExists(dataPath);
        Files.deleteIfExists(metaPath);
        Files.deleteIfExists(tempDataPath);

        // Reopen with fresh I/O handles
        this.dataFile = QueueFile.open(dataPath, QueueFile.READ_WRITE);
        this.metaFile = openMetaFile(metaPath, options);

        // Reset all cursors to zero
        this.layoutGeneration++;
        this.consumerOffset = 0;
        this.producerOffset = 0;
        this.recordCount = 0;
        this.lastIndex = 0;
        this.removalsUntilNextSearch = 0;
        this.lastDelivered = null;
        this.globalSequence.set(0);
        this.approximateSize.set(0);
        this.lastDeliveredIndex = -1;
        this.outOfOrderCount = 0;
        this.handoffItem = null;
        this.closed = false;
        this.shutdownRequested = false;
        this.metaDirty = true;
        this.tailDirty = false;
        this.directoryDirty = false;

        // Reinitialize MemoryStager (fresh buffer, no stale entries)
        if (enableMemoryBuffer) {
            this.stager = new MemoryStager<>(options, lock,
                    batch -> offerBatchLocked(batch, options.withFsync),
                    () -> this.compactionEngine != null
                            && this.compactionEngine.getState() == CompactionState.RUNNING);
        }

        // Reinitialize CompactionEngine (fresh state, no pending compaction)
        this.compactionEngine = new CompactionEngine(
                options, dataPath, tempDataPath, lock, ioProbe,
                () -> clock.getAsLong(),
                this::currentState,
                this::oldestRecordTimestampLocked,
                new CompactionSwapHandler(),
                compactionRunning -> {
                    if (this.stager != null) {
                        this.stager.onCompactionFinished(compactionRunning);
                    }
                });

        // Persist the empty state so recovery doesn't see stale metadata
        lock.lock();
        try {
            settlePendingStateLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads, without advancing the consumption cursor, the record stored at the
     * provided durable offset.
     *
     * @param offset durable position to inspect
     * @return the element at the offset or empty if no complete record is present
     * @throws IOException if reading from storage fails
     */
    public Optional<T> readAt(long offset) throws IOException {
        lock.lock();
        try {
            return readAtInternal(offset).map(res -> safeDeserialize(res.getRecord()));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads, without advancing the consumption cursor, the record stored at the
     * provided durable offset with structured metadata.
     *
     * @param offset durable position to inspect
     * @return a structured result with the record and the next offset, or empty
     * @throws IOException if reading from storage fails
     */
    public Optional<NQueueReadResult> readRecordAt(long offset) throws IOException {
        lock.lock();
        try {
            return readAtInternal(offset);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads, without advancing the consumption cursor, the record with the specific
     * logical index.
     *
     * @param index logical index to find
     * @return a structured result with the record and the next offset, or empty
     * @throws IOException if reading from storage fails
     */
    public Optional<NQueueReadResult> readRecordAtIndex(long index) throws IOException {
        lock.lock();
        try {
            long offset = 0;
            while (offset < producerOffset) {
                NQueueRecordMetaData meta = recordReader.readHeader(dataFile, offset, producerOffset);
                if (meta == null)
                    throw new EOFException("Incomplete record at offset " + offset);
                if (meta.getIndex() == index)
                    return readAtInternal(offset);
                if (meta.getIndex() > index)
                    return Optional.empty();
                offset += meta.totalHeaderSize() + (long) meta.getPayloadLen();
            }
            return Optional.empty();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns, without advancing the consumption cursor, the raw representation of
     * the head record.
     *
     * @return the next record or empty if the queue is logically empty
     * @throws IOException if reading from storage fails
     */
    public Optional<NQueueRecord> peekRecord() throws IOException {
        lock.lock();
        try {
            skipExpiredRecordsLocked();
            if (recordCount == 0)
                return Optional.empty();
            return readAtInternal(consumerOffset).map(NQueueReadResult::getRecord);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Non-blocking variant of {@link #poll()} that returns the consumed head as a raw
     * {@link NQueueRecord} (metadata + payload) instead of the deserialized element, or empty when the
     * queue is logically empty. Crucially, the returned record is exactly the record the cursor was
     * advanced past — including the effect of any opportunistic head expiration
     * ({@link Options#withExpireAfterWrite(Duration)}) that ran first. A consumer that must reconcile
     * "what was peeked" with "what was removed" (e.g. a replay-log apply loop) MUST drive consumption
     * through this method rather than a {@code readRange(0,N)} peek followed by a blind {@code poll()}
     * count: under an active TTL the two views of the head can diverge (a poll can silently discard an
     * expired head and consume the next record), dropping an entry from an otherwise contiguous log.
     *
     * @return the consumed head record, or empty if no element was available
     * @throws IOException if reading or persisting consumption progress fails; the record was not
     *                     consumed and the next call returns the same one
     */
    public Optional<NQueueRecord> pollRecord() throws IOException {
        lock.lock();
        try {
            if (recordCount == 0 && handoffItem == null && enableMemoryBuffer) {
                stager.drainSync();
            }

            skipExpiredRecordsLocked();

            return takeHeadLocked();
        } finally {
            notifyMetric(NQueueMetrics.POLL_EVENT);
            lock.unlock();
        }
    }

    /**
     * Repeats here a poll that delivered {@code delivered} from another copy of this queue: removes the head,
     * expired or not, and the expired records that the other copy had discarded before it.
     *
     * <p>Discarding is not replicated, so this copy still holds what the other one discarded. An expired record
     * in front of {@code delivered} is safe to drop: both copies hold the same records in the same order, and a
     * poll only delivers a record once everything before it is gone. Expiration alone proves nothing, because
     * this copy may be late or have its clock ahead, and the record may still be deliverable there. Hence:
     * <ul>
     * <li>nothing is discarded unless {@code delivered} is found, by its serialized content. The first record
     * with that content is taken: if there are equal ones, too much is kept rather than too little;</li>
     * <li>a record that did not expire here is never discarded, whatever is behind it. If there is one before
     * {@code delivered}, both are kept until they expire, and only the expired ones before them are dropped;</li>
     * <li>nothing is discarded when {@code delivered} repeats the previous call. Two consumers polling at the same
     * time could deliver one element twice, and the other copy then removed two records in a row, whatever the
     * second one was. The repetition has no record of its own to be found here, only an equal one that may
     * still be delivered;</li>
     * <li>otherwise exactly the head is removed. That includes content whose serialization is not the same in
     * both copies, for which expired records accumulate until a later poll finds its own.</li>
     * </ul>
     * Everything is removed by a single write of the metadata, so a call that fails removed nothing and can be
     * repeated.
     *
     * <p><b>Internal:</b> used by the NGrid replication; no compatibility guarantee.
     *
     * @param delivered the element the other copy delivered, or {@code null} to remove exactly the head
     * @return {@code false} if the queue is empty
     * @throws IOException as in {@link #pollRecord()}
     */
    public boolean removeDelivered(T delivered) throws IOException {
        byte[] content = delivered == null || options.expireAfterWriteNanos <= 0 ? null : toBytes(delivered);
        lock.lock();
        try {
            if (recordCount == 0 && handoffItem == null && enableMemoryBuffer) {
                stager.drainSync();
            }
            boolean repeated = content != null && Arrays.equals(content, lastDelivered);
            boolean removed = content != null && !repeated && handoffItem == null
                    && discardExpiredBeforeLocked(content) || takeHeadLocked().isPresent();
            lastDelivered = content;
            return removed;
        } finally {
            notifyMetric(NQueueMetrics.POLL_EVENT);
            lock.unlock();
        }
    }

    /** Takes the element handed off, or else the head record; empty if there is none. */
    private Optional<NQueueRecord> takeHeadLocked() throws IOException {
        if (handoffItem != null) {
            long idx = handoffItem.index();
            recordDeliveryIndex(idx);
            byte[] payload = toBytes(handoffItem.item());
            NQueueRecord rec = new NQueueRecord(
                    new NQueueRecordMetaData(idx, clock.getAsLong(), null,
                            NQueueHeaders.empty(), payload.length,
                            handoffItem.item().getClass().getCanonicalName()),
                    payload);
            handoffItem = null;
            return Optional.of(rec);
        }

        if (recordCount == 0)
            return Optional.empty();

        return consumeNextRecordLocked();
    }

    // ── Internal Write Path ──────────────────────────────────────────────────

    /** Serializes before anything of the write path is touched: an element that fails leaves nothing to undo. */
    private long offerDirectLocked(byte[] key, NQueueHeaders headers, T object) throws IOException {
        return offerBatchLocked(List.of(new PendingItem<>(object, key, headers, serializeOffered(object))), true);
    }

    /**
     * Appends a batch of elements directly to durable storage: records first, then the metadata that points
     * past them, and only then the state in memory. An exception means that the whole batch was not
     * enqueued, and the batch may be offered again: it is written over what the failed attempt left.
     * Must be called while the queue lock is held.
     */
    long offerBatchLocked(List<PendingItem<T>> items, boolean fsync) throws IOException {
        if (items.isEmpty())
            return -1;
        settlePendingStateLocked();
        // Still set if the leftovers of an earlier failure could not be cut: this batch may be shorter than them.
        boolean leftovers = tailDirty;
        long firstStart = producerOffset, newLastIndex = globalSequence.get();
        tailDirty = true;
        recordAppender.begin(dataFile, firstStart);
        for (PendingItem<T> pending : items) {
            byte[] payload = pending.payload();
            newLastIndex++;

            NQueueRecordMetaData meta = new NQueueRecordMetaData(
                    newLastIndex,
                    clock.getAsLong(),
                    pending.key(),
                    pending.headers(),
                    payload.length,
                    pending.item().getClass().getCanonicalName());
            recordAppender.append(meta.toByteBuffer(), payload);
        }
        long newProducerOffset = recordAppender.finish();
        if (fsync && options.withFsync)
            syncDataLocked();
        commitStateLocked(recordCount == 0 ? firstStart : consumerOffset, newProducerOffset,
                recordCount + items.size(), newLastIndex);
        globalSequence.set(newLastIndex);
        tailDirty = leftovers;
        approximateSize.addAndGet(items.size());
        notEmpty.signalAll();
        compactIfNeededLocked();
        notifyMetric(NQueueMetrics.OFFERED_EVENT);
        return firstStart;
    }

    // ── Internal Read Path ───────────────────────────────────────────────────

    private Optional<NQueueReadResult> readAtInternal(long offset) throws IOException {
        return Optional.ofNullable(recordReader.readRecord(dataFile, offset, producerOffset));
    }

    /** Timestamp of the first record still in the log file, consumed or not; empty for an empty log. */
    private OptionalLong oldestRecordTimestampLocked() throws IOException {
        NQueueRecordMetaData oldest = recordReader.readHeader(dataFile, 0L, producerOffset);
        return oldest == null ? OptionalLong.empty() : OptionalLong.of(oldest.getTimestamp());
    }

    private void syncDataLocked() throws IOException {
        ioProbe.before(QueueIoProbe.Step.DATA_SYNC);
        dataFile.sync();
        ioProbe.after(QueueIoProbe.Step.DATA_SYNC);
    }

    /**
     * Consumes the head record. The advanced cursor is persisted before it is applied in memory, so an
     * {@link IOException} means that nothing was consumed and the next call returns the same record.
     */
    private Optional<NQueueRecord> consumeNextRecordLocked() throws IOException {
        settlePendingStateLocked();
        Optional<NQueueReadResult> head = readAtInternal(consumerOffset);
        if (head.isEmpty())
            return Optional.empty();
        NQueueRecord record = head.get().getRecord();
        long remaining = recordCount - 1;
        commitStateLocked(remaining == 0 ? producerOffset : head.get().getNextOffset(), producerOffset, remaining,
                lastIndex);
        recordDeliveryIndex(record.meta().getIndex());
        approximateSize.decrementAndGet();
        compactIfNeededLocked();
        return Optional.of(record);
    }

    /**
     * Discards the contiguous prefix of expired records at the head of the queue,
     * advancing the consumption cursor without delivering them.
     * <p>
     * Must be invoked while holding {@link #lock}. Each candidate is inspected
     * reading only its header (no payload deserialization). Because writes are FIFO
     * and the record timestamp is monotonic, expired records always form a
     * contiguous prefix, so the scan stops at the first non-expired record. State is
     * persisted once at the end and compaction is offered a single chance to reclaim
     * disk space.
     *
     * @return the number of records discarded
     * @throws IOException if persisting the advanced cursor state fails
     */
    private long skipExpiredRecordsLocked() throws IOException {
        if (options.expireAfterWriteNanos <= 0)
            return 0L;

        long expireMillis = TimeUnit.NANOSECONDS.toMillis(options.expireAfterWriteNanos);
        long now = clock.getAsLong();
        long discarded = 0, cursor = consumerOffset;

        while (discarded < recordCount) {
            NQueueRecordMetaData meta;
            try {
                meta = recordReader.readHeader(dataFile, cursor, producerOffset);
            } catch (IOException e) {
                // Tolerant scan: stop on a truncated/corrupt head and let the normal
                // read/recovery path handle it (mirrors findTimeBasedCutoff).
                break;
            }
            if (meta == null)
                break;
            if (now - meta.getTimestamp() <= expireMillis)
                break; // head still valid; expired prefix exhausted

            cursor += meta.totalHeaderSize() + (long) meta.getPayloadLen();
            discarded++;
        }

        if (discarded > 0) {
            removePrefixLocked(discarded, discarded, cursor);
        }
        return discarded;
    }

    /**
     * Looks for {@code delivered} behind an expired head and drops the expired records before it, and itself if
     * only expired ones are before it; see {@link #removeDelivered}.
     *
     * @return {@code false} if nothing was removed: the head is not expired, or already is {@code delivered}, or
     *         {@code delivered} was not found
     * @throws IOException if reading or writing fails; nothing was removed
     */
    private boolean discardExpiredBeforeLocked(byte[] delivered) throws IOException {
        if (removalsUntilNextSearch > 0) {
            removalsUntilNextSearch--;
            return false;
        }
        long expireMillis = TimeUnit.NANOSECONDS.toMillis(options.expireAfterWriteNanos);
        long now = clock.getAsLong();
        long scanned = 0, expired = 0, cursor = consumerOffset, expiredEnd = consumerOffset;

        while (scanned < recordCount && scanned - expired < MAX_UNEXPIRED_SEARCHED) {
            NQueueReadResult next;
            try {
                next = recordReader.readRecord(dataFile, cursor, producerOffset);
            } catch (RecordReader.CorruptRecordException e) {
                break; // it only matters when it gets to the head
            }
            if (next == null)
                break;
            NQueueRecordMetaData meta = next.getRecord().meta();
            if (Arrays.equals(next.getRecord().payload(), delivered)) {
                if (expired == 0)
                    return false;
                if (scanned == expired) {
                    removePrefixLocked(expired + 1, expired, next.getNextOffset());
                    recordDeliveryIndex(meta.getIndex());
                } else {
                    removePrefixLocked(expired, expired, expiredEnd);
                }
                return true;
            }
            cursor = next.getNextOffset();
            if (scanned == expired && now - meta.getTimestamp() > expireMillis) {
                expired++;
                expiredEnd = cursor;
            } else if (expired == 0) {
                return false;
            }
            scanned++;
        }
        // Content that never matches must not make every removal read all that accumulated because of it.
        removalsUntilNextSearch = scanned / READS_PER_REMOVAL;
        return false;
    }

    /** Removes the first {@code count} records, which end at {@code end}. Nothing changes if it throws. */
    private void removePrefixLocked(long count, long expired, long end) throws IOException {
        settlePendingStateLocked();
        long remaining = recordCount - count;
        commitStateLocked(remaining == 0 ? producerOffset : end, producerOffset, remaining, lastIndex);
        approximateSize.addAndGet(-count);
        for (long i = 0; i < expired; i++)
            notifyMetric(NQueueMetrics.EXPIRED_EVENT);
        compactIfNeededLocked();
    }

    /** Starts a compaction if one is due. Runs after the operation took effect; see {@link #sideFailure}. */
    private void compactIfNeededLocked() {
        try {
            compactionEngine.maybeCompact(consumerOffset, producerOffset, recordCount, shutdownRequested);
        } catch (Throwable t) {
            sideFailure("Could not start the compaction", t);
        }
    }

    /** Counts an event and calls the listeners of {@link #getStats()}; see {@link #sideFailure}. */
    private void notifyMetric(String event) {
        try {
            statsUtils.notifyHitCounter(event);
        } catch (Throwable t) {
            sideFailure("Could not record the metric " + event, t);
        }
    }

    /**
     * Logs a failure in what follows an operation that already took effect, instead of throwing it. To the
     * caller, an exception means that the operation did not happen: the memory buffer would write the batch
     * again, a producer would repeat its element, and a polled element would never be delivered. That holds
     * for an {@link Error} as well, and the likely one here, failing to create the compaction thread, leaves
     * the queue intact; if the process is really out of memory, the next allocation says so. The log is
     * limited to one entry per minute because a broken listener fails at every operation.
     */
    private void sideFailure(String what, Throwable failure) {
        try {
            long now = System.nanoTime();
            if (lastSideFailureLogNanos != 0 && now - lastSideFailureLogNanos < SIDE_FAILURE_LOG_INTERVAL_NANOS) {
                unloggedSideFailures++;
                return;
            }
            LOGGER.log(Level.WARNING, what + " of the queue " + dataPath.getParent() + "; the operation itself was"
                    + " completed (" + unloggedSideFailures + " similar failures not logged)", failure);
            lastSideFailureLogNanos = now;
            unloggedSideFailures = 0;
        } catch (Throwable ignored) {
            // Not even the log works; the operation is still completed.
        }
    }

    /**
     * Persists a new state and, only if that succeeded, applies it in memory. After an {@link IOException}
     * the state in memory is the one from before the call.
     */
    private void commitStateLocked(long newConsumerOffset, long newProducerOffset, long newRecordCount,
            long newLastIndex) throws IOException {
        writeMetaLocked(newConsumerOffset, newProducerOffset, newRecordCount, newLastIndex);
        consumerOffset = newConsumerOffset;
        producerOffset = newProducerOffset;
        recordCount = newRecordCount;
        lastIndex = newLastIndex;
    }

    /**
     * Brings the disk back in line with the state in memory after a failure. Runs before every operation
     * that writes: a metadata write that failed may have reached the disk, and appending over the records it
     * points to, or crashing later, would make the queue reopen in a state it never had. A directory sync
     * that failed after a file swap is redone here too, before the metadata.
     *
     * @throws IOException if the directory or the metadata still cannot be written; nothing changed in memory
     */
    private void settlePendingStateLocked() throws IOException {
        if (metaDirty)
            writeMetaLocked(consumerOffset, producerOffset, recordCount, lastIndex);
        if (tailDirty) {
            try {
                ioProbe.before(QueueIoProbe.Step.DATA_TRUNCATE);
                dataFile.truncate(producerOffset);
                ioProbe.after(QueueIoProbe.Step.DATA_TRUNCATE);
                tailDirty = false;
            } catch (IOException ignored) {
                // Nothing reads past producerOffset. Cutting it only keeps a rebuild from the log from
                // finding records whose offer failed; the next operation tries again.
            }
        }
    }

    /**
     * The only place that writes {@code queue.meta} while the queue is open. With fsync on, a pending
     * directory sync comes first, and the metadata is not written if it fails.
     */
    private void writeMetaLocked(long newConsumerOffset, long newProducerOffset, long newRecordCount,
            long newLastIndex) throws IOException {
        metaWriteLock.lock();
        try {
            metaDirty = true;
            if (directoryDirty && options.withFsync)
                syncDirectoryLocked();
            ioProbe.before(QueueIoProbe.Step.META_WRITE);
            NQueueQueueMeta.update(metaFile, newConsumerOffset, newProducerOffset, newRecordCount, newLastIndex);
            ioProbe.after(QueueIoProbe.Step.META_WRITE);
            metaDirty = false;
        } finally {
            metaWriteLock.unlock();
        }
    }

    private void syncDirectoryLocked() throws IOException {
        if (directorySyncSupported)
            syncDirectory(dataPath.getParent(), ioProbe);
        directoryDirty = false;
    }

    // ── Recovery ─────────────────────────────────────────────────────────────

    private static QueueState loadOrRebuildState(QueueFile dataFile, Path metaPath, Options options,
            QueueIoProbe ioProbe, boolean directorySyncSupported) throws IOException {
        if (options.resetOnRestart) {
            QueueState s = rebuildStateFromLog(dataFile, ioProbe);
            replaceMeta(metaPath, s, ioProbe, directorySyncSupported);
            return s;
        }
        long previousLastIndex = -1;
        if (Files.exists(metaPath)) {
            try {
                NQueueQueueMeta meta = NQueueQueueMeta.read(metaPath);
                QueueState s = new QueueState(meta.getConsumerOffset(), meta.getProducerOffset(), meta.getRecordCount(),
                        meta.getLastIndex());
                boolean plausible = s.consumerOffset >= 0 && s.producerOffset >= s.consumerOffset;
                if (plausible && dataFile.length() >= s.producerOffset)
                    return s;
                if (plausible && s.recordCount >= 0 && s.lastIndex >= s.recordCount - 1)
                    previousLastIndex = s.lastIndex;
            } catch (IOException ignored) {
            }
        }
        QueueState s = rebuildStateFromLog(dataFile, ioProbe);
        if (s.recordCount == 0 && previousLastIndex > s.lastIndex) {
            // An empty log does not say where the numbering stopped: a compaction of an empty queue that
            // crashed before writing its metadata would make the indexes start over. Only an empty one: with
            // records in the log, going on from a higher number would leave a gap, and whoever reads by exact
            // index stops there. The price is that a log that came back shorter than its metadata, after a
            // power loss without fsync, gives again the numbers of the records it lost.
            s = new QueueState(s.consumerOffset, s.producerOffset, 0, previousLastIndex);
        }
        replaceMeta(metaPath, s, ioProbe, directorySyncSupported);
        return s;
    }

    /**
     * Replaces {@code queue.meta} with rebuilt metadata, already durable on return like the log it was rebuilt
     * from, whatever the fsync option: the queue goes on writing to the new file in place.
     */
    private static void replaceMeta(Path metaPath, QueueState s, QueueIoProbe ioProbe, boolean directorySyncSupported)
            throws IOException {
        NQueueQueueMeta.write(metaPath, s.consumerOffset, s.producerOffset, s.recordCount, s.lastIndex);
        if (directorySyncSupported)
            syncDirectory(metaPath.getParent(), ioProbe);
    }

    /**
     * Rebuilds the state by scanning the log, cutting it at the first bytes that do not form a complete
     * record. A read that fails for any other reason aborts the scan and leaves the log untouched: cutting
     * there would destroy records that may be readable on the next attempt.
     */
    private static QueueState rebuildStateFromLog(QueueFile dataFile, QueueIoProbe ioProbe) throws IOException {
        RecordReader reader = new RecordReader(ioProbe);
        long offset = 0, count = 0, lastIdx = -1, size = dataFile.length();
        while (offset < size) {
            NQueueRecordMetaData meta;
            try {
                meta = reader.readHeader(dataFile, offset, size);
            } catch (RecordReader.CorruptRecordException | EOFException | RuntimeException e) {
                meta = null;
            }
            long end = meta == null ? Long.MAX_VALUE : offset + meta.totalHeaderSize() + meta.getPayloadLen();
            if (end > size) {
                dataFile.truncate(offset);
                size = offset;
                break;
            }
            offset = end;
            count++;
            lastIdx = meta.getIndex();
        }
        dataFile.sync();
        return new QueueState(count > 0 ? 0 : size, size, count, lastIdx);
    }

    /**
     * Counts the complete records contained in {@code [start, end)} of the given file by scanning record
     * headers only. Used to recompute {@code recordCount} after a compaction that may have physically
     * discarded records from the head (TIME_BASED retention), where cursor-delta arithmetic cannot tell how
     * many records survived. A torn/partial trailing record stops the scan.
     */
    private long countRecordsInRange(QueueFile file, long start, long end) throws IOException {
        long offset = start, count = 0;
        while (offset < end) {
            NQueueRecordMetaData meta = recordReader.readHeader(file, offset, end);
            if (meta == null)
                break;
            offset += meta.totalHeaderSize() + (long) meta.getPayloadLen();
            if (offset > end)
                break;
            count++;
        }
        return count;
    }

    // ── Serialization Helpers ─────────────────────────────────────────────────

    /**
     * Serializes an element being offered. Whatever unchecked exception it throws, as a collection changed by
     * another thread does, reaches the producer as the {@link IOException} that {@code offer} declares.
     */
    private byte[] serializeOffered(T object) throws IOException {
        try {
            return toBytes(object);
        } catch (RuntimeException e) {
            throw new SerializationFailedException("Could not serialize an element of class "
                    + object.getClass().getName() + " offered to queue " + dataPath.getParent().getFileName(), e);
        }
    }

    /**
     * An {@link ObjectStreamException}, like {@link java.io.NotSerializableException}, and not a plain
     * {@link IOException}: whoever retries storage failures can tell that this one comes from the element.
     */
    private static final class SerializationFailedException extends ObjectStreamException {
        private static final long serialVersionUID = 1L;

        private SerializationFailedException(String message, RuntimeException cause) {
            super(message, cause);
        }
    }

    private byte[] toBytes(T obj) throws IOException {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(new BufferedOutputStream(bos))) {
            oos.writeObject(obj);
            oos.flush();
            return bos.toByteArray();
        }
    }

    @SuppressWarnings("unchecked")
    private T safeDeserialize(NQueueRecord record) {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(record.payload());
                ObjectInputStream ois = new ObjectInputStream(bis)) {
            return (T) ois.readObject();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ── Order Detection ───────────────────────────────────────────────────────

    private void recordDeliveryIndex(long seq) {
        if (!orderDetectionEnabled)
            return;
        if (lastDeliveredIndex != -1 && seq <= lastDeliveredIndex) {
            if (seq != 0) {
                outOfOrderCount++;
                notifyMetric(NQueueMetrics.OUT_OF_ORDER);
            }
        }
        lastDeliveredIndex = seq;
    }

    /**
     * For debugging/diagnostics only. Returns the last delivered sequence index.
     */
    public long getLastDeliveredIndex() {
        lock.lock();
        try {
            return lastDeliveredIndex;
        } finally {
            lock.unlock();
        }
    }

    /**
     * For debugging/diagnostics only. Returns how many out-of-order events were
     * recorded during this queue instance lifetime.
     */
    public long getOutOfOrderCount() {
        lock.lock();
        try {
            return outOfOrderCount;
        } finally {
            lock.unlock();
        }
    }

    // ── State Snapshot ────────────────────────────────────────────────────────

    private QueueState currentState() {
        return new QueueState(consumerOffset, producerOffset, recordCount, lastIndex);
    }

    // ── Testability Accessors (package-private) ───────────────────────────────

    /**
     * For testing only. Returns the in-memory staging buffer used by
     * {@link MemoryStager},
     * or null when the memory buffer is disabled.
     */
    java.util.concurrent.BlockingQueue<PendingItem<T>> testGetMemoryBuffer() {
        return stager != null ? stager.memoryBuffer : null;
    }

    /**
     * For testing only. Returns the memory-buffer-mode expiry timestamp
     * from {@link MemoryStager}.
     */
    java.util.concurrent.atomic.AtomicLong testGetMemoryBufferModeUntil() {
        return stager != null ? stager.memoryBufferModeUntil : null;
    }

    /**
     * For testing only. Installs the hook called around every disk step; {@code null} removes it.
     */
    void testSetIoHook(QueueIoProbe.Hook hook) {
        ioProbe.install(hook);
    }

    /**
     * For testing only. Replaces the clock of timestamps, expiration and retention.
     */
    void testSetClock(LongSupplier newClock) {
        clock = newClock;
    }

    /**
     * For testing only. Tells whether close() gave up waiting for the running compaction.
     */
    boolean testIsCompactionCancelled() {
        return compactionEngine.cancelled;
    }

    /**
     * For testing only. Returns the current compaction state from the engine.
     */
    CompactionState testGetCompactionState() {
        return compactionEngine.state;
    }

    /**
     * For testing only. Directly sets compaction state on the engine.
     */
    void testSetCompactionState(CompactionState st) {
        compactionEngine.state = st;
    }

    /**
     * For testing only. Simulates a compaction finishing: sets IDLE state and
     * notifies the stager — reproducing the exact flow of the real finished
     * callback.
     */
    void testNotifyCompactionFinished() {
        compactionEngine.state = CompactionState.IDLE;
        if (stager != null) {
            stager.onCompactionFinished(true);
        }
    }

    /**
     * For testing only. Overrides memory buffer mode expiry on the stager.
     */
    void testActivateMemoryMode(long untilNanos) {
        if (stager != null)
            stager.memoryBufferModeUntil.set(untilNanos);
    }

    /**
     * For testing only. Waits for the stager's drain to complete.
     */
    void testAwaitDrainCompletion() {
        if (stager != null)
            stager.awaitDrainCompletion();
    }

    // ── Shared Inner Types ────────────────────────────────────────────────────

    /**
     * Indicates whether the queue is currently compacting or idle.
     */
    public enum CompactionState {
        IDLE, RUNNING
    }

    /** Element passed straight from a producer to a waiting consumer, without being written. */
    private record HandoffItem<T>(T item, long index) {
    }

    /**
     * Element waiting to be written; it gets its index only then. The payload is what {@code item} was when it
     * was offered. Package-private to be shared with {@link MemoryStager}.
     */
    record PendingItem<T>(T item, byte[] key, NQueueHeaders headers, byte[] payload) {
    }

    /**
     * Immutable snapshot of queue cursors used to coordinate compaction and
     * recovery.
     */
    static class QueueState {
        final long consumerOffset, producerOffset, recordCount, lastIndex;

        QueueState(long co, long po, long rc, long li) {
            this.consumerOffset = co;
            this.producerOffset = po;
            this.recordCount = rc;
            this.lastIndex = li;
        }
    }

    /**
     * Configuration for queue behavior including compaction policy, durability,
     * staging, and coordination timing.
     */
    public static final class Options {
        public enum RetentionPolicy {
            DELETE_ON_CONSUME,
            TIME_BASED
        }

        double compactionWasteThreshold = 0.5;
        long compactionIntervalNanos = TimeUnit.MINUTES.toNanos(5);
        int compactionBufferSize = 128 * 1024;
        boolean withFsync = true, enableMemoryBuffer = false, resetOnRestart = false, allowShortCircuit = true;
        boolean enableOrderDetection = false;
        int memoryBufferSize = 10000;
        long lockTryTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(10),
                revalidationIntervalNanos = TimeUnit.MILLISECONDS.toNanos(100);
        long maintenanceIntervalNanos = TimeUnit.SECONDS.toNanos(5);
        long maxSizeReconciliationIntervalNanos = TimeUnit.MINUTES.toNanos(1);
        RetentionPolicy retentionPolicy = RetentionPolicy.DELETE_ON_CONSUME;
        long retentionTimeNanos = 0;
        long expireAfterWriteNanos = 0; // 0 = desabilitado
        boolean retentionClampToConsumer = false;
        boolean shutdownCompaction = true;

        private Options() {
        }

        /**
         * Returns a fresh options instance with conservative defaults.
         *
         * @return new options instance with default values
         */
        public static Options defaults() {
            return new Options();
        }

        public Options withRetentionPolicy(RetentionPolicy policy) {
            Objects.requireNonNull(policy);
            this.retentionPolicy = policy;
            return this;
        }

        public Options withRetentionTime(Duration retention) {
            Objects.requireNonNull(retention);
            if (retention.isNegative())
                throw new IllegalArgumentException("negative");
            this.retentionTimeNanos = retention.toNanos();
            return this;
        }

        /**
         * Enables write-time expiration: records whose age (since {@code offer})
         * exceeds the given duration are discarded opportunistically on
         * {@code poll}/{@code peek} (and on demand via {@link NQueue#flushExpired()})
         * instead of being delivered.
         * <p>
         * This is orthogonal to {@link RetentionPolicy} and can be combined with any
         * policy. Expiration applies only to the durable log segment; in-memory
         * staged records and direct hand-offs are not subject to it. A {@code zero}
         * duration disables the feature (default).
         *
         * @param d non-negative expiration duration ({@link Duration#ZERO} disables)
         * @return this options instance for chaining
         */
        public Options withExpireAfterWrite(Duration d) {
            Objects.requireNonNull(d);
            if (d.isNegative())
                throw new IllegalArgumentException("negative");
            this.expireAfterWriteNanos = d.toNanos();
            return this;
        }

        /**
         * When {@link RetentionPolicy#TIME_BASED} is active, clamps the temporal
         * compaction cutoff to the current consumer offset so retention reclaims
         * only the already-consumed prefix and <b>never</b> discards records the
         * consumer has not yet read.
         * <p>
         * Without this flag (the default), time-based compaction removes every
         * record older than the retention window regardless of whether it was
         * consumed — silently dropping unread records when the consumer lags. A
         * replay-log consumer (e.g. the ngrid relay-log) requires this guarantee:
         * an over-retention backlog must be surfaced to the consumer (via head age)
         * and resolved by an explicit bootstrap, not by silent truncation.
         * <p>
         * Has no effect under {@link RetentionPolicy#DELETE_ON_CONSUME}, which
         * already anchors the cutoff at the consumer offset. Default {@code false}.
         *
         * @param clamp {@code true} to forbid discarding unconsumed records during time-based compaction
         * @return this options instance for chaining
         */
        public Options withRetentionClampToConsumer(boolean clamp) {
            this.retentionClampToConsumer = clamp;
            return this;
        }

        public Options copy() {
            Options copy = new Options();
            copy.compactionWasteThreshold = this.compactionWasteThreshold;
            copy.compactionIntervalNanos = this.compactionIntervalNanos;
            copy.compactionBufferSize = this.compactionBufferSize;
            copy.withFsync = this.withFsync;
            copy.enableMemoryBuffer = this.enableMemoryBuffer;
            copy.resetOnRestart = this.resetOnRestart;
            copy.allowShortCircuit = this.allowShortCircuit;
            copy.enableOrderDetection = this.enableOrderDetection;
            copy.memoryBufferSize = this.memoryBufferSize;
            copy.lockTryTimeoutNanos = this.lockTryTimeoutNanos;
            copy.revalidationIntervalNanos = this.revalidationIntervalNanos;
            copy.maintenanceIntervalNanos = this.maintenanceIntervalNanos;
            copy.maxSizeReconciliationIntervalNanos = this.maxSizeReconciliationIntervalNanos;
            copy.retentionPolicy = this.retentionPolicy;
            copy.retentionTimeNanos = this.retentionTimeNanos;
            copy.expireAfterWriteNanos = this.expireAfterWriteNanos;
            copy.retentionClampToConsumer = this.retentionClampToConsumer;
            copy.shutdownCompaction = this.shutdownCompaction;
            return copy;
        }

        public Options withCompactionWasteThreshold(double t) {
            if (t < 0.0 || t > 1.0)
                throw new IllegalArgumentException("threshold [0.0, 1.0]");
            this.compactionWasteThreshold = t;
            return this;
        }

        public Options withCompactionInterval(Duration i) {
            Objects.requireNonNull(i);
            if (i.isNegative())
                throw new IllegalArgumentException("negative");
            this.compactionIntervalNanos = i.toNanos();
            return this;
        }

        public Options withCompactionBufferSize(int s) {
            if (s <= 0)
                throw new IllegalArgumentException("positive");
            this.compactionBufferSize = s;
            return this;
        }

        public Options withShortCircuit(boolean allow) {
            this.allowShortCircuit = allow;
            return this;
        }

        public Options withFsync(boolean f) {
            this.withFsync = f;
            return this;
        }

        public Options withMemoryBuffer(boolean e) {
            this.enableMemoryBuffer = e;
            return this;
        }

        public Options withMemoryBufferSize(int s) {
            if (s <= 0)
                throw new IllegalArgumentException("memoryBufferSize deve ser positivo");
            this.memoryBufferSize = s;
            return this;
        }

        public Options withOrderDetection(boolean e) {
            this.enableOrderDetection = e;
            return this;
        }

        public Options withLockTryTimeout(Duration t) {
            Objects.requireNonNull(t);
            if (t.isNegative())
                throw new IllegalArgumentException("negative");
            this.lockTryTimeoutNanos = t.toNanos();
            return this;
        }

        public Options withRevalidationInterval(Duration i) {
            Objects.requireNonNull(i);
            if (i.isNegative())
                throw new IllegalArgumentException("negative");
            this.revalidationIntervalNanos = i.toNanos();
            return this;
        }

        public Options withMaintenanceInterval(Duration i) {
            Objects.requireNonNull(i);
            if (i.isNegative() || i.isZero())
                throw new IllegalArgumentException("positive");
            this.maintenanceIntervalNanos = i.toNanos();
            return this;
        }

        public Options withMaxSizeReconciliationInterval(Duration d) {
            Objects.requireNonNull(d);
            if (d.isNegative())
                throw new IllegalArgumentException("negative");
            this.maxSizeReconciliationIntervalNanos = d.toNanos();
            return this;
        }

        public Options withResetOnRestart(boolean r) {
            this.resetOnRestart = r;
            return this;
        }

        /**
         * Controls the final compaction scheduled by {@link NQueue#close()}. With the
         * default ({@code true}), {@code close()} schedules a shutdown compaction whenever
         * records were consumed and waits up to 10 s for it. With {@code false},
         * {@code close()} does not schedule it: meant for ephemeral queues whose directory
         * is deleted right after closing. A compaction already running when
         * {@code close()} is called is still awaited, with the same bound.
         *
         * @param enabled {@code false} to close without the final compaction
         * @return this options instance for chaining
         */
        public Options withShutdownCompaction(boolean enabled) {
            this.shutdownCompaction = enabled;
            return this;
        }

        /**
         * Produces an immutable snapshot of the current options.
         *
         * @return immutable view of the configured values
         */
        public Snapshot snapshot() {
            return new Snapshot(this);
        }

        /**
         * Immutable view of option values used by internal components.
         */
        public static class Snapshot {
            final double compactionWasteThreshold;
            final long compactionIntervalNanos, lockTryTimeoutNanos, revalidationIntervalNanos,
                    maintenanceIntervalNanos, maxSizeReconciliationIntervalNanos;
            final int compactionBufferSize, memoryBufferSize;
            final boolean enableMemoryBuffer, allowShortCircuit;
            final boolean enableOrderDetection;
            final RetentionPolicy retentionPolicy;
            final long retentionTimeNanos;
            final long expireAfterWriteNanos;
            final boolean retentionClampToConsumer;
            final boolean shutdownCompaction;

            Snapshot(Options o) {
                this.compactionWasteThreshold = o.compactionWasteThreshold;
                this.compactionIntervalNanos = o.compactionIntervalNanos;
                this.compactionBufferSize = o.compactionBufferSize;
                this.enableMemoryBuffer = o.enableMemoryBuffer;
                this.memoryBufferSize = o.memoryBufferSize;
                this.lockTryTimeoutNanos = o.lockTryTimeoutNanos;
                this.revalidationIntervalNanos = o.revalidationIntervalNanos;
                this.maintenanceIntervalNanos = o.maintenanceIntervalNanos;
                this.maxSizeReconciliationIntervalNanos = o.maxSizeReconciliationIntervalNanos;
                this.allowShortCircuit = o.allowShortCircuit;
                this.enableOrderDetection = o.enableOrderDetection;
                this.retentionPolicy = o.retentionPolicy;
                this.retentionTimeNanos = o.retentionTimeNanos;
                this.expireAfterWriteNanos = o.expireAfterWriteNanos;
                this.retentionClampToConsumer = o.retentionClampToConsumer;
                this.shutdownCompaction = o.shutdownCompaction;
            }
        }
    }
}
