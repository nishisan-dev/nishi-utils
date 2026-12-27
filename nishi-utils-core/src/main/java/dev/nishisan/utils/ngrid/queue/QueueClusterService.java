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

package dev.nishisan.utils.ngrid.queue;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.replication.LeaderSyncingException;
import dev.nishisan.utils.ngrid.replication.QuorumUnreachableException;
import dev.nishisan.utils.ngrid.replication.ReplicationHandler;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.replication.ReplicationResult;
import dev.nishisan.utils.ngrid.replication.SnapshotSessionRegistry;
import dev.nishisan.utils.queue.NQueue;
import dev.nishisan.utils.queue.NQueueHeaders;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Coordinates queue operations with the replication manager ensuring that the
 * persistent {@link NQueue} backend stays consistent across cluster members.
 *
 * @param <T> the queue element type
 */
public final class QueueClusterService<T> implements Closeable, ReplicationHandler {
    private static final Logger LOGGER = Logger.getLogger(QueueClusterService.class.getName());

    private final NQueue<T> queue;
    private final String queueName;
    private final String topic; // Per-queue topic
    private final ReplicationManager replicationManager;
    private final ReentrantLock clientLock = new ReentrantLock(true);
    private final ReentrantLock operationLock = new ReentrantLock(true);
    private final Integer replicationFactor;
    private final java.util.concurrent.atomic.AtomicBoolean pendingOffsetSync = new java.util.concurrent.atomic.AtomicBoolean(
            false);
    private final java.util.concurrent.ConcurrentMap<String, CachedReadPosition> readPositionCache =
            new java.util.concurrent.ConcurrentHashMap<>();
    private static final long WARNING_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
    /**
     * When each consumer past the end of the queue was last reported, for as long as that holds back the next
     * report; the oldest comes first. Guarded by {@code operationLock}.
     */
    private final java.util.Map<String, Long> pastEndWarnings = new java.util.LinkedHashMap<>();
    /** Clock of the limit of {@link #pastEndWarnings}; replaced by tests. */
    java.util.function.LongSupplier warningClock = System::nanoTime;
    private long pollsOnEmptyQueue;
    private long lastEmptyQueueWarning;
    private static final int MAX_UNDELIVERED = 1024;
    private static final int LAST_INDEX_ATTEMPTS = 10;
    /**
     * Records whose poll failed while the offset was being written, by consumer. Lives only on the leader. Only
     * whoever has the turn of the consumer writes its entry, except for {@link #forgetUndelivered()}.
     */
    private final java.util.concurrent.ConcurrentMap<String, Undelivered> undelivered =
            new java.util.concurrent.ConcurrentHashMap<>();
    /**
     * Removals replicated by the destructive polls of this node whose outcome is not known yet, by command
     * instance. Each one belongs to the poll that is waiting for it or is the {@link #unresolvedPoll}, and
     * leaves the map with its owner.
     */
    private final java.util.concurrent.ConcurrentMap<QueueReplicationCommand, Removal<T>> removals =
            new java.util.concurrent.ConcurrentHashMap<>();
    /**
     * Taken by everything that moves the offset of a consumer in this node, by its key: a poll, from reading the
     * offset until the new one is written, a {@code seek}, and a {@code peek} that skips discarded records.
     */
    private final ConsumerTurns turns = new ConsumerTurns();
    /**
     * All the destructive polls share one turn, from reading the head until it is known whether the head was
     * removed: another poll reading in between would deliver the same item, and its removal would take the next
     * one. Not a valid consumer key.
     */
    private static final String DESTRUCTIVE_POLLS = "";
    /** The removal whose poll failed without knowing its outcome, or {@code null}. Lives only on the leader. */
    private final java.util.concurrent.atomic.AtomicReference<Removal<T>> unresolvedPoll =
            new java.util.concurrent.atomic.AtomicReference<>();
    private static final long OUTCOME_CHECK_MILLIS = 50;
    /** How long after its first failure a removal may still be on its way to the next attempt or to its end. */
    private static final long FAILING_REMOVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    /** Start of the error of a write that the op-log of the leader did not take. */
    private static final String OP_LOG_REFUSAL = "RELAY_STREAM op-log append failed";
    /** Raised when what this node remembers of its polls is dropped. */
    private final java.util.concurrent.atomic.AtomicInteger forgottenPolls =
            new java.util.concurrent.atomic.AtomicInteger();

    /**
     * Creates a queue cluster service with default options.
     *
     * @param baseDir            the base directory for queue storage
     * @param queueName          the queue name
     * @param replicationManager the replication manager
     */
    public QueueClusterService(Path baseDir, String queueName, ReplicationManager replicationManager) {
        this(baseDir, queueName, replicationManager, NQueue.Options.defaults(), null, null);
    }

    /**
     * Creates a queue cluster service with custom options.
     *
     * @param baseDir            the base directory for queue storage
     * @param queueName          the queue name
     * @param replicationManager the replication manager
     * @param options            the queue options
     */
    public QueueClusterService(Path baseDir, String queueName, ReplicationManager replicationManager,
            NQueue.Options options) {
        this(baseDir, queueName, replicationManager, options, null, null);
    }

    private final OffsetStore offsetStore;
    private final LocalOffsetStore localOffsetStore;
    private final DistributedOffsetStore distributedOffsetStore;

    /**
     * Creates a queue cluster service with full configuration.
     *
     * @param baseDir            the base directory for queue storage
     * @param queueName          the queue name
     * @param replicationManager the replication manager
     * @param options            the queue options
     * @param replicationFactor  the desired replication factor, or {@code null} for
     *                           default; passed as the quorum override, which does not change write
     *                           confirmation in {@code RELAY_STREAM} (asynchronous replication)
     * @param offsetStore        the offset store, or {@code null} for local-only
     */
    public QueueClusterService(Path baseDir, String queueName, ReplicationManager replicationManager,
            NQueue.Options options, Integer replicationFactor, OffsetStore offsetStore) {
        try {
            this.queue = NQueue.open(baseDir, queueName, enforceGridOptions(options));
            this.queueName = queueName;
            this.topic = "queue:" + queueName; // Per-queue topic
            this.localOffsetStore = new LocalOffsetStore(baseDir.resolve(queueName).resolve("offsets.dat"));
            this.distributedOffsetStore = offsetStore instanceof DistributedOffsetStore distributed
                    ? distributed
                    : null;
            this.offsetStore = offsetStore != null ? offsetStore : localOffsetStore;
        } catch (IOException e) {
            throw new IllegalStateException("Failed to open NQueue", e);
        }
        this.replicationManager = Objects.requireNonNull(replicationManager, "replicationManager");
        this.replicationFactor = replicationFactor;
        LOGGER.info(() -> "QueueClusterService created: queueName=" + queueName + ", topic=" + topic);
        this.replicationManager.registerHandler(topic, this);
    }

    /**
     * Offers a value to the queue without key or headers.
     *
     * @param value the value to offer
     */
    public void offer(T value) {
        offer(null, NQueueHeaders.empty(), value);
    }

    /**
     * Offers a value to the queue with a routing key.
     *
     * @param key   optional routing/partitioning key
     * @param value the value to offer
     */
    public void offer(byte[] key, T value) {
        offer(key, NQueueHeaders.empty(), value);
    }

    /**
     * Offers a value to the queue with a routing key and custom headers,
     * replicating the operation across the cluster.
     *
     * @param key     optional routing/partitioning key
     * @param headers record headers
     * @param value   the value to offer
     */
    public void offer(byte[] key, NQueueHeaders headers, T value) {
        Objects.requireNonNull(value, "value");
        Objects.requireNonNull(headers, "headers");
        ensureLeaderReady();
        CompletableFuture<ReplicationResult> future;
        clientLock.lock();
        try {
            QueueReplicationCommand command = QueueReplicationCommand.offer(key, headers, value);
            future = replicationManager.replicate(topic, command, replicationFactor);
        } finally {
            clientLock.unlock();
        }
        waitForReplication(future);
    }

    public Optional<T> poll() {
        return poll((QueueConsumerCursor) null, null);
    }

    public Optional<T> poll(NodeId consumerId) {
        Objects.requireNonNull(consumerId, "consumerId");
        return poll(QueueConsumerCursor.legacy(consumerId), null);
    }

    public Optional<T> poll(NodeId consumerId, Long hintOffset) {
        Objects.requireNonNull(consumerId, "consumerId");
        return poll(QueueConsumerCursor.legacy(consumerId), hintOffset);
    }

    public Optional<T> poll(QueueConsumerCursor cursor) {
        return poll(cursor, null);
    }

    public Optional<T> poll(QueueConsumerCursor cursor, Long hintOffset) {
        return pollRecord(cursor, hintOffset).map(QueueRecord::value);
    }

    private Optional<QueueRecord<T>> pollRecord(QueueConsumerCursor cursor, Long hintOffset) {
        ensureLeaderReady();
        LOGGER.fine(() -> String.format("poll: consumer=%s, retentionPolicy=%s, queueName=%s",
                cursor != null ? cursor.offsetStoreKey() : null, queue.getRetentionPolicy(), queueName));
        ensureLogicalCursorSupported(cursor);
        // A DELETE_ON_CONSUME queue ignores the legacy consumer and removes the item, as plain queues do.
        if (cursor == null || queue.getRetentionPolicy() != NQueue.Options.RetentionPolicy.TIME_BASED) {
            return pollDestructive().map(item -> new QueueRecord<>(-1, item));
        }
        return pollCursor(cursor, hintOffset);
    }

    /**
     * Runs an operation with the turn of a consumer, and with no lock.
     *
     * @throws IllegalStateException if the operation timeout ran out before the turn came, or this node stopped
     *                               leading meanwhile
     */
    private <R> R inTurn(String consumerKey, java.util.function.Supplier<R> operation) {
        int forgotten = forgottenPolls.get();
        turns.acquire(consumerKey, replicationManager.operationTimeout().toNanos());
        try {
            ensureNotForgotten(forgotten);
            return operation.get();
        } finally {
            turns.release(consumerKey);
        }
    }

    private void ensureNotForgotten(int forgotten) {
        if (forgotten != forgottenPolls.get()) {
            throw new IllegalStateException("Queue " + queueName + " was closed, replaced or led by another node"
                    + " while this call waited; nothing was read or changed");
        }
    }

    /**
     * Removes the head of the queue, one poll at a time. An interrupt ends neither the wait for the turn nor the
     * wait for the removal: the item is returned and the interrupt status restored. If the poll fails with the
     * removal still under way, the item is kept for the next one, which delivers it once the removal is known to
     * have happened.
     *
     * @throws IllegalStateException if the operation timeout ran out before the turn came, or this node stopped
     *                               leading meanwhile (nothing was removed); or if the removal failed or was not
     *                               confirmed in time
     */
    private Optional<T> pollDestructive() {
        int forgotten = forgottenPolls.get();
        long deadline = System.nanoTime() + replicationManager.operationTimeout().toNanos();
        boolean interrupted = Thread.interrupted();
        try {
            turns.acquire(DESTRUCTIVE_POLLS, deadline - System.nanoTime());
            try {
                while (true) {
                    Optional<T> earlier = takeUnresolved(deadline);
                    // The replication does I/O on this thread, and must not find the status that the wait restored.
                    interrupted |= Thread.interrupted();
                    if (earlier.isPresent()) {
                        return earlier;
                    }
                    Removal<T> removal;
                    clientLock.lock();
                    operationLock.lock();
                    try {
                        ensureNotForgotten(forgotten);
                        Removal<T> failing = unresolvedPoll.get();
                        if (failing != null && !failing.isFailing()) {
                            continue; // its outcome became known since takeUnresolved()
                        }
                        Optional<T> head = queue.peek();
                        if (head.isEmpty()) {
                            return head;
                        }
                        removal = startRemoval(head.get());
                        // The one that was failing is over: either a failed application is never repeated, or the
                        // replication refuses every other write while it repeats one. And it was not applied since
                        // the check above, because that takes operationLock.
                        if (failing != null) {
                            giveUp(failing);
                        }
                    } catch (IOException e) {
                        throw new IllegalStateException("Failed to read from queue", e);
                    } finally {
                        // Both are released before the wait: applying the removal takes operationLock.
                        operationLock.unlock();
                        clientLock.unlock();
                    }
                    return awaitRemoval(removal, forgotten);
                }
            } finally {
                turns.release(DESTRUCTIVE_POLLS);
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Replicates the removal of the head. If it is refused, the exception says so and nothing is left behind. */
    private Removal<T> startRemoval(T head) {
        Removal<T> removal = new Removal<>(QueueReplicationCommand.poll(head), head);
        removals.put(removal.command, removal);
        try {
            removal.replication = replicationManager.replicate(topic, removal.command, replicationFactor);
        } catch (RuntimeException | Error e) {
            removals.remove(removal.command);
            throw e;
        }
        removal.replication.whenComplete((result, error) -> {
            if (error != null && removal.isDefinitive(error)) {
                resolve(removal, false);
            }
        });
        return removal;
    }

    private Optional<T> awaitRemoval(Removal<T> removal, int forgotten) {
        try {
            repeatWhileInterrupted(() -> waitForReplication(removal.replication));
            removals.remove(removal.command);
            return Optional.of(removal.item);
        } catch (RuntimeException e) {
            // Read once: the removal may be applied at any moment, and then the item belongs to this call.
            Boolean removed = removal.outcome.getNow(null);
            if (removed == null) {
                unresolvedPoll.set(removal);
                if (forgotten != forgottenPolls.get()) {
                    giveUp(removal); // another node led meanwhile, or the state was replaced
                }
            } else if (removed) {
                return Optional.of(removal.item);
            }
            throw e;
        }
    }

    /**
     * The item of an earlier poll that failed without knowing whether it had removed it, if it did. Until that
     * is known, no new poll starts another removal, so there is at most one of these. One whose application
     * keeps failing is left where it is: only the attempt to replicate another removal tells whether it is
     * still being repeated.
     *
     * @throws IllegalStateException if it is still not known; nothing was removed by this call
     */
    private Optional<T> takeUnresolved(long deadline) {
        Removal<T> earlier = unresolvedPoll.get();
        if (earlier != null && awaitOutcome(earlier, deadline) && unresolvedPoll.compareAndSet(earlier, null)
                && earlier.outcome.join()) {
            return Optional.of(earlier.item);
        }
        return Optional.empty();
    }

    /**
     * Waits until it is known whether the removal happened. An interrupt does not shorten the wait; its status
     * is restored at the end.
     *
     * @return {@code false} if there is no point in waiting, because its application keeps failing
     */
    private boolean awaitOutcome(Removal<T> removal, long deadline) {
        boolean interrupted = false;
        try {
            while (!removal.outcome.isDone()) {
                if (removal.isFailing()) {
                    return false;
                }
                try {
                    removal.outcome.get(OUTCOME_CHECK_MILLIS, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    if (System.nanoTime() - deadline >= 0) {
                        throw new IllegalStateException("Replication operation timed out", e);
                    }
                } catch (InterruptedException e) {
                    interrupted = true;
                } catch (ExecutionException e) {
                    throw new IllegalStateException(e); // never completed that way
                }
            }
            return true;
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void resolve(Removal<T> removal, boolean removed) {
        removals.remove(removal.command);
        removal.outcome.complete(removed);
    }

    private void giveUp(Removal<T> removal) {
        unresolvedPoll.compareAndSet(removal, null);
        resolve(removal, false);
    }

    /**
     * Reads the next record of a group and advances its offset, one poll of the group at a time. The offset is
     * written with no lock held: the offers of this queue and the other groups go on, even if the write takes
     * until its time runs out.
     *
     * <p>
     * Only a record that cannot be deserialized is skipped. If the offset cannot be confirmed, the poll fails
     * without delivering, and the record is remembered: the offset may have been written, or be written later,
     * and the next poll of the group has to deliver this record, not the following one.
     */
    private Optional<QueueRecord<T>> pollCursor(QueueConsumerCursor cursor, Long hintOffset) {
        String consumerKey = cursor.offsetStoreKey();
        return inTurn(consumerKey, () -> {
            int forgotten = forgottenPolls.get();
            CursorRead read = readNext(consumerKey, hintOffset);
            if (read == null) {
                return Optional.empty();
            }
            dev.nishisan.utils.queue.NQueueRecord record = read.result().getRecord();
            long index = record.meta().getIndex();
            Optional<T> item;
            try {
                item = deserialize(record);
            } catch (IllegalStateException e) {
                LOGGER.log(Level.SEVERE, "Skipping record " + index + " of queue " + queueName
                        + ", which cannot be deserialized", e);
                item = Optional.empty();
            }
            ensureCanRemember(consumerKey);
            try {
                ensureNotForgotten(forgotten); // reading the offset may have taken a while
                // The offset only moves forward, so repeating the write is harmless.
                repeatWhileInterrupted(() -> safeUpdateOffset(consumerKey, index + 1));
            } catch (RuntimeException | Error e) {
                undelivered.put(consumerKey, new Undelivered(index, read.storedOffset()));
                if (forgotten != forgottenPolls.get()) {
                    undelivered.remove(consumerKey); // another node led meanwhile, or the state was replaced
                }
                throw e;
            }
            undelivered.remove(consumerKey);
            cacheReadPosition(consumerKey, index + 1, read.result().getNextOffset(), read.generation());
            return item.map(value -> new QueueRecord<>(index, value));
        });
    }

    /**
     * The next record of a consumer, which is the one that a failed poll left behind, if there is one. Called in
     * the turn of the consumer.
     *
     * @return {@code null} if there is none
     */
    private CursorRead readNext(String consumerKey, Long hintOffset) {
        // Before operationLock: a node that just stopped leading asks the new leader.
        long storedOffset = getCurrentOffset(consumerKey);
        operationLock.lock();
        try {
            long generation = layoutGeneration();
            Optional<dev.nishisan.utils.queue.NQueueReadResult> result = readUndelivered(consumerKey, storedOffset);
            if (result.isEmpty()) {
                result = resolveReadResult(consumerKey, storedOffset, hintOffset, generation);
            }
            return result.map(read -> new CursorRead(read, storedOffset, generation)).orElse(null);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to read from queue", e);
        } finally {
            operationLock.unlock();
        }
    }

    /** What was read when the stored offset of the consumer was {@code storedOffset}. */
    private record CursorRead(dev.nishisan.utils.queue.NQueueReadResult result, long storedOffset, long generation) {
    }

    /** The record a failed poll left undelivered, unless the group was repositioned or retention discarded it. */
    private Optional<dev.nishisan.utils.queue.NQueueReadResult> readUndelivered(String consumerKey, long storedOffset)
            throws IOException {
        Undelivered pending = undelivered.get(consumerKey);
        if (pending == null) {
            return Optional.empty();
        }
        boolean samePosition = storedOffset == pending.storedOffset() || storedOffset == pending.index()
                || storedOffset == pending.index() + 1;
        Optional<dev.nishisan.utils.queue.NQueueReadResult> result = samePosition
                ? queue.readRecordAtIndex(pending.index())
                : Optional.empty();
        if (result.isEmpty()) {
            undelivered.remove(consumerKey, pending);
        }
        return result;
    }

    /** Called before the offset moves: past the limit, dropping an entry later would lose its record. */
    private void ensureCanRemember(String consumerKey) {
        if (undelivered.size() >= MAX_UNDELIVERED && !undelivered.containsKey(consumerKey)) {
            throw new IllegalStateException("Queue " + queueName + " already has " + MAX_UNDELIVERED
                    + " consumers whose offset could not be written; poll refused");
        }
    }

    /**
     * Runs an operation that can be repeated, insisting while the calling thread is interrupted, up to the
     * operation timeout: giving up halfway would leave its outcome unknown. The interrupt status is restored at
     * the end.
     */
    private void repeatWhileInterrupted(Runnable operation) {
        long start = System.nanoTime();
        boolean interrupted = Thread.interrupted();
        try {
            while (true) {
                try {
                    operation.run();
                    return;
                } catch (RuntimeException e) {
                    if (!Thread.interrupted()) {
                        throw e;
                    }
                    interrupted = true;
                    if (System.nanoTime() - start >= replicationManager.operationTimeout().toNanos()) {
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

    /**
     * Forgets what only makes sense while this node leads. Called by the distributed queue when another node
     * becomes the leader: the items left undelivered here are not known there.
     *
     * <p><b>Internal:</b> used by {@code DistributedQueue}; no compatibility guarantee.
     */
    public void onLeadershipLost() {
        forgetUndelivered();
    }

    private void forgetUndelivered() {
        forgottenPolls.incrementAndGet();
        undelivered.clear();
        Removal<T> unresolved = unresolvedPoll.get();
        if (unresolved != null) {
            giveUp(unresolved);
        }
    }

    public Optional<T> peek(QueueConsumerCursor cursor) {
        Objects.requireNonNull(cursor, "cursor");
        ensureTimeBasedRetention();
        ensureLeaderReady();
        String consumerKey = cursor.offsetStoreKey();
        return inTurn(consumerKey, () -> {
            CursorRead read = readNext(consumerKey, null);
            if (read == null) {
                return Optional.empty();
            }
            Optional<T> item = deserialize(read.result().getRecord());
            long index = read.result().getRecord().meta().getIndex();
            if (index > read.storedOffset()) {
                safeUpdateOffset(consumerKey, index); // retention discarded the record the consumer was at
            }
            return item;
        });
    }

    public Optional<T> peek() {
        ensureLeaderReady();
        clientLock.lock();
        operationLock.lock();
        try {
            return queue.peek();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to peek queue", e);
        } finally {
            operationLock.unlock();
            clientLock.unlock();
        }
    }

    public long position(QueueConsumerCursor cursor) {
        Objects.requireNonNull(cursor, "cursor");
        ensureTimeBasedRetention();
        String consumerKey = cursor.offsetStoreKey();
        long stored = getCurrentOffset(consumerKey);
        // The offset may have been written by a poll that failed: its record is still the next one.
        Undelivered pending = undelivered.get(consumerKey);
        return pending != null && stored == pending.index() + 1 ? pending.index() : stored;
    }

    public void seek(QueueConsumerCursor cursor, long offset) {
        Objects.requireNonNull(cursor, "cursor");
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        ensureTimeBasedRetention();
        // In the turn of the consumer: a poll under way has read its record, and would write the offset after it
        // on top of this one.
        inTurn(cursor.offsetStoreKey(), () -> {
            forceOffset(cursor.offsetStoreKey(), offset);
            return null;
        });
    }

    // ... existing waitForReplication ...

    private static class LocalOffsetStore implements OffsetStore {
        private final Path storagePath;
        private final java.util.Map<String, Long> offsets = new java.util.concurrent.ConcurrentHashMap<>();
        /** Consumers with different keys write at the same time, each one the whole file. */
        private final ReentrantLock saveLock = new ReentrantLock();

        LocalOffsetStore(Path storagePath) {
            this.storagePath = storagePath;
            load();
        }

        @Override
        public long getOffset(String consumerKey) {
            return offsets.getOrDefault(consumerKey, 0L);
        }

        @Override
        public void updateOffset(String consumerKey, long offset) {
            offsets.compute(consumerKey, (key, current) -> {
                if (current == null || offset > current) {
                    return offset;
                }
                LOGGER.fine(() -> "Ignored offset regression for " + consumerKey + ": " + offset + " <= " + current);
                return current;
            });
            save(); // Naive persistence on every update
        }

        java.util.Map<String, Long> snapshot() {
            return new java.util.HashMap<>(offsets);
        }

        /**
         * Clears all consumer offsets. Called during snapshot install so that
         * the new NQueue indices align with a fresh offset baseline.
         */
        void reset() {
            offsets.clear();
            save();
        }

        void forceOffset(String consumerKey, long offset) {
            offsets.put(consumerKey, offset);
            save();
        }

        private void load() {
            if (!Files.exists(storagePath))
                return;
            try (java.io.ObjectInputStream ois = new java.io.ObjectInputStream(Files.newInputStream(storagePath))) {
                @SuppressWarnings("unchecked")
                java.util.Map<String, Long> raw = (java.util.Map<String, Long>) ois.readObject();
                offsets.putAll(raw);
            } catch (Exception e) {
                LOGGER.log(Level.WARNING, "Failed to load offsets", e);
            }
        }

        private void save() {
            saveLock.lock();
            try (java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(Files.newOutputStream(storagePath))) {
                oos.writeObject(new java.util.HashMap<>(offsets));
            } catch (IOException e) {
                LOGGER.log(Level.WARNING, "Failed to save offsets", e);
            } finally {
                saveLock.unlock();
            }
        }
    }

    private void safeUpdateOffset(String consumerKey, long offset) {
        if (distributedOffsetStore != null) {
            try {
                // Critical: Update distributed store FIRST.
                // If this fails (replication timeout/partition), we must NOT update local store
                // and we must NOT return the message to the client (throw exception).
                // This ensures that the state remains consistent: if client gets data, offset
                // is committed.
                distributedOffsetStore.updateOffset(consumerKey, offset);
                pendingOffsetSync.set(false);
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Failed to update distributed offset for " + consumerKey, e);
                // Propagate exception to abort the poll
                throw e;
            }
        }
        // Only update local store if distributed update succeeded (or if running in
        // local-only mode)
        localOffsetStore.updateOffset(consumerKey, offset);
    }

    private void forceOffset(String consumerKey, long offset) {
        readPositionCache.remove(consumerKey);
        if (distributedOffsetStore != null) {
            distributedOffsetStore.forceOffset(consumerKey, offset);
            pendingOffsetSync.set(false);
        }
        localOffsetStore.forceOffset(consumerKey, offset);
        // Only now, or a seek that failed would lose the record; and only if the consumer moved past it, because
        // the cluster ignores a position that is not ahead of its own.
        undelivered.computeIfPresent(consumerKey, (key, pending) -> offset > pending.index() ? null : pending);
    }

    public void syncOffsetsIfNeeded() {
        if (distributedOffsetStore == null || !pendingOffsetSync.get()) {
            return;
        }
        boolean failed = false;
        for (java.util.Map.Entry<String, Long> entry : localOffsetStore.snapshot().entrySet()) {
            try {
                distributedOffsetStore.updateOffset(entry.getKey(), entry.getValue());
            } catch (RuntimeException e) {
                failed = true;
                LOGGER.log(Level.WARNING, "Failed to sync offset for " + entry.getKey(), e);
            }
        }
        pendingOffsetSync.set(failed);
    }

    private void waitForReplication(CompletableFuture<?> future) {
        long totalTimeoutMs = Math.max(1L, replicationManager.operationTimeout().toMillis());
        long windowMs = Math.min(1000L, totalTimeoutMs / 3); // Poll every 1s or 1/3 of timeout
        long elapsed = 0L;

        while (elapsed < totalTimeoutMs) {
            try {
                long remaining = Math.min(windowMs, totalTimeoutMs - elapsed);
                future.get(remaining, TimeUnit.MILLISECONDS);
                return; // Success
            } catch (TimeoutException e) {
                elapsed += windowMs;
                if (elapsed >= totalTimeoutMs) {
                    throw new IllegalStateException("Replication operation timed out", e);
                }
                // Give quorum adjustment time to take effect
                final long elapsedCopy = elapsed;
                LOGGER.fine(() -> "Waiting for replication... " + elapsedCopy + "ms elapsed");
            } catch (CompletionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof TimeoutException) {
                    throw new IllegalStateException("Replication operation timed out", cause);
                } else if (cause instanceof QuorumUnreachableException) {
                    throw new IllegalStateException("Quorum unreachable for replication operation", cause);
                } else {
                    throw new IllegalStateException("Replication operation failed", cause != null ? cause : e);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Replication operation interrupted", e);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof TimeoutException) {
                    throw new IllegalStateException("Replication operation timed out", cause);
                } else if (cause instanceof QuorumUnreachableException) {
                    throw new IllegalStateException("Quorum unreachable for replication operation", cause);
                } else {
                    throw new IllegalStateException("Replication operation failed", cause != null ? cause : e);
                }
            }
        }
    }

    /** {@inheritDoc} */
    @Override
    @SuppressWarnings("unchecked")
    public void apply(UUID operationId, Object payload) {
        QueueReplicationCommand command = (QueueReplicationCommand) payload;
        long start = System.nanoTime();
        operationLock.lock();
        try {
            switch (command.type()) {
                case OFFER -> queue.offer(command.key(), command.headers(), (T) command.value());
                case POLL -> {
                    // Never the blocking poll(): waiting here, with operationLock held, would stop every
                    // operation of the queue, including the offer that would end the wait. Nor does expiration
                    // choose the item: the leader did, and dropping whatever expired here could take one that
                    // nobody consumed. In the node that polled, reading the head already discarded the expired
                    // ones, so exactly the head goes; the others drop what the leader had discarded before it.
                    Removal<T> removal = removals.get(command);
                    boolean removed = queue.removeDelivered(removal != null ? null : (T) command.value());
                    if (removal != null) {
                        resolve(removal, removed);
                    }
                    if (!removed) {
                        warnPollOnEmptyQueue();
                    }
                }
            }
        } catch (IOException e) {
            IllegalStateException failure = new IllegalStateException("Failed to apply replicated queue operation", e);
            applyFailed(command, failure);
            throw failure;
        } catch (RuntimeException | Error e) {
            applyFailed(command, e);
            throw e;
        } finally {
            operationLock.unlock();
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            LOGGER.fine(
                    () -> "Applied replication command " + command.type() + " in " + elapsedMs + "ms on " + queueName);
        }
    }

    /**
     * Remembers the failure of a removal without resolving it: the replication may repeat the application. If
     * it does not, the operation ends with this same exception, and {@link Removal#isDefinitive} tells.
     */
    private void applyFailed(QueueReplicationCommand command, Throwable failure) {
        Removal<T> removal = removals.get(command);
        if (removal != null) {
            removal.failed(failure);
        }
    }

    /** Called with {@code operationLock} held. */
    private void warnPollOnEmptyQueue() {
        pollsOnEmptyQueue++;
        long now = System.nanoTime();
        if (pollsOnEmptyQueue == 1 || now - lastEmptyQueueWarning >= WARNING_INTERVAL_NANOS) {
            lastEmptyQueueWarning = now;
            LOGGER.log(Level.WARNING, "Queue {0}: replicated POLL found the queue empty and was skipped ({1} so far)."
                    + " A leader of an earlier version removes twice when consumers poll at the same time", new Object[] { queueName,
                    pollsOnEmptyQueue });
        }
    }

    /**
     * Encodes the live {@link QueueReplicationCommand} into durable relay bytes with full
     * type fidelity for {@code value} (#124).
     */
    @Override
    public byte[] encodePayload(Object payload) {
        return QueueReplicationCodec.encode((QueueReplicationCommand) payload);
    }

    /**
     * Decodes relay bytes back into a {@link QueueReplicationCommand} for {@link #apply}.
     */
    @Override
    public Object decodePayload(byte[] payloadBytes) {
        return QueueReplicationCodec.decode(payloadBytes);
    }

    private static final int SNAPSHOT_CHUNK_SIZE = 1000;

    /** 8.10.1: logical-index cursor of each in-flight snapshot transfer. */
    private final SnapshotSessionRegistry<SnapshotCursor> snapshotSessions = new SnapshotSessionRegistry<>();

    /**
     * Position of one snapshot transfer: the logical-index cursor and the chunk it serves next. Chunks of
     * one session are requested one at a time (the requester asks for the next only after installing the
     * previous), so the fields are only read and written by that sequence of calls.
     */
    private static final class SnapshotCursor {
        private volatile NQueue.IndexCursor cursor;
        private volatile int nextChunk;

        private SnapshotCursor(NQueue.IndexCursor cursor) {
            this.cursor = cursor;
        }
    }

    /**
     * Serves a chunk with an anonymous session (see {@link #getSnapshotChunk(String, int)}). Kept for
     * callers without a session identifier.
     */
    @Override
    public SnapshotChunk getSnapshotChunk(int chunkIndex) {
        return getSnapshotChunk("", chunkIndex);
    }

    /**
     * Serves one chunk of a snapshot session (8.10.1). Chunk {@code 0} flushes the staged records and
     * opens a cursor bounded by the last durable logical index; every chunk continues that cursor by
     * LOGICAL index. Up to 8.10.0 each chunk re-read the queue from its current head by position: a
     * record consumed between two chunks shifted every position and the record right after the served
     * range was skipped, while each chunk re-scanned the log from the head.
     */
    @Override
    public SnapshotChunk getSnapshotChunk(String sessionId, int chunkIndex) {
        try {
            SnapshotCursor session;
            if (chunkIndex == 0) {
                queue.flush();
                session = snapshotSessions.open(sessionId, () -> new SnapshotCursor(queue.openIndexCursor()));
            } else {
                session = snapshotSessions.get(sessionId);
            }
            if (session == null) {
                LOGGER.warning(() -> "Snapshot chunk " + chunkIndex + " of queue " + queueName
                        + " requested for an unknown or expired session " + sessionId
                        + "; the requester restarts the transfer");
                return null;
            }
            if (chunkIndex != session.nextChunk) {
                // The cursor only moves forward: serving a duplicate (or out-of-order) request would hand out
                // the page AFTER the one asked for and the requester would skip a page. Drop the session and
                // let the requester restart from chunk 0.
                int expected = session.nextChunk;
                snapshotSessions.release(sessionId);
                LOGGER.warning(() -> "Snapshot chunk " + chunkIndex + " of queue " + queueName + " requested out of"
                        + " order for session " + sessionId + " (expected " + expected
                        + "); the requester restarts the transfer");
                return null;
            }
            NQueue.IndexedRangeResult<T> result = queue.readIndexRange(session.cursor, SNAPSHOT_CHUNK_SIZE);
            session.cursor = result.next();
            session.nextChunk = chunkIndex + 1;
            if (!result.hasMore()) {
                snapshotSessions.release(sessionId);
            }
            return new SnapshotChunk(new java.util.ArrayList<Object>(result.items()), result.hasMore());
        } catch (IOException e) {
            snapshotSessions.release(sessionId);
            LOGGER.log(Level.WARNING, "Failed to get snapshot chunk " + chunkIndex, e);
            return null;
        }
    }

    /** {@inheritDoc} */
    @Override
    public void releaseSnapshotSession(String sessionId) {
        snapshotSessions.release(sessionId);
    }

    /** {@inheritDoc} */
    @Override
    public void onBecameLeader() throws Exception {
        LOGGER.info(() -> "Queue " + queueName + " became leader — clearing stale consumer offsets");
        // When a node becomes leader (e.g. after a restart or re-election) the
        // _ngrid-queue-offsets distributed map may contain consumer offsets from a
        // previous epoch that were persisted to disk. If those offsets are higher
        // than what the current queue has (because the queue data was reset or the
        // queue is empty after recovery), the leader's poll() would fast-forward
        // clients past INDEX-N-0, causing duplicate deliveries.
        //
        // We clear these stale offsets unconditionally on every leader promotion.
        // Only a consumer that no node remembers re-reads from the queue head: the
        // offsets.dat of this node is kept, and a consumer that stays on the same
        // node sends the offset it has there as a hint.
        if (distributedOffsetStore != null) {
            distributedOffsetStore.reset();
        }
        readPositionCache.clear();
        // What this node left undelivered is kept: it is only still here if no other node led in between.
    }

    @Override
    public void resetState() throws Exception {
        // Close the queue first — this drains the MemoryStager synchronously,
        // flushes any pending data, and shuts down background workers.
        // This eliminates the race condition where the stager could drain
        // items to disk AFTER the offset reset.
        try {
            queue.close();
        } catch (IOException e) {
            // Everything in the queue is about to be discarded, including what could not be written.
            LOGGER.log(Level.WARNING, "Queue " + queueName + " did not close cleanly before the snapshot install", e);
        }
        // Truncate all data files and reopen with a fresh empty state.
        queue.truncateAndReopen();
        // Reset local consumer offsets so they align with the new snapshot indices.
        localOffsetStore.reset();
        readPositionCache.clear();
        forgetUndelivered();
        // Also clear the distributed offset store. After a snapshot install the
        // queue index counter restarts from 0 (or 1). Any stale per-consumer
        // offset that survives in the distributed map would cause the leader to
        // "fast-forward" the client past messages that were never delivered from
        // the new epoch, producing duplicate deliveries (INDEX-N-0 x2).
        if (distributedOffsetStore != null) {
            distributedOffsetStore.reset();
        }
        LOGGER.info(() -> "Queue " + queueName + " state reset for snapshot install (truncated + offsets cleared)");
    }

    /** {@inheritDoc} */
    @Override
    @SuppressWarnings("unchecked")
    public void installSnapshot(Object snapshot) throws Exception {
        if (snapshot instanceof java.util.List<?> items) {
            for (Object item : items) {
                queue.offer((T) item);
            }
            LOGGER.info(() -> "Installed " + items.size() + " items to queue " + queueName);
        }
    }

    private static NQueue.Options enforceGridOptions(NQueue.Options options) {
        Objects.requireNonNull(options, "options");
        options.withShortCircuit(false);
        return options;
    }

    /**
     * Returns the underlying {@link NQueue} instance.
     *
     * <p>
     * <b>For testing only.</b> Do not use in production code.
     */
    public NQueue<T> queue() {
        return queue;
    }

    /** {@inheritDoc} */
    @Override
    public void close() throws IOException {
        forgetUndelivered();
        queue.close();
    }

    /** The text is an answer that {@code DistributedQueue} repeats a poll for: use it nowhere else. */
    private void ensureLeaderReady() {
        if (replicationManager.isLeaderSyncing()) {
            throw new LeaderSyncingException("Leader sync in progress");
        }
    }

    /**
     * Returns the current consumer offset for the given consumer.
     *
     * @param consumerId the consumer node ID
     * @return the current offset
     */
    public long getCurrentOffset(NodeId consumerId) {
        return getCurrentOffset(QueueConsumerCursor.legacy(consumerId).offsetStoreKey());
    }

    public long getCurrentOffset(String consumerKey) {
        long local = localOffsetStore.getOffset(consumerKey);
        long distributed = distributedOffsetStore != null ? distributedOffsetStore.getOffset(consumerKey) : 0;
        return Math.max(local, distributed);
    }

    /**
     * Updates the local offset for a consumer.
     *
     * @param consumerId the consumer node ID
     * @param offset     the new offset
     */
    public void updateLocalOffset(NodeId consumerId, long offset) {
        updateLocalOffset(QueueConsumerCursor.legacy(consumerId).offsetStoreKey(), offset);
    }

    public void updateLocalOffset(String consumerKey, long offset) {
        readPositionCache.remove(consumerKey);
        localOffsetStore.updateOffset(consumerKey, offset);
    }

    /**
     * A queue record pairing an offset with its value.
     *
     * @param <T> the value type
     */
    @com.fasterxml.jackson.annotation.JsonTypeInfo(use = com.fasterxml.jackson.annotation.JsonTypeInfo.Id.CLASS)
    public static class QueueRecord<T> {
        private final long offset;
        @com.fasterxml.jackson.annotation.JsonTypeInfo(use = com.fasterxml.jackson.annotation.JsonTypeInfo.Id.CLASS)
        private final T value;

        /**
         * Creates a new queue record.
         *
         * @param offset the record offset
         * @param value  the record value
         */
        @com.fasterxml.jackson.annotation.JsonCreator
        public QueueRecord(
                @com.fasterxml.jackson.annotation.JsonProperty("offset") long offset,
                @com.fasterxml.jackson.annotation.JsonProperty("value") T value) {
            this.offset = offset;
            this.value = value;
        }

        /**
         * Returns the record offset.
         *
         * @return the offset
         */
        public long offset() {
            return offset;
        }

        /**
         * Returns the record value.
         *
         * @return the value
         */
        public T value() {
            return value;
        }
    }

    /**
     * Polls the next record for a consumer, returning offset and value.
     *
     * @param consumerId the consumer node ID
     * @param hintOffset the offset hint, or {@code null}
     * @return the next record, or empty
     */
    public Optional<QueueRecord<T>> pollRecord(NodeId consumerId, Long hintOffset) {
        return pollRecord(QueueConsumerCursor.legacy(consumerId), hintOffset);
    }

    public Optional<QueueRecord<T>> pollRecord(String consumerKey, Long hintOffset) {
        return pollRecord(QueueConsumerCursor.fromOffsetStoreKey(consumerKey), hintOffset);
    }

    private Optional<dev.nishisan.utils.queue.NQueueReadResult> resolveReadResult(
            String consumerKey,
            long storedOffset,
            Long hintOffset,
            long generation) throws IOException {
        long nextIndex = storedOffset;
        if (hintOffset != null && hintOffset > storedOffset) {
            LOGGER.fine(() -> "Forwarding offset for " + consumerKey + " from " + storedOffset + " to hint "
                    + hintOffset);
            nextIndex = hintOffset;
        }

        long requestedIndex = nextIndex;
        Optional<dev.nishisan.utils.queue.NQueueReadResult> result =
                readRecordAtCachedPosition(consumerKey, requestedIndex, generation);
        if (result.isEmpty()) {
            result = queue.readRecordAtIndex(requestedIndex);
            result.ifPresent(read -> cacheReadPosition(consumerKey, requestedIndex, read.getOffset(),
                    generation));
        }
        if (result.isPresent()) {
            return result;
        }

        Optional<dev.nishisan.utils.queue.NQueueRecord> oldest = queue.peekRecord();
        if (oldest.isPresent()) {
            long oldestIndex = oldest.get().meta().getIndex();
            if (oldestIndex > nextIndex) {
                long requestedOffset = nextIndex;
                LOGGER.fine(() -> "Consumer " + consumerKey + " offset " + requestedOffset
                        + " is behind/invalid. Fast-forwarding to " + oldestIndex);
                Optional<dev.nishisan.utils.queue.NQueueReadResult> fastForwarded = queue.readRecordAtIndex(oldestIndex);
                fastForwarded.ifPresent(read -> cacheReadPosition(consumerKey, oldestIndex, read.getOffset(),
                        generation));
                return fastForwarded;
            }
        }
        warnIfPastEnd(consumerKey, nextIndex);
        return Optional.empty();
    }

    /**
     * Reports a consumer whose position this queue has not reached: it comes from the numbering of another
     * node, or from records that this node never received before becoming the leader. The position is left
     * alone, because where the consumer really stopped cannot be told from it. Called with
     * {@code operationLock} held.
     */
    private void warnIfPastEnd(String consumerKey, long position) {
        if (position <= queue.openIndexCursor().toIndex() + 1) {
            return; // the usual case: the consumer has read everything
        }
        long now = warningClock.getAsLong();
        java.util.Iterator<Long> reported = pastEndWarnings.values().iterator();
        while (reported.hasNext() && now - reported.next() >= WARNING_INTERVAL_NANOS) {
            reported.remove();
        }
        if (pastEndWarnings.containsKey(consumerKey)) {
            return;
        }
        java.util.OptionalLong lastOffered = lastOfferedIndex();
        if (lastOffered.isEmpty()) {
            return; // the next poll tries again
        }
        long end = lastOffered.getAsLong();
        long skipped = position - end - 1;
        if (skipped <= 0) {
            return;
        }
        pastEndWarnings.put(consumerKey, now);
        String advice = skipped == 1
                ? ": the next record written is skipped, and the consumer goes on from the one after it. This is"
                        + " expected after a change of leader between nodes whose numbering differs by one, and"
                        + " recovering costs more than the record: it takes a consumerId never used"
                : ": the consumer receives nothing until the queue passes that position, and the next " + skipped
                        + " records written are skipped. To recover, open it with a consumerId never used, which"
                        + " starts at the oldest record kept; seek(" + (end + 1) + ") before the first poll"
                        + " delivers only what is written from now on";
        LOGGER.warning(() -> "NGRID_QUEUE_POSITION_PAST_END queue=" + queueName + " "
                + QueueConsumerCursor.fromOffsetStoreKey(consumerKey).describe() + " position=" + position + " end="
                + end + " skips=" + skipped + advice);
    }

    /**
     * The index of the last record offered to the queue, counting the ones still in memory, which come next in
     * the numbering. How many those are takes two calls, and the queue may change between them: retention, a
     * drain or a compaction in that window would make the result too high, and a consumer that followed the
     * advice of the warning would skip records. No change to the records on disk leaves the cursor as it was, so
     * the counts are used only if it is the same before and after them.
     *
     * @return empty if the queue changed during every attempt
     */
    private java.util.OptionalLong lastOfferedIndex() {
        NQueue.IndexCursor before = queue.openIndexCursor();
        for (int attempt = 0; attempt < LAST_INDEX_ATTEMPTS; attempt++) {
            long onDisk = queue.getRecordCount();
            long total = queue.size();
            NQueue.IndexCursor after = queue.openIndexCursor();
            if (after.equals(before)) {
                return java.util.OptionalLong.of(after.toIndex() + total - onDisk);
            }
            before = after;
        }
        return java.util.OptionalLong.empty();
    }

    /**
     * Identifies the current layout of the log: a compaction or a truncation moves the records and changes it.
     * Taken before a read, so that a position found while the layout was changing is stored as an old one.
     */
    private long layoutGeneration() {
        return queue.openIndexCursor().generation();
    }

    /**
     * Reads the record at the position where the consumer is expected to go on, or empty when that position
     * does not hold {@code index} any more; the caller then searches by index. A compaction may still move the
     * records after {@code generation} was taken, and the position would point into the middle of a record, so
     * a failed read only discards the position. If the record itself is unreadable, the search fails too.
     */
    private Optional<dev.nishisan.utils.queue.NQueueReadResult> readRecordAtCachedPosition(
            String consumerKey,
            long index,
            long generation) {
        CachedReadPosition cached = readPositionCache.get(consumerKey);
        if (cached == null || cached.index() != index) {
            return Optional.empty();
        }
        if (cached.generation() == generation) {
            try {
                Optional<dev.nishisan.utils.queue.NQueueReadResult> result = queue.readRecordAt(cached.offset());
                if (result.isPresent() && result.get().getRecord().meta().getIndex() == index) {
                    return result;
                }
            } catch (IOException e) {
                LOGGER.log(Level.FINE, "Could not read queue " + queueName + " at the cached position of "
                        + consumerKey + "; searching by index", e);
            }
        }
        readPositionCache.remove(consumerKey, cached);
        return Optional.empty();
    }

    private void cacheReadPosition(String consumerKey, long index, long offset, long generation) {
        if (offset >= 0) {
            readPositionCache.put(consumerKey, new CachedReadPosition(index, offset, generation));
        } else {
            readPositionCache.remove(consumerKey);
        }
    }

    private record CachedReadPosition(long index, long offset, long generation) {
    }

    /** Record {@code index}, read when the stored offset of the consumer was {@code storedOffset}. */
    private record Undelivered(long index, long storedOffset) {
    }

    /** The removal replicated by one destructive poll. */
    private static final class Removal<T> {
        private final QueueReplicationCommand command;
        private final T item;
        /** Completes with whether applying the poll removed a record; open while an application may still come. */
        private final CompletableFuture<Boolean> outcome = new CompletableFuture<>();
        private CompletableFuture<ReplicationResult> replication;
        /** What the latest failed application threw, or {@code null}. */
        private volatile Throwable failure;
        private volatile long firstFailureNanos;

        private Removal(QueueReplicationCommand command, T item) {
            this.command = command;
            this.item = item;
        }

        private void failed(Throwable error) {
            if (failure == null) {
                firstFailureNanos = System.nanoTime();
            }
            failure = error;
        }

        /** Whether it failed long enough ago to be either in a series of retries or abandoned. */
        private boolean isFailing() {
            return failure != null && !outcome.isDone()
                    && System.nanoTime() - firstFailureNanos >= FAILING_REMOVAL_NANOS;
        }

        /**
         * Whether the replication ended with an error that rules out any further application: what the
         * application itself threw, or a refusal before it. Every other error leaves the outcome open. A
         * timeout and a lost leadership end the operation with its application still queued.
         */
        private boolean isDefinitive(Throwable error) {
            Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause()
                    : error;
            return cause == failure || cause instanceof RejectedExecutionException
                    || (cause.getMessage() != null && cause.getMessage().startsWith(OP_LOG_REFUSAL));
        }
    }

    private Optional<T> deserialize(dev.nishisan.utils.queue.NQueueRecord record) {
        try (java.io.ByteArrayInputStream bis = new java.io.ByteArrayInputStream(record.payload());
                java.io.ObjectInputStream ois = new java.io.ObjectInputStream(bis)) {
            @SuppressWarnings("unchecked")
            T item = (T) ois.readObject();
            return Optional.of(item);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to deserialize record", e);
        }
    }

    private void ensureTimeBasedRetention() {
        if (queue.getRetentionPolicy() != NQueue.Options.RetentionPolicy.TIME_BASED) {
            throw new IllegalStateException("Logical consumers require TIME_BASED retention");
        }
    }

    private void ensureLogicalCursorSupported(QueueConsumerCursor cursor) {
        if (cursor != null && !cursor.isLegacy()
                && queue.getRetentionPolicy() != NQueue.Options.RetentionPolicy.TIME_BASED) {
            throw new IllegalStateException("Logical consumers require TIME_BASED retention");
        }
    }
}
