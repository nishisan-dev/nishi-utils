/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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

import com.fasterxml.jackson.core.JacksonException;

import java.io.EOFException;
import java.io.IOException;
import java.io.ObjectStreamException;
import java.io.UTFDataFormatException;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.CharacterCodingException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Applies the operations of one topic on the leader, one at a time and in the order they were enqueued (8.16.0).
 *
 * <p>The op-log and the followers follow the topic sequence. The leader used to apply on a shared pool of four
 * threads, with no order within a topic, so the leader and its followers could diverge for good. Each topic now has
 * its own FIFO queue and its own thread: the caller enqueues under the topic's emission lock, right after the op-log
 * accepted the operation, so the queue order is the sequence order, and a slow topic only delays itself.
 *
 * <p>A write first {@link #reserve() reserves} its place and only then decides whether it may go on. From that instant
 * until the operation is applied, or the reservation is given back, the lane {@link #hasPending() has something
 * pending}, so whoever waits for it cannot miss a write that is on its way to the op-log.
 *
 * <p>A storage failure does not skip the operation: the op-log has it and the followers apply it. The lane repeats the
 * same operation, in its turn and with no limit of attempts, and refuses new operations until it goes through. Any
 * other error fails the operation and the lane moves on. So does a storage failure of an attempt that had already
 * written to another topic: that write is in the op-log, and every further attempt would add one more copy of it.
 *
 * <p>An apply cannot wait for a later write of the same topic, which runs only after it returns: see
 * {@link ApplyResultFuture}.
 *
 * <p>The thread survives what an operation throws, but not every {@link Error}. A lane whose thread died gets another
 * one from the next {@link #reserve()} or {@link #revive()}, and nothing is skipped nor applied twice: the operation in
 * progress keeps its place at the head and is attempted again unless its apply had already returned, in which case only
 * its report may be missing. An apply cut short is repeated like one that failed on storage.
 *
 * <p>A snapshot install replaces the local state, so what the lane still holds must neither run over the new state nor
 * be reported after it. The install {@link #suspend() suspends} the lane, which starts no other attempt, comes back
 * once the one in progress has ended, then {@link #discardPending() discards} what is pending, and resumes the lane.
 *
 * <p>Locking: the lane lock is a leaf. No callback of an {@link Operation} runs under it, and enqueuing never waits
 * for an apply. The lane thread holds no lock of its own while it applies.
 */
final class TopicApplyLane {

    private static final Logger LOGGER = Logger.getLogger(TopicApplyLane.class.getName());

    private static final long FIRST_RETRY_DELAY_MS = 10L;
    private static final long MAX_RETRY_DELAY_MS = 1_000L;
    /** Pause before repeating an operation whose turn was cut short by an unexpected error. */
    private static final long CUT_SHORT_RETRY_DELAY_MS = 100L;

    /** The lane whose thread is the current one, or {@code null}. */
    private static final ThreadLocal<TopicApplyLane> CURRENT = new ThreadLocal<>();

    /** Operations waiting behind the running one before the lane refuses more. Not final only for the tests. */
    static volatile int maxQueued = 10_000;

    /**
     * A storage failure being retried.
     *
     * @param sequence    position of the failing operation in the topic stream
     * @param cause       error of the latest attempt
     * @param attempts    failed attempts so far
     * @param sinceNanos  {@link System#nanoTime()} of the first failed attempt
     * @param permanent   whether the latest error says that repeating cannot help: see {@link #isPermanent}
     */
    record Stall(long sequence, Throwable cause, int attempts, long sinceNanos, boolean permanent) {
    }

    /**
     * An error the lane itself gives to a write. A type of its own only so that an apply that sees it, whatever it is
     * wrapped in, is not taken for one whose storage failed: the outcome is final and repeating would not change it.
     */
    private static final class LaneException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        private LaneException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * What an attempt wrote to other topics.
     *
     * @param topic    topic of the first write
     * @param sequence its position in that topic
     * @param more     how many writes followed it
     */
    private record WritesElsewhere(String topic, long sequence, int more) {

        @Override
        public String toString() {
            return "sequence " + sequence + " of topic " + topic
                    + (more == 0 ? "" : " and " + more + " more write" + (more == 1 ? "" : "s"));
        }
    }

    /**
     * State of the lane at one instant.
     *
     * @param runningSequence sequence of the operation being applied, or {@code -1}
     * @param runningNanos    how long ago the lane took that operation, or {@code 0}
     * @param queued          operations waiting behind it
     * @param refused         writes refused so far because of a stall or of a full queue
     * @param stall           storage failure being retried, or {@code null}
     * @param lastStall       latest stall, over or not, or {@code null}
     */
    record Status(long runningSequence, long runningNanos, int queued, long refused, Stall stall, Stall lastStall) {
    }

    /** Answer of {@link #reserve()}. */
    enum Admission {
        ACCEPTED,
        /** The node is stopping. */
        CLOSED,
        /** The operation at the head is failing on storage. */
        STALLED,
        /** Too many operations are waiting. */
        FULL
    }

    /**
     * One operation to apply. It ends with {@link #applied()}, {@link #failed(Throwable)} or, when the lane gives up
     * on it, {@link #discarded()}. {@link #apply()} alone may run more than once.
     */
    interface Operation {

        /** Position of the operation in the topic stream. */
        long sequence();

        /** Applies the operation to the local state. */
        void apply() throws Throwable;

        /** The operation was applied. */
        void applied();

        /** The operation was not applied, and the lane moves on to the next one. */
        void failed(Throwable error);

        /** The lane dropped the operation without applying it. */
        void discarded();
    }

    private final String topic;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final ArrayDeque<Operation> queued = new ArrayDeque<>();
    /** Reservations taken and neither used nor given back. */
    private int reserved;
    /** The operation taken from the queue, until its last callback returned. */
    private Operation running;
    /**
     * Whether {@link #running} must not be applied again: its apply returned, or failed for good. Written by the lane
     * thread right after the apply, with nothing in between that can fail, and published by the lane lock.
     */
    private boolean settled;
    /** Whether an attempt of {@link #running}, or the callback that ends it, is executing right now. */
    private boolean attempting;
    /** No attempt starts while set. */
    private boolean suspended;
    /** Raised by {@link #discardPending()}; an operation taken under an older generation must not run any more. */
    private long generation;
    private long runningGeneration;
    /** {@code null} before the first use, and after the thread died until another one replaces it. */
    private Thread thread;
    private boolean threadDied;
    private boolean closed;
    /** Set by {@link #shutdownNow()}: no further attempt, not even the last one of an orderly close. */
    private boolean forced;
    /** Whether a closed lane already used the one extra attempt it grants to a failing operation. */
    private boolean lastAttemptUsed;
    /** Whether some operation was dropped without being applied. */
    private boolean incomplete;
    /** Storage failure of the running operation, or {@code null} while the lane is not stalled. */
    private Stall stall;
    private Stall lastStall;
    /** Whether the handler is running. Only the lane thread reads and writes it. */
    private boolean applying;
    /**
     * What the latest attempt of {@link #running} wrote to other topics, or {@code null}. Once set, the operation is
     * not attempted again. Like {@link #attemptError}, it is written by the lane thread and published by the lane lock,
     * so it holds for a thread that takes over the lane.
     */
    private WritesElsewhere writtenElsewhere;
    /** What the latest attempt of {@link #running} threw, or {@code null}. */
    private Throwable attemptError;
    /** Whether some attempt of {@link #running} wrote to this very topic. Published like {@link #attemptError}. */
    private boolean wroteHere;
    /** Whether an attempt before the current one did. */
    private boolean wroteHereBefore;
    /** When the lane took {@link #running}. */
    private long runningSinceNanos;
    private long refused;
    /** Whether a wait refused by {@link #reentrantWait()} was already logged. */
    private boolean reentrantWaitReported;

    TopicApplyLane(String topic) {
        this.topic = Objects.requireNonNull(topic, "topic");
    }

    /**
     * A place in the lane for one operation. It belongs to the thread that took it, which must close it in every
     * outcome. Closing gives the place back, unless {@link #enqueue} already used it.
     */
    final class Reservation implements AutoCloseable {
        private final Admission admission;
        /** Whether the place still counts as reserved. Guarded by the lane lock. */
        private boolean held;

        private Reservation(Admission admission) {
            this.admission = admission;
            this.held = admission == Admission.ACCEPTED;
        }

        /** Whether the lane gave the place, and if not, why. */
        Admission admission() {
            return admission;
        }

        /**
         * Appends the operation to the lane, using up the reservation. Never waits for an apply. The lane takes it even
         * if it stalled, filled up or started closing after the reservation: by now the op-log has the operation.
         *
         * @return {@code false} when the lane was shut down or dropped an earlier operation while closing; the
         *         operation will not run
         */
        boolean enqueue(Operation operation) {
            recordForWriter(operation.sequence());
            lock.lock();
            try {
                if (!held) {
                    throw new IllegalStateException("No reservation in the apply lane of topic " + topic);
                }
                giveBack();
                if (forced || incomplete) {
                    return false;
                }
                queued.addLast(operation);
                return true;
            } finally {
                lock.unlock();
            }
        }

        /** Tells the apply that made this write, if one did, that repeating it would write again. */
        private void recordForWriter(long sequence) {
            if (isCurrentThread() && applying) {
                wroteHere = true;
            } else if (isWrittenByAnotherLane()) {
                TopicApplyLane writer = CURRENT.get();
                WritesElsewhere before = writer.writtenElsewhere;
                writer.writtenElsewhere = before == null ? new WritesElsewhere(topic, sequence, 0)
                        : new WritesElsewhere(before.topic(), before.sequence(), before.more() + 1);
            }
        }

        /** The future for the result of the operation that uses this place. */
        <T> CompletableFuture<T> newResult() {
            return new ApplyResultFuture<>(TopicApplyLane.this);
        }

        /** Gives the place back, if it was not used. */
        @Override
        public void close() {
            lock.lock();
            try {
                if (held) {
                    giveBack();
                }
            } finally {
                lock.unlock();
            }
        }

        private void giveBack() {
            held = false;
            reserved--;
            changed.signalAll();
        }
    }

    /**
     * Reserves a place for one operation, starting the thread of the lane on first use. Asked before the op-log write,
     * so a lane that cannot run anything refuses while the write can still be refused without a trace.
     */
    Reservation reserve() {
        lock.lock();
        try {
            Reservation reservation = new Reservation(admit());
            if (reservation.held) {
                reserved++;
            }
            return reservation;
        } finally {
            lock.unlock();
        }
    }

    /** Whether the lane takes another reservation. Called under the lane lock. */
    private Admission admit() {
        if (closed) {
            return Admission.CLOSED;
        }
        if (stall != null && !isWrittenByAnotherLane() && !isWrittenByFailingApply()) {
            refused++;
            return Admission.STALLED;
        }
        if (queued.size() + reserved >= maxQueued) {
            refused++;
            return Admission.FULL;
        }
        if (thread == null) {
            startThread();
        }
        return Admission.ACCEPTED;
    }

    /**
     * Whether the caller is the apply of another topic. Its write waits in the queue of a stalled lane instead of being
     * refused: the refusal would fail an operation whose own storage is fine, and two stalled topics that write to each
     * other would refuse each other for good. The queue limit still holds.
     */
    private boolean isWrittenByAnotherLane() {
        TopicApplyLane writer = CURRENT.get();
        return writer != null && writer != this && writer.applying;
    }

    /**
     * Whether the caller is the very apply whose storage failure stalled the lane, now being repeated, and it wrote
     * nothing to this topic in an earlier attempt. Refusing that write would fail, with the storage already back, the
     * operation the lane waited for. After an attempt that did write, the refusal stands: accepting would add one more
     * copy of the write in every attempt.
     */
    private boolean isWrittenByFailingApply() {
        return isCurrentThread() && applying && !wroteHereBefore;
    }

    /** Called under the lane lock. If the system refuses the thread, the lane stays without one and may try again. */
    private void startThread() {
        boolean replacement = threadDied;
        Thread starting = new Thread(() -> run(replacement), "ngrid-apply-" + topic);
        starting.setDaemon(true);
        starting.start();
        thread = starting;
        threadDied = false;
    }

    /** Replaces the thread of the lane if it died, so what is pending does not wait for the next write. */
    void revive() {
        lock.lock();
        try {
            if (threadDied && !forced) {
                startThread();
            }
        } finally {
            lock.unlock();
        }
    }

    /** Whether the caller runs on the thread of this lane. */
    boolean isCurrentThread() {
        return CURRENT.get() == this;
    }

    /**
     * Error for a wait, on the thread of this lane, for a write the lane has still to apply. Logged once per lane: the
     * handler that does it once does it on every write, and each apply it makes fail is logged on its own.
     */
    IllegalStateException reentrantWait() {
        IllegalStateException refusal = new LaneException("The apply of topic " + topic
                + " cannot wait for the result of another write of the same topic: writes are applied one at a time and"
                + " in order, so that one is applied only after the current apply returns. The write was accepted and"
                + " will be applied in its turn", null);
        long sequence;
        lock.lock();
        try {
            if (reentrantWaitReported) {
                return refusal;
            }
            reentrantWaitReported = true;
            sequence = running == null ? -1L : running.sequence();
        } finally {
            lock.unlock();
        }
        LOGGER.log(Level.SEVERE, "NGRID_APPLY_REENTRANT_WAIT topic=" + topic + " seq=" + sequence + ": the handler"
                + " waited for a write of its own topic, which can only be applied after this one, and the wait was"
                + " refused. Fix the handler; this is not logged again for the topic", refusal);
        return refusal;
    }

    Status status() {
        lock.lock();
        try {
            return new Status(running == null ? -1L : running.sequence(),
                    running == null ? 0L : System.nanoTime() - runningSinceNanos, queued.size(), refused, stall,
                    lastStall);
        } finally {
            lock.unlock();
        }
    }

    /** Whether some operation is on its way with a reservation, queued, being applied or being retried. */
    boolean hasPending() {
        lock.lock();
        try {
            return running != null || !queued.isEmpty() || reserved > 0;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Keeps the lane from starting another attempt, and says whether it is idle. Never waits: on {@code false} an
     * attempt or a reservation taken before is still in progress, and the caller asks again later. The lane stays
     * suspended meanwhile, so the answer changes as soon as those end, however long the queue behind them. Nothing is
     * dropped. The caller must {@link #resume()} the lane in every outcome.
     *
     * @return whether nothing is being applied nor on its way with a reservation
     */
    boolean suspend() {
        lock.lock();
        try {
            suspended = true;
            return !attempting && reserved == 0;
        } finally {
            lock.unlock();
        }
    }

    /** Lets a suspended lane go on. */
    void resume() {
        lock.lock();
        try {
            suspended = false;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drops everything a suspended lane holds, including an operation between two attempts.
     *
     * @return how many operations were dropped
     */
    int discardPending() {
        List<Operation> dropped = new ArrayList<>();
        lock.lock();
        try {
            if (!suspended || attempting) {
                throw new IllegalStateException("Apply lane of topic " + topic + " is not suspended");
            }
            generation++;
            if (running != null) {
                dropped.add(running);
                running = null;
            }
            dropped.addAll(queued);
            queued.clear();
            stall = null;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        dropped.forEach(this::discard);
        return dropped.size();
    }

    /**
     * Refuses new reservations. The operations already enqueued, or with a reservation, are still applied, and then the
     * thread ends. An operation failing on storage gets one more attempt; if that fails too, the lane drops it and the
     * rest.
     */
    void close() {
        lock.lock();
        try {
            closed = true;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        revive();
    }

    /**
     * Waits until a closed lane has nothing left, up to {@code deadlineNanos} ({@link System#nanoTime()}).
     *
     * @return whether every operation was handled; {@code false} on timeout or when some were dropped unapplied
     */
    boolean awaitDrained(long deadlineNanos) throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (running != null || !queued.isEmpty() || reserved > 0) {
                long remaining = deadlineNanos - System.nanoTime();
                if (remaining <= 0L) {
                    return false;
                }
                changed.awaitNanos(remaining);
            }
            return !incomplete;
        } finally {
            lock.unlock();
        }
    }

    /** Closes the lane, drops what has not started and interrupts the apply in progress, if any. */
    void shutdownNow() {
        List<Operation> dropped;
        lock.lock();
        try {
            closed = true;
            forced = true;
            dropped = new ArrayList<>();
            if (threadDied && running != null) {
                dropped.add(running); // no thread is left to end it
                running = null;
            }
            dropped.addAll(queued);
            queued.clear();
            incomplete |= !dropped.isEmpty();
            if (thread != null) {
                // Under the lock, with the queue already empty: takeNext cannot mistake it for a stray interrupt.
                thread.interrupt();
            }
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        dropped.forEach(this::discard);
    }

    /** Waits for the thread of a closed lane to end, up to {@code deadlineNanos} ({@link System#nanoTime()}). */
    boolean awaitTermination(long deadlineNanos) throws InterruptedException {
        Thread worker;
        lock.lock();
        try {
            worker = thread;
        } finally {
            lock.unlock();
        }
        if (worker == null) {
            return true;
        }
        long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
        if (remainingMs > 0L) {
            worker.join(remainingMs);
        }
        return !worker.isAlive();
    }

    private void run(boolean replacement) {
        CURRENT.set(this);
        try {
            if (replacement) {
                LOGGER.warning("NGRID_APPLY_LANE_THREAD_RESTARTED topic=" + topic);
            }
            Operation operation;
            while ((operation = takeNext()) != null) {
                try {
                    process(operation);
                } catch (Throwable t) {
                    // A callback failed. The thread must survive it, or the topic would stop applying in silence.
                    LOGGER.log(Level.SEVERE, "Unexpected error in the apply lane of topic " + topic, t);
                } finally {
                    finish();
                }
            }
        } catch (Throwable fatal) {
            // Whatever broke the loop, logging included, may break it again: end here and let another thread go on.
            long unfinished = recordThreadDeath();
            LOGGER.log(Level.SEVERE, "NGRID_APPLY_LANE_THREAD_DIED topic=" + topic + " unfinishedSeq=" + unfinished
                    + ": another thread takes over the lane", fatal);
        }
    }

    /**
     * Records that the thread is ending with the lane still open to work.
     *
     * @return sequence of the operation the next thread starts with, or {@code -1} when none was in progress
     */
    private long recordThreadDeath() {
        lock.lock();
        try {
            finish();
            thread = null;
            threadDied = true;
            return running == null ? -1L : running.sequence();
        } finally {
            lock.unlock();
        }
    }

    private void process(Operation operation) {
        long delayMs = FIRST_RETRY_DELAY_MS;
        while (beginAttempt()) {
            // A turn cut short after the attempt wrote elsewhere comes back here only to be reported.
            Throwable error = writtenElsewhere == null ? tryApply(operation) : attemptError;
            if (error == null) {
                endStall();
                complete(operation);
                return;
            }
            boolean storageFailure = isStorageFailure(error);
            if (!storageFailure || writtenElsewhere != null) {
                Throwable failure = storageFailure ? notRepeated(operation, error) : error;
                settled = true;
                endStall();
                operation.failed(failure);
                return;
            }
            if (!awaitRetry(operation, error, delayMs)) {
                giveUp(operation);
                return;
            }
            delayMs = Math.min(delayMs * 2, MAX_RETRY_DELAY_MS);
        }
        giveUp(operation); // a no-op when it was discarded
    }

    private LaneException notRepeated(Operation operation, Throwable error) {
        return new LaneException("Sequence " + operation.sequence() + " of topic " + topic + " failed on the leader"
                + " only: its apply had already written " + writtenElsewhere + " when the storage failed, so it is not"
                + " repeated. The op-log and the followers have it", error);
    }

    /**
     * Waits out a suspension and claims the next attempt of the running operation. Until {@link #awaitRetry} or
     * {@link #finish()} ends the attempt, nobody can suspend the lane, so the operation cannot be discarded between
     * its apply and the callback that reports it.
     *
     * @return {@code false} when the operation was discarded meanwhile, or the lane was shut down
     */
    private boolean beginAttempt() {
        lock.lock();
        try {
            while (suspended && !forced) {
                changed.awaitUninterruptibly();
            }
            // Shut down while suspended: whoever suspended the lane may still be replacing the state.
            attempting = !forced && generation == runningGeneration;
            return attempting;
        } finally {
            lock.unlock();
        }
    }

    private Throwable tryApply(Operation operation) {
        attemptError = null;
        wroteHereBefore = wroteHere;
        applying = true;
        try {
            operation.apply();
            settled = true;
            return null;
        } catch (Throwable error) {
            // Throwable (not Exception): an Error must neither kill the lane thread nor skip the cleanup.
            attemptError = error;
            return error;
        } finally {
            applying = false;
        }
    }

    /** Reports the applied operation. An error here never repeats the apply, which already took effect. */
    private static void complete(Operation operation) {
        try {
            operation.applied();
        } catch (Throwable error) {
            operation.failed(error);
        }
    }

    /**
     * Records the storage failure and waits for the next attempt.
     *
     * @return {@code false} when there is no next attempt, because the lane is closing
     */
    private boolean awaitRetry(Operation operation, Throwable error, long delayMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delayMs);
        lock.lock();
        try {
            stall = stall == null
                    ? new Stall(operation.sequence(), error, 1, System.nanoTime(), isPermanent(error, null))
                    : new Stall(stall.sequence(), error, stall.attempts() + 1, stall.sinceNanos(),
                            isPermanent(error, stall.cause()));
            lastStall = stall;
            attempting = false;
            changed.signalAll();
            while (!closed) {
                if (generation != runningGeneration) {
                    return true; // discarded: beginAttempt() ends it
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L) {
                    return true;
                }
                try {
                    changed.awaitNanos(remaining);
                } catch (InterruptedException e) {
                    // Only shutdownNow() ends the lane, and it closes the lane first. A stray interrupt left by a
                    // handler does not cancel the wait.
                }
            }
            if (forced || lastAttemptUsed) {
                return false;
            }
            lastAttemptUsed = true;
            return true;
        } finally {
            lock.unlock();
        }
    }

    private void endStall() {
        lock.lock();
        try {
            stall = null;
        } finally {
            lock.unlock();
        }
    }

    /** Drops the failing operation of a closing lane and everything behind it, which must not run without it. */
    private void giveUp(Operation operation) {
        List<Operation> dropped;
        lock.lock();
        try {
            if (generation != runningGeneration) {
                return; // discarded meanwhile, together with what was behind it
            }
            dropped = new ArrayList<>(queued);
            queued.clear();
            running = null;
            incomplete = true;
        } finally {
            lock.unlock();
        }
        discard(operation);
        dropped.forEach(this::discard);
    }

    /**
     * Whether the error came from reading or writing storage, so repeating the same operation can succeed. An
     * unreadable payload is also reported through an {@link IOException}, but repeating it never succeeds. Neither does
     * an apply that waits for a write of its own topic, or for one that failed and is not repeated, whatever the
     * handler wraps that error in.
     *
     * <p>A write refused inside the apply is not a storage failure of the apply either, although the refusal carries
     * the error that stopped its topic as cause. When that topic is this one, an earlier attempt already made the
     * write: it would be refused in every attempt, even with the disk already good.
     */
    static boolean isStorageFailure(Throwable error) {
        boolean storage = false;
        int depth = 0;
        for (Throwable cause = error; cause != null && depth < 32; cause = cause.getCause(), depth++) {
            if (cause instanceof JacksonException || cause instanceof ObjectStreamException
                    || cause instanceof CharacterCodingException || cause instanceof UTFDataFormatException
                    || cause instanceof LaneException || cause instanceof LeaderSyncingException) {
                return false;
            }
            storage |= cause instanceof IOException;
        }
        return storage;
    }

    /**
     * Whether a storage failure cannot heal by repeating the operation on the files as they are open now: the file was
     * closed, it ends before a record it should have, or a new error brings the very cause of the previous one, which
     * means that the storage was not even tried (a map whose persistence stopped answers like that). Only the log
     * tells the two kinds apart. The operation is repeated in both, because skipping it would leave this node without
     * something the op-log and the followers have.
     */
    static boolean isPermanent(Throwable error, Throwable previous) {
        int depth = 0;
        for (Throwable cause = error; cause != null && depth < 32; cause = cause.getCause(), depth++) {
            if (cause instanceof ClosedChannelException || cause instanceof EOFException
                    || (cause != error && error != previous && isCausedBy(previous, cause))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCausedBy(Throwable error, Throwable expected) {
        int depth = 0;
        for (Throwable cause = error; cause != null && depth < 32; cause = cause.getCause(), depth++) {
            if (cause == expected) {
                return true;
            }
        }
        return false;
    }

    /**
     * The next operation in order, or {@code null} once the lane is closed and empty. An operation whose turn was cut
     * short comes back first, after a short pause.
     */
    private Operation takeNext() {
        lock.lock();
        try {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CUT_SHORT_RETRY_DELAY_MS);
            while (running != null) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L || forced) {
                    return running;
                }
                try {
                    changed.awaitNanos(remaining);
                } catch (InterruptedException e) {
                    // As in awaitRetry(): only shutdownNow() ends the lane.
                }
            }
            while (queued.isEmpty()) {
                if (closed && (reserved == 0 || forced)) {
                    return null;
                }
                changed.awaitUninterruptibly();
            }
            // A handler may leave the interrupt flag set; it must not leak into the next operation.
            Thread.interrupted();
            settled = false;
            writtenElsewhere = null;
            wroteHere = false;
            attemptError = null;
            running = queued.pollFirst();
            runningSinceNanos = System.nanoTime();
            runningGeneration = generation;
            return running;
        } finally {
            lock.unlock();
        }
    }

    /** Ends the turn of the running operation, which leaves the lane unless it still has to be applied. */
    private void finish() {
        lock.lock();
        try {
            if (settled) {
                running = null;
            }
            attempting = false;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void discard(Operation operation) {
        try {
            operation.discarded();
        } catch (Throwable t) {
            LOGGER.log(Level.SEVERE, "Failed to drop a queued operation of topic " + topic, t);
        }
    }
}
