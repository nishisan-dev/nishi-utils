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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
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
 * <p>Locking: the lane lock is a leaf. No callback of an {@link Operation} runs under it, and enqueuing never waits
 * for an apply. The lane thread holds no lock of its own while it applies.
 */
final class TopicApplyLane {

    private static final Logger LOGGER = Logger.getLogger(TopicApplyLane.class.getName());

    /**
     * One operation to apply. {@link #apply()} is followed by exactly one of {@link #applied()} and
     * {@link #failed(Throwable)}; an operation dropped before that gets {@link #discarded()} instead.
     */
    interface Operation {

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
    /** The operation taken from the queue, until its last callback returned. */
    private Operation running;
    private Thread thread;
    private boolean closed;

    TopicApplyLane(String topic) {
        this.topic = Objects.requireNonNull(topic, "topic");
    }

    /**
     * Whether the lane takes a new operation, starting its thread on first use. Asked before the op-log write, so a
     * lane that cannot run anything refuses while the write can still be refused without a trace.
     */
    boolean admit() {
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            if (thread == null) {
                Thread starting = new Thread(this::run, "ngrid-apply-" + topic);
                starting.setDaemon(true);
                starting.start();
                thread = starting;
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Appends an admitted operation. Never waits for an apply.
     *
     * @return {@code false} when the lane closed after {@link #admit()}; the operation will not run
     */
    boolean enqueue(Operation operation) {
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            queued.addLast(operation);
            changed.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Refuses new operations. The ones already enqueued are still applied, and then the thread ends. */
    void close() {
        lock.lock();
        try {
            closed = true;
            changed.signalAll();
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
            dropped = new ArrayList<>(queued);
            queued.clear();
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

    private void run() {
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
    }

    private void process(Operation operation) {
        try {
            operation.apply();
            operation.applied();
        } catch (Throwable error) {
            // Throwable (not Exception): an Error must neither kill the lane thread nor skip the cleanup.
            operation.failed(error);
        }
    }

    /** The next operation in order, or {@code null} once the lane is closed and empty. */
    private Operation takeNext() {
        lock.lock();
        try {
            while (queued.isEmpty()) {
                if (closed) {
                    return null;
                }
                changed.awaitUninterruptibly();
            }
            // A handler may leave the interrupt flag set; it must not leak into the next operation.
            Thread.interrupted();
            running = queued.pollFirst();
            return running;
        } finally {
            lock.unlock();
        }
    }

    private void finish() {
        lock.lock();
        try {
            running = null;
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
