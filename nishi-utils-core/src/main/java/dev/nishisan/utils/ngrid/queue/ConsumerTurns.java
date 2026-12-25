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

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Turns of the consumers of one queue: at most one of those that share a key is served at a time, in order of
 * arrival, and the ones with other keys do not wait for it.
 *
 * <p>A turn is held while waiting for the replication. Whoever holds any other lock of the queue must not take
 * one, and nothing that the replication, a leadership change, a snapshot or the closing of the queue does may
 * need one. Fair, or a consumer that polls in a loop would leave the others without a turn until their time
 * runs out. A key only takes up memory while somebody holds or waits for its turn.
 */
final class ConsumerTurns {

    private static final class Turn {
        private final ReentrantLock lock = new ReentrantLock(true);
        /** Threads that hold or wait for the lock; only touched inside {@code turns.compute}. */
        private int users;
    }

    private final ConcurrentMap<String, Turn> turns = new ConcurrentHashMap<>();

    /**
     * Waits for the turn, which the caller gives back with {@link #release(String)}. An interrupt does not end
     * the wait; its status is restored at the end.
     *
     * @throws IllegalStateException if the time ran out first; there is nothing to give back
     */
    void acquire(String key, long timeoutNanos) {
        long deadline = System.nanoTime() + timeoutNanos;
        Turn turn = turns.compute(key, (k, current) -> {
            Turn entered = current != null ? current : new Turn();
            entered.users++;
            return entered;
        });
        boolean acquired = false;
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    acquired = turn.lock.tryLock(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (!acquired) {
                leave(key);
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        if (!acquired) {
            throw new IllegalStateException("Timed out waiting for the earlier calls of the same consumer; nothing"
                    + " was read or changed");
        }
    }

    void release(String key) {
        turns.get(key).lock.unlock();
        leave(key);
    }

    private void leave(String key) {
        turns.computeIfPresent(key, (k, turn) -> --turn.users == 0 ? null : turn);
    }

    /** Keys whose turn somebody holds or waits for. */
    int size() {
        return turns.size();
    }
}
