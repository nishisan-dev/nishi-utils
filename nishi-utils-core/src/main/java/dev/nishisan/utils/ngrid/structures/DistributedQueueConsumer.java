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

package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.ngrid.queue.QueueConsumerCursor;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Cursor-oriented consumer view over a distributed queue.
 *
 * <p>Delivery is best effort: an element may be delivered more than once, and {@link #poll()} may skip one.
 *
 * <p>Consumers with the same {@code groupId}/{@code consumerId} share one cursor, and each element goes to one of
 * them. The leader serves their calls one at a time, in order of arrival, so more of them do not read faster. The
 * offers and the consumers with another identity do not wait for them.
 *
 * @param <T> the element type
 */
public final class DistributedQueueConsumer<T> {
    private final DistributedQueue<T> queue;
    private final QueueConsumerCursor cursor;

    DistributedQueueConsumer(DistributedQueue<T> queue, QueueConsumerCursor cursor) {
        this.queue = Objects.requireNonNull(queue, "queue");
        this.cursor = Objects.requireNonNull(cursor, "cursor");
    }

    public String groupId() {
        return cursor.groupId();
    }

    public String consumerId() {
        return cursor.consumerId();
    }

    /**
     * Returns the next element and advances the cursor. The cursor advances before the application handles the
     * element: if the process ends in between, it is not delivered again.
     *
     * <p>If the cursor cannot be written, the call fails, and the leader keeps the element for the next poll of
     * this consumer. When the time runs out, the outcome is unknown: the cursor may still be written later. That
     * never moves it backwards, and the next poll on the same leader delivers the same element. If the time runs
     * out while the call waits for the earlier ones of this consumer, nothing was read or changed.
     *
     * <p>An element is skipped, at most one per call, in two cases:
     * <ul>
     *   <li>the call was made on a follower and the answer of the leader was lost (timeout or lost
     *       connection): the leader had already advanced the cursor;</li>
     *   <li>the call failed and another node became the leader before the next poll.</li>
     * </ul>
     * A skipped element stays in the queue until its retention expires.
     *
     * @return the next element, or empty if there is none, or if the next record cannot be deserialized, in
     *         which case it is skipped
     * @throws IllegalStateException if the call was refused or its outcome is unknown
     */
    public Optional<T> poll() {
        return queue.poll(cursor);
    }

    public Optional<T> pollWhenAvailable(Duration timeout) {
        return queue.pollWhenAvailable(cursor, timeout);
    }

    /**
     * Returns the next element without advancing the cursor. It is not a reservation: a change of leader between
     * this call and {@link #poll()} may make the poll deliver, or skip, a different element.
     *
     * @return the next element, or empty if there is none
     */
    public Optional<T> peek() {
        return queue.peek(cursor);
    }

    /**
     * Returns the position of the next record to read; 0 for a consumer that never read. On the leader, after a
     * {@link #poll()} that failed, it is the position of the element that the next one delivers.
     */
    public long position() {
        return queue.position(cursor);
    }

    /**
     * Moves the cursor forward. The cluster only accepts a position greater than the one it has for this
     * {@code groupId}/{@code consumerId}: after the consumer has read, moving backwards is ignored without an
     * error, and {@link #position()} still returns the previous position. To read the queue again, open a
     * consumer with a {@code consumerId} never used, which starts at the oldest record kept by the retention.
     *
     * <p>On the node where it is called, it waits for the poll of this consumer that is under way, and applies to
     * the following ones. If it fails, the outcome is unknown: the position may still be written later.
     *
     * @param offset position of the next record to read
     * @throws IllegalStateException if the time ran out before the poll under way finished, in which case
     *                               nothing changed, or if the position could not be written
     */
    public void seek(long offset) {
        queue.seek(cursor, offset);
    }
}
