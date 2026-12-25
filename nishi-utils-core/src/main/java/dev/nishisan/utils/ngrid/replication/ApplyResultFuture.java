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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Result of a write that an apply lane has still to apply (8.16.0). Waiting for it on the thread of that very lane can
 * never succeed: the lane applies the write only after the apply in progress returns. Such a wait fails at once with an
 * {@link IllegalStateException}, instead of stopping the topic until the operation times out.
 *
 * <p>Only a wait that would block is refused. A result already known, an error included, is returned as usual, and so
 * is any wait on another thread.
 *
 * <p>The futures derived from this one by its own methods ({@code thenApply}, {@code copy} and so on) refuse the wait
 * too, for as long as the write is unfinished. {@link CompletableFuture#allOf}, {@link CompletableFuture#anyOf} of two
 * or more futures, {@code minimalCompletionStage().toCompletableFuture()} and the futures derived from another future
 * create a plain future and are not covered: waiting for them on the lane lasts until the operation times out.
 * {@code anyOf} of a single future is a copy of it in JDK 21, and refuses the wait.
 */
final class ApplyResultFuture<T> extends CompletableFuture<T> {

    private final TopicApplyLane lane;
    /** Result of the write itself: this future, or the one it was derived from. */
    private final CompletableFuture<?> write;

    ApplyResultFuture(TopicApplyLane lane) {
        this.lane = lane;
        this.write = this;
    }

    private ApplyResultFuture(TopicApplyLane lane, CompletableFuture<?> write) {
        this.lane = lane;
        this.write = write;
    }

    @Override
    public <U> CompletableFuture<U> newIncompleteFuture() {
        return new ApplyResultFuture<>(lane, write);
    }

    @Override
    public T get() throws InterruptedException, ExecutionException {
        refuseWaitOnLane();
        return super.get();
    }

    @Override
    public T get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
        if (timeout > 0L) {
            refuseWaitOnLane();
        }
        return super.get(timeout, unit);
    }

    @Override
    public T join() {
        refuseWaitOnLane();
        return super.join();
    }

    private void refuseWaitOnLane() {
        if (!isDone() && !write.isDone() && lane.isCurrentThread()) {
            throw lane.reentrantWait();
        }
    }
}
