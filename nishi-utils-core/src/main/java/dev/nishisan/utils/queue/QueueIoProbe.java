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

import java.io.IOException;

/**
 * Internal observation point of the disk steps of an {@link NQueue}. Tests install a {@link Hook} to fail
 * a step before or after it reached the disk, or to copy the directory there and reopen the copy, which is
 * what a crash at that step would leave. Without a hook it costs one volatile read per step.
 */
final class QueueIoProbe {

    /** Disk steps of the queue, in no particular order. */
    enum Step {
        /** Reading a record or a header from {@code data.log}. */
        DATA_READ,
        /** Appending records to {@code data.log}. */
        DATA_WRITE,
        /** Syncing {@code data.log}. */
        DATA_SYNC,
        /** Cutting off {@code data.log} what a failed append left there. */
        DATA_TRUNCATE,
        /** Writing {@code queue.meta}; already durable on return when fsync is on. */
        META_WRITE,
        /** Syncing {@code queue.meta} on demand. */
        META_SYNC,
        /** Copying a block of live records to {@code data.log.compacting}. */
        COMPACTION_COPY,
        /** Syncing {@code data.log.compacting}. */
        COMPACTION_SYNC,
        /** Renaming {@code data.log.compacting} over {@code data.log}; completes once the queue adopted the file. */
        DATA_SWAP,
        /** Syncing the queue directory. */
        DIRECTORY_SYNC
    }

    @FunctionalInterface
    interface Hook {
        /**
         * @param step      the disk step
         * @param completed {@code false} right before the step, {@code true} right after it took effect
         * @throws IOException to make the step fail for the caller
         */
        void at(Step step, boolean completed) throws IOException;
    }

    private volatile Hook hook;

    void install(Hook newHook) {
        this.hook = newHook;
    }

    void before(Step step) throws IOException {
        Hook current = hook;
        if (current != null) {
            current.at(step, false);
        }
    }

    void after(Step step) throws IOException {
        Hook current = hook;
        if (current != null) {
            current.at(step, true);
        }
    }
}
