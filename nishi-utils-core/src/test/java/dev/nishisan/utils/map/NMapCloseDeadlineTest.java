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
package dev.nishisan.utils.map;

import dev.nishisan.utils.map.NMapCloseInterruptTest.GatedValue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The bound of {@code close()}, on a clock that only the test moves. The bound is far longer than
 * the test timeout: a wait that restarts it hangs, whatever the load of the host.
 */
@Timeout(60)
class NMapCloseDeadlineTest {

    private static final long BOUND_SECONDS = 1_000;

    @TempDir
    Path directory;

    private final Map<String, Serializable> state = new ConcurrentHashMap<>(Map.of("key", "v"));
    private final ManualClock clock = new ManualClock();

    @BeforeEach
    void armGate() {
        GatedValue.entered = new CountDownLatch(1);
        GatedValue.release = new CountDownLatch(1);
    }

    @AfterEach
    void releaseGate() {
        GatedValue.release.countDown();
    }

    @Test
    void prazoVencidoContinuaLancandoComOSinalPreservado() throws Exception {
        NMapPersistence<String, Serializable> persistence = start();
        holdWriter(persistence);
        Closer closer = new Closer(persistence);
        closer.awaitWriterJoin();

        clock.setSeconds(BOUND_SECONDS - 400);
        closer.interruptAndExpectToKeepWaiting();
        clock.setSeconds(BOUND_SECONDS);
        closer.interrupt();
        closer.join();

        closer.assertFailedWith("writer for map did not terminate");
        assertTrue(persistence.walOpen(), "a gravadora viva continua dona do WAL");
        GatedValue.release.countDown();
        persistence.nanoClock(System::nanoTime);
        persistence.close();
        assertFalse(persistence.walOpen());
    }

    @Test
    void umSoPrazoLimitaAEsperaPelaGravadoraEPeloCheckpoint() throws Exception {
        NMapPersistence<String, Serializable> persistence = start();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        NMapCloseInterruptTest.holdSnapshot(persistence, entered, release);
        AtomicReference<Throwable> checkpointFailure = new AtomicReference<>();
        Thread checkpointer = NMapCloseInterruptTest.checkpointOn(persistence, checkpointFailure);
        try {
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            holdWriter(persistence);
            Closer closer = new Closer(persistence);
            closer.awaitWriterJoin();

            clock.setSeconds(BOUND_SECONDS - 400); // the writer uses part of the bound
            closer.interruptAndExpectToKeepWaiting();
            GatedValue.release.countDown();
            closer.awaitWhileAlive(persistence::checkpointHasWaiters);
            closer.interruptAndExpectToKeepWaiting();
            clock.setSeconds(BOUND_SECONDS); // and the checkpoint only has what is left of it
            closer.interrupt();
            closer.join();

            closer.assertFailedWith("checkpoint did not terminate");
        } finally {
            release.countDown();
        }
        checkpointer.join();
        assertNull(checkpointFailure.get());
        persistence.nanoClock(System::nanoTime);
        persistence.close();
        assertFalse(persistence.walOpen());
    }

    private NMapPersistence<String, Serializable> start() {
        NMapConfig config = NMapConfig.builder().mode(NMapPersistenceMode.ASYNC_NO_FSYNC)
                .snapshotIntervalTime(Duration.ZERO).batchTimeout(Duration.ofMillis(5)).build();
        NMapPersistence<String, Serializable> persistence =
                new NMapPersistence<>(config, state, directory, "map");
        persistence.closeJoinTimeoutMillis(TimeUnit.SECONDS.toMillis(BOUND_SECONDS));
        persistence.nanoClock(clock);
        persistence.start();
        return persistence;
    }

    private static void holdWriter(NMapPersistence<String, Serializable> persistence) throws InterruptedException {
        persistence.appendAsync(NMapOperationType.PUT, "gated", new GatedValue());
        assertTrue(GatedValue.entered.await(10, TimeUnit.SECONDS));
    }

    private static final class ManualClock implements LongSupplier {
        private final AtomicLong nanos = new AtomicLong();
        private final AtomicLong reads = new AtomicLong();

        @Override
        public long getAsLong() {
            long now = nanos.get();
            reads.incrementAndGet();
            return now;
        }

        void setSeconds(long seconds) {
            nanos.set(TimeUnit.SECONDS.toNanos(seconds));
        }

        long reads() {
            return reads.get();
        }
    }

    /** Runs {@code close()} on its own thread. */
    private final class Closer {
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private volatile boolean statusKept;
        private final Thread thread;

        Closer(NMapPersistence<?, ?> persistence) {
            thread = new Thread(() -> {
                try {
                    persistence.close();
                } catch (Throwable t) {
                    failure.set(t);
                }
                statusKept = Thread.currentThread().isInterrupted();
            });
            thread.setDaemon(true);
            thread.start();
        }

        void awaitWhileAlive(BooleanSupplier condition) throws InterruptedException {
            while (thread.isAlive() && !condition.getAsBoolean()) {
                Thread.sleep(5);
            }
        }

        /** The first timed wait of {@code close()} is the one for the writer. */
        void awaitWriterJoin() throws InterruptedException {
            awaitWhileAlive(() -> thread.getState() == Thread.State.TIMED_WAITING);
        }

        void interrupt() {
            thread.interrupt();
        }

        /** Going back to the clock is what tells a resumed wait from an abandoned one. */
        void interruptAndExpectToKeepWaiting() throws InterruptedException {
            long reads = clock.reads();
            thread.interrupt();
            awaitWhileAlive(() -> clock.reads() > reads);
            assertTrue(clock.reads() > reads, "close voltou na interrupção, antes do prazo");
        }

        void join() throws InterruptedException {
            thread.join();
        }

        void assertFailedWith(String message) {
            IOException timeout = assertInstanceOf(IOException.class, failure.get());
            assertTrue(timeout.getMessage().contains(message), timeout.getMessage());
            assertTrue(statusKept, "o sinal de interrupção deve permanecer");
        }
    }
}
