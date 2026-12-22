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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.io.Serializable;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An interrupted {@code close()} must wait for the writer and the checkpoint, so that the map can
 * be reopened at once with every admitted write and with a single owner of the WAL.
 */
@Timeout(60)
class NMapCloseInterruptTest {

    private static final int PENDING = 200;

    @TempDir
    Path directory;

    @BeforeEach
    void armGate() {
        GatedValue.entered = new CountDownLatch(1);
        GatedValue.release = new CountDownLatch(1);
    }

    @AfterEach
    void releaseEverything() {
        GatedValue.release.countDown();
        Thread.interrupted();
    }

    private static NMapConfig config(NMapPersistenceMode mode) {
        return NMapConfig.builder().mode(mode).batchSize(8)
                .snapshotIntervalTime(Duration.ZERO).batchTimeout(Duration.ofMillis(5)).build();
    }

    /** Opens a map whose writer is stuck on the first entry, with every other write still queued. */
    private NMap<String, Serializable> openWithPendingWrites(NMapPersistenceMode mode) throws Exception {
        NMap<String, Serializable> map = NMap.open(directory, "map", config(mode));
        map.put("gated", new GatedValue());
        assertTrue(GatedValue.entered.await(10, TimeUnit.SECONDS));
        for (int i = 0; i < PENDING; i++) {
            map.put("k" + i, "v" + i);
        }
        return map;
    }

    private void assertReopensComplete(NMapPersistenceMode mode) throws Exception {
        try (NMap<String, Serializable> reopened = NMap.open(directory, "map", config(mode))) {
            assertEquals(PENDING + 1, reopened.size());
            for (int i = 0; i < PENDING; i++) {
                assertEquals("v" + i, reopened.get("k" + i).orElse(null));
            }
        }
    }

    private static Thread later(long millis, Runnable action) {
        Thread thread = new Thread(() -> {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                return;
            }
            action.run();
        });
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    @ParameterizedTest
    @EnumSource(value = NMapPersistenceMode.class, names = {"ASYNC_NO_FSYNC", "ASYNC_WITH_FSYNC"})
    void closeComSinalLigadoEsperaAGravadoraEPermiteReabrirNaHora(NMapPersistenceMode mode) throws Exception {
        NMap<String, Serializable> map = openWithPendingWrites(mode);
        later(200, GatedValue.release::countDown);

        Thread.currentThread().interrupt();
        map.close();
        assertTrue(Thread.interrupted(), "o sinal de interrupção deve permanecer");

        assertReopensComplete(mode);
    }

    @ParameterizedTest
    @EnumSource(value = NMapPersistenceMode.class, names = {"ASYNC_NO_FSYNC", "ASYNC_WITH_FSYNC"})
    void closeInterrompidoDuranteAEsperaContinuaEsperando(NMapPersistenceMode mode) throws Exception {
        NMap<String, Serializable> map = openWithPendingWrites(mode);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean statusKept = new AtomicBoolean();
        Thread closer = new Thread(() -> {
            try {
                map.close();
            } catch (Throwable t) {
                failure.set(t);
            }
            statusKept.set(Thread.currentThread().isInterrupted());
        });
        closer.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (closer.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        for (int i = 0; i < 3; i++) {
            closer.interrupt();
            closer.join(100);
            assertTrue(closer.isAlive(), "close não pode voltar com a gravadora viva");
        }

        GatedValue.release.countDown();
        closer.join(10_000);
        assertFalse(closer.isAlive());
        assertNull(failure.get());
        assertTrue(statusKept.get());
        assertReopensComplete(mode);
    }

    @Test
    void closeComSinalLigadoEsperaOCheckpointEmAndamento() throws Exception {
        Map<String, String> state = new ConcurrentHashMap<>(Map.of("key", "v"));
        NMapPersistence<String, String> persistence =
                new NMapPersistence<>(config(NMapPersistenceMode.ASYNC_WITH_FSYNC), state, directory, "map");
        persistence.start();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        holdSnapshot(persistence, entered, release);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread checkpointer = checkpointOn(persistence, failure);
        assertTrue(entered.await(10, TimeUnit.SECONDS));
        later(200, release::countDown);

        Thread.currentThread().interrupt();
        persistence.close();
        assertTrue(Thread.interrupted());

        checkpointer.join(10_000);
        assertNull(failure.get());
        assertFalse(persistence.walOpen());
        assertEquals(state, load());
    }

    @Test
    void prazoVencidoContinuaLancandoComOSinalPreservado() throws Exception {
        Map<String, Serializable> state = new ConcurrentHashMap<>();
        NMapPersistence<String, Serializable> persistence =
                new NMapPersistence<>(config(NMapPersistenceMode.ASYNC_NO_FSYNC), state, directory, "map");
        persistence.start();
        persistence.appendAsync(NMapOperationType.PUT, "gated", new GatedValue());
        assertTrue(GatedValue.entered.await(10, TimeUnit.SECONDS));
        persistence.closeJoinTimeoutMillis(500);

        Thread.currentThread().interrupt();
        // A wait restarted by each interrupt would last longer than the interrupts, 4 s.
        try (Interrupter interrupter = new Interrupter(Thread.currentThread(), 40)) {
            long start = System.nanoTime();
            IOException failure = assertThrows(IOException.class, persistence::close);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(failure.getMessage().contains("did not terminate"), failure.getMessage());
            assertTrue(elapsedMillis >= 490 && elapsedMillis < 3_000, elapsedMillis + " ms");
        }
        assertTrue(persistence.walOpen(), "a gravadora viva continua dona do WAL");

        GatedValue.release.countDown();
        persistence.closeJoinTimeoutMillis(10_000);
        persistence.close();
        assertFalse(persistence.walOpen());
    }

    @Test
    void umSoPrazoLimitaAEsperaPelaGravadoraEPeloCheckpoint() throws Exception {
        Map<String, Serializable> state = new ConcurrentHashMap<>(Map.of("key", "v"));
        NMapPersistence<String, Serializable> persistence =
                new NMapPersistence<>(config(NMapPersistenceMode.ASYNC_NO_FSYNC), state, directory, "map");
        persistence.start();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        holdSnapshot(persistence, entered, release);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread checkpointer = checkpointOn(persistence, failure);
        try {
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            persistence.appendAsync(NMapOperationType.PUT, "gated", new GatedValue());
            assertTrue(GatedValue.entered.await(10, TimeUnit.SECONDS));
            persistence.closeJoinTimeoutMillis(4_000);
            later(2_000, GatedValue.release::countDown); // the writer uses half of the bound

            Thread.currentThread().interrupt();
            try (Interrupter interrupter = new Interrupter(Thread.currentThread(), 80)) {
                long start = System.nanoTime();
                IOException timeout = assertThrows(IOException.class, persistence::close);
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue(Thread.currentThread().isInterrupted());
                assertTrue(timeout.getMessage().contains("checkpoint did not terminate"), timeout.getMessage());
                // A second full bound for the checkpoint would take at least 6000 ms.
                assertTrue(elapsedMillis >= 3_990 && elapsedMillis < 5_900, elapsedMillis + " ms");
            }
        } finally {
            release.countDown();
        }
        checkpointer.join(10_000);
        assertNull(failure.get());
        persistence.closeJoinTimeoutMillis(10_000);
        persistence.close();
    }

    /** Interrupts a thread every 100 ms, up to a number of times, until closed by that thread. */
    private static final class Interrupter implements AutoCloseable {
        private final AtomicBoolean stopped = new AtomicBoolean();
        private final Thread thread;

        Interrupter(Thread target, int times) {
            thread = new Thread(() -> {
                for (int i = 0; i < times && !stopped.get(); i++) {
                    target.interrupt();
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            });
            thread.setDaemon(true);
            thread.start();
        }

        /** Leaves the interrupt status of the caller clear. */
        @Override
        public void close() {
            stopped.set(true);
            while (thread.isAlive()) {
                try {
                    thread.join();
                } catch (InterruptedException e) {
                    // Expected: a last interrupt may still arrive.
                }
            }
            Thread.interrupted();
        }
    }

    private static void holdSnapshot(NMapPersistence<?, ?> persistence, CountDownLatch entered,
            CountDownLatch release) {
        persistence.checkpointFaultInjector(path -> {
            if (path.getFileName().toString().equals("snapshot.dat.tmp")) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
            }
        });
    }

    private static Thread checkpointOn(NMapPersistence<?, ?> persistence, AtomicReference<Throwable> failure) {
        Thread thread = new Thread(() -> {
            try {
                persistence.forceSnapshot();
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        thread.start();
        return thread;
    }

    private Map<String, String> load() {
        Map<String, String> recovered = new ConcurrentHashMap<>();
        NMapPersistence<String, String> reopened = new NMapPersistence<>(
                config(NMapPersistenceMode.ASYNC_WITH_FSYNC), recovered, directory, "map");
        reopened.load();
        assertEquals(0, reopened.failureCount());
        return recovered;
    }

    /** A value whose serialization, on the writer thread, waits for the test. */
    private static final class GatedValue implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;
        private static volatile CountDownLatch entered;
        private static volatile CountDownLatch release;

        @Serial
        private void writeObject(ObjectOutputStream out) throws IOException {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            out.defaultWriteObject();
        }
    }
}
