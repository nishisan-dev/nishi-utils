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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A thread interruption must neither fail a checkpoint nor fail-stop the persistence engine,
 * while a real I/O failure still does.
 */
@Timeout(60)
class NMapCheckpointInterruptTest {

    private static final String MAP = "map";
    /** Sync points of one explicit checkpoint, in order. The engine contract the hook relies on. */
    private static final List<String> CHECKPOINT_SYNC_POINTS = List.of(
            "wal.log", MAP,                 // rotated WAL and its directory entry
            "snapshot.dat.tmp",
            "snapshot.pending", MAP,        // marker
            MAP, MAP, MAP,                  // installed snapshot, old WAL removal, marker removal
            "map.meta", MAP);

    @TempDir
    Path directory;

    private final Map<String, String> state = new ConcurrentHashMap<>();

    @AfterEach
    void clearInterruptStatus() {
        Thread.interrupted();
    }

    private NMapConfig config() {
        return NMapConfig.builder().mode(NMapPersistenceMode.ASYNC_WITH_FSYNC)
                .snapshotIntervalTime(Duration.ZERO).batchTimeout(Duration.ofMillis(5)).build();
    }

    private NMapPersistence<String, String> start(NMapConfig config) {
        NMapPersistence<String, String> persistence = new NMapPersistence<>(config, state, directory, MAP);
        persistence.start();
        assertEquals(0, persistence.failureCount());
        return persistence;
    }

    private void putSync(NMapPersistence<String, String> persistence, String key, String value) {
        state.put(key, value);
        persistence.appendSync(NMapOperationType.PUT, key, value);
    }

    private void putAsync(NMapPersistence<String, String> persistence, String key, String value) {
        state.put(key, value);
        persistence.appendAsync(NMapOperationType.PUT, key, value);
    }

    private Map<String, String> reopen() {
        Map<String, String> recovered = new ConcurrentHashMap<>();
        NMapPersistence<String, String> reopened = new NMapPersistence<>(config(), recovered, directory, MAP);
        reopened.load();
        assertEquals(0, reopened.failureCount());
        return recovered;
    }

    private void assertCheckpointFilesAreSettled() {
        Path map = directory.resolve(MAP);
        assertTrue(Files.exists(map.resolve("snapshot.dat")));
        assertFalse(Files.exists(map.resolve("wal.log.old")));
        assertFalse(Files.exists(map.resolve("snapshot.pending")));
        assertFalse(Files.exists(map.resolve("snapshot.dat.tmp")));
    }

    @Test
    void forceSnapshotEmThreadJaInterrompidaConcluiEPreservaOSinal() throws Exception {
        NMapPersistence<String, String> persistence = start(config());
        putSync(persistence, "before", "1");

        Thread.currentThread().interrupt();
        persistence.forceSnapshot();
        assertTrue(Thread.interrupted(), "o sinal de interrupção deve permanecer na volta");

        assertCheckpointFilesAreSettled();
        assertEquals(0, persistence.failureCount());
        putSync(persistence, "after-sync", "2");
        putAsync(persistence, "after-async", "3");
        persistence.close();
        assertEquals(Map.of("before", "1", "after-sync", "2", "after-async", "3"), reopen());
    }

    @Test
    void forceSnapshotInterrompidoEmCadaPontoDeSincronizacaoConclui() throws Exception {
        NMapPersistence<String, String> persistence = start(config());
        for (int point = 0; point < CHECKPOINT_SYNC_POINTS.size(); point++) {
            int interruptedPoint = point;
            putSync(persistence, "before-" + point, "v");
            List<String> visited = new ArrayList<>();
            persistence.checkpointFaultInjector(path -> {
                if (visited.size() == interruptedPoint) Thread.currentThread().interrupt();
                visited.add(path.getFileName().toString());
            });

            persistence.forceSnapshot();
            assertTrue(Thread.interrupted(), "sinal perdido no ponto " + point);

            persistence.checkpointFaultInjector(path -> { });
            assertEquals(CHECKPOINT_SYNC_POINTS, visited, "pontos, caminhos e ordem não podem mudar");
            assertCheckpointFilesAreSettled();
            putSync(persistence, "after-" + point, "v");
            assertEquals(0, persistence.failureCount(), "falha registrada no ponto " + point);
        }
        persistence.close();
        assertEquals(2 * CHECKPOINT_SYNC_POINTS.size(), state.size());
        assertEquals(state, reopen());
    }

    @Test
    void checkpointsSeguidosEmThreadSempreInterrompidaNaoParamAPersistencia() throws Exception {
        NMapPersistence<String, String> persistence = start(config());
        Thread.currentThread().interrupt();
        for (int i = 0; i < 20; i++) {
            putSync(persistence, "key-" + i, "v" + i);
            persistence.forceSnapshot();
            assertTrue(Thread.currentThread().isInterrupted());
        }
        Thread.interrupted();
        assertEquals(0, persistence.failureCount());
        persistence.close();
        assertEquals(state, reopen());
    }

    @Test
    void interrupcoesVindasDeOutraThreadDuranteOCheckpointNaoOFazemFalhar() throws Exception {
        NMapPersistence<String, String> persistence = start(config());
        Thread checkpointer = Thread.currentThread();
        Thread interrupter = new Thread(() -> {
            // Fewer interrupts than the engine's bound of directory sync attempts (64), so a slow
            // disk cannot turn this into the "interrupted continuously" case.
            for (int i = 0; i < 60; i++) {
                checkpointer.interrupt();
                try {
                    Thread.sleep(2);
                } catch (InterruptedException e) {
                    return;
                }
            }
        });
        interrupter.start();
        for (int i = 0; i < 30; i++) {
            putSync(persistence, "key-" + i, "v" + i);
            persistence.forceSnapshot();
        }
        while (interrupter.isAlive()) {
            try {
                interrupter.join();
            } catch (InterruptedException e) {
                // Expected: the interrupter targets this thread until it ends.
            }
        }
        Thread.interrupted();
        assertEquals(0, persistence.failureCount());
        persistence.close();
        assertEquals(state, reopen());
    }

    @Test
    void checkpointPeriodicoInterrompidoNaoParaOGravador() throws Exception {
        NMapConfig periodic = NMapConfig.builder().mode(NMapPersistenceMode.ASYNC_WITH_FSYNC)
                .snapshotIntervalOperations(1).snapshotIntervalTime(Duration.ZERO)
                .batchTimeout(Duration.ofMillis(5)).build();
        NMapPersistence<String, String> persistence = start(periodic);
        AtomicInteger metadataSyncs = new AtomicInteger();
        persistence.checkpointFaultInjector(path -> {
            Thread.currentThread().interrupt(); // the writer thread owns the periodic checkpoint
            if (path.getFileName().toString().equals("map.meta")) metadataSyncs.incrementAndGet();
        });
        for (int round = 1; round <= 3; round++) {
            putAsync(persistence, "key-" + round, "v");
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (metadataSyncs.get() < round && System.nanoTime() < deadline) Thread.sleep(5);
            assertTrue(metadataSyncs.get() >= round, "checkpoint periódico " + round + " não ocorreu");
        }
        persistence.checkpointFaultInjector(path -> { });
        putAsync(persistence, "tail", "v");
        persistence.close();
        assertEquals(0, persistence.failureCount());
        assertEquals(state, reopen());
    }

    @Test
    void falhaRealComThreadInterrompidaContinuaParandoAPersistencia() throws Exception {
        for (int point = 0; point < CHECKPOINT_SYNC_POINTS.size(); point++) {
            int failingPoint = point;
            String map = MAP + "-" + point;
            Map<String, String> data = new ConcurrentHashMap<>();
            NMapPersistence<String, String> persistence = new NMapPersistence<>(config(), data, directory, map);
            persistence.start();
            data.put("confirmed", "v");
            persistence.appendSync(NMapOperationType.PUT, "confirmed", "v");
            IOException diskFailure = new IOException("injected disk failure");
            AtomicInteger visited = new AtomicInteger();
            persistence.checkpointFaultInjector(path -> {
                if (visited.getAndIncrement() == failingPoint) throw diskFailure;
            });

            Thread.currentThread().interrupt();
            assertSame(diskFailure, assertThrows(IOException.class, persistence::forceSnapshot));
            assertTrue(Thread.interrupted(), "sinal perdido na falha do ponto " + point);

            assertEquals(1, persistence.failureCount());
            assertThrows(IllegalStateException.class,
                    () -> persistence.appendSync(NMapOperationType.PUT, "rejected", "v"));
            persistence.checkpointFaultInjector(path -> { });
            assertThrows(IOException.class, persistence::close);

            Map<String, String> recovered = new ConcurrentHashMap<>();
            NMapPersistence<String, String> reopened = new NMapPersistence<>(config(), recovered, directory, map);
            reopened.load();
            assertEquals(0, reopened.failureCount());
            assertEquals(Map.of("confirmed", "v"), recovered, "ponto " + point);
        }
    }

    @Test
    void startEmThreadInterrompidaAbreOWal() throws Exception {
        Thread.currentThread().interrupt();
        NMapPersistence<String, String> persistence = start(config());
        assertTrue(Thread.interrupted());
        assertTrue(persistence.walOpen());
        putSync(persistence, "key", "v");
        persistence.close();
        assertEquals(Map.of("key", "v"), reopen());
    }
}
