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
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Interrupts that land inside a directory sync, after the engine has cleared the interrupt status.
 * That sync is the only checkpoint I/O that still runs through a channel.
 */
@Timeout(60)
class NMapDirectorySyncInterruptTest {

    private static final String MAP = "map";

    @TempDir
    Path directory;

    @AfterEach
    void clearInterruptStatus() {
        Thread.interrupted();
    }

    private static NMapConfig config() {
        return NMapConfig.builder().mode(NMapPersistenceMode.ASYNC_WITH_FSYNC)
                .snapshotIntervalTime(Duration.ZERO).batchTimeout(Duration.ofMillis(5)).build();
    }

    private NMapPersistence<String, String> start(Map<String, String> state) {
        NMapPersistence<String, String> persistence = new NMapPersistence<>(config(), state, directory, MAP);
        persistence.start();
        assertEquals(0, persistence.failureCount());
        return persistence;
    }

    private Map<String, String> reopen() {
        Map<String, String> recovered = new ConcurrentHashMap<>();
        NMapPersistence<String, String> reopened = new NMapPersistence<>(config(), recovered, directory, MAP);
        reopened.load();
        assertEquals(0, reopened.failureCount());
        return recovered;
    }

    /** Interrupts the first attempts to sync each directory and counts directories and attempts. */
    private static final class AttemptInterrupter implements NMapPersistence.CheckpointFaultInjector {
        private final int interruptedAttempts;
        private final AtomicInteger directories = new AtomicInteger();
        private final AtomicInteger attempts = new AtomicInteger();

        AttemptInterrupter(int interruptedAttempts) {
            this.interruptedAttempts = interruptedAttempts;
        }

        @Override
        public void beforeForce(Path path) {
            if (path.getFileName().toString().equals(MAP)) {
                directories.incrementAndGet();
            }
        }

        @Override
        public void insideDirectoryForce(Path path, int attempt) {
            attempts.incrementAndGet();
            if (attempt <= interruptedAttempts) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Test
    void sincronizacaoDoDiretorioInterrompidaNoMeioERefeita() throws Exception {
        Map<String, String> state = new ConcurrentHashMap<>(Map.of("before", "1"));
        NMapPersistence<String, String> persistence = start(state);
        AttemptInterrupter interrupter = new AttemptInterrupter(2);
        persistence.checkpointFaultInjector(interrupter);

        persistence.forceSnapshot();
        assertTrue(Thread.interrupted(), "o sinal recebido no meio deve permanecer");

        assertTrue(interrupter.directories.get() > 0);
        assertEquals(3 * interrupter.directories.get(), interrupter.attempts.get(),
                "duas tentativas perdidas e uma completa por sincronização");
        persistence.checkpointFaultInjector(path -> { });
        assertEquals(0, persistence.failureCount());
        state.put("after", "2");
        persistence.appendSync(NMapOperationType.PUT, "after", "2");
        persistence.close();
        assertEquals(state, reopen());
    }

    @Test
    void interrupcaoSemTreguaTerminaEmFalhaENaoEmLaco() throws Exception {
        Map<String, String> state = new ConcurrentHashMap<>(Map.of("confirmed", "v"));
        NMapPersistence<String, String> persistence = start(state);
        persistence.appendSync(NMapOperationType.PUT, "confirmed", "v");
        AttemptInterrupter interrupter = new AttemptInterrupter(Integer.MAX_VALUE);
        persistence.checkpointFaultInjector(interrupter);

        assertThrows(ClosedByInterruptException.class, persistence::forceSnapshot);
        assertTrue(Thread.interrupted());

        assertEquals(1, interrupter.directories.get());
        assertEquals(64, interrupter.attempts.get());
        assertEquals(1, persistence.failureCount());
        persistence.checkpointFaultInjector(path -> { });
        assertThrows(IOException.class, persistence::close);
        assertEquals(state, reopen());
    }
}
