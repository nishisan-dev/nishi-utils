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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Opening a map on an interrupted thread recovers the same state, and leaves the same files, as
 * opening it on any other thread.
 */
@Timeout(60)
class NMapOpenInterruptTest {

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

    /** Writes entries through a new engine that does not load what is already there. */
    private void append(String prefix, int count) throws IOException {
        NMapPersistence<String, String> persistence =
                new NMapPersistence<>(config(), new ConcurrentHashMap<>(), directory, MAP);
        persistence.start();
        for (int i = 0; i < count; i++) {
            persistence.appendSync(NMapOperationType.PUT, prefix + i, "v" + i);
        }
        persistence.close();
    }

    private static Map<String, String> entries(String... prefixes) {
        Map<String, String> expected = new HashMap<>();
        for (String prefix : prefixes) {
            for (int i = 0; i < 20; i++) {
                expected.put(prefix + i, "v" + i);
            }
        }
        return expected;
    }

    private static Map<String, String> load(Path base) {
        Map<String, String> recovered = new ConcurrentHashMap<>();
        NMapPersistence<String, String> persistence = new NMapPersistence<>(config(), recovered, base, MAP);
        persistence.load();
        assertEquals(0, persistence.failureCount());
        return recovered;
    }

    /** Recovers a copy without interruption, then the original interrupted, and compares both. */
    private void assertInterruptedOpenRecovers(Map<String, String> expected) throws Exception {
        Path reference = directory.resolve("reference");
        Path referenceFiles = Files.createDirectories(reference.resolve(MAP));
        Path files = directory.resolve(MAP);
        for (String name : List.of("wal.log", "wal.log.old", "snapshot.dat", "map.meta")) {
            if (Files.exists(files.resolve(name))) {
                Files.copy(files.resolve(name), referenceFiles.resolve(name));
            }
        }
        assertEquals(expected, load(reference));

        Thread.currentThread().interrupt();
        assertEquals(expected, load(directory));
        assertTrue(Thread.currentThread().isInterrupted(), "o sinal deve permanecer depois da carga");
        assertArrayEquals(Files.readAllBytes(referenceFiles.resolve("wal.log")),
                Files.readAllBytes(files.resolve("wal.log")), "o WAL recuperado não pode mudar");
        assertFalse(Files.exists(files.resolve("wal.log.old")));

        try (NMap<String, String> map = NMap.open(directory, MAP, config())) {
            assertTrue(Thread.interrupted(), "o sinal deve permanecer depois da abertura");
            assertEquals(expected, map.snapshot());
            map.put("after", "open");
        }
        Map<String, String> withLastWrite = new HashMap<>(expected);
        withLastWrite.put("after", "open");
        assertEquals(withLastWrite, load(directory));
    }

    @Test
    void openInterrompidoRecuperaOWal() throws Exception {
        append("k", 20);
        assertInterruptedOpenRecovers(entries("k"));
    }

    @Test
    void openInterrompidoRecuperaSnapshotEWal() throws Exception {
        Map<String, String> state = new ConcurrentHashMap<>(entries("snap"));
        NMapPersistence<String, String> persistence = new NMapPersistence<>(config(), state, directory, MAP);
        persistence.start();
        persistence.forceSnapshot();
        persistence.close();
        append("tail", 20);
        assertInterruptedOpenRecovers(entries("snap", "tail"));
    }

    @Test
    void openInterrompidoJuntaOWalAntigoAoNovo() throws Exception {
        append("old", 20);
        Files.move(directory.resolve(MAP).resolve("wal.log"), directory.resolve(MAP).resolve("wal.log.old"));
        append("new", 20);
        assertInterruptedOpenRecovers(entries("old", "new"));
    }

    /** One tail per truncation condition of the replay. */
    @ParameterizedTest
    @ValueSource(strings = {
            "0708",                 // shorter than the length prefix
            "ffffffff01",           // negative length
            "7fffffff01",           // length above the limit
            "0000001001020304",     // entry cut short
            "0000000401020304"})    // complete entry that cannot be decoded
    void openInterrompidoTruncaAMesmaCaudaRasgada(String tail) throws Exception {
        append("k", 20);
        Path wal = directory.resolve(MAP).resolve("wal.log");
        long intact = Files.size(wal);
        Files.write(wal, HexFormat.of().parseHex(tail), StandardOpenOption.APPEND);

        assertInterruptedOpenRecovers(entries("k"));
        assertEquals(intact, Files.size(directory.resolve("reference").resolve(MAP).resolve("wal.log")),
                "só a cauda rasgada deve ser cortada");
    }

    @Test
    void openInterrompidoTruncaACaudaDoWalAntigoAntesDeJuntar() throws Exception {
        append("old", 20);
        Path old = directory.resolve(MAP).resolve("wal.log.old");
        Files.move(directory.resolve(MAP).resolve("wal.log"), old);
        Files.write(old, new byte[] {7, 8, 9}, StandardOpenOption.APPEND);
        append("new", 20);
        assertInterruptedOpenRecovers(entries("old", "new"));
    }
}
