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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** An interrupted caller must not close a segment log, lose a key or bring one back. */
@Timeout(60)
class SegmentOffloadInterruptTest {

    private static final int SEGMENTS = 4;
    private static final int KEYS = 200;

    @TempDir
    Path directory;

    @AfterEach
    void clearInterruptStatus() {
        Thread.interrupted();
    }

    /** No hot cache, so every read reaches the disk, and no automatic compaction. */
    private SegmentOffloadStrategy<String, String> open(boolean fsyncOnWrite) {
        return new SegmentOffloadStrategy<>(directory, "map", SEGMENTS, false, 0, 1.0, fsyncOnWrite);
    }

    private Map<String, String> fill(SegmentOffloadStrategy<String, String> segments) {
        Map<String, String> expected = new HashMap<>();
        for (int i = 0; i < KEYS; i++) {
            segments.put("k" + i, "v" + i);
            expected.put("k" + i, "v" + i);
        }
        return expected;
    }

    private static Map<String, String> contents(SegmentOffloadStrategy<String, String> segments) {
        Map<String, String> found = new HashMap<>();
        segments.forEach(found::put);
        assertEquals(found, new HashMap<>(segments.asMap()), "forEach e entrySet devem concordar");
        assertEquals(found.size(), segments.size());
        return found;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void operacoesEmThreadInterrompidaConcluemEPreservamOSinal(boolean fsyncOnWrite) {
        Map<String, String> expected;
        try (SegmentOffloadStrategy<String, String> segments = open(fsyncOnWrite)) {
            expected = fill(segments);

            Thread.currentThread().interrupt();
            assertEquals("v7", segments.get("k7"));
            assertEquals("v8", segments.put("k8", "updated"));
            assertEquals("v9", segments.remove("k9"));
            assertNull(segments.put("new", "value"));
            expected.put("k8", "updated");
            expected.remove("k9");
            expected.put("new", "value");
            assertEquals(expected, contents(segments));
            assertTrue(Thread.interrupted(), "o sinal de interrupção deve permanecer");

            assertEquals(expected, contents(segments));
            segments.put("after", "value");
            expected.put("after", "value");
        }
        try (SegmentOffloadStrategy<String, String> reopened = open(fsyncOnWrite)) {
            assertEquals(expected, contents(reopened));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void clearEmThreadInterrompidaNaoTrazAsChavesDeVolta(boolean fsyncOnWrite) {
        try (SegmentOffloadStrategy<String, String> segments = open(fsyncOnWrite)) {
            fill(segments);
            Thread.currentThread().interrupt();
            segments.get("k0");
            segments.clear();
            assertTrue(Thread.interrupted());
            assertTrue(segments.isEmpty());
        }
        try (SegmentOffloadStrategy<String, String> reopened = open(fsyncOnWrite)) {
            assertTrue(reopened.isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aberturaCompactacaoEFechamentoEmThreadInterrompida(boolean fsyncOnWrite) throws Exception {
        Map<String, String> expected;
        try (SegmentOffloadStrategy<String, String> segments = open(fsyncOnWrite)) {
            expected = fill(segments);
        }
        Path files = directory.resolve("map/segment-offload");
        for (int i = 0; i < SEGMENTS; i++) {
            Files.delete(files.resolve("seg-00" + i + ".hint")); // force a full replay
        }

        Thread.currentThread().interrupt();
        SegmentOffloadStrategy<String, String> segments = open(fsyncOnWrite);
        assertEquals(expected, contents(segments));
        for (int i = 0; i < KEYS; i++) {
            segments.put("k" + i, "w" + i);
            expected.put("k" + i, "w" + i);
        }
        for (int i = 0; i < SEGMENTS; i++) {
            Path log = files.resolve("seg-00" + i + ".log");
            long before = Files.size(log);
            segments.compactNow(i);
            assertTrue(Files.size(log) < before, "a compactação do segmento " + i + " não ocorreu");
        }
        segments.put("after", "value");
        expected.put("after", "value");
        assertEquals(expected, contents(segments));
        segments.close();
        assertTrue(Thread.interrupted());

        for (int i = 0; i < SEGMENTS; i++) {
            assertTrue(Files.exists(files.resolve("seg-00" + i + ".hint")));
            assertFalse(Files.exists(files.resolve("seg-00" + i + ".log.compacting")));
        }
        try (SegmentOffloadStrategy<String, String> reopened = open(fsyncOnWrite)) {
            assertEquals(expected, contents(reopened));
        }
    }
}
