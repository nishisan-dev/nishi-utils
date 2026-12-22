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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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

    /** Every key must always read as one of its own values, never going back in time. */
    @Test
    void leitoresEscritorECompactacaoSimultaneosSobInterrupcao() throws Exception {
        int keys = 40;
        int minRounds = 30;
        int readers = 3;
        CountDownLatch firstLaps = new CountDownLatch(readers);
        AtomicInteger lastRound = new AtomicInteger();
        AtomicBoolean done = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicInteger compactions = new AtomicInteger();
        Map<String, String> expected = new HashMap<>();
        try (SegmentOffloadStrategy<String, String> segments = open(false)) {
            for (int k = 0; k < keys; k++) {
                segments.put("k" + k, "k" + k + ":0");
            }
            List<Thread> workers = new ArrayList<>();
            for (int i = 0; i < readers; i++) {
                workers.add(worker(done, failure, () -> readUntil(done, firstLaps, segments, keys)));
            }
            workers.add(worker(done, failure, () -> {
                boolean lastPass;
                do {
                    lastPass = done.get(); // one full pass after the last write: there is garbage by then
                    for (int segment = 0; segment < SEGMENTS; segment++) {
                        Object before = logFileKey(segment);
                        segments.compactNow(segment);
                        if (!before.equals(logFileKey(segment))) {
                            compactions.incrementAndGet();
                        }
                    }
                    Thread.interrupted();
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
                } while (!lastPass);
            }));
            Thread writer = worker(done, failure, () -> {
                // Keeps writing until every reader has gone through all the keys.
                for (int round = 1; round <= minRounds || (firstLaps.getCount() > 0 && !done.get()); round++) {
                    Thread.interrupted();
                    for (int k = 0; k < keys; k++) {
                        String key = "k" + k;
                        assertEquals(key + ":" + (round - 1), segments.put(key, key + ":" + round));
                    }
                    lastRound.set(round);
                }
                done.set(true);
            });
            workers.add(writer);
            workers.forEach(Thread::start);
            while (!done.get()) {
                workers.forEach(Thread::interrupt);
                LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(200));
            }
            for (Thread worker : workers) {
                worker.join(20_000);
                assertFalse(worker.isAlive());
            }
            assertNull(failure.get(), () -> "falha: " + failure.get());
            assertEquals(0, firstLaps.getCount(), "todo leitor deve completar uma volta durante as gravações");
            for (int k = 0; k < keys; k++) {
                expected.put("k" + k, "k" + k + ":" + lastRound.get());
            }
            assertTrue(compactions.get() > 0, "nenhuma compactação trocou o arquivo");
            assertEquals(expected, contents(segments));
        }
        try (SegmentOffloadStrategy<String, String> reopened = open(false)) {
            assertEquals(expected, contents(reopened));
        }
    }

    /** Identity of the current log file (the inode, on Linux): a compaction replaces it. */
    private Object logFileKey(int segment) {
        Path log = directory.resolve("map/segment-offload").resolve("seg-00" + segment + ".log");
        try {
            return Files.readAttributes(log, BasicFileAttributes.class).fileKey();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void readUntil(AtomicBoolean done, CountDownLatch firstLaps,
            SegmentOffloadStrategy<String, String> segments, int keys) {
        int[] lastSeen = new int[keys];
        boolean lapped = false;
        while (!done.get()) {
            Thread.interrupted();
            for (int k = 0; k < keys; k++) {
                String value = segments.get("k" + k);
                assertNotNull(value, "k" + k);
                String prefix = "k" + k + ":";
                assertTrue(value.startsWith(prefix), "k" + k + " devolveu " + value);
                int version = Integer.parseInt(value.substring(prefix.length()));
                assertTrue(version >= lastSeen[k], "k" + k + " voltou de " + lastSeen[k] + " para " + version);
                lastSeen[k] = version;
            }
            if (!lapped) {
                lapped = true;
                firstLaps.countDown();
            }
        }
    }

    /** The first failure is kept and stops every worker. */
    private static Thread worker(AtomicBoolean done, AtomicReference<Throwable> failure, Runnable body) {
        Thread thread = new Thread(() -> {
            try {
                body.run();
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
                done.set(true);
            }
        });
        thread.setDaemon(true);
        return thread;
    }
}
