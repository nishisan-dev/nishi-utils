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

import dev.nishisan.utils.map.SegmentOffloadStrategy.IoStep;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Disk errors in {@link SegmentOffloadStrategy}: reported, and without side effects. */
@Timeout(60)
class SegmentOffloadIoFailureTest {

    @TempDir
    Path directory;

    /** No hot cache, so every read reaches the disk; fsync on every write. */
    private SegmentOffloadStrategy<String, String> open(int numSegments, double compactionThreshold) {
        return new SegmentOffloadStrategy<>(directory, "map", numSegments, false, 0, compactionThreshold, true);
    }

    private Path file(String name) {
        return directory.resolve("map/segment-offload").resolve(name);
    }

    private static SegmentOffloadStrategy.IoFaultInjector failing(IoStep failingStep) {
        return (step, path, offset) -> {
            if (step == failingStep) {
                throw new IOException("injected " + step + " failure");
            }
        };
    }

    private static void restoreDisk(SegmentOffloadStrategy<String, String> segments) {
        segments.ioFaultInjector((step, path, offset) -> { });
    }

    private static Map<String, String> contents(SegmentOffloadStrategy<String, String> segments) {
        Map<String, String> found = new HashMap<>();
        segments.forEach(found::put);
        return found;
    }

    /** Opens the directory as after a crash: the live instance has not been closed. */
    private Map<String, String> recoverWithoutClose(int numSegments) throws IOException {
        Path copy = Files.createTempDirectory(directory, "crash");
        Path target = Files.createDirectories(copy.resolve("map/segment-offload"));
        try (var files = Files.list(directory.resolve("map/segment-offload"))) {
            for (Path source : files.toList()) {
                Files.copy(source, target.resolve(source.getFileName()));
            }
        }
        try (SegmentOffloadStrategy<String, String> recovered =
                new SegmentOffloadStrategy<>(copy, "map", numSegments, false, 0, 1.0, true)) {
            return contents(recovered);
        }
    }

    @Test
    void erroDeLeituraLancaEmVezDeResponderVazio() throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            segments.put("a", "1");
            segments.put("b", "2");
            long size = Files.size(file("seg-000.log"));
            segments.ioFaultInjector(failing(IoStep.READ));

            assertThrows(UncheckedIOException.class, () -> segments.get("a"));
            assertThrows(UncheckedIOException.class, () -> segments.forEach((key, value) -> { }));
            assertThrows(UncheckedIOException.class, () -> new HashMap<>(segments.asMap()));
            assertNull(segments.get("missing"), "chave ausente não depende do disco");

            restoreDisk(segments);
            assertEquals(size, Files.size(file("seg-000.log")));
            assertEquals(Map.of("a", "1", "b", "2"), contents(segments));
        }
    }

    /**
     * Makes the record at the start of the current log file permanently unreadable. The new file
     * installed by a compaction is healthy: a bad sector belongs to the old one.
     */
    private static CountDownLatch breakFirstRecord(SegmentOffloadStrategy<String, String> segments,
            CountDownLatch failedCompaction) {
        CountDownLatch swapped = new CountDownLatch(1);
        segments.ioFaultInjector((step, path, offset) -> {
            if (step == IoStep.READ && offset == 0 && swapped.getCount() == 1) {
                if (Thread.currentThread().getName().equals("nmap-segment-compaction")) {
                    failedCompaction.countDown();
                }
                throw new IOException("injected bad sector");
            }
            if (step == IoStep.SWAP) {
                swapped.countDown();
            }
        });
        return swapped;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void registroPermanentementeIlegivelPodeSerSubstituidoOuRemovido(boolean remove) throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            segments.put("a", "1");
            segments.put("b", "old");
            segments.put("b", "2");
            breakFirstRecord(segments, new CountDownLatch(1));
            long size = Files.size(file("seg-000.log"));
            assertThrows(UncheckedIOException.class, () -> segments.get("a"));
            assertThrows(UncheckedIOException.class, () -> contents(segments));
            assertThrows(UncheckedIOException.class, () -> new HashMap<>(segments.asMap()));
            segments.compactNow(0);
            assertEquals(size, Files.size(file("seg-000.log")), "o registro ilegível ainda está vivo");

            Map<String, String> expected = new HashMap<>(Map.of("b", "2"));
            if (remove) {
                assertNull(segments.remove("a"), "o valor anterior não pôde ser lido");
                assertFalse(segments.containsKey("a"));
            } else {
                assertNull(segments.put("a", "new"), "o valor anterior não pôde ser lido");
                expected.put("a", "new");
                assertEquals("new", segments.get("a"));
            }
            assertEquals(expected, contents(segments));

            segments.compactNow(0);
            assertTrue(Files.size(file("seg-000.log")) < size, "o segmento deve voltar a compactar");
            assertEquals(expected, contents(segments));
            assertEquals(expected, recoverWithoutClose(1));
        }
    }

    @Test
    void compactacaoAutomaticaVoltaAoSubstituirORegistroIlegivel() throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 0.5)) {
            segments.put("a", "1");
            CountDownLatch failedCompaction = new CountDownLatch(1);
            CountDownLatch swapped = breakFirstRecord(segments, failedCompaction);
            String value = "x".repeat(1_000);
            for (int i = 0; i < 70; i++) {
                segments.put("k", value);
            }
            assertTrue(failedCompaction.await(10, TimeUnit.SECONDS));
            assertEquals(1, swapped.getCount());

            assertNull(segments.put("a", "2")); // far less than what a failed compaction waits for

            assertTrue(swapped.await(10, TimeUnit.SECONDS));
            assertEquals(Map.of("a", "2", "k", value), contents(segments));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void falhaAoGravarContinuaLancandoMesmoSemOValorAnterior(boolean remove) throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            segments.put("a", "1");
            segments.ioFaultInjector((step, path, offset) -> {
                if (step == IoStep.READ || step == IoStep.WRITE) {
                    throw new IOException("injected " + step + " failure");
                }
            });
            UncheckedIOException failure = assertThrows(UncheckedIOException.class,
                    () -> {
                        if (remove) {
                            segments.remove("a");
                        } else {
                            segments.put("a", "2");
                        }
                    });
            assertEquals("injected WRITE failure", failure.getCause().getMessage());
            restoreDisk(segments);
            assertEquals(Map.of("a", "1"), contents(segments));
        }
    }

    @Test
    void snapshotDoMapaLancaEmVezDeSairIncompleto() throws Exception {
        NMapConfig config = NMapConfig.builder().mode(NMapPersistenceMode.DISABLED)
                .offloadMode(OffloadMode.SEGMENT).hotCacheMaxEntries(0).numSegments(2).build();
        try (NMap<String, String> map = NMap.open(directory, "map", config)) {
            map.put("a", "1");
            SegmentOffloadStrategy<String, String> segments =
                    (SegmentOffloadStrategy<String, String>) map.strategy();
            segments.ioFaultInjector(failing(IoStep.READ));
            assertThrows(UncheckedIOException.class, map::snapshot);
            assertThrows(UncheckedIOException.class, () -> map.get("a"));
            restoreDisk(segments);
            assertEquals(Map.of("a", "1"), map.snapshot());
        }
    }

    @Test
    void iteradorNaoPulaAChaveCujaLeituraFalhou() {
        try (SegmentOffloadStrategy<String, String> segments = open(2, 1.0)) {
            Map<String, String> expected = new HashMap<>();
            for (int i = 0; i < 10; i++) {
                segments.put("k" + i, "v" + i);
                expected.put("k" + i, "v" + i);
            }
            AtomicInteger reads = new AtomicInteger();
            segments.ioFaultInjector((step, path, offset) -> {
                if (step == IoStep.READ && reads.incrementAndGet() % 3 == 0) {
                    throw new IOException("injected READ failure");
                }
            });
            Map<String, String> found = new HashMap<>();
            Iterator<Map.Entry<String, String>> entries = segments.entrySet().iterator();
            int failures = 0;
            while (found.size() < expected.size() && failures < 20) {
                try {
                    Map.Entry<String, String> entry = entries.next();
                    assertNull(found.put(entry.getKey(), entry.getValue()), "entrada repetida");
                } catch (UncheckedIOException e) {
                    failures++;
                }
            }
            assertTrue(failures > 0);
            assertEquals(expected, found);
            assertFalse(entries.hasNext());
        }
    }

    @Test
    void clearQueFalhaMantemOsSegmentosNaoTruncados() throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(4, 1.0)) {
            Map<String, String> kept = new HashMap<>();
            for (int i = 0; i < 100; i++) {
                String key = "k" + i;
                segments.put(key, "v" + i);
                int segment = (int) (Long.parseLong(OffloadLayout.keyHash(key).substring(0, 8), 16) % 4);
                if (segment >= 2) {
                    kept.put(key, "v" + i);
                }
            }
            assertTrue(!kept.isEmpty() && kept.size() < 100);
            segments.ioFaultInjector((step, path, offset) -> {
                if (step == IoStep.TRUNCATE && path.equals(file("seg-002.log"))) {
                    throw new IOException("injected TRUNCATE failure");
                }
            });

            assertThrows(UncheckedIOException.class, segments::clear);

            restoreDisk(segments);
            assertEquals(0, Files.size(file("seg-000.log")));
            assertEquals(0, Files.size(file("seg-001.log")));
            assertEquals(kept.size(), segments.size());
            assertEquals(kept, contents(segments));
            assertEquals(kept, recoverWithoutClose(4), "memória e disco devem concordar");

            segments.clear();
            assertTrue(segments.isEmpty());
            assertEquals(Map.of(), recoverWithoutClose(4));
        }
    }

    @Test
    void clearComFalhaDeSincronizacaoNaoDeixaChaveSemRegistro() {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            segments.put("a", "1");
            segments.ioFaultInjector(failing(IoStep.SYNC));
            assertThrows(UncheckedIOException.class, segments::clear);
            restoreDisk(segments);
            assertFalse(segments.containsKey("a"), "o log já foi truncado");
            segments.put("b", "2");
            assertEquals(Map.of("b", "2"), contents(segments));
        }
    }

    @Test
    void clearApagaOHintAntesDeTruncarOLog() throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            for (int i = 0; i < 5; i++) {
                segments.put("k" + i, "v" + i);
            }
        }
        assertTrue(Files.exists(file("seg-000.hint")));
        long covered = Files.size(file("seg-000.log"));
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            AtomicBoolean hintAtTruncation = new AtomicBoolean();
            segments.ioFaultInjector((step, path, offset) -> {
                if (step == IoStep.TRUNCATE) {
                    hintAtTruncation.set(Files.exists(file("seg-000.hint")));
                }
            });
            segments.clear();
            assertFalse(hintAtTruncation.get());

            Map<String, String> expected = new HashMap<>();
            for (int i = 0; i < 20; i++) {
                segments.put("n" + i, "w" + i);
                expected.put("n" + i, "w" + i);
            }
            // Long enough for the old hint to look valid for the new log.
            assertTrue(Files.size(file("seg-000.log")) > covered);
            assertEquals(expected, recoverWithoutClose(1));
        }
    }

    @Test
    void repetirOClearDoMapaRefazASincronizacaoQueFalhou() throws Exception {
        NMapConfig config = NMapConfig.builder().mode(NMapPersistenceMode.ASYNC_WITH_FSYNC)
                .offloadMode(OffloadMode.SEGMENT).hotCacheMaxEntries(0).numSegments(1).build();
        try (NMap<String, String> map = NMap.open(directory, "map", config)) {
            map.put("a", "1");
            SegmentOffloadStrategy<String, String> segments =
                    (SegmentOffloadStrategy<String, String>) map.strategy();
            segments.ioFaultInjector(failing(IoStep.SYNC));
            assertThrows(UncheckedIOException.class, map::clear);
            assertTrue(map.isEmpty());
            assertThrows(UncheckedIOException.class, map::clear, "o disco ainda falha");

            AtomicInteger syncs = new AtomicInteger();
            segments.ioFaultInjector((step, path, offset) -> {
                if (step == IoStep.SYNC) {
                    syncs.incrementAndGet();
                }
            });
            map.clear();
            assertEquals(1, syncs.get(), "a repetição deve sincronizar o log");
            map.clear();
            assertEquals(1, syncs.get(), "depois de concluir, limpar um mapa vazio não toca no disco");
        }
    }

    @ParameterizedTest
    @EnumSource(value = IoStep.class, names = {"WRITE", "SYNC"})
    void gravacaoQueFalhaNaoDeixaSobraNemMudaOMapa(IoStep failingStep) throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            segments.put("a", "1");
            segments.put("b", "2");
            Path log = file("seg-000.log");
            long size = Files.size(log);
            segments.ioFaultInjector((step, path, offset) -> {
                if (step == failingStep) {
                    if (step == IoStep.WRITE) { // a write cut short by a full disk
                        Files.write(path, new byte[] {0x4E, 0x4D, 0x53, 0x47, 1, 0}, StandardOpenOption.APPEND);
                    }
                    throw new IOException("injected " + step + " failure");
                }
            });

            assertThrows(UncheckedIOException.class, () -> segments.put("a", "never"));
            assertThrows(UncheckedIOException.class, () -> segments.put("new", "never"));
            assertThrows(UncheckedIOException.class, () -> segments.remove("b"));

            restoreDisk(segments);
            assertEquals(size, Files.size(log), "a sobra da gravação deve ser cortada");
            assertEquals(Map.of("a", "1", "b", "2"), contents(segments));
            assertEquals(Map.of("a", "1", "b", "2"), recoverWithoutClose(1));

            segments.put("c", "3");
            assertEquals(Map.of("a", "1", "b", "2", "c", "3"), contents(segments));
            assertEquals(Map.of("a", "1", "b", "2", "c", "3"), recoverWithoutClose(1));
        }
    }

    @Test
    void sobraQueNaoPodeSerCortadaBloqueiaAGravacaoSeguinte() throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            segments.put("a", "1");
            segments.ioFaultInjector((step, path, offset) -> {
                if (step == IoStep.SYNC || step == IoStep.TRUNCATE) {
                    throw new IOException("injected " + step + " failure");
                }
            });
            UncheckedIOException failure =
                    assertThrows(UncheckedIOException.class, () -> segments.put("long", "x".repeat(500)));
            assertEquals(1, failure.getCause().getSuppressed().length);
            long withTail = Files.size(file("seg-000.log"));

            segments.ioFaultInjector(failing(IoStep.TRUNCATE));
            assertThrows(UncheckedIOException.class, () -> segments.put("b", "2"));
            assertEquals(withTail, Files.size(file("seg-000.log")), "não grava por cima da sobra");
            assertEquals(Map.of("a", "1"), contents(segments));

            restoreDisk(segments);
            segments.put("b", "2");
            assertEquals(Map.of("a", "1", "b", "2"), contents(segments));
            assertEquals(Map.of("a", "1", "b", "2"), recoverWithoutClose(1));
        }
    }

    @Test
    void fechamentoCortaASobraPendente() {
        SegmentOffloadStrategy<String, String> segments = open(1, 1.0);
        segments.put("a", "1");
        segments.ioFaultInjector((step, path, offset) -> {
            if (step == IoStep.SYNC || step == IoStep.TRUNCATE) {
                throw new IOException("injected " + step + " failure");
            }
        });
        assertThrows(UncheckedIOException.class, () -> segments.put("never", "x"));
        restoreDisk(segments);
        segments.close();
        try (SegmentOffloadStrategy<String, String> reopened = open(1, 1.0)) {
            assertEquals(Map.of("a", "1"), contents(reopened));
        }
    }

    @Test
    void trocaQueFalhaMantemOLogAnteriorEmUso() throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            segments.put("a", "old");
            segments.put("a", "1");
            segments.put("b", "2");
            long size = Files.size(file("seg-000.log"));
            segments.ioFaultInjector(failing(IoStep.SWAP));
            segments.compactNow(0);

            restoreDisk(segments);
            assertEquals(size, Files.size(file("seg-000.log")));
            assertFalse(Files.exists(file("seg-000.log.compacting")));
            segments.put("c", "3");
            assertEquals(Map.of("a", "1", "b", "2", "c", "3"), contents(segments));
            assertEquals(Map.of("a", "1", "b", "2", "c", "3"), recoverWithoutClose(1));

            segments.compactNow(0);
            assertTrue(Files.size(file("seg-000.log")) < size + size / 3);
            segments.put("d", "4");
            assertEquals(Map.of("a", "1", "b", "2", "c", "3", "d", "4"), contents(segments));
            assertEquals(Map.of("a", "1", "b", "2", "c", "3", "d", "4"), recoverWithoutClose(1));
        }
    }

    @Test
    void falhaNoHintDepoisDaTrocaNaoDesfazACompactacao() throws Exception {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            segments.put("a", "old");
            segments.put("a", "1");
            segments.put("b", "2");
            long size = Files.size(file("seg-000.log"));
            Files.createDirectory(file("seg-000.hint.tmp")); // the hint can no longer be written

            segments.compactNow(0);
            Files.delete(file("seg-000.hint.tmp"));

            assertTrue(Files.size(file("seg-000.log")) < size);
            assertFalse(Files.exists(file("seg-000.hint")));
            segments.put("c", "3");
            assertEquals(Map.of("a", "1", "b", "2", "c", "3"), contents(segments));
            assertEquals(Map.of("a", "1", "b", "2", "c", "3"), recoverWithoutClose(1));
        }
    }

    @Test
    void compactacaoQueFalhaNaoERepetidaACadaGravacao() {
        SegmentOffloadStrategy<String, String> segments = open(1, 0.5);
        AtomicInteger attempts = new AtomicInteger();
        segments.ioFaultInjector((step, path, offset) -> {
            if (step == IoStep.SWAP) {
                attempts.incrementAndGet();
                throw new IOException("injected SWAP failure");
            }
        });
        String value = "x".repeat(1_000);
        for (int i = 0; i < 200; i++) { // a little over 200 KB: at most one attempt per 64 KB
            segments.put("k", value + i);
        }
        assertEquals(value + 199, segments.get("k"));
        segments.close(); // waits for the compaction thread
        assertTrue(attempts.get() >= 1 && attempts.get() <= 4, "tentativas: " + attempts.get());
    }

    @Test
    void esperaParaRepetirACompactacaoTemPisoETeto() {
        long kib = 1024;
        long mib = 1024 * kib;
        assertEquals(64 * kib, SegmentOffloadStrategy.compactionRetryGrowth(100 * kib));
        assertEquals(10 * mib, SegmentOffloadStrategy.compactionRetryGrowth(80 * mib));
        assertEquals(64 * mib, SegmentOffloadStrategy.compactionRetryGrowth(8 * 1024 * mib));
    }

    @Test
    void destroyApagaOsArquivosMesmoSemConseguirTruncar() throws Exception {
        SegmentOffloadStrategy<String, String> segments = open(2, 1.0);
        segments.put("a", "1");
        segments.ioFaultInjector(failing(IoStep.TRUNCATE));
        segments.destroy();
        assertTrue(segments.isEmpty());
        assertFalse(Files.exists(directory.resolve("map/segment-offload")));
    }

    @Test
    void falhaOriginalDaGravacaoChegaComoCausa() {
        try (SegmentOffloadStrategy<String, String> segments = open(1, 1.0)) {
            IOException diskFull = new IOException("No space left on device");
            segments.ioFaultInjector((step, path, offset) -> {
                if (step == IoStep.WRITE) {
                    throw diskFull;
                }
            });
            assertSame(diskFull,
                    assertThrows(UncheckedIOException.class, () -> segments.put("a", "1")).getCause());
        }
    }

    @Test
    void closeInterrompidoNaoCancelaACompactacaoEmAndamento() throws Exception {
        String value = "x".repeat(1_000);
        SegmentOffloadStrategy<String, String> segments = open(1, 0.5);
        CountDownLatch swapping = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean compactionInterrupted = new AtomicBoolean();
        segments.ioFaultInjector((step, path, offset) -> {
            if (step == IoStep.SWAP) {
                swapping.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    compactionInterrupted.set(true);
                }
            }
        });
        segments.put("k", value);
        long recordLength = Files.size(file("seg-000.log"));
        // The last of these appends crosses 64 KB and schedules the compaction.
        long appends = (64 * 1024 + recordLength - 1) / recordLength;
        for (long i = 1; i < appends; i++) {
            segments.put("k", value);
        }
        assertTrue(swapping.await(10, TimeUnit.SECONDS));
        Thread releaser = new Thread(() -> {
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            release.countDown();
        });
        releaser.start();

        Thread.currentThread().interrupt();
        segments.close();
        assertTrue(Thread.interrupted(), "o sinal de interrupção deve permanecer");

        assertFalse(compactionInterrupted.get());
        assertEquals(recordLength, Files.size(file("seg-000.log")), "a compactação deve ter terminado");
        try (SegmentOffloadStrategy<String, String> reopened = open(1, 0.5)) {
            assertEquals(Map.of("k", value), contents(reopened));
        }
    }

    @Test
    void closeCancelaACompactacaoQuePassaDoPrazoSemTocarNoLog() throws Exception {
        SegmentOffloadStrategy<String, String> segments = open(1, 0.5);
        segments.compactionShutdownMillis(100);
        Map<String, String> expected = new HashMap<>();
        for (int i = 0; i < 20; i++) {
            segments.put("k" + i, "v" + i);
            expected.put("k" + i, "v" + i);
        }
        CountDownLatch compacting = new CountDownLatch(1);
        AtomicInteger recordsRead = new AtomicInteger();
        AtomicInteger swaps = new AtomicInteger();
        AtomicBoolean compactionInterrupted = new AtomicBoolean();
        segments.ioFaultInjector((step, path, offset) -> {
            if (step == IoStep.SWAP) {
                swaps.incrementAndGet();
            }
            if (step == IoStep.READ && Thread.currentThread().getName().equals("nmap-segment-compaction")
                    && recordsRead.incrementAndGet() == 1) {
                compacting.countDown();
                // The first record takes as long as close() is willing to wait, and a bit more.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!segments.compactionCancelled() && System.nanoTime() < deadline) {
                    try {
                        Thread.sleep(5);
                    } catch (InterruptedException e) {
                        compactionInterrupted.set(true);
                    }
                }
            }
        });
        String value = "x".repeat(1_000);
        while (Files.size(file("seg-000.log")) < 64 * 1024) { // the last append schedules the compaction
            segments.put("big", value);
        }
        expected.put("big", value);
        assertTrue(compacting.await(10, TimeUnit.SECONDS));
        long size = Files.size(file("seg-000.log"));

        List<LogRecord> logged = new CopyOnWriteArrayList<>();
        Handler collector = new Handler() {
            @Override
            public void publish(LogRecord record) {
                logged.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger logger = Logger.getLogger(SegmentOffloadStrategy.class.getName());
        logger.addHandler(collector);
        try {
            segments.close();
        } finally {
            logger.removeHandler(collector);
        }

        assertEquals(List.of(), logged.stream()
                .filter(record -> record.getThrown() != null || record.getLevel().intValue() >= Level.WARNING.intValue())
                .map(LogRecord::getMessage).toList(), "desistir a pedido do close não é falha");
        assertEquals(1, recordsRead.get(), "deve desistir no registro seguinte");
        assertEquals(0, swaps.get());
        assertFalse(compactionInterrupted.get());
        assertEquals(size, Files.size(file("seg-000.log")));
        assertFalse(Files.exists(file("seg-000.log.compacting")));
        try (SegmentOffloadStrategy<String, String> reopened = open(1, 0.5)) {
            assertEquals(expected, contents(reopened));
        }
    }
}
