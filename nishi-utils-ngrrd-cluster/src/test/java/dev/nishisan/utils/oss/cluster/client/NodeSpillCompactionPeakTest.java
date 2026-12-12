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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.oss.cluster.client.SpillBlockCodec.Sample;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Teto do spill (D29, {@code físico + vivo + 2b ≤ teto}) durante a compactação do NQueue. A cópia da compactação
 * ({@code data.log.compacting}) leva o registro do NQueue de cada bloco vivo (cabeçalho e serialização Java do
 * {@code byte[]}), então o {@code vivo} da regra conta esses registros ({@link NodeSpill#recordedLiveBytes}). O pico
 * físico real é o {@code data.log} antigo mais a cópia inteira, que coexistem do fim da fase 1 até o
 * {@code Files.move} da fase 2 ({@code CompactionEngine}); com blocos pequenos, sem os registros na conta, ele passava
 * do teto em até ~28%.
 *
 * <p>O teste enche o spill até o teto pela regra de admissão real, reabastece (com ou sem admissões novas) até a
 * leitura que dispara a compactação (desperdício de 50%, o padrão), segura a thread do spill nessa entrega até a
 * compactação terminar e mede no disco: o maior {@code data.log} antes da compactação (cresce monotonicamente; toda
 * gravação é seguida de uma medição) e a cópia, que vira o {@code data.log} novo. Sem escrita entre a leitura que
 * dispara e o fim da compactação (a thread do spill está parada), a cópia final é exatamente o trecho vivo.</p>
 */
class NodeSpillCompactionPeakTest {

    private static final long WAIT_SECONDS = 30L;

    @TempDir
    Path tempDir;

    /** Pior caso: blocos de 1 amostra e admissões no reabastecimento mantendo a regra no limite. */
    @Test
    void picoComBlocosDeUmaAmostraEAdmissoesNoReabastecimento() throws Exception {
        assertWithinCeiling(run(true, 1, 1, 64L * 1024));
    }

    /** Blocos de 1 amostra sem admissões: o spill cheio só é lido até a compactação. */
    @Test
    void picoComBlocosDeUmaAmostraSemAdmissoes() throws Exception {
        assertWithinCeiling(run(false, 1, 1, 64L * 1024));
    }

    /** Blocos de 10 amostras de 10 séries, com admissões. */
    @Test
    void picoComBlocosDe10AmostrasEAdmissoes() throws Exception {
        assertWithinCeiling(run(true, 10, 10, 4L * 1024 * 1024));
    }

    /** Blocos de 50 amostras de 50 séries, com admissões. */
    @Test
    void picoComBlocosDe50AmostrasEAdmissoes() throws Exception {
        assertWithinCeiling(run(true, 50, 50, 4L * 1024 * 1024));
    }

    /** Caso típico: blocos cheios de 500 amostras (padrão de {@code batchMaxSamples}) de 50 séries, com admissões. */
    @Test
    void picoComBlocosDe500AmostrasEAdmissoes() throws Exception {
        assertWithinCeiling(run(true, 500, 50, 4L * 1024 * 1024));
    }

    private static void assertWithinCeiling(Result result) {
        assertTrue(result.peak <= result.ceiling, result.toString());
    }

    private Result run(boolean admit, int batch, int series, long ceiling) throws Exception {
        Path dir = tempDir.resolve("spill-a");
        Path segment = dir.resolve("seg-0");
        PeakDisk disk = new PeakDisk(segment);
        ReentrantLock lock = new ReentrantLock();
        Condition spaceAvailable = lock.newCondition();
        RefillSink sink = new RefillSink(ceiling, segment, disk, admit, batch, series);
        NodeSpill spill = new NodeSpill("storage-a", dir, lock, spaceAvailable, batch, 10L, Clock.systemUTC(), disk,
                sink, true);
        sink.spill = spill;
        sink.lock = lock;
        spill.start();
        try {
            // 1. Nó parado: enche o spill até o teto pela regra de admissão (D29).
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (!spill.isFull()) {
                assertTrue(System.nanoTime() < deadline, "spill não encheu");
                lock.lock();
                try {
                    if (spill.acceptsLocked()) {
                        spill.addLocked(sink.nextSample());
                    } else {
                        spaceAvailable.await(20, TimeUnit.MILLISECONDS);
                    }
                } finally {
                    lock.unlock();
                }
            }
            // 2. O nó volta: reabastecimento até a leitura que dispara a compactação.
            sink.refill = true;
            lock.lock();
            try {
                spill.signalWorkLocked();
            } finally {
                lock.unlock();
            }
            assertTrue(sink.measured.await(WAIT_SECONDS, TimeUnit.SECONDS), "compactação não observada: " + sink.error);
            assertTrue(sink.error == null, String.valueOf(sink.error));
            Result result = sink.result;
            result.ceiling = ceiling;
            return result;
        } finally {
            spill.stop(5_000L);
        }
    }

    /** Medições do pico. */
    static final class Result {
        long ceiling;
        long dataLogBefore;
        long copy;
        long others;
        long peak;
        long sampledPeak;
        long blocks;
        long blockBytes;
        long liveAtTrigger;
        long physicalRuleAtTrigger;

        @Override
        public String toString() {
            double overheadPerRecord = blocks == 0 ? 0 : (double) (dataLogBefore - blockBytes) / blocks;
            return String.format(Locale.ROOT,
                    "pico=%d teto=%d excesso=%d (%.2f%%) | data.log antigo=%d cópia=%d outros=%d | pico amostrado=%d"
                            + " | blocos gravados no seg-0=%d bytes de bloco=%d (média %.1f B/bloco) registro=%.1f"
                            + " B/bloco | na compactação: vivo=%d, físico (última medição)=%d,"
                            + " físico+vivo=%d",
                    peak, ceiling, peak - ceiling, 100.0 * (peak - ceiling) / ceiling, dataLogBefore, copy, others,
                    sampledPeak, blocks, blockBytes, blocks == 0 ? 0.0 : (double) blockBytes / blocks,
                    overheadPerRecord, liveAtTrigger, physicalRuleAtTrigger,
                    physicalRuleAtTrigger + liveAtTrigger);
        }
    }

    /** Sonda real que guarda o maior {@code data.log} do segmento antes da compactação. */
    private static final class PeakDisk implements SpillSizing.Disk {
        final Path segment;
        final AtomicLong maxDataLog = new AtomicLong();
        volatile boolean triggered;

        PeakDisk(Path segment) {
            this.segment = segment;
        }

        @Override
        public SpillSizing.Usage directoryUsage(Path dir) throws IOException {
            SpillSizing.Usage usage = SpillSizing.REAL_DISK.directoryUsage(dir);
            if (!triggered && !Files.exists(segment.resolve("data.log.compacting"))) {
                maxDataLog.accumulateAndGet(size(segment.resolve("data.log")), Math::max);
            }
            return usage;
        }

        @Override
        public long usableBytes(Path dir) {
            return 100L << 30;
        }
    }

    private static long size(Path file) {
        try {
            return Files.size(file);
        } catch (NoSuchFileException e) {
            return 0L;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static long directoryTotal(Path dir) throws IOException {
        for (;;) {
            try (Stream<Path> files = Files.walk(dir)) {
                return files.filter(Files::isRegularFile).mapToLong(file -> size(file)).sum();
            } catch (UncheckedIOException e) {
                // A compactação apaga a cópia no meio da varredura: mede de novo.
                if (!(e.getCause() instanceof NoSuchFileException)) {
                    throw e;
                }
            }
        }
    }

    /**
     * Nó que volta: aceita tudo (reabastecimento). Na entrega seguinte à leitura que dispara a compactação, segura a
     * thread do spill até a compactação terminar e mede; antes disso, com {@code admit}, admite um bloco novo por
     * bloco entregue enquanto o spill aceitar.
     */
    private static final class RefillSink implements NodeSpill.Sink {
        final long ceiling;
        final Path segment;
        final PeakDisk disk;
        final boolean admit;
        final int batch;
        final int series;
        final CountDownLatch measured = new CountDownLatch(1);
        final AtomicLong blocksBeforeTrigger = new AtomicLong();
        final AtomicLong bytesBeforeTrigger = new AtomicLong();
        volatile NodeSpill spill;
        volatile ReentrantLock lock;
        volatile boolean refill;
        volatile Result result;
        volatile String error;
        long seq;
        long delivered;

        RefillSink(long ceiling, Path segment, PeakDisk disk, boolean admit, int batch, int series) {
            this.ceiling = ceiling;
            this.segment = segment;
            this.disk = disk;
            this.admit = admit;
            this.batch = batch;
            this.series = series;
        }

        synchronized Sample nextSample() {
            long n = seq++;
            int s = (int) (n % series);
            return new Sample(new SeriesWrite("k" + s, "a", 1_000L + n, n, "g"), 0L, s, n / series);
        }

        @Override
        public NodeSpill.Outcome drain(Sample sample, boolean onlyRedirected) {
            if (onlyRedirected) {
                return NodeSpill.Outcome.KEPT;
            }
            delivered++;
            if (disk.triggered || result != null) {
                return NodeSpill.Outcome.DELIVERED;
            }
            try {
                if (compactionStarted()) {
                    disk.triggered = true;
                    measure();
                } else if (admit && delivered % batch == 0) {
                    ReentrantLock l = lock;
                    l.lock();
                    try {
                        for (int i = 0; i < batch && spill.acceptsLocked(); i++) {
                            spill.addLocked(nextSample());
                        }
                    } finally {
                        l.unlock();
                    }
                }
            } catch (Exception | AssertionError e) {
                error = e.toString();
                measured.countDown();
            }
            return NodeSpill.Outcome.DELIVERED;
        }

        /** A última leitura disparou a compactação (ou ela já terminou e encolheu o {@code data.log}). */
        private boolean compactionStarted() throws IOException {
            if (Files.exists(segment.resolve("data.log.compacting"))) {
                return true;
            }
            long dataLog = size(segment.resolve("data.log"));
            if (dataLog < disk.maxDataLog.get()) {
                return true;
            }
            ByteBuffer meta = ByteBuffer.wrap(Files.readAllBytes(segment.resolve("queue.meta")));
            long consumer = meta.getLong(Integer.BYTES + Short.BYTES);
            long producer = meta.getLong(Integer.BYTES + Short.BYTES + Long.BYTES);
            return consumer > 0 && 2 * consumer >= producer;
        }

        /** Segura a thread do spill até a compactação terminar e mede o pico no disco. */
        private void measure() throws Exception {
            Result r = new Result();
            r.liveAtTrigger = spill.liveBytes();
            r.physicalRuleAtTrigger = spill.physicalBytes();
            r.dataLogBefore = disk.maxDataLog.get();
            r.blocks = blocksBeforeTrigger.get();
            r.blockBytes = bytesBeforeTrigger.get();
            Path compacting = segment.resolve("data.log.compacting");
            Path dataLog = segment.resolve("data.log");
            long sampled = 0L;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (Files.exists(compacting) || size(dataLog) >= r.dataLogBefore) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("compactação não terminou: data.log=" + size(dataLog) + " antes="
                            + r.dataLogBefore + " compacting=" + size(compacting));
                }
                sampled = Math.max(sampled, directoryTotal(segment.getParent()));
                Thread.onSpinWait();
            }
            r.copy = size(dataLog);
            long total = directoryTotal(segment.getParent());
            r.others = total - r.copy;
            r.peak = r.dataLogBefore + r.copy + r.others;
            r.sampledPeak = sampled;
            result = r;
            measured.countDown();
        }

        @Override
        public boolean refillable() {
            return refill;
        }

        @Override
        public Collection<Long> redirectedRoutes() {
            return List.of();
        }

        @Override
        public void lost(Map<Long, NodeSpill.SequenceRanges> lostByRoute) {
        }

        @Override
        public long ceilingBytes() {
            return ceiling;
        }

        @Override
        public boolean totalAllows(long incomingBytes) {
            return true;
        }

        @Override
        public void blockWritten(long bytes, long samples) {
            if (!disk.triggered) {
                blocksBeforeTrigger.incrementAndGet();
                bytesBeforeTrigger.addAndGet(bytes);
            }
        }

        @Override
        public void afterProgress() {
        }
    }
}
