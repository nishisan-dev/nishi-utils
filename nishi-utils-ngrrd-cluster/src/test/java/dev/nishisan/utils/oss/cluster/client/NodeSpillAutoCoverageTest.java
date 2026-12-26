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

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobertura real do teto {@code auto} do spill (D24): com o nó parado, o spill tem de guardar
 * {@code taxaOfertada × maintenanceTimeout} amostras antes de ficar cheio. O teto segue o que o dispatcher faz: é
 * recalculado por {@link SpillSizing#autoNodeBytes} com as médias móveis medidas nos blocos gravados (bytes de dado e
 * cabeçalho do registro por amostra), sem o piso de 1 GiB nem o corte pelo disco, para caber num teste. O spill enche
 * pela regra de admissão real ({@code físico + vivo + 2b ≤ teto}), e a cobertura é
 * {@code amostras guardadas em disco / (taxa × prazo)}, que tem de ser ao menos 1.
 *
 * <p>Os cenários vão de blocos de uma amostra, em que o cabeçalho do registro mais pesa, a blocos de 500 amostras
 * (o {@code batchMaxSamples} padrão), em que ele quase some.</p>
 */
class NodeSpillAutoCoverageTest {

    private static final Duration MAINTENANCE_TIMEOUT = Duration.ofSeconds(100);
    private static final long FILL_SECONDS = 60L;

    @TempDir
    Path tempDir;

    @Test
    void tetoAutoCobreOPrazoComBlocosDeUmaAmostra() throws Exception {
        assertCovers(1, 1, 1_000L);
    }

    @Test
    void tetoAutoCobreOPrazoComBlocosDeDezAmostras() throws Exception {
        assertCovers(10, 10, 5_000L);
    }

    @Test
    void tetoAutoCobreOPrazoComBlocosDeCinquentaAmostras() throws Exception {
        assertCovers(50, 50, 20_000L);
    }

    @Test
    void tetoAutoCobreOPrazoComBlocosDeQuinhentasAmostras() throws Exception {
        assertCovers(500, 50, 50_000L);
    }

    /**
     * Enche o spill de um nó parado com blocos de {@code batch} amostras de {@code series} séries até ele ficar cheio
     * e confere que as amostras em disco cobrem o prazo à taxa que pede {@code targetSamples} amostras no prazo.
     */
    private void assertCovers(int batch, int series, long targetSamples) throws Exception {
        double offeredRate = (double) targetSamples / MAINTENANCE_TIMEOUT.toSeconds();
        ReentrantLock lock = new ReentrantLock();
        Condition spaceAvailable = lock.newCondition();
        AutoCeilingSink sink = new AutoCeilingSink(offeredRate);
        NodeSpill spill = new NodeSpill("storage-a", tempDir.resolve("spill-a"), lock, spaceAvailable, batch, 10L,
                Clock.systemUTC(), SpillSizing.REAL_DISK, sink);
        spill.start();
        long seq = 0L;
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(FILL_SECONDS);
            while (!spill.isFull()) {
                assertTrue(System.nanoTime() < deadline, "spill não encheu em " + FILL_SECONDS + " s");
                lock.lock();
                try {
                    if (spill.acceptsLocked()) {
                        long index = seq++;
                        int key = (int) (index % series);
                        spill.addLocked(new Sample(new SeriesWrite("serie-" + key, "in", 1_000L + index, index,
                                "g1"), 0L, key, index / series));
                    } else {
                        spaceAvailable.await(20, TimeUnit.MILLISECONDS);
                    }
                } finally {
                    lock.unlock();
                }
            }
            long held = spill.liveSamples() - spill.samplesInMemory();
            double coverage = held / (offeredRate * MAINTENANCE_TIMEOUT.toSeconds());
            String detail = String.format(Locale.ROOT,
                    "blocos de %d amostras: guardadas=%d alvo=%d cobertura=%.3f teto=%d bytesPorAmostra=%.2f"
                            + " registroPorAmostra=%.3f físico=%d vivoComRegistros=%d blocos=%d",
                    batch, held, targetSamples, coverage, sink.ceilingBytes(), sink.bytesPerSample,
                    sink.queueRecordBytesPerSample, spill.physicalBytes(), spill.recordedLiveBytes(),
                    spill.liveBlocks());
            System.out.println("NodeSpillAutoCoverageTest " + detail);
            assertTrue(coverage >= 1.0, "o teto auto não cobre o maintenanceTimeout: " + detail);
        } finally {
            spill.stop(5_000L);
        }
    }

    /**
     * Lado do dispatcher de um nó parado: nada é entregue, e o teto é o {@code auto} recalculado a cada bloco com as
     * médias móveis dos blocos gravados, como no {@code WriteDispatcher} (lá, a cada minuto).
     */
    private static final class AutoCeilingSink implements NodeSpill.Sink {
        private final double offeredRate;
        private volatile double bytesPerSample = SpillSizing.DEFAULT_BYTES_PER_SAMPLE;
        private volatile double queueRecordBytesPerSample = SpillSizing.DEFAULT_QUEUE_RECORD_BYTES_PER_SAMPLE;
        private volatile boolean seeded;

        AutoCeilingSink(double offeredRate) {
            this.offeredRate = offeredRate;
        }

        @Override
        public NodeSpill.Outcome drain(Sample sample, boolean onlyRedirected) {
            return onlyRedirected ? NodeSpill.Outcome.KEPT : NodeSpill.Outcome.WAIT;
        }

        @Override
        public boolean refillable() {
            return false;
        }

        @Override
        public String destination(long routeId) {
            return "storage-a";
        }

        @Override
        public boolean stalled(String node) {
            return true;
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
            return (long) Math.ceil(SpillSizing.autoNodeBytes(offeredRate, MAINTENANCE_TIMEOUT, bytesPerSample,
                    queueRecordBytesPerSample));
        }

        @Override
        public boolean totalAllows(long incomingBytes) {
            return true;
        }

        @Override
        public void blockWritten(long bytes, long samples) {
            // Só a thread do spill grava; as leituras de fora são das variáveis voláteis.
            bytesPerSample = SpillSizing.updateBytesPerSample(bytesPerSample, bytes, samples, seeded);
            queueRecordBytesPerSample = SpillSizing.updateQueueRecordBytesPerSample(queueRecordBytesPerSample,
                    samples, seeded);
            seeded = seeded || samples > 0;
        }

        @Override
        public void afterProgress() {
        }
    }
}
