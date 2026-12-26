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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Teto do spill (D29, {@code físico + vivo + 2b ≤ teto}) contra o uso real do disco: a cada entrega e a cada passada
 * da thread do spill, com ela parada no gancho, o tamanho dos arquivos do diretório é somado e tem de ficar dentro do
 * teto. O reabastecimento e a varredura rodam com o spill cheio e com admissões que mantêm a regra no limite.
 */
@Timeout(90)
class NodeSpillCeilingTest {

    private static final long ROUTE_X = 1L;
    private static final long ROUTE_BIG = 1_000_000L;
    private static final long WAIT_SECONDS = 60L;

    @TempDir
    Path tempDir;

    /** Blocos de 1 amostra, em que o cabeçalho do registro mais pesa. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reabastecimentoComBlocosDeUmaAmostraNaoPassaDoTeto(boolean admitting) throws Exception {
        refill(1, 1, 64L << 10, admitting);
    }

    @Test
    void reabastecimentoComBlocosDeDezAmostrasEAdmissoesNaoPassaDoTeto() throws Exception {
        refill(10, 10, 1L << 20, true);
    }

    @Test
    void reabastecimentoComBlocosDeCinquentaAmostrasEAdmissoesNaoPassaDoTeto() throws Exception {
        refill(50, 50, 1L << 20, true);
    }

    /** Blocos cheios de 500 amostras (o padrão de {@code batchMaxSamples}) de 50 séries. */
    @Test
    void reabastecimentoComBlocosDeQuinhentasAmostrasEAdmissoesNaoPassaDoTeto() throws Exception {
        refill(500, 50, 1L << 20, true);
    }

    /**
     * Oito blocos selados numa admissão só, com um teto em que cabem três: cada um passa pela conta antes de ir para o
     * disco, e os outros esperam em memória. A recusa de amostras novas só vale da passada seguinte em diante.
     */
    @Test
    void blocosSeladosDeUmaVezNaoPassamDoTeto() throws Exception {
        int batch = 10;
        List<Sample> block = new ArrayList<>();
        MeasuringSink samples = new MeasuringSink(tempDir, new ReentrantLock(), batch, batch, 0L);
        for (int i = 0; i < batch; i++) {
            block.add(samples.nextSample());
        }
        long ceiling = 6L * (SpillBlockCodec.encode(block).length + SpillChunkStore.RECORD_BYTES);
        try (Fixture fixture = new Fixture(batch, batch, ceiling)) {
            fixture.lock.lock();
            try {
                for (int i = 0; i < NodeSpill.SEALED_CAPACITY * batch; i++) {
                    assertTrue(fixture.spill.acceptsLocked(), "amostra " + i + ": " + fixture);
                    fixture.spill.addLocked(fixture.sink.nextSample());
                }
            } finally {
                fixture.lock.unlock();
            }
            fixture.awaitFull();
            assertTrue(fixture.spill.samplesInMemory() > 0L, "o que não cabe fica em memória: " + fixture);
            fixture.sink.refill = true;
            fixture.signalWork();
            fixture.awaitEmpty();
            fixture.assertWithinCeiling();
        }
    }

    /** Spill cheio: a varredura não precisa de espaço reservado, começa e termina dentro do teto. */
    @Test
    void varreduraComOSpillCheioTerminaSemPassarDoTeto() throws Exception {
        sweep(10, 256L << 10, 0);
    }

    /** Muitos blocos de uma amostra, e admissões de blocos maiores que eles durante a varredura. */
    @ParameterizedTest
    @ValueSource(ints = {300, 3_000})
    void varreduraComBlocosPequenosEAdmissoesMaioresNaoPassaDoTeto(int bigKeyLength) throws Exception {
        sweep(1, 256L << 10, bigKeyLength);
    }

    private void refill(int batch, int series, long ceiling, boolean admitting) throws Exception {
        try (Fixture fixture = new Fixture(batch, series, ceiling)) {
            fixture.fillToCeiling();
            long stored = fixture.spill.liveSamples();
            fixture.sink.admitting = admitting;
            fixture.sink.deliveriesExpected = 2L * stored;
            fixture.sink.refill = true;
            fixture.signalWork();
            if (admitting) {
                assertTrue(fixture.sink.delivered.await(WAIT_SECONDS, TimeUnit.SECONDS), "entregues o dobro das do"
                        + " spill cheio: " + fixture);
            } else {
                fixture.awaitEmpty();
            }
            fixture.assertWithinCeiling();
        }
    }

    private void sweep(int batch, long ceiling, int bigKeyLength) throws Exception {
        try (Fixture fixture = new Fixture(batch, 10, ceiling)) {
            fixture.fillToCeiling();
            fixture.sink.bigKey = bigKeyLength == 0 ? null : "b".repeat(bigKeyLength);
            fixture.sink.redirected = true;
            fixture.signalWork();
            assertTrue(fixture.sink.swept.await(WAIT_SECONDS, TimeUnit.SECONDS), "varredura concluída: " + fixture);
            assertTrue(fixture.sink.xDelivered.get() > 0L, "a varredura entregou x: " + fixture);
            assertTrue(bigKeyLength == 0 || fixture.sink.bigAdmitted.get() > 0L, "admissões na varredura: " + fixture);
            fixture.assertWithinCeiling();
        }
    }

    /** Um spill com o nó parado e o lado do dispatcher simulado. */
    private final class Fixture implements AutoCloseable {
        final ReentrantLock lock = new ReentrantLock();
        final Condition spaceAvailable = lock.newCondition();
        final MeasuringSink sink;
        final NodeSpill spill;

        Fixture(int batch, int series, long ceiling) {
            Path dir = tempDir.resolve("spill-a");
            sink = new MeasuringSink(dir, lock, batch, series, ceiling);
            spill = new NodeSpill("storage-a", dir, lock, spaceAvailable, batch, 10L, Clock.systemUTC(),
                    SpillSizing.REAL_DISK, sink);
            sink.spill = spill;
            spill.start();
        }

        void fillToCeiling() throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (!spill.isFull()) {
                assertTrue(System.nanoTime() < deadline, "spill não encheu: " + this);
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
        }

        void awaitFull() throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (!spill.isFull()) {
                assertTrue(System.nanoTime() < deadline, "spill não encheu: " + this);
                Thread.sleep(5L);
            }
        }

        void awaitEmpty() throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (spill.liveSamples() > 0L) {
                assertTrue(System.nanoTime() < deadline, "spill não esvaziou: " + this);
                Thread.sleep(5L);
            }
        }

        void signalWork() {
            lock.lock();
            try {
                spill.signalWorkLocked();
            } finally {
                lock.unlock();
            }
        }

        void assertWithinCeiling() {
            assertTrue(sink.maxOnDisk.get() > 0L, "nenhuma medição do disco");
            assertTrue(sink.maxOnDisk.get() <= sink.ceiling, "uso real acima do teto: " + this);
            assertEquals(0L, spill.ceilingViolations(), "teto violado pela conta do spill: " + this);
            assertEquals(0L, sink.miscounted.get(), "maior diferença entre o uso contado e o do disco: " + this);
        }

        @Override
        public String toString() {
            return "maiorUsoReal=" + sink.maxOnDisk.get() + " teto=" + sink.ceiling + " físico="
                    + spill.physicalBytes() + " vivo=" + spill.recordedLiveBytes() + " amostras=" + spill.liveSamples()
                    + " cheio=" + spill.isFull() + " varreduras=" + spill.sweeps();
        }

        @Override
        public void close() {
            spill.stop(5_000L);
        }
    }

    /**
     * Lado do dispatcher. Com {@code refill}, o nó aceita tudo e, com {@code admitting}, cada entrega admite blocos
     * novos enquanto o spill aceitar. Com {@code redirected}, x tem outro dono, que aceita tudo, e o resto é do nó.
     */
    private static final class MeasuringSink implements NodeSpill.Sink {
        final Path dir;
        final ReentrantLock lock;
        final int batch;
        final int series;
        final long ceiling;
        final AtomicLong maxOnDisk = new AtomicLong();
        final AtomicLong miscounted = new AtomicLong();
        final AtomicLong xDelivered = new AtomicLong();
        final AtomicLong bigAdmitted = new AtomicLong();
        final CountDownLatch delivered = new CountDownLatch(1);
        final CountDownLatch swept = new CountDownLatch(1);
        volatile NodeSpill spill;
        volatile boolean refill;
        volatile boolean admitting;
        volatile boolean redirected;
        volatile String bigKey;
        volatile long deliveriesExpected = Long.MAX_VALUE;
        private long deliveries;
        private long nextIndex;

        MeasuringSink(Path dir, ReentrantLock lock, int batch, int series, long ceiling) {
            this.dir = dir;
            this.lock = lock;
            this.batch = batch;
            this.series = series;
            this.ceiling = ceiling;
        }

        synchronized Sample nextSample() {
            long index = nextIndex++;
            long route = ROUTE_X + index % series;
            return new Sample(new SeriesWrite("k" + route, "a", 1_000L + index, index, "g"), 0L, route,
                    index / series);
        }

        @Override
        public NodeSpill.Outcome drain(Sample sample, boolean onlyRedirected) {
            if (refill) {
                if (++deliveries % batch == 0) {
                    measure();
                    if (admitting) {
                        admit(null);
                    }
                }
                if (deliveries >= deliveriesExpected) {
                    delivered.countDown();
                }
                return NodeSpill.Outcome.DELIVERED;
            }
            if (redirected && sample.routeId() == ROUTE_X) {
                xDelivered.incrementAndGet();
                return NodeSpill.Outcome.DELIVERED;
            }
            return onlyRedirected ? NodeSpill.Outcome.KEPT : NodeSpill.Outcome.WAIT;
        }

        /** Admite até o spill recusar: amostras comuns ou, com {@code key}, de uma série de chave longa. */
        private void admit(String key) {
            lock.lock();
            try {
                while (spill.acceptsLocked()) {
                    if (key == null) {
                        spill.addLocked(nextSample());
                    } else {
                        long seq = bigAdmitted.getAndIncrement();
                        spill.addLocked(new Sample(new SeriesWrite(key, "a", 1_000L + seq, seq, "g"), 0L, ROUTE_BIG,
                                seq));
                    }
                }
            } finally {
                lock.unlock();
            }
        }

        private long measure() {
            try (Stream<Path> files = Files.walk(dir)) {
                long bytes = files.filter(Files::isRegularFile).mapToLong(file -> {
                    try {
                        return Files.size(file);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }).sum();
                maxOnDisk.accumulateAndGet(bytes, Math::max);
                return bytes;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public boolean refillable() {
            return refill;
        }

        @Override
        public String destination(long routeId) {
            return redirected && routeId == ROUTE_X ? "storage-b" : "storage-a";
        }

        @Override
        public boolean stalled(String node) {
            return !refill && node.equals("storage-a");
        }

        @Override
        public Collection<Long> redirectedRoutes() {
            return redirected ? List.of(ROUTE_X) : List.of();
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
        }

        @Override
        public void afterProgress() {
            // Fim de uma passada: o uso publicado tem de ser o do disco.
            miscounted.accumulateAndGet(Math.abs(measure() - spill.physicalBytes()), Math::max);
            if (redirected && spill.sweeps() == 0L && bigKey != null) {
                admit(bigKey);
            }
            if (spill.sweeps() > 0L) {
                swept.countDown();
            }
        }
    }
}
