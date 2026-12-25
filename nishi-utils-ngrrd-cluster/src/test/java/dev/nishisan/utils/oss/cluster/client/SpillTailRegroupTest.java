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
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Teto do nó quando as amostras saem da principal para as faixas: a mudança não passa pela admissão e as reagrupa em
 * blocos novos, que repetem o dicionário. O disco é medido no diretório a cada gravação que pode levar a um novo máximo
 * e no fim de cada passada da thread do spill.
 */
@Timeout(180)
class SpillTailRegroupTest {

    private static final String SELF = "storage-a";
    private static final String BULK_DESTINATION = "storage-b";
    private static final int PARKED = NodeSpill.MAX_LANES - 1;
    private static final long BULK_ROUTE = 1L;
    private static final long BULK_HEAD_ROUTE = 2L;
    private static final long PARKED_ROUTES = 1_000L;
    private static final long WAIT_MS = 60_000L;

    @TempDir
    Path tempDir;

    /**
     * Caudas paradas em até 31 faixas, somando quase oito lotes, e uma série que passa para um destino no ar e sem
     * espaço, com o spill cheio dela. Com lotes pequenos, gravar essas caudas aos pedaços levava o disco a 1,1 a 1,4
     * vez o teto; com 1, 50 e 500 ele já cabia.
     */
    @ParameterizedTest
    @CsvSource({"1, 60", "3, 60", "10, 60", "50, 60", "500, 60", "1, 150", "3, 150", "10, 150", "50, 150", "500, 150"})
    void comCaudasParadasMudarDeFaixaNaoPassaDoTeto(int batch, int keyLength) throws Exception {
        long blocks = 1_500L;
        String key = "k".repeat(keyLength);
        long blockBytes = blockBytes(key, batch);
        // Menor cauda que, com todas as faixas iguais, passa de oito lotes na soma.
        int smallest = (8 * batch + NodeSpill.MAX_LANES) / NodeSpill.MAX_LANES;
        List<Integer> parkedTails = new ArrayList<>();
        for (int left = smallest < batch ? 8 * batch - smallest + 1 : 0; left > 0; left -= smallest) {
            parkedTails.add(Math.min(smallest, left));
        }
        assertTrue(parkedTails.size() <= PARKED, "faixas paradas: " + parkedTails.size());
        try (Fixture fixture = new Fixture(batch, 2L * blocks * blockBytes)) {
            fixture.owners.put(BULK_ROUTE, SELF);
            fixture.owners.put(BULK_HEAD_ROUTE, BULK_DESTINATION);
            fixture.full.add(BULK_DESTINATION);
            fixture.offer(BULK_HEAD_ROUTE, key + "h");
            fixture.await("cabeça da faixa da série", () -> fixture.spill.laneCount() == 1 && fixture.memoryEmpty());
            for (int i = 0; i < parkedTails.size(); i++) {
                fixture.park("parado-" + i, PARKED_ROUTES + i);
                fixture.offer(PARKED_ROUTES + i, key + i);
            }
            fixture.await("cabeças das faixas paradas",
                    () -> fixture.spill.laneCount() == 1 + parkedTails.size() && fixture.memoryEmpty());
            for (int i = 0; i < parkedTails.size(); i++) {
                for (int n = 0; n < parkedTails.get(i); n++) {
                    fixture.offer(PARKED_ROUTES + i, key + i);
                }
            }
            fixture.fill(BULK_ROUTE, key);
            long loaded = fixture.spill.liveSamples();
            assertTrue(loaded > blocks * batch / 2L, "carga: " + fixture);

            fixture.shortBlocks.set(0L);
            fixture.owners.put(BULK_ROUTE, BULK_DESTINATION);
            fixture.await("varredura concluída", () -> fixture.spill.sweeps() > 0L && !fixture.spill.isSweeping());
            assertEquals(loaded, fixture.spill.liveSamples(), "nada foi entregue: " + fixture);
            fixture.assertWithinCeiling();
            // A carga pode ter deixado blocos selados incompletos, que só são admitidos agora.
            assertTrue(fixture.shortBlocks.get() <= NodeSpill.SEALED_CAPACITY,
                    "blocos de faixa menores que um lote: " + fixture);

            fixture.releaseAll();
            fixture.awaitDrained();
        }
    }

    /**
     * Spill cheio, com um lote quase completo em memória em cada uma das 31 faixas de destinos parados, e cada série da
     * principal completa um deles. Gravar todos levaria o disco a quase duas vezes o teto: sem espaço, a série fica na
     * principal, e as do próprio nó, atrás dela e ainda seladas, saem mesmo assim. Com os destinos de volta, tudo sai,
     * em ordem.
     */
    @Test
    void semEspacoNoTetoASerieDeDestinoParadoFicaNaPrincipalEAsOutrasSaem() throws Exception {
        int batch = 10;
        String key = "k".repeat(1_000);
        long blockBytes = blockBytes(key, batch);
        long ownRoute = 1L;
        try (Fixture fixture = new Fixture(batch, 200L * blockBytes)) {
            for (int i = 0; i < PARKED; i++) {
                fixture.park("parado-" + i, PARKED_ROUTES + i);
                fixture.offer(PARKED_ROUTES + i, key + i);
            }
            fixture.await("cabeças das faixas", () -> fixture.spill.laneCount() == PARKED && fixture.memoryEmpty());
            for (int i = 0; i < PARKED; i++) {
                for (int n = 1; n < batch; n++) {
                    long route = PARKED_ROUTES + 100L * n + i;
                    fixture.park("parado-" + i, route);
                    fixture.offer(route, key + route);
                }
            }
            fixture.await("caudas", () -> fixture.settled(PARKED * (batch - 1L)) && fixture.spill.liveBytes() == 0L);
            List<Long> moving = new ArrayList<>();
            for (int i = 0; i < PARKED; i++) {
                long route = 10L + i;
                moving.add(route);
                fixture.owners.put(route, SELF);
                for (int n = 0; n < batch; n++) {
                    fixture.offer(route, key + route);
                }
            }
            fixture.owners.put(ownRoute, SELF);
            fixture.fill(ownRoute, key);
            assertTrue(fixture.admitted.get(ownRoute) >= 5L * batch, "séries do nó atrás das outras: " + fixture);

            for (int i = 0; i < PARKED; i++) {
                fixture.owners.put(moving.get(i), "parado-" + i);
            }
            fixture.refillable = true;
            fixture.signalWork();
            fixture.await("séries do nó entregues com os destinos parados",
                    () -> fixture.delivered.getOrDefault(ownRoute, 0L).equals(fixture.admitted.get(ownRoute)));
            fixture.assertWithinCeiling();
            assertTrue(fixture.spill.liveSamples() >= 2L * PARKED * batch, "os parados continuam no spill: "
                    + fixture);

            fixture.releaseAll();
            fixture.awaitDrained();
        }
    }

    /**
     * A varredura passa por uma cauda com amostras de uma série cujo dono recusa uma entrega e aceita a seguinte: o
     * espaço dele pode aparecer entre uma e outra. A que ficou segura as mais novas da mesma série.
     */
    @Test
    void naCaudaUmaAmostraQueNaoCoubeSeguraAsSeguintesDaSerie() throws Exception {
        long headRoute = 1L;
        long route = 2L;
        long ownRoute = 3L;
        try (Fixture fixture = new Fixture(10, 1L << 20)) {
            fixture.park("parado", headRoute);
            fixture.offer(headRoute, "h");
            fixture.await("cabeça da faixa", () -> fixture.spill.laneCount() == 1 && fixture.memoryEmpty());
            fixture.owners.put(route, "parado");
            for (int i = 0; i < 3; i++) {
                fixture.offer(route, "x");
            }
            // Esta vai para o disco depois de as outras saírem dos blocos selados: a partir daí, as três são cauda.
            fixture.owners.put(ownRoute, SELF);
            fixture.offer(ownRoute, "y");
            fixture.await("cauda", () -> fixture.spill.liveBlocks() == 1L && fixture.settled(3L));
            fixture.intermittent.add("storage-c");
            fixture.owners.put(route, "storage-c");
            fixture.await("série da cauda entregue com o outro parado",
                    () -> fixture.delivered.getOrDefault(route, 0L) == 3L);
            assertEquals(2L, fixture.spill.liveSamples(), "a cabeça e a série do nó continuam no spill: " + fixture);
            fixture.releaseAll();
            fixture.awaitDrained();
        }
    }

    /** O mesmo na entrega direta de um bloco selado, sem passar pelo disco. */
    @Test
    void noBlocoSeladoUmaAmostraQueNaoCoubeSeguraAsSeguintesDaSerie() throws Exception {
        long route = 1L;
        try (Fixture fixture = new Fixture(10, 1L << 20)) {
            fixture.intermittent.add("storage-c");
            fixture.owners.put(route, "storage-c");
            fixture.offerTogether(route, "x", 3);
            fixture.awaitDrained();
        }
    }

    /**
     * Uma varredura espera, com um bloco em mão, por um destino no ar e sem espaço. O bloco vai ser regravado, então
     * continua no vivo: sem isso, uma cauda poderia ocupar o espaço dele. Com a cabeça presa e sem entregas, o vivo não
     * muda durante a varredura.
     */
    @Test
    void oBlocoEmMaoDaVarreduraContinuaNoVivo() throws Exception {
        int batch = 10;
        long headRoute = 1L;
        long route = 2L;
        try (Fixture fixture = new Fixture(batch, 1L << 20)) {
            fixture.park("parado", headRoute);
            fixture.offer(headRoute, "h");
            fixture.await("cabeça da faixa", () -> fixture.spill.laneCount() == 1 && fixture.memoryEmpty());
            fixture.owners.put(route, "parado");
            for (int i = 0; i < 3; i++) {
                fixture.offerTogether(route, "x", batch);
            }
            fixture.await("blocos da faixa", () -> fixture.spill.liveBlocks() == 3L && fixture.memoryEmpty());
            long live = fixture.spill.recordedLiveBytes();
            fixture.minLive.set(Long.MAX_VALUE);
            fixture.full.add("storage-c");
            fixture.owners.put(route, "storage-c");
            fixture.await("varredura concluída", () -> fixture.spill.sweeps() > 0L);
            assertEquals(live, fixture.minLive.get(), "menor vivo durante a varredura: " + fixture);
            fixture.releaseAll();
            fixture.awaitDrained();
        }
    }

    private static long blockBytes(String key, int samples) {
        List<Sample> block = new ArrayList<>();
        for (int i = 1; i <= samples; i++) {
            block.add(sample(BULK_ROUTE, key, i));
        }
        return SpillBlockCodec.encode(block).length + SpillChunkStore.RECORD_BYTES;
    }

    private static Sample sample(long route, String key, long sequence) {
        return new Sample(new SeriesWrite(key, "value", 1_700_000_000_000L + sequence, sequence,
                "0f8fad5b-d9cb-469f-a165-70867728950e"), 0L, route, sequence);
    }

    /** Amostras no spill e, delas, as em memória, no fim de uma passada. */
    private record StepEnd(long live, long inMemory) {
    }

    /** Um spill de verdade e o lado do dispatcher: donos, nós parados e nós sem espaço, trocados pelo teste. */
    private final class Fixture implements NodeSpill.Sink, AutoCloseable {
        final Map<Long, String> owners = new ConcurrentHashMap<>();
        final Set<String> stopped = ConcurrentHashMap.newKeySet();
        /** Nós sem espaço em memória. */
        final Set<String> full = ConcurrentHashMap.newKeySet();
        /** Nós que recusam uma entrega sim, outra não, a começar pela primeira. */
        final Set<String> intermittent = ConcurrentHashMap.newKeySet();
        final Map<Long, Long> admitted = new ConcurrentHashMap<>();
        final Map<Long, Long> delivered = new ConcurrentHashMap<>();
        final AtomicLong orderViolations = new AtomicLong();
        final AtomicLong lostRoutes = new AtomicLong();
        final AtomicLong maxOnDisk = new AtomicLong();
        final AtomicLong maxInMemory = new AtomicLong();
        /** Menor vivo no fim de uma passada. */
        final AtomicLong minLive = new AtomicLong(Long.MAX_VALUE);
        /** Blocos gravados com menos de um lote. */
        final AtomicLong shortBlocks = new AtomicLong();
        final long ceiling;
        volatile boolean refillable;
        private volatile StepEnd stepEnd = new StepEnd(0L, 0L);
        /** Só a thread do spill usa. */
        private boolean refuseNext = true;
        private final int batch;
        private final Path dir = tempDir.resolve("spill");
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition spaceAvailable = lock.newCondition();
        private final NodeSpill spill;

        Fixture(int batch, long ceiling) {
            this.batch = batch;
            this.ceiling = ceiling;
            spill = new NodeSpill(SELF, dir, lock, spaceAvailable, batch, 5L, Clock.systemUTC(), SpillSizing.REAL_DISK,
                    this);
            spill.start();
        }

        void park(String node, long route) {
            stopped.add(node);
            full.add(node);
            owners.put(route, node);
        }

        /** O que foi admitido já saiu dos blocos selados e das caudas, para o disco ou para a cabeça de uma faixa. */
        boolean memoryEmpty() {
            return settled(0L);
        }

        /**
         * Uma passada terminou com tudo o que foi admitido e com {@code inMemory} amostras em memória. No meio de uma
         * passada, as que mudam de lugar não aparecem na contagem.
         */
        boolean settled(long inMemory) {
            StepEnd last = stepEnd;
            return last.live() == spill.liveSamples() && last.inMemory() == inMemory;
        }

        void offer(long route, String key) throws InterruptedException {
            assertTrue(offer(route, key, WAIT_MS), "spill recusou a rota " + route + ": " + this);
        }

        private boolean offer(long route, String key, long waitMs) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
            lock.lock();
            try {
                while (!spill.acceptsLocked()) {
                    if (System.nanoTime() >= deadline) {
                        return false;
                    }
                    spaceAvailable.await(10L, TimeUnit.MILLISECONDS);
                }
                spill.addLocked(sample(route, key, admitted.merge(route, 1L, Long::sum)));
                return true;
            } finally {
                lock.unlock();
            }
        }

        /** Admite as amostras de uma vez, no mesmo bloco selado. */
        void offerTogether(long route, String key, int count) {
            lock.lock();
            try {
                assertTrue(spill.acceptsLocked(), "spill recusou a rota " + route + ": " + this);
                for (int i = 0; i < count; i++) {
                    spill.addLocked(sample(route, key, admitted.merge(route, 1L, Long::sum)));
                }
            } finally {
                lock.unlock();
            }
        }

        /** Admite amostras da série até o teto recusar. */
        void fill(long route, String key) throws InterruptedException {
            boolean accepted = true;
            while (accepted) {
                accepted = offer(route, key, 500L);
            }
            assertTrue(spill.isFull(), "spill cheio: " + this);
        }

        void signalWork() {
            lock.lock();
            try {
                spill.signalWorkLocked();
            } finally {
                lock.unlock();
            }
        }

        void releaseAll() {
            stopped.clear();
            full.clear();
            refillable = true;
            signalWork();
        }

        void awaitDrained() throws InterruptedException {
            await("spill vazio", () -> spill.liveSamples() == 0L);
            assertAll(
                    () -> assertEquals(admitted, delivered, "entregues: " + this),
                    () -> assertEquals(0L, orderViolations.get(), "ordem por série: " + this),
                    () -> assertEquals(0L, lostRoutes.get(), "perdas: " + this),
                    this::assertWithinCeiling);
        }

        void assertWithinCeiling() {
            assertAll(
                    () -> assertTrue(maxOnDisk.get() <= ceiling, "disco acima do teto: " + this),
                    () -> assertEquals(0L, spill.ceilingViolations(), "teto violado pela conta do spill: " + this),
                    // Um lote por faixa, os blocos selados e o em formação.
                    () -> assertTrue(maxInMemory.get() <= (NodeSpill.MAX_LANES + NodeSpill.SEALED_CAPACITY + 1L)
                            * batch, "amostras em memória: " + maxInMemory.get() + " " + this));
        }

        void await(String what, BooleanSupplier condition) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WAIT_MS);
            while (!condition.getAsBoolean()) {
                assertTrue(System.nanoTime() < deadline, what + ": " + this);
                Thread.sleep(5L);
            }
        }

        private void measure() {
            try {
                maxOnDisk.accumulateAndGet(SpillSizing.REAL_DISK.directoryBytes(dir), Math::max);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public NodeSpill.Outcome drain(Sample sample, boolean onlyRedirected) {
            String owner = owners.get(sample.routeId());
            if (onlyRedirected && owner.equals(SELF)) {
                return NodeSpill.Outcome.KEPT;
            }
            if (full.contains(owner) || (owner.equals(SELF) && !refillable)) {
                return NodeSpill.Outcome.WAIT;
            }
            if (intermittent.contains(owner)) {
                refuseNext = !refuseNext;
                if (!refuseNext) {
                    return NodeSpill.Outcome.WAIT;
                }
            }
            if (delivered.merge(sample.routeId(), 1L, Long::sum) != sample.sequence()) {
                orderViolations.incrementAndGet();
            }
            return NodeSpill.Outcome.DELIVERED;
        }

        @Override
        public boolean refillable() {
            return refillable;
        }

        @Override
        public String destination(long routeId) {
            return owners.get(routeId);
        }

        @Override
        public boolean stalled(String node) {
            return stopped.contains(node);
        }

        @Override
        public Collection<Long> redirectedRoutes() {
            return owners.entrySet().stream().filter(entry -> !entry.getValue().equals(SELF)).map(Map.Entry::getKey)
                    .toList();
        }

        @Override
        public void lost(Map<Long, NodeSpill.SequenceRanges> lostByRoute) {
            lostRoutes.addAndGet(lostByRoute.size());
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
            if (samples < batch) {
                shortBlocks.incrementAndGet();
            }
            // O uso publicado ainda não tem este bloco: na dúvida, percorre o diretório.
            if (spill.physicalBytes() + bytes + SpillChunkStore.RECORD_BYTES > maxOnDisk.get()) {
                measure();
            }
        }

        @Override
        public void afterProgress() {
            measure();
            // Nesta ordem: uma admissão entre as duas leituras só pode adiar a conclusão, nunca adiantá-la.
            long live = spill.liveSamples();
            stepEnd = new StepEnd(live, spill.samplesInMemory());
            maxInMemory.accumulateAndGet(stepEnd.inMemory(), Math::max);
            minLive.accumulateAndGet(spill.recordedLiveBytes(), Math::min);
        }

        @Override
        public String toString() {
            return "[pico no disco=" + maxOnDisk.get() + " teto=" + ceiling + " físico=" + spill.physicalBytes()
                    + " vivo=" + spill.recordedLiveBytes() + " blocos=" + spill.liveBlocks() + " amostras="
                    + spill.liveSamples() + " em memória=" + spill.samplesInMemory() + " faixas=" + spill.laneCount()
                    + " varreduras=" + spill.sweeps() + " blocos incompletos=" + shortBlocks.get() + "]";
        }

        @Override
        public void close() {
            spill.stop(5_000L);
        }
    }
}
