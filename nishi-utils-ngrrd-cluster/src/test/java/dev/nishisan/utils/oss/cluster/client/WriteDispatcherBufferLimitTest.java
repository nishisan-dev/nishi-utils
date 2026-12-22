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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.NodeBufferMetrics;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre o limite do buffer por nó do {@link WriteDispatcher} (T10): {@link BufferLimit} em amostras, bytes e
 * tempo, a média móvel da taxa ofertada e seu congelamento, as métricas por nó e o pool de reabertura.
 * Com o limite em amostras, o comportamento precisa ser idêntico ao do construtor anterior à 8.16.0.
 */
class WriteDispatcherBufferLimitTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(10);
    private static final String OWNER = "storage-a";
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(10), Duration.ofMillis(200));

    private RecordingClusterRpc rpc;
    private WriteDispatcher dispatcher;
    private final MutableClock clock = new MutableClock();
    private final FakeWriterContext writer = new FakeWriterContext();

    @AfterEach
    void tearDown() {
        // close() drena até um prazo medido pelo relógio do dispatcher: com o relógio parado ele nunca expira.
        clock.resume();
        if (dispatcher != null) {
            dispatcher.close();
        }
    }

    private WriteDispatcher newDispatcher(BufferLimit limit, NgrrdClusterConfig.BufferFullPolicy policy,
            int batchMaxSamples, int reopenParallelism, java.util.function.Predicate<String> reopener) {
        writer.reopener(reopener);
        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        dispatcher = new WriteDispatcher(rpc, new UnusedPlacementLookup(), RETRY, batchMaxSamples,
                Duration.ofSeconds(30), limit, policy, Duration.ofSeconds(5), clock, null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, reopenParallelism);
        return dispatcher;
    }

    private WriteDispatcher newDispatcher(BufferLimit limit, NgrrdClusterConfig.BufferFullPolicy policy) {
        return newDispatcher(limit, policy, 1_000_000, NgrrdClusterConfig.DEFAULT_REOPEN_PARALLELISM, key -> true);
    }

    private void enqueue(String key, long ts) {
        SeriesWrite write = new SeriesWrite(key, "in_octets", ts, 1.0);
        if (!dispatcher.hasRoute(key)) {
            dispatcher.beginGeneration(key, write.generationId(), OWNER);
        }
        dispatcher.enqueue(OWNER, write, writer);
    }

    private void enqueueIgnoringFull(String key, long ts) {
        try {
            enqueue(key, ts);
        } catch (NgrrdClusterException e) {
            assertEquals(ErrorCode.BUFFER_FULL, e.code());
        }
    }

    private static WriteBatchResponse okFor(WriteBatchRequest request) {
        Map<String, SeriesStatus> status = new LinkedHashMap<>();
        request.writes().forEach(w -> status.put(w.seriesKey(), SeriesStatus.OK));
        return new WriteBatchResponse(status, Map.of(), Map.of());
    }

    private int acceptedBeforeFull() {
        int accepted = 0;
        for (;;) {
            try {
                enqueue("s1", accepted);
                accepted++;
            } catch (NgrrdClusterException e) {
                assertEquals(ErrorCode.BUFFER_FULL, e.code());
                return accepted;
            }
        }
    }

    @Test
    void limiteEmAmostrasComportaIgualAoConstrutorAnteriorQuePassavaLong() {
        newDispatcher(new BufferLimit.Samples(7), NgrrdClusterConfig.BufferFullPolicy.FAIL);
        int viaLimit = acceptedBeforeFull();
        clock.resume();
        dispatcher.close();

        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        dispatcher = new WriteDispatcher(rpc, new UnusedPlacementLookup(), RETRY, 1_000_000, Duration.ofSeconds(30), 7L,
                NgrrdClusterConfig.BufferFullPolicy.FAIL, Duration.ofSeconds(5), clock);
        int viaLegacyLong = acceptedBeforeFull();

        assertEquals(7, viaLimit);
        assertEquals(viaLegacyLong, viaLimit);
        NodeBufferMetrics metrics = dispatcher.bufferMetrics().get(OWNER);
        assertEquals(7L, metrics.bufferCapacitySamples());
        assertEquals(7L, metrics.bufferSamples());
    }

    @Test
    void limiteEmBytesUsaSessentaEQuatroBytesPorAmostra() {
        newDispatcher(new BufferLimit.Bytes(64L * 5), NgrrdClusterConfig.BufferFullPolicy.FAIL);

        assertEquals(5, acceptedBeforeFull());
        NodeBufferMetrics metrics = dispatcher.bufferMetrics().get(OWNER);
        assertEquals(5L, metrics.bufferCapacitySamples());
        assertEquals(5L * 64L, metrics.bufferEstimatedBytes());
    }

    @Test
    void limiteEmBytesAbaixoDeUmaAmostraMantemCapacidadeUm() {
        newDispatcher(new BufferLimit.Bytes(10), NgrrdClusterConfig.BufferFullPolicy.FAIL);

        assertEquals(1, acceptedBeforeFull());
    }

    @Test
    void limiteEmTempoComecaNoPisoEAcompanhaATaxaOfertadaIncluindoFalhasPorBufferCheio() {
        newDispatcher(new BufferLimit.Duration(Duration.ofSeconds(10)), NgrrdClusterConfig.BufferFullPolicy.FAIL);
        enqueue("s1", 0);
        dispatcher.refreshOfferedRates();

        // 5.000 tentativas em 1 s: 999 entram (piso de 1.000 com a primeira), o resto falha, mas todas contam.
        for (int i = 1; i < 5_000; i++) {
            enqueueIgnoringFull("s1", i);
        }
        assertEquals(1_000L, dispatcher.bufferMetrics().get(OWNER).bufferSamples());
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();

        NodeBufferMetrics metrics = dispatcher.bufferMetrics().get(OWNER);
        assertEquals(4_999.0, metrics.bufferOfferedRate(), 1e-9);
        assertEquals(49_990L, metrics.bufferCapacitySamples());
        // A capacidade nova admite mais amostras.
        for (int i = 5_000; i < 7_000; i++) {
            enqueue("s1", i);
        }
        assertEquals(3_000L, dispatcher.bufferMetrics().get(OWNER).bufferSamples());
    }

    @Test
    void taxaOfertadaEUmaMediaMovelExponencialDeDezSegundos() {
        newDispatcher(new BufferLimit.Samples(1_000_000), NgrrdClusterConfig.BufferFullPolicy.FAIL);
        enqueue("s1", 0);
        dispatcher.refreshOfferedRates();
        for (int i = 1; i <= 1_000; i++) {
            enqueue("s1", i);
        }
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        assertEquals(1_000.0, dispatcher.bufferMetrics().get(OWNER).bufferOfferedRate(), 1e-9);

        // Um segundo sem ofertas: o EWMA decai por exp(-1s / 10s).
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        assertEquals(1_000.0 * Math.exp(-0.1), dispatcher.bufferMetrics().get(OWNER).bufferOfferedRate(), 1e-6);
    }

    @Test
    void recalculoRespeitaOIntervaloMinimoDeUmSegundo() {
        newDispatcher(new BufferLimit.Samples(1_000_000), NgrrdClusterConfig.BufferFullPolicy.FAIL);
        enqueue("s1", 0);
        dispatcher.refreshOfferedRates();
        for (int i = 1; i <= 100; i++) {
            enqueue("s1", i);
        }
        clock.advance(400L);
        dispatcher.refreshOfferedRates();

        assertEquals(0.0, dispatcher.bufferMetrics().get(OWNER).bufferOfferedRate(), 0.0);
    }

    @Test
    void taxaECapacidadePorTempoFicamNoUltimoValorBomDuranteQuedasDoNo() {
        newDispatcher(new BufferLimit.Duration(Duration.ofSeconds(10)), NgrrdClusterConfig.BufferFullPolicy.FAIL, 1,
                NgrrdClusterConfig.DEFAULT_REOPEN_PARALLELISM, key -> true);
        AtomicBoolean transportDown = new AtomicBoolean(false);
        rpc.respondDefault((cmd, body) -> {
            if (transportDown.get()) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "transporte fora");
            }
            return okFor((WriteBatchRequest) body);
        });
        enqueue("s1", 0);
        dispatcher.refreshOfferedRates();
        for (int i = 1; i <= 2_000; i++) {
            enqueueIgnoringFull("s1", i);
        }
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        NodeBufferMetrics good = dispatcher.bufferMetrics().get(OWNER);
        assertTrue(good.bufferCapacitySamples() > BufferLimit.MIN_TIME_CAPACITY_SAMPLES,
                "capacidade acompanha a taxa: " + good.bufferCapacitySamples());
        assertEquals(0L, good.bufferRateFrozenWindows());

        // Primeira queda: as ofertas durante a queda não entram na EWMA nem na capacidade.
        transportDown.set(true);
        dropNode(10_000L);
        for (int i = 0; i < 3_000; i++) {
            enqueueIgnoringFull("s1", 20_000L + i);
        }
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        NodeBufferMetrics firstDrop = dispatcher.bufferMetrics().get(OWNER);
        assertEquals(good.bufferOfferedRate(), firstDrop.bufferOfferedRate(), 0.0);
        assertEquals(good.bufferCapacitySamples(), firstDrop.bufferCapacitySamples());
        assertEquals(1L, firstDrop.bufferRateFrozenWindows());

        // Volta: a medição recomeça do instante da retomada; a janela da retomada não altera a taxa.
        transportDown.set(false);
        Await.untilTrue("backoff encerrado após um envio bem-sucedido", AWAIT_TIMEOUT, () -> {
            // Um envio que começou com o transporte fora pode falhar depois da retomada e reabrir o backoff a
            // partir do relógio parado: avançar a cada tentativa garante que o backoff vence. Sem tick no teste
            // (batchMaxDelay de 30 s), ninguém recalcula a taxa nesse meio tempo.
            clock.advance(1_000L);
            try {
                dispatcher.flushNodeSync(OWNER, Duration.ofMillis(200));
            } catch (NgrrdClusterException e) {
                assertEquals(ErrorCode.TIMEOUT, e.code());
            }
            return !dispatcher.isInTransportBackoff(OWNER) && dispatcher.samplesSent() > 0;
        });
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        NodeBufferMetrics resumed = dispatcher.bufferMetrics().get(OWNER);
        assertEquals(good.bufferOfferedRate(), resumed.bufferOfferedRate(), 0.0);
        assertEquals(good.bufferCapacitySamples(), resumed.bufferCapacitySamples());
        assertEquals(1L, resumed.bufferRateFrozenWindows());

        // Nova queda dentro da constante de tempo: a capacidade não cai ao piso.
        transportDown.set(true);
        dropNode(40_000L);
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        NodeBufferMetrics secondDrop = dispatcher.bufferMetrics().get(OWNER);
        assertEquals(good.bufferCapacitySamples(), secondDrop.bufferCapacitySamples());
        assertEquals(good.bufferOfferedRate(), secondDrop.bufferOfferedRate(), 0.0);
        assertEquals(2L, secondDrop.bufferRateFrozenWindows());
    }

    /** Oferece amostras até o nó entrar em backoff de transporte (o envio falha e o lote volta ao buffer). */
    private void dropNode(long firstTs) {
        long[] ts = {firstTs};
        Await.untilTrue("nó em backoff de transporte", AWAIT_TIMEOUT, () -> {
            enqueueIgnoringFull("s1", ts[0]++);
            return dispatcher.isInTransportBackoff(OWNER);
        });
    }

    @Test
    void metricasExpoemTempoBloqueadoDeQuemEsperaEspacoNoBuffer() throws Exception {
        newDispatcher(new BufferLimit.Samples(1), NgrrdClusterConfig.BufferFullPolicy.BLOCK);
        rpc.respondDefault((cmd, body) -> okFor((WriteBatchRequest) body));
        enqueue("s1", 0);
        Thread producer = new Thread(() -> enqueue("s1", 1), "test-blocked-producer");
        producer.start();

        Await.untilTrue("produtor bloqueado acumula tempo", AWAIT_TIMEOUT,
                () -> dispatcher.bufferMetrics().get(OWNER).bufferBlockedNanos() > 0L);
        dispatcher.flushNodeSync(OWNER);
        producer.join(AWAIT_TIMEOUT.toMillis());
        dispatcher.flushAllSync();
        assertEquals(2L, dispatcher.samplesSent());
    }

    @Test
    void reopenParallelismLimitaAsReaberturasSimultaneas() throws Exception {
        AtomicInteger concurrent = new AtomicInteger();
        AtomicInteger maxConcurrent = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        newDispatcher(new BufferLimit.Samples(1_000), NgrrdClusterConfig.BufferFullPolicy.BLOCK, 1, 2, key -> {
            int now = concurrent.incrementAndGet();
            maxConcurrent.accumulateAndGet(now, Math::max);
            try {
                release.await(AWAIT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                concurrent.decrementAndGet();
            }
            return true;
        });
        AtomicBoolean open = new AtomicBoolean();
        rpc.respondDefault((cmd, body) -> {
            WriteBatchRequest request = (WriteBatchRequest) body;
            if (open.get()) {
                return okFor(request);
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            request.writes().forEach(w -> status.put(w.seriesKey(), SeriesStatus.NOT_OPEN));
            return new WriteBatchResponse(status, Map.of(), Map.of());
        });
        try {
            for (int i = 0; i < 4; i++) {
                enqueue("s" + i, i);
            }
            Await.untilTrue("duas reaberturas em andamento", AWAIT_TIMEOUT, () -> concurrent.get() == 2);
            Thread.sleep(300L);
            assertEquals(2, maxConcurrent.get(), "o pool de reabertura tem 2 threads");
        } finally {
            open.set(true);
            release.countDown();
        }
        dispatcher.flushAllSync();
        assertEquals(4L, dispatcher.samplesSent());
    }

    /** Placement que o {@link WriteDispatcher} só toca em {@code invalidate}/{@code noteOwner}, sem efeito aqui. */
    private static final class UnusedPlacementLookup implements PlacementLookup {
        @Override
        public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String seriesKey) {
            return Optional.empty();
        }

        @Override
        public void invalidate(String seriesKey) {
        }

        @Override
        public void noteOwner(String seriesKey, String ownerNodeId) {
        }
    }

    /** Relógio parado, que só anda com {@link #advance}, até {@link #resume()} devolvê-lo ao tempo real. */
    private static final class MutableClock extends Clock {
        private volatile long now = 1_000_000L;
        private volatile long resumedAtNanos = -1L;

        void advance(long millis) {
            now += millis;
        }

        void resume() {
            resumedAtNanos = System.nanoTime();
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis());
        }

        @Override
        public long millis() {
            long resumed = resumedAtNanos;
            return resumed < 0 ? now : now + (System.nanoTime() - resumed) / 1_000_000L;
        }
    }
}
