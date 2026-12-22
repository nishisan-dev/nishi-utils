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
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Teto do spill no dispatcher (T11, §5.3.4): {@code auto} cortado pelo disco, valor fixo, cobertura projetada, WARN
 * {@code NGRRD_CLIENT_SPILL_UNDERSIZED} com taxa limitada e congelamento em backoff. Relógio controlado e disco
 * simulado; sem tick ({@code batchMaxDelay} de 30 s), o teste chama os recálculos.
 */
class WriteDispatcherSpillSizingTest {

    private static final String A = "storage-a";
    private static final long GIB = 1L << 30;
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(10), Duration.ofMillis(200));

    @TempDir
    Path tempDir;

    private final MutableClock clock = new MutableClock();
    private final FakeDisk disk = new FakeDisk();
    private final FakeWriterContext writer = new FakeWriterContext();
    private volatile boolean nodeDown;
    private WriteDispatcher dispatcher;
    private WriteDispatcherSpillTest.CapturedLog log;

    @AfterEach
    void tearDown() {
        clock.resume();
        if (log != null) {
            log.close();
        }
        if (dispatcher != null) {
            long violations = dispatcher.spillOrderViolations();
            long reserveViolations = dispatcher.spillReserveViolations();
            dispatcher.close(Duration.ofSeconds(2));
            assertEquals(0L, violations, "invariante de ordem do spill violado");
            assertEquals(0L, reserveViolations, "invariante da reserva da rotação violado");
        }
    }

    private void newDispatcher(long maxBytesPerNode, int batchMaxSamples) {
        newDispatcher(maxBytesPerNode, SpillSizing.AUTO, batchMaxSamples);
    }

    private void newDispatcher(long maxBytesPerNode, long maxBytesTotal, int batchMaxSamples) {
        newDispatcher(new WriteDispatcher.SpillSettings(tempDir.resolve("spill"), maxBytesPerNode, maxBytesTotal,
                Duration.ofMinutes(15), disk), batchMaxSamples);
    }

    private void newDispatcher(WriteDispatcher.SpillSettings settings, int batchMaxSamples) {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondDefault((command, body) -> {
            if (nodeDown) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "nó fora do ar");
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            ((WriteBatchRequest) body).writes().forEach(w -> status.put(w.seriesKey(), SeriesStatus.OK));
            return new WriteBatchResponse(status, Map.of(), Map.of());
        });
        dispatcher = new WriteDispatcher(rpc, new UnusedPlacementLookup(), RETRY, batchMaxSamples,
                Duration.ofSeconds(30), new BufferLimit.Samples(1_000_000), NgrrdClusterConfig.BufferFullPolicy.SPILL,
                Duration.ofSeconds(5), clock, null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, 2, settings);
        dispatcher.beginGeneration("s1", "g1", A);
        log = WriteDispatcherSpillTest.CapturedLog.on(WriteDispatcher.class);
    }

    private void enqueue(long ts) {
        dispatcher.enqueue(A, new SeriesWrite("s1", "in", ts, 1.0, "g1"), writer);
    }

    /** Leva a taxa ofertada de A a {@code perSecond} amostras/s numa janela de 1 s. */
    private void offer(int perSecond) {
        enqueue(0);
        dispatcher.refreshOfferedRates();
        for (int i = 0; i < perSecond; i++) {
            enqueue(i + 1);
        }
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
    }

    private NodeBufferMetrics metrics() {
        return dispatcher.bufferMetrics().get(A);
    }

    @Test
    void tetoAutoCortadoPeloDiscoAvisaComMotivoDiscoComTaxaLimitada() {
        disk.usable = 8 * GIB;
        newDispatcher(SpillSizing.AUTO, 1_000_000);
        offer(20_000);
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();

        NodeBufferMetrics metrics = metrics();
        assertEquals(20_000.0, metrics.bufferOfferedRate(), 1e-9);
        // Sem medição, os valores iniciais (120 B por amostra e o registro inteiro do NQueue, 70 B, por amostra):
        // 20 mil/s × 900 s × 2 × 190 B × 1,25 = 8,55 GB, cortado em 25% de 8 GiB.
        assertEquals(2 * GIB, metrics.spillEffectiveMaxBytes());
        // Cada amostra ocupa o físico e o vivo pela regra de admissão: 2 × 190 B.
        assertEquals(2.0 * GIB / (20_000.0 * 2 * 190.0), metrics.spillProjectedCoverageSeconds(), 1e-6);
        assertEquals(1L, log.count("NGRRD_CLIENT_SPILL_UNDERSIZED"));
        assertEquals(1L, log.count("motivo=disco"));
        assertEquals(1L, log.count("coberturaSeg=283 maintenanceTimeoutSeg=900"));

        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();
        assertEquals(1L, log.count("NGRRD_CLIENT_SPILL_UNDERSIZED"), "no máximo um WARN a cada 10 min por nó");

        clock.advance(10 * 60_000L);
        dispatcher.refreshSpillSizing();
        assertEquals(2L, log.count("NGRRD_CLIENT_SPILL_UNDERSIZED"));
    }

    /**
     * O {@code auto} pede o dobro do vivo (regra de admissão): num disco de 16 GiB, os 8,55 GB pedidos passam dos 25%
     * do disco (4 GiB), e o teto é cortado com o WARN de motivo {@code disco}, em vez de passar do disco. A conta
     * antiga (2,7 GB) cabia sem corte nem WARN, mas guardava só ~60% do prazo.
     */
    @Test
    void tetoAutoMaiorQueOQuartoDoDiscoECortadoEAvisaComMotivoDisco() {
        disk.usable = 16 * GIB;
        newDispatcher(SpillSizing.AUTO, 1_000_000);
        offer(20_000);
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();

        assertEquals(4 * GIB, metrics().spillEffectiveMaxBytes());
        assertEquals(1L, log.count("coberturaSeg=565 maintenanceTimeoutSeg=900 motivo=disco"));
    }

    /**
     * Teto total fixo abaixo do {@code auto} do nó: a admissão pela soma dos spills enche o spill nos 4 GiB, antes do
     * prazo. A cobertura conta o total e o WARN sai com motivo {@code total}, em vez de prometer o prazo em silêncio.
     * Os 4 GiB cobriam o {@code auto} da primeira conta (2,7 GB), não o de agora (8,55 GB com os valores iniciais).
     */
    @Test
    void tetoTotalFixoAbaixoDoAutoDoNoReduzACoberturaEAvisaComMotivoTotal() {
        disk.usable = 1_000 * GIB;
        newDispatcher(SpillSizing.AUTO, 4 * GIB, 1_000_000);
        offer(20_000);
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();

        NodeBufferMetrics metrics = metrics();
        assertEquals(8_550_000_000L, metrics.spillEffectiveMaxBytes(), "o teto do nó segue o auto");
        assertEquals(4.0 * GIB / (20_000.0 * 2 * 190.0), metrics.spillProjectedCoverageSeconds(), 1e-6);
        assertEquals(1L, log.count("coberturaSeg=565 maintenanceTimeoutSeg=900 motivo=total"));
    }

    @Test
    void tetoFixoERespeitadoEAvisaComMotivoTeto() {
        disk.usable = 1_000 * GIB;
        newDispatcher(GIB, 1_000_000);
        offer(20_000);
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();

        assertEquals(GIB, metrics().spillEffectiveMaxBytes());
        assertEquals(1L, log.count("motivo=teto"));
    }

    @Test
    void tetoAutoComTaxaBaixaFicaNoPisoSemWarn() {
        disk.usable = 1_000 * GIB;
        newDispatcher(SpillSizing.AUTO, 1_000_000);
        offer(10);
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();

        assertEquals(GIB, metrics().spillEffectiveMaxBytes());
        assertTrue(metrics().spillProjectedCoverageSeconds() > 900.0);
        assertEquals(0L, log.count("NGRRD_CLIENT_SPILL_UNDERSIZED"));
    }

    @Test
    void tetoECongeladoComONoEmBackoffEVoltaASerRecalculadoDepois() {
        disk.usable = 1_000 * GIB;
        newDispatcher(SpillSizing.AUTO, 10);
        nodeDown = true;
        for (int i = 0; i < 10; i++) {
            enqueue(i);
        }
        Await.untilTrue("nó em backoff", Duration.ofSeconds(10), () -> dispatcher.isInTransportBackoff(A));
        // O primeiro cálculo do nó acontece mesmo em backoff.
        dispatcher.refreshSpillSizing();
        assertEquals(GIB, metrics().spillEffectiveMaxBytes());

        // O disco encolhe: fora do backoff, o teto cairia para 25% de 1 GiB.
        disk.usable = GIB;
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();
        assertEquals(GIB, metrics().spillEffectiveMaxBytes(), "teto congelado com o nó em backoff");

        nodeDown = false;
        clock.advance(1_000L);
        dispatcher.flushAllSync();
        assertTrue(!dispatcher.isInTransportBackoff(A));
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();
        assertEquals(GIB / 4, metrics().spillEffectiveMaxBytes());
    }

    /** Configuração do cliente com spill em {@code tempDir} e o {@code maintenanceTimeout} informado. */
    private NgrrdClusterConfig spillConfig(long maxBytesPerNode, Duration maintenanceTimeout) {
        return NgrrdClusterConfig.builder().clientId("c1").host("127.0.0.1").seed("127.0.0.1:9000").dataDir(tempDir)
                .bufferFullPolicy(NgrrdClusterConfig.BufferFullPolicy.SPILL).spillMaxBytesPerNode(maxBytesPerNode)
                .maintenanceTimeout(maintenanceTimeout).build();
    }

    @Test
    void tetoAutoUsaOMaintenanceTimeoutConfigurado() {
        disk.usable = 1_000 * GIB;
        WriteDispatcher.SpillSettings settings = WriteDispatcher.SpillSettings.of(
                spillConfig(NgrrdClusterConfig.SPILL_MAX_BYTES_AUTO, Duration.ofMinutes(30)), disk);
        assertEquals(Duration.ofMinutes(30), settings.coverageTarget());
        newDispatcher(settings, 1_000_000);
        offer(20_000);
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();

        // 20 mil/s × 1.800 s × 2 × 190 B × 1,25 = 17,1 GB: o dobro do que os 15 min do padrão pediriam.
        assertEquals(17_100_000_000L, metrics().spillEffectiveMaxBytes());
        assertEquals(0L, log.count("NGRRD_CLIENT_SPILL_UNDERSIZED"));
    }

    @Test
    void warnDeCoberturaUsaOMaintenanceTimeoutConfigurado() {
        disk.usable = 1_000 * GIB;
        // 10 GiB a 20 mil/s × 2 × 190 B cobrem ~1.413 s: bastariam para os 15 min do padrão, não para 30 min.
        newDispatcher(WriteDispatcher.SpillSettings.of(spillConfig(10 * GIB, Duration.ofMinutes(30)), disk),
                1_000_000);
        offer(20_000);
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();

        assertEquals(10 * GIB, metrics().spillEffectiveMaxBytes());
        assertEquals(1L, log.count("coberturaSeg=1413 maintenanceTimeoutSeg=1800 motivo=teto"));
    }

    /** Disco simulado: espaço utilizável configurável; o tamanho do diretório é o real. */
    private static final class FakeDisk implements SpillSizing.Disk {
        volatile long usable;

        @Override
        public SpillSizing.Usage directoryUsage(Path dir) throws IOException {
            return SpillSizing.REAL_DISK.directoryUsage(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return usable;
        }
    }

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
