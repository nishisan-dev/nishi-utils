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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.metrics.BlobVolumeSummary;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.metrics.NgrrdClusterMetricsListener;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.metrics.BlobVolumeMetrics;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Cobre {@link NodeStatusReporter#metricsSnapshot()} sobre um {@link BlobVolume} REAL em
 * {@code @TempDir} (não um fake) — é justamente {@code volume.stats()} que se quer ver refletido
 * corretamente no {@link NodeMetricsSnapshot} — e a notificação periódica de
 * {@link dev.nishisan.utils.oss.cluster.metrics.NgrrdClusterMetricsListener#onNodeMetrics}.
 */
class NodeStatusReporterTest {

    private static final String VOLUME_NAME = "ngrrd";
    private static final LatencySnapshot LEADER_CONFIRMATION_LATENCY = new LatencySnapshot(5L, 400L, 900L, 1_200L);

    private NGridCluster cluster;
    private BlobVolumeRegistry volumeRegistry;
    private BlobVolume volume;
    private SeriesHandleRegistry registry;
    private String yaml;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws Exception {
        cluster = NGrid.local(1)
                .map(CatalogService.CATALOG_MAP)
                .map(CatalogService.NODES_MAP)
                .start();
        volumeRegistry = NgrrdBlob.registry().basePath(tempDir).volume(VOLUME_NAME).build();
        volume = volumeRegistry.require(VOLUME_NAME);
        registry = new SeriesHandleRegistry(volume, VOLUME_NAME, Duration.ofMinutes(15), 10_000, Clock.systemUTC());
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
    }

    @AfterEach
    void tearDown() throws Exception {
        registry.close();
        volumeRegistry.close();
        cluster.close();
    }

    private NodeStatusReporter newReporter(Clock clock, NgrrdClusterMetricsListener listener, Duration interval) {
        NGridNode node = cluster.node(0);
        CatalogService catalog = CatalogService.from(node);
        StorageRequestHandler.StorageHandlerMetrics handlerMetrics = new StorageRequestHandler.StorageHandlerMetrics(
                7L, 42L, 1L, 3L, 2L, 1L, Map.of(SeriesStatus.ERROR, 1L), LatencySnapshot.EMPTY, LatencySnapshot.EMPTY,
                LatencySnapshot.EMPTY, 5L, LEADER_CONFIRMATION_LATENCY, 11L, 4L, 2L, 9L);
        return new NodeStatusReporter(catalog, volume, registry, "storage-real", 1_000_000L, interval, clock,
                () -> handlerMetrics, () -> true, listener);
    }

    @Test
    void metricsSnapshotReflecteVolumeRegistryELiderancaReais() {
        NgrrdHandle handle = registry.open("series-1", yaml, Ngrrd.OpenOptions.defaults());
        handle.write("in_octets", new Sample(1_700_000_000_000L, 1_000d));
        handle.checkpoint();

        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        NodeStatusReporter reporter = newReporter(clock, null, Duration.ofSeconds(10));

        NodeMetricsSnapshot snapshot = reporter.metricsSnapshot();

        assertEquals("storage-real", snapshot.nodeId());
        assertEquals(clock.millis(), snapshot.capturedAtEpochMs());
        assertTrue(snapshot.leader());
        assertEquals(1L, snapshot.seriesCount(), "catalogEntryCount real do BlobVolume após 1 série aberta");
        assertEquals(1L, snapshot.openHandles());
        assertEquals(1_000_000L, snapshot.capacityBytes());
        // Passa through direto de StorageHandlerMetrics.
        assertEquals(7L, snapshot.writeBatches());
        assertEquals(42L, snapshot.samplesWritten());
        assertEquals(1L, snapshot.samplesFailed());
        assertEquals(3L, snapshot.reads());
        assertEquals(2L, snapshot.checkpoints());
        assertEquals(1L, snapshot.flushes());
        assertEquals(5L, snapshot.leaderConfirmations());
        assertEquals(LEADER_CONFIRMATION_LATENCY, snapshot.leaderConfirmationLatency());
        assertEquals(11L, snapshot.redirectConfirmations());
        assertEquals(4L, snapshot.redirectOverrides());
        assertEquals(2L, snapshot.redirectConfirmationFailures());
        assertEquals(9L, snapshot.redirectCacheHits());
        assertEquals(1L, snapshot.errorsByStatus().get(SeriesStatus.ERROR));
        assertEquals(0L, snapshot.migrationsIn());
        assertEquals(0L, snapshot.migrationsOut());

        BlobVolumeSummary blobStats = snapshot.blobStats();
        assertEquals(1, blobStats.catalogEntryCount());
        assertTrue(blobStats.usedBytes() > 0, "série com amostra escrita deveria ocupar bytes reais no volume");
    }

    @Test
    void marcadorDeFillSoNaMudancaDeFaixa() {
        VolumeFillBands bands = new VolumeFillBands();

        assertEquals(VolumeFillBands.Band.NORMAL, bands.update(0.79));
        assertEquals(VolumeFillBands.Band.WARN, bands.update(0.80));
        assertEquals(VolumeFillBands.Band.WARN, bands.update(0.85), "mesma faixa: sem mudança");
        assertEquals(VolumeFillBands.Band.CRITICAL, bands.update(0.90));
        assertEquals(VolumeFillBands.Band.REFUSING, bands.update(0.95));
        assertEquals(VolumeFillBands.Band.REFUSING, bands.update(1.30), "fill pode passar de 1,0");
        // salto direto sobre faixas intermediárias
        VolumeFillBands jump = new VolumeFillBands();
        assertEquals(VolumeFillBands.Band.REFUSING, jump.update(0.97));
    }

    @Test
    void logDeFillEmiteSoNaMudancaDeFaixaERespeitaCapacidadeDesconhecida() {
        List<LogRecord> records = new CopyOnWriteArrayList<>();
        Logger logger = Logger.getLogger(NodeStatusReporter.class.getName());
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getMessage() != null && record.getMessage().startsWith("NGRRD_VOLUME_FILL")) {
                    records.add(record);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        NodeStatusReporter reporter = newReporter(Clock.systemUTC(), null, Duration.ofMinutes(1));
        logger.addHandler(capture);
        try {
            // entrada na faixa WARN: um registro WARNING
            reporter.logFillBandChange(fillSummary(0.85, 1_000_000L));
            assertEquals(1, records.size());
            assertEquals(Level.WARNING, records.get(0).getLevel());
            assertTrue(records.get(0).getMessage().contains("level=WARN previous=NORMAL fill=0.850"),
                    records.get(0).getMessage());

            // capacidade declarada 0 é desconhecida: nada é registrado e a faixa WARN permanece
            reporter.logFillBandChange(fillSummary(0.0, 0L));
            assertEquals(1, records.size(), "capacidade declarada 0 não pode gerar registro");

            // mesma faixa: sem novo registro (prova indireta de que a faixa continuou WARN)
            reporter.logFillBandChange(fillSummary(0.85, 1_000_000L));
            assertEquals(1, records.size(), "mesma faixa não gera registro");

            // descida para NORMAL: um registro INFO
            reporter.logFillBandChange(fillSummary(0.5, 1_000_000L));
            assertEquals(2, records.size());
            assertEquals(Level.INFO, records.get(1).getLevel());
            assertTrue(records.get(1).getMessage().contains("level=NORMAL previous=WARN"),
                    records.get(1).getMessage());

            // salto para REFUSING a partir de NORMAL: um registro WARNING
            reporter.logFillBandChange(fillSummary(1.7, 1_000_000L));
            assertEquals(3, records.size());
            assertEquals(Level.WARNING, records.get(2).getLevel());
            assertTrue(records.get(2).getMessage().contains("level=REFUSING previous=NORMAL"),
                    records.get(2).getMessage());
        } finally {
            logger.removeHandler(capture);
        }
    }

    /** Resumo de volume só com o fill sobre a capacidade declarada relevante para a máquina de faixas. */
    private static BlobVolumeSummary fillSummary(double fill, long declaredCapacityBytes) {
        return new BlobVolumeSummary(1, 0L, 0L, 0.0, 0, 0L, null, 0L, declaredCapacityBytes, 0L, fill);
    }

    @Test
    void histereseNaDescida() {
        VolumeFillBands bands = new VolumeFillBands();
        bands.update(0.96);

        assertEquals(VolumeFillBands.Band.REFUSING, bands.update(0.945), "dentro de 1 ponto abaixo de 0,95");
        assertEquals(VolumeFillBands.Band.CRITICAL, bands.update(0.939));
        assertEquals(VolumeFillBands.Band.CRITICAL, bands.update(0.895));
        assertEquals(VolumeFillBands.Band.WARN, bands.update(0.889));
        assertEquals(VolumeFillBands.Band.WARN, bands.update(0.795));
        assertEquals(VolumeFillBands.Band.NORMAL, bands.update(0.789));
        // oscilando em torno do limiar não gera mudança de faixa
        bands.update(0.81);
        assertEquals(VolumeFillBands.Band.WARN, bands.update(0.795));
        assertEquals(VolumeFillBands.Band.WARN, bands.update(0.805));
        // queda grande desce várias faixas de uma vez
        bands.update(0.97);
        assertEquals(VolumeFillBands.Band.NORMAL, bands.update(0.10));
    }

    @Test
    void lifecycleMetricsExpoeCrescimentoDoShardEFillDeclarado() {
        volume.storage().configureCapacity(1_000_000L);
        BlobVolumeMetrics volumeMetrics = new BlobVolumeMetrics();
        volumeMetrics.onShardGrow(0, 1_000L, 2_000L, 3_000_000L);
        volumeMetrics.onShardGrow(1, 1_000L, 2_000L, 9_000_000L);
        volumeMetrics.onShardGrow(0, 2_000L, 3_000L, 4_000_000L);
        NodeStatusReporter reporter = newReporter(new MutableClock(Instant.parse("2026-01-01T00:00:00Z")), null,
                Duration.ofSeconds(10));
        reporter.volumeMetrics(volumeMetrics);

        NodeMetricsSnapshot snapshot = reporter.metricsSnapshot();

        assertEquals(3L, snapshot.lifecycleMetrics().get("volume.shardGrows"));
        assertEquals(16L, snapshot.lifecycleMetrics().get("volume.shardGrowMsTotal"));
        assertEquals(9L, snapshot.lifecycleMetrics().get("volume.shardGrowMsMax"));
        assertEquals(4L, snapshot.lifecycleMetrics().get("volume.shardGrowMsLast"));
        assertEquals(1_000_000L, snapshot.blobStats().declaredCapacityBytes());
        assertEquals(0L, snapshot.blobStats().reservedBytes());
        assertEquals(0.0, snapshot.blobStats().fillOfDeclaredCapacity(), 1e-9);
    }

    /** Marca de hold de um tópico no estado {@code state} (8.16.0). */
    private static ReplicationManager.TopicHoldStatus hold(String topic, ReplicationManager.TopicHoldState state) {
        return new ReplicationManager.TopicHoldStatus(topic, "storage-lead", state, 5L, 5L, 0L, 1_000L, false, false,
                null);
    }

    @Test
    void linhaDeStatusEGaugesLevamOHoldDeTopicoDoNgridNoFim() {
        NodeStatusReporter reporter = newReporter(Clock.systemUTC(), null, Duration.ofMinutes(1));
        NodeMetricsSnapshot unconfigured = reporter.metricsSnapshot();
        assertFalse(unconfigured.lifecycleMetrics().containsKey(NgridLineagePort.DIVERGED_METRIC));
        String plain = reporter.statusLine(unconfigured, 0.0);
        assertTrue(plain.endsWith(" ngridHeld=0 ngridHoldDiverged=0 ngridHandbackBlocked=0 ngridAcceptPending=0"
                + " ngridBootstrapPending=0"), plain);

        List<ReplicationManager.TopicHoldStatus> holds = new ArrayList<>(List.of(
                hold("map:a", ReplicationManager.TopicHoldState.HELD),
                hold("map:b", ReplicationManager.TopicHoldState.DIVERGED),
                hold("map:c", ReplicationManager.TopicHoldState.DIVERGED),
                hold("map:e", ReplicationManager.TopicHoldState.HELD)));
        for (int i = 0; i < 3; i++) {
            holds.add(hold("map:accept-" + i, ReplicationManager.TopicHoldState.ACCEPT_PENDING));
        }
        for (int i = 0; i < 4; i++) {
            holds.add(hold("map:boot-" + i, ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING));
        }
        reporter.ngridHoldMetrics(() -> NgridLineagePort.holdMetrics(holds, true));
        NodeMetricsSnapshot snapshot = reporter.metricsSnapshot();

        // Segurados (9), divergentes (2), bloqueio (1), aceites (3) e bootstraps (4) pendentes distintos: a troca de
        // dois campos na linha não passa.
        assertEquals(9L, snapshot.lifecycleMetrics().get(NgridLineagePort.HELD_METRIC));
        assertEquals(3L, snapshot.lifecycleMetrics().get(NgridLineagePort.ACCEPT_PENDING_METRIC));
        assertEquals(4L, snapshot.lifecycleMetrics().get(NgridLineagePort.BOOTSTRAP_PENDING_METRIC));
        assertEquals(2L, snapshot.lifecycleMetrics().get(NgridLineagePort.DIVERGED_METRIC));
        assertEquals(1L, snapshot.lifecycleMetrics().get(NgridLineagePort.HANDBACK_BLOCKED_METRIC));
        String line = reporter.statusLine(snapshot, 0.0);
        assertTrue(line.startsWith("NGRRD_NODE_STATUS nodeId=storage-real "), line);
        assertTrue(line.endsWith(" ngridHeld=9 ngridHoldDiverged=2 ngridHandbackBlocked=1 ngridAcceptPending=3"
                + " ngridBootstrapPending=4"), line);
        assertTrue(line.indexOf("fillDeclared=") < line.indexOf("ngridHeld="), "os campos novos entram no fim: " + line);
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void tickPeriodicoNotificaOListenerDeMetricas() throws InterruptedException {
        CountDownLatch received = new CountDownLatch(1);
        AtomicReference<NodeMetricsSnapshot> lastSnapshot = new AtomicReference<>();
        NgrrdClusterMetricsListener listener = new NgrrdClusterMetricsListener() {
            @Override
            public void onNodeMetrics(NodeMetricsSnapshot snapshot) {
                lastSnapshot.set(snapshot);
                received.countDown();
            }
        };
        NodeStatusReporter reporter = newReporter(Clock.systemUTC(), listener, Duration.ofMillis(50));
        try {
            reporter.start();
            assertTrue(received.await(5, TimeUnit.SECONDS), "listener não foi notificado a tempo");
            assertEquals("storage-real", lastSnapshot.get().nodeId());
        } finally {
            reporter.close();
        }
    }

    /** A verificação do líder não depende de pedido, e uma falha nela não para os ticks seguintes. */
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void cadaTickFazAVerificacaoDoLiderMesmoDepoisDeUmaFalha() throws InterruptedException {
        CountDownLatch checks = new CountDownLatch(3);
        NodeStatusReporter reporter = reporterWithFakeCatalog(new CatalogViewFake(), Duration.ofMillis(30));
        reporter.leaderCheck(() -> {
            checks.countDown();
            throw new IllegalStateException("falha da verificação");
        });
        try {
            reporter.start();
            assertTrue(checks.await(5, TimeUnit.SECONDS), "a verificação não foi repetida");
        } finally {
            reporter.close();
        }
    }

    // ---------------------------------------------------------------- MÉDIO-3: leitura forte antes de publicar

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void publicaDrainingSegundoALeituraForteMesmoSemReplicaLocalAlgumaAindaConhecida() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        // "Líder diz DRAINING": é isto que nodeStatusStrong devolve — o relatório nunca consulta outra
        // fonte (a antiga réplica "local" nem existe mais neste desenho; ver Javadoc de #report()).
        catalog.nodeStatuses.put("storage-real", new StorageNodeStatus("storage-real", NodeState.DRAINING, 3, 0, 0, 500L));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
        try {
            reporter.start();
            awaitTrue("status DRAINING deveria ter sido publicado", () -> !catalog.published.isEmpty()
                    && catalog.published.get(catalog.published.size() - 1).state() == NodeState.DRAINING);
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void primeiroTickAposRestartPublicaDrainedSegundoOLider() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        // Simula um restart: nenhuma réplica local própria ainda, mas o líder (leitura forte) já sabe
        // que este nó está DRAINED (persistido de antes do restart).
        catalog.nodeStatuses.put("storage-real", new StorageNodeStatus("storage-real", NodeState.DRAINED, 0, 0, 0, 500L));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
        try {
            reporter.start();
            awaitTrue("status DRAINED deveria ter sido publicado logo no primeiro tick", () -> !catalog.published.isEmpty()
                    && catalog.published.get(catalog.published.size() - 1).state() == NodeState.DRAINED);
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void statusPublicadoAnunciaAsCapacidadesDoStorage() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado", () -> !catalog.published.isEmpty());
            assertEquals(StorageCapabilities.ALL, catalog.published.get(0).capabilities());
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void statusPublicadoAnunciaDefinicaoPersistidaSoComAPersistenciaLigada() throws InterruptedException {
        for (DefinitionSettings definitions : List.of(DefinitionSettings.defaults(), DefinitionSettings.disabled())) {
            CatalogViewFake catalog = new CatalogViewFake();
            NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
            reporter.dynamicCapabilities(NgrrdStorageNode.dynamicCapabilities(definitions, Set::of));
            try {
                reporter.start();
                awaitTrue("status deveria ter sido publicado", () -> !catalog.published.isEmpty());
                Set<String> expected = new HashSet<>(StorageCapabilities.ALL);
                if (definitions.persist()) {
                    expected.add(StorageCapabilities.SERIES_DEFINITION_PERSISTED);
                }
                assertEquals(expected, catalog.published.get(0).capabilities(), "persist=" + definitions.persist());
            } finally {
                reporter.close();
            }
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void statusPublicadoLevaACotaEOHashDasRegrasDePlacement() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
        reporter.quota(200_000L, 68_719_476_736L);
        reporter.placementRulesHash("0123456789abcdef");
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado", () -> !catalog.published.isEmpty());
            StorageNodeStatus published = catalog.published.get(0);
            assertEquals(200_000L, published.quotaMaxSeries());
            assertEquals(68_719_476_736L, published.quotaMaxBytes());
            assertEquals("0123456789abcdef", published.placementRulesHash());
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void semCotaNemRegrasConfiguradasOStatusSaiComCotaZeroEHashNulo() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado", () -> !catalog.published.isEmpty());
            StorageNodeStatus published = catalog.published.get(0);
            assertEquals(0L, published.quotaMaxSeries());
            assertEquals(0L, published.quotaMaxBytes());
            assertNull(published.placementRulesHash());
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void statusPublicadoLevaOLagDaReplicaDoCatalogo() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        CatalogReplicaStatus replica = new CatalogReplicaStatus(false, 42L, 1_000L, 959L, false, false, true);
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
        reporter.catalogReplication(() -> replica);
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado", () -> !catalog.published.isEmpty());
            assertEquals(replica, catalog.published.get(0).catalogReplica());
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void falhaAoLerAReplicaDoCatalogoAindaPublicaOStatusSemOCampo() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        AtomicInteger supplierCalls = new AtomicInteger();
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
        reporter.catalogReplication(() -> {
            supplierCalls.incrementAndGet();
            throw new IllegalStateException("replicação ainda não inicializada (simulado)");
        });
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado mesmo com o supplier falhando",
                    () -> !catalog.published.isEmpty());
            assertNull(catalog.published.get(0).catalogReplica());
            assertTrue(supplierCalls.get() >= 1, "o supplier deveria ter sido consultado");
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void semSupplierDeReplicaPublicaOStatusSemOCampo() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30));
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado", () -> !catalog.published.isEmpty());
            assertNull(catalog.published.get(0).catalogReplica());
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void semLiderNaoPublicaNadaNesteTick() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatusStrongThrows = true;
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(20));
        try {
            reporter.start();
            // Espera tempo suficiente para vários ticks terem rodado — nenhum deveria ter publicado.
            Thread.sleep(300L);
            assertTrue(catalog.published.isEmpty(), "sem líder, nenhum tick deveria publicar: " + catalog.published);
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void leituraForteFalhaNaPrimeiraTentativaEPublicaNaSegunda() throws InterruptedException {
        // MÉDIO-B do Refuter: a falha agora PROPAGA de report() para reportWithRetry, que aciona o
        // backoff (200ms na 1ª retentativa) — um intervalo de tick bem mais longo garante que a
        // publicação observada só pode ter vindo da retentativa, não de um novo tick regular.
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-real", new StorageNodeStatus("storage-real", NodeState.ACTIVE, 1, 0, 0, 500L));
        catalog.nodeStatusStrongFailuresRemaining.set(1);
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofSeconds(30));
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado após a retentativa", () -> !catalog.published.isEmpty());
            assertEquals(NodeState.ACTIVE, catalog.published.get(0).state());
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void schedulerDeManutencaoContinuaTicandoEnquantoPublicacaoBloqueada() throws InterruptedException {
        // MÉDIO-B do Refuter: publicação isolada no seu próprio executor — mesmo com catalog.putNodeStatus
        // preso (ver Javadoc de NodeStatusReporter: pode bloquear até 5×requestTimeout sem líder), o
        // scheduler de manutenção continua chamando publishMetrics()/registry.closeIdle() no seu ritmo.
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-real", new StorageNodeStatus("storage-real", NodeState.ACTIVE, 1, 0, 0, 500L));
        CountDownLatch releasePut = new CountDownLatch(1);
        catalog.putBlocksUntil = releasePut;
        AtomicInteger metricsTicks = new AtomicInteger();
        NgrrdClusterMetricsListener listener = new NgrrdClusterMetricsListener() {
            @Override
            public void onNodeMetrics(NodeMetricsSnapshot snapshot) {
                metricsTicks.incrementAndGet();
            }
        };
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(30), listener);
        try {
            reporter.start();
            awaitTrue("o scheduler de manutenção deveria continuar tickando mesmo com o put bloqueado",
                    () -> metricsTicks.get() >= 3);
            assertTrue(catalog.published.isEmpty(), "put ainda bloqueado — nada deveria ter sido publicado ainda");
        } finally {
            releasePut.countDown();
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void caminhoAntigoHerdaStateEManutencaoDaLeituraForte() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-real", new StorageNodeStatus("storage-real", NodeState.DRAINING, 1, 0, 0, 500L)
                .withMaintenance(new MaintenanceInfo(7_000L, "admin", "reboot"), 500L));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofSeconds(30));
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado", () -> !catalog.published.isEmpty());
            StorageNodeStatus published = catalog.published.get(0);
            assertEquals(NodeState.DRAINING, published.state());
            assertEquals(new MaintenanceInfo(7_000L, "admin", "reboot"), published.maintenance().orElseThrow());
            assertEquals(StorageCapabilities.ALL, published.capabilities());
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void comLiderQueAnunciaStatusReportEnviaSoOsCamposMedidosEOPutFicaComOLider() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-leader", new StorageNodeStatus("storage-leader", NodeState.ACTIVE, 0, 0, 0,
                500L, dev.nishisan.utils.oss.cluster.placement.DistributionMode.COUNT, 1, 0,
                StorageCapabilities.ALL));
        LeaderRpcFake rpc = new LeaderRpcFake("storage-leader", 0);
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofSeconds(30));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("report deveria ter chegado ao líder", () -> !rpc.reports.isEmpty());
            NodeStatusReport report = rpc.reports.get(0);
            assertEquals("storage-real", report.nodeId());
            assertEquals(1_000_000L, report.capacityBytes());
            assertEquals(StorageCapabilities.ALL, report.capabilities());
            assertTrue(catalog.published.isEmpty(), "com o líder atendendo o merge, o reporter não faz put: "
                    + catalog.published);
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void comLiderSemStatusReportCaiNoCaminhoAntigo() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        // Líder 8.15: status dele sem a capacidade node.statusReport.
        catalog.nodeStatuses.put("storage-leader", new StorageNodeStatus("storage-leader", NodeState.ACTIVE, 0, 0, 0,
                500L, dev.nishisan.utils.oss.cluster.placement.DistributionMode.COUNT, 1, 0,
                java.util.Set.of(StorageCapabilities.CATALOG_LOOKUP)));
        LeaderRpcFake rpc = new LeaderRpcFake("storage-leader", 0);
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofSeconds(30));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("status deveria ter sido publicado pelo caminho antigo", () -> !catalog.published.isEmpty());
            assertTrue(rpc.reports.isEmpty(), "líder sem node.statusReport não recebe o comando");
            assertEquals(NodeState.ACTIVE, catalog.published.get(0).state());
        } finally {
            reporter.close();
        }
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void recusaDoLiderPorCatchUpDeNodesVaiParaOBackoffEReenvia() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-leader", new StorageNodeStatus("storage-leader", NodeState.ACTIVE, 0, 0, 0,
                500L, dev.nishisan.utils.oss.cluster.placement.DistributionMode.COUNT, 1, 0,
                StorageCapabilities.ALL));
        LeaderRpcFake rpc = new LeaderRpcFake("storage-leader", 1);
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofSeconds(30));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("o report recusado deveria ser reenviado pelo backoff", () -> rpc.accepted.get() >= 1);
            assertTrue(rpc.calls.get() >= 2);
            assertTrue(catalog.published.isEmpty());
        } finally {
            reporter.close();
        }
    }

    /**
     * Recusa por troca de líder: a retentativa mede de novo e vai ao líder atual, não ao que recusou nem com o status
     * que ele recusou.
     */
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void recusaPorTrocaDeLiderMedeDeNovoEReportaAoLiderAtual() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        for (String leader : List.of("storage-old", "storage-new")) {
            catalog.nodeStatuses.put(leader, new StorageNodeStatus(leader, NodeState.ACTIVE, 0, 0, 0, 500L,
                    dev.nishisan.utils.oss.cluster.placement.DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL));
        }
        List<NodeId> targets = new CopyOnWriteArrayList<>();
        List<NodeStatusReport> reports = new CopyOnWriteArrayList<>();
        ClusterRpc rpc = new ClusterRpc() {
            private volatile String leader = "storage-old";

            @Override
            public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
                reports.add((NodeStatusReport) body);
                targets.add(target);
                if (targets.size() > 1) {
                    return responseType.cast(new AdminNodeStatusResponse(SeriesStatus.OK, leader, null, null));
                }
                // O volume muda entre as duas tentativas: a segunda tem de levar a medida nova.
                NgrrdHandle handle = registry.open("series-1", yaml, Ngrrd.OpenOptions.defaults());
                handle.write("in_octets", new Sample(1_700_000_000_000L, 1_000d));
                handle.checkpoint();
                leader = "storage-new";
                return responseType.cast(new AdminNodeStatusResponse(SeriesStatus.NOT_LEADER, leader, null, null));
            }

            @Override
            public NodeId localId() {
                return NodeId.of("storage-real");
            }

            @Override
            public Optional<NodeId> leaderId() {
                return Optional.of(NodeId.of(leader));
            }
        };
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofSeconds(30));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("o report recusado deveria ser refeito", () -> targets.size() >= 2);
            assertEquals(List.of(NodeId.of("storage-old"), NodeId.of("storage-new")), targets);
            assertEquals(List.of(0L, 1L), reports.stream().map(NodeStatusReport::seriesCount).toList());
            assertTrue(catalog.published.isEmpty(), "sem put do nó: " + catalog.published);
        } finally {
            reporter.close();
        }
    }

    // ---------------------------------------------------------------- 8.16.0: quando o registro inteiro é regravado

    /** Status de {@code nodeId} como o de um nó 8.16 ({@code merges}) ou 8.15. */
    private static StorageNodeStatus leaderStatus(String nodeId, boolean merges) {
        return new StorageNodeStatus(nodeId, NodeState.ACTIVE, 0, 0, 0, 500L,
                dev.nishisan.utils.oss.cluster.placement.DistributionMode.COUNT, 1, 0,
                merges ? StorageCapabilities.ALL : Set.of(StorageCapabilities.CATALOG_LOOKUP));
    }

    /** Sem líder, nada é gravado, e um nó ainda não admitido repete além do teto da rodada, sem esperar o tick. */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void semLiderConhecidoNadaEGravadoEONoSeRegistraQuandoHaLider() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-leader", leaderStatus("storage-leader", true));
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc(null, ScriptedLeaderRpc.merging(catalog));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMinutes(10));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("a rodada segue além de 3 tentativas", () -> rpc.leaderLookups.get() >= 4);
            assertTrue(catalog.published.isEmpty(), "sem líder, o nó não regrava o status: " + catalog.published);
            assertTrue(rpc.targets.isEmpty());
            rpc.leader = NodeId.of("storage-leader");
            awaitTrue("o nó se registra", () -> catalog.nodeStatuses.containsKey("storage-real"));
            assertEquals(List.of(NodeId.of("storage-leader")), rpc.targets);
            assertTrue(catalog.published.isEmpty());
        } finally {
            reporter.close();
        }
    }

    /**
     * O líder cai logo após um drain, que ainda está no relay do líder novo quando a leitura forte chega: regravar o
     * registro lido desfaria o drain assim que ele fosse aplicado.
     */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void drainPermaneceQuandoOLiderCaiAntesDeOSucessorAplicaLo() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        StorageNodeStatus active = new StorageNodeStatus("storage-real", NodeState.ACTIVE, 1, 0, 0, 500L);
        catalog.nodeStatuses.put("storage-real", active);
        catalog.nodeStatuses.put("storage-leader", leaderStatus("storage-leader", true));
        Runnable applyDrain = () -> catalog.nodeStatuses.put("storage-real",
                active.withState(NodeState.DRAINING, 600L));
        catalog.afterStrongReadOfReportingNode = applyDrain;
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc(null, ScriptedLeaderRpc.merging(catalog));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMinutes(10));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("o nó tentou relatar sem líder",
                    () -> rpc.leaderLookups.get() >= 2 || !catalog.published.isEmpty());
            applyDrainIfPending(catalog, applyDrain);
            rpc.leader = NodeId.of("storage-leader");
            awaitTrue("o nó relatou ao líder novo", () -> !rpc.reports.isEmpty() || !catalog.published.isEmpty());
            awaitTrue("o líder novo gravou o relatório",
                    () -> catalog.nodeStatuses.get("storage-real").reportedAtEpochMs() > 600L);
            assertEquals(NodeState.DRAINING, catalog.nodeStatuses.get("storage-real").state());
        } finally {
            reporter.close();
        }
    }

    /** O sucessor termina de aplicar o relay, se a leitura forte ainda não o fez no teste. */
    private static void applyDrainIfPending(CatalogViewFake catalog, Runnable applyDrain) {
        if (catalog.published.isEmpty()) {
            applyDrain.run();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void noQueELiderSemStatusAlgumSeRegistraPelaMesclaLocal() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc("storage-real", ScriptedLeaderRpc.merging(catalog));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMinutes(10));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("o líder se registra", () -> catalog.nodeStatuses.containsKey("storage-real"));
            assertEquals(List.of(NodeId.of("storage-real")), rpc.targets);
            assertEquals(0, catalog.strongReads.get(), "o próprio líder não consulta ninguém");
            assertTrue(catalog.published.isEmpty(), "sem put do registro inteiro: " + catalog.published);
        } finally {
            reporter.close();
        }
    }

    /** Líder 8.16 ainda sem status nenhum: o relatório não depende de ele se registrar antes. */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void liderSemStatusVisivelRecebeORelatorioENadaERegravado() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc("storage-leader", ScriptedLeaderRpc.merging(catalog));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMinutes(10));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("o nó se registra", () -> catalog.nodeStatuses.containsKey("storage-real"));
            assertEquals(List.of(NodeId.of("storage-leader")), rpc.targets);
            assertTrue(catalog.published.isEmpty(), "sem put do registro inteiro: " + catalog.published);
        } finally {
            reporter.close();
        }
    }

    /**
     * Atualização nó a nó: o líder 8.15 sem status ignora o comando, e o silêncio não vira regravação; com o status
     * dele visível, o nó se registra pelo caminho antigo; quando ele passa para a 8.16, só pela mescla.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void rollingComLider815EDepois816TerminaRegistradoEmCadaPasso() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc("storage-leader", ScriptedLeaderRpc.SILENT);
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMinutes(10));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("sem resposta, o nó repete", () -> rpc.targets.size() >= 2);
            assertTrue(catalog.published.isEmpty(), "silêncio não é 8.15: " + catalog.published);

            catalog.nodeStatuses.put("storage-leader", leaderStatus("storage-leader", false));
            awaitTrue("o nó se registra pelo caminho antigo", () -> catalog.published.size() == 1);

            int commandsTo815 = rpc.targets.size();
            catalog.nodeStatuses.computeIfPresent("storage-real",
                    (id, status) -> status.withState(NodeState.DRAINING, 600L));
            catalog.nodeStatuses.put("storage-leader", leaderStatus("storage-leader", true));
            rpc.handler = ScriptedLeaderRpc.merging(catalog);
            reporter.onLeaderChanged(NodeId.of("storage-leader"));
            awaitTrue("o líder 8.16 mescla o relatório",
                    () -> catalog.nodeStatuses.get("storage-real").reportedAtEpochMs() > 600L);
            assertEquals(commandsTo815 + 1, rpc.targets.size());
            assertEquals(1, catalog.published.size(), "nenhuma regravação com o líder 8.16");
            assertEquals(NodeState.DRAINING, catalog.nodeStatuses.get("storage-real").state());
        } finally {
            reporter.close();
        }
    }

    /** Réplica local segurada, sem o status do líder: a resposta do próprio líder decide, e o nó se registra. */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void replicaLocalSemOLider815ConfirmaNoLiderEUsaOCaminhoAntigo() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-leader", leaderStatus("storage-leader", false));
        catalog.hiddenFromReplica.add("storage-leader");
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc("storage-leader", ScriptedLeaderRpc.SILENT);
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMinutes(10));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("o nó se registra", () -> !catalog.published.isEmpty());
            assertTrue(rpc.targets.isEmpty(), "o status no líder já diz que ele é 8.15");
        } finally {
            reporter.close();
        }
    }

    /** Réplica local com o status que o líder tinha na 8.15: não prende o nó ao caminho antigo. */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void replicaLocalComStatusVelhoDoLiderConfirmaNoLiderEUsaAMescla() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-leader", leaderStatus("storage-leader", true));
        catalog.staleInReplica.put("storage-leader", leaderStatus("storage-leader", false));
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc("storage-leader", ScriptedLeaderRpc.merging(catalog));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMinutes(10));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("o nó se registra", () -> catalog.nodeStatuses.containsKey("storage-real"));
            assertEquals(List.of(NodeId.of("storage-leader")), rpc.targets);
            assertTrue(catalog.published.isEmpty(), "sem put do registro inteiro: " + catalog.published);
        } finally {
            reporter.close();
        }
    }

    /** Líder que voltou à 8.15, com a réplica local ainda mostrando a 8.16: o silêncio leva a perguntar a ele. */
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void liderQueVoltouA815ComReplicaLocalAtrasadaNaoPrendeONoAoComando() throws InterruptedException {
        CatalogViewFake catalog = new CatalogViewFake();
        catalog.nodeStatuses.put("storage-leader", leaderStatus("storage-leader", false));
        catalog.staleInReplica.put("storage-leader", leaderStatus("storage-leader", true));
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc("storage-leader", ScriptedLeaderRpc.SILENT);
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMinutes(10));
        reporter.leaderReporting(rpc);
        try {
            reporter.start();
            awaitTrue("o nó se registra", () -> !catalog.published.isEmpty());
            assertEquals(1, rpc.targets.size(), "um relatório sem resposta basta para perguntar ao líder");
        } finally {
            reporter.close();
        }
    }

    @Test
    void rodadaSoDesisteDepoisDoPrimeiroRelatorioAceito() {
        assertEquals(OptionalLong.of(200L), NodeStatusReporter.retryDelayMs(1, true));
        assertEquals(OptionalLong.of(400L), NodeStatusReporter.retryDelayMs(2, true));
        assertEquals(OptionalLong.empty(), NodeStatusReporter.retryDelayMs(3, true));
        assertEquals(OptionalLong.of(800L), NodeStatusReporter.retryDelayMs(3, false));
        assertEquals(OptionalLong.of(2_000L), NodeStatusReporter.retryDelayMs(5, false));
        assertEquals(OptionalLong.of(2_000L), NodeStatusReporter.retryDelayMs(1_000, false));
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void relatorioParadoAvisaComOMotivoEAvisaAVolta() throws InterruptedException {
        List<LogRecord> records = new CopyOnWriteArrayList<>();
        Logger logger = Logger.getLogger(StatusReportStallLog.class.getName());
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        CatalogViewFake catalog = new CatalogViewFake();
        ScriptedLeaderRpc rpc = new ScriptedLeaderRpc(null, ScriptedLeaderRpc.merging(catalog));
        NodeStatusReporter reporter = reporterWithFakeCatalog(catalog, Duration.ofMillis(20));
        reporter.leaderReporting(rpc);
        logger.addHandler(capture);
        try {
            reporter.start();
            awaitTrue("o relatório parado é avisado", () -> !records.isEmpty());
            assertEquals(Level.WARNING, records.getFirst().getLevel());
            assertTrue(records.getFirst().getMessage().startsWith("NGRRD_STATUS_REPORT_STALLED nodeId=storage-real "),
                    records.getFirst().getMessage());
            assertTrue(records.getFirst().getMessage().contains("sem líder conhecido"),
                    records.getFirst().getMessage());
            rpc.leader = NodeId.of("storage-real");
            awaitTrue("a volta é avisada", () -> records.size() >= 2);
            assertEquals(Level.INFO, records.get(1).getLevel());
            assertTrue(records.get(1).getMessage().startsWith("NGRRD_STATUS_REPORT_RESUMED nodeId=storage-real "),
                    records.get(1).getMessage());
        } finally {
            logger.removeHandler(capture);
            reporter.close();
        }
    }

    /** Líder de roteiro: quem ele é e como responde ao relatório mudam durante o teste. */
    private static final class ScriptedLeaderRpc implements ClusterRpc {
        /** Um líder 8.15 não conhece o comando e não responde. */
        static final Function<NodeStatusReport, AdminNodeStatusResponse> SILENT = report -> {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "sem resposta (simulado)");
        };

        final AtomicInteger leaderLookups = new AtomicInteger();
        final List<NodeId> targets = new CopyOnWriteArrayList<>();
        final List<NodeStatusReport> reports = new CopyOnWriteArrayList<>();
        volatile NodeId leader;
        volatile Function<NodeStatusReport, AdminNodeStatusResponse> handler;

        ScriptedLeaderRpc(String leader, Function<NodeStatusReport, AdminNodeStatusResponse> handler) {
            this.leader = leader != null ? NodeId.of(leader) : null;
            this.handler = handler;
        }

        /** A mescla do líder 8.16, sobre o catálogo dele. */
        static Function<NodeStatusReport, AdminNodeStatusResponse> merging(CatalogViewFake catalog) {
            return report -> new AdminNodeStatusResponse(SeriesStatus.OK, "storage-leader",
                    catalog.nodeStatuses.compute(report.nodeId(),
                            (id, current) -> report.mergeInto(Optional.ofNullable(current))), null);
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            assertEquals(Commands.NODE_STATUS_REPORT, command);
            targets.add(target);
            reports.add((NodeStatusReport) body);
            return responseType.cast(handler.apply((NodeStatusReport) body));
        }

        @Override
        public NodeId localId() {
            return NodeId.of("storage-real");
        }

        @Override
        public Optional<NodeId> leaderId() {
            leaderLookups.incrementAndGet();
            return Optional.ofNullable(leader);
        }
    }

    /** {@link ClusterRpc} fake do líder: recusa as primeiras {@code refusals} chamadas e aceita as seguintes. */
    private static final class LeaderRpcFake implements ClusterRpc {
        final String leader;
        final AtomicInteger refusalsRemaining;
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger accepted = new AtomicInteger();
        final List<NodeStatusReport> reports = new CopyOnWriteArrayList<>();

        LeaderRpcFake(String leader, int refusals) {
            this.leader = leader;
            this.refusalsRemaining = new AtomicInteger(refusals);
        }

        @Override
        @SuppressWarnings("unchecked")
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            assertEquals(Commands.NODE_STATUS_REPORT, command);
            calls.incrementAndGet();
            reports.add((NodeStatusReport) body);
            if (refusalsRemaining.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                return (R) new AdminNodeStatusResponse(SeriesStatus.ERROR, leader, null,
                        "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
            }
            accepted.incrementAndGet();
            return (R) new AdminNodeStatusResponse(SeriesStatus.OK, leader, null, null);
        }

        @Override
        public NodeId localId() {
            return NodeId.of("storage-real");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.of(NodeId.of(leader));
        }
    }

    private NodeStatusReporter reporterWithFakeCatalog(CatalogView catalog, Duration interval) {
        return reporterWithFakeCatalog(catalog, interval, null);
    }

    private NodeStatusReporter reporterWithFakeCatalog(CatalogView catalog, Duration interval,
            NgrrdClusterMetricsListener listener) {
        StorageRequestHandler.StorageHandlerMetrics handlerMetrics = new StorageRequestHandler.StorageHandlerMetrics(
                0L, 0L, 0L, 0L, 0L, 0L, Map.of(), LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, LatencySnapshot.EMPTY);
        return new NodeStatusReporter(catalog, volume, registry, "storage-real", 1_000_000L, interval,
                Clock.systemUTC(), () -> handlerMetrics, () -> true, listener);
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000L;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20L);
        }
        if (!condition.getAsBoolean()) {
            fail("Condição não satisfeita a tempo: " + description);
        }
    }

    /** {@link CatalogView} fake: controla a leitura FORTE do estado do próprio nó e grava o que é publicado. */
    private static final class CatalogViewFake implements CatalogView {
        final Map<String, StorageNodeStatus> nodeStatuses = new ConcurrentHashMap<>();
        final List<StorageNodeStatus> published = new CopyOnWriteArrayList<>();
        volatile boolean nodeStatusStrongThrows;
        /** MÉDIO-B: falha as N primeiras chamadas de {@link #nodeStatusStrong}, depois passa a funcionar. */
        final AtomicInteger nodeStatusStrongFailuresRemaining = new AtomicInteger(0);
        /** MÉDIO-B: {@link #putNodeStatus} bloqueia até este latch contar — simula um put preso sem líder. */
        volatile CountDownLatch putBlocksUntil;
        final AtomicInteger strongReads = new AtomicInteger();
        /** Nós que a réplica local ainda não mostra. */
        final Set<String> hiddenFromReplica = ConcurrentHashMap.newKeySet();
        /** Status atrasados na réplica local. */
        final Map<String, StorageNodeStatus> staleInReplica = new ConcurrentHashMap<>();
        /** Roda uma vez, logo depois da leitura forte do nó que relata. */
        volatile Runnable afterStrongReadOfReportingNode;

        @Override
        public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return Optional.empty();
        }

        @Override
        public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) {
            if (nodeStatusStrongThrows) {
                throw new IllegalStateException("sem líder eleito (simulado)");
            }
            if (nodeStatusStrongFailuresRemaining.get() > 0) {
                nodeStatusStrongFailuresRemaining.decrementAndGet();
                throw new IllegalStateException("leitura forte falhou (simulado, transitório)");
            }
            strongReads.incrementAndGet();
            Optional<StorageNodeStatus> status = Optional.ofNullable(nodeStatuses.get(nodeId));
            Runnable hook = afterStrongReadOfReportingNode;
            if (hook != null && nodeId.equals("storage-real")) {
                afterStrongReadOfReportingNode = null;
                hook.run();
            }
            return status;
        }

        @Override
        public Collection<StorageNodeStatus> nodesLocal() {
            return nodeStatuses.values().stream()
                    .filter(status -> !hiddenFromReplica.contains(status.nodeId()))
                    .map(status -> staleInReplica.getOrDefault(status.nodeId(), status))
                    .toList();
        }

        @Override
        public Map<String, SeriesPlacement> placementsLocal() {
            return Map.of();
        }

        @Override
        public void putPlacement(String seriesKey, SeriesPlacement placement) {
            throw new UnsupportedOperationException("não usado por NodeStatusReporter");
        }

        @Override
        public void putNodeStatus(StorageNodeStatus status) {
            CountDownLatch latch = putBlocksUntil;
            if (latch != null) {
                try {
                    latch.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            nodeStatuses.put(status.nodeId(), status);
            published.add(status);
        }
    }

    /** {@link Clock} determinístico, mesmo padrão dos demais testes do módulo. */
    private static final class MutableClock extends Clock {
        private final Instant instant;

        MutableClock(Instant instant) {
            this.instant = instant;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException("não usado neste teste");
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }
}
