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

import dev.nishisan.utils.oss.blob.VolumeWriteMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Parâmetros de coordenação do {@link StorageNodeConfig} repassados ao NGrid: a janela de
 * boot-discovery e o handback orquestrado de liderança. Os defaults são os que fecham os furos
 * observados nos testes de cluster (autoeleição de um nó que volta atrasado; handoff de afinidade
 * sob carga descartando a cauda do incumbente), então precisam ficar cravados aqui.
 */
class StorageNodeConfigTest {

    private static StorageNodeConfig.Builder minimal(Path base) {
        return StorageNodeConfig.builder()
                .nodeId("storage-0")
                .port(0)
                .dataDir(base.resolve("data"))
                .volumeDir(base.resolve("volume"));
    }

    @Test
    void migrationBudgetIsPositiveAndConfigurable(@TempDir Path base) {
        assertEquals(16L * 1024 * 1024, minimal(base).build().migrationBytesPerSecond());
        assertEquals(12345, minimal(base).migrationBytesPerSecond(12345).build().migrationBytesPerSecond());
        assertThrows(IllegalArgumentException.class, () -> minimal(base).migrationBytesPerSecond(0).build());
        assertThrows(IllegalArgumentException.class, () -> minimal(base).migrationBytesPerSecond(-1).build());
    }

    @Test
    void placementInspectTimeoutTemDefaultDeDoisSegundosEExigeValorPositivo(@TempDir Path base) {
        assertEquals(Duration.ofSeconds(2), minimal(base).build().placementInspectTimeout());
        assertEquals(StorageNodeConfig.DEFAULT_PLACEMENT_INSPECT_TIMEOUT, minimal(base).build().placementInspectTimeout());
        assertEquals(Duration.ofMillis(750),
                minimal(base).placementInspectTimeout(Duration.ofMillis(750)).build().placementInspectTimeout());
        assertThrows(IllegalArgumentException.class,
                () -> minimal(base).placementInspectTimeout(Duration.ZERO).build());
        assertThrows(IllegalArgumentException.class,
                () -> minimal(base).placementInspectTimeout(Duration.ofMillis(-1)).build());
        assertThrows(NullPointerException.class, () -> minimal(base).placementInspectTimeout(null).build());
    }

    @Test
    void volumeWriteModeTemDefaultMmapENaoAceitaNulo(@TempDir Path base) {
        assertEquals(VolumeWriteMode.MMAP, minimal(base).build().volumeWriteMode());
        assertEquals(VolumeWriteMode.PWRITE,
                minimal(base).volumeWriteMode(VolumeWriteMode.PWRITE).build().volumeWriteMode());
        assertThrows(NullPointerException.class, () -> minimal(base).volumeWriteMode(null).build());
    }

    @Test
    void handleIdleTtlStepFactorTemDefaultDoisAceitaZeroERejeitaNegativo(@TempDir Path base) {
        assertEquals(2, minimal(base).build().handleIdleTtlStepFactor());
        assertEquals(StorageNodeConfig.DEFAULT_HANDLE_IDLE_TTL_STEP_FACTOR,
                minimal(base).build().handleIdleTtlStepFactor());
        assertEquals(0, minimal(base).handleIdleTtlStepFactor(0).build().handleIdleTtlStepFactor());
        assertEquals(7, minimal(base).handleIdleTtlStepFactor(7).build().handleIdleTtlStepFactor());
        assertThrows(IllegalArgumentException.class, () -> minimal(base).handleIdleTtlStepFactor(-1).build());
    }

    @Test
    void avisoDeSubidaQuandoPlacementInspectTimeoutNaoFicaAbaixoDoRequestTimeout() {
        assertTrue(NgrrdStorageNode.placementInspectTimeoutWarning(Duration.ofSeconds(2), Duration.ofSeconds(20))
                .isEmpty());
        String equal = NgrrdStorageNode.placementInspectTimeoutWarning(Duration.ofSeconds(20), Duration.ofSeconds(20))
                .orElseThrow();
        assertTrue(equal.contains("ngrrd.placement.inspectTimeout=PT20S"), equal);
        assertTrue(NgrrdStorageNode.placementInspectTimeoutWarning(Duration.ofSeconds(30), Duration.ofSeconds(20))
                .isPresent());
    }

    @Test
    void defaultsDeCoordenacaoSaoJanelaDeTresSegundosEHandbackLigado(@TempDir Path base) {
        StorageNodeConfig config = minimal(base).build();

        assertEquals(Duration.ofSeconds(3), config.bootDiscoveryWindow());
        assertTrue(config.affinityHandbackMode(), "handback orquestrado deve vir ligado por default");
    }

    @Test
    void janelaDeBootEHandbackSaoConfiguraveis(@TempDir Path base) {
        StorageNodeConfig config = minimal(base)
                .bootDiscoveryWindow(Duration.ofMillis(500))
                .affinityHandbackMode(false)
                .build();

        assertEquals(Duration.ofMillis(500), config.bootDiscoveryWindow());
        assertFalse(config.affinityHandbackMode());
    }

    @Test
    void janelaDeBootZeroEAceitaENegativaERejeitada(@TempDir Path base) {
        assertEquals(Duration.ZERO, minimal(base).bootDiscoveryWindow(Duration.ZERO).build().bootDiscoveryWindow());
        assertThrows(IllegalArgumentException.class,
                () -> minimal(base).bootDiscoveryWindow(Duration.ofMillis(-1)).build());
    }

    @Test
    void prazoDaDevolucaoTemPadraoDeCentoEVinteSegundosEEConfiguravel(@TempDir Path base) {
        assertEquals(Duration.ofSeconds(120), minimal(base).build().handbackTimeout());
        assertEquals(StorageNodeConfig.DEFAULT_HANDBACK_TIMEOUT, minimal(base).build().handbackTimeout());
        assertEquals(Duration.ofSeconds(300),
                minimal(base).handbackTimeout(Duration.ofSeconds(300)).build().handbackTimeout());
        assertThrows(NullPointerException.class, () -> minimal(base).handbackTimeout(null).build());
    }

    @Test
    void prazoDaDevolucaoAteTrintaSegundosERecusadoCitandoAChaveEOValor(@TempDir Path base) {
        for (Duration invalid : new Duration[] {Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ZERO,
                Duration.ofSeconds(-1)}) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> minimal(base).handbackTimeout(invalid).build(), "valor " + invalid);
            assertTrue(error.getMessage().contains("ngrrd.handback.timeout"), error.getMessage());
            assertTrue(error.getMessage().endsWith(": " + invalid), error.getMessage());
        }
        assertEquals(Duration.ofMillis(30_001),
                minimal(base).handbackTimeout(Duration.ofMillis(30_001)).build().handbackTimeout());
    }

    @Test
    void prazoDaDevolucaoAcimaDoPadraoTemDeSerMenorQueODaMigracao(@TempDir Path base) {
        for (Duration invalid : new Duration[] {Duration.ofMinutes(10), Duration.ofMinutes(11)}) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> minimal(base).handbackTimeout(invalid).build(), "valor " + invalid);
            assertTrue(error.getMessage().contains("ngrrd.handback.timeout"), error.getMessage());
            assertTrue(error.getMessage().contains("ngrrd.rebalance.migrationTimeout (PT10M)"), error.getMessage());
            assertTrue(error.getMessage().endsWith(": " + invalid), error.getMessage());
        }
        assertEquals(Duration.ofSeconds(599),
                minimal(base).handbackTimeout(Duration.ofSeconds(599)).build().handbackTimeout());
        assertEquals(Duration.ofMinutes(11), minimal(base).handbackTimeout(Duration.ofMinutes(11))
                .migrationTimeout(Duration.ofMinutes(20)).build().handbackTimeout());
    }

    @Test
    void prazoDaDevolucaoAcimaDeUmaHoraERecusadoCitandoAChaveEOValor(@TempDir Path base) {
        assertEquals(Duration.ofHours(1), minimal(base).migrationTimeout(Duration.ofHours(2))
                .handbackTimeout(Duration.ofHours(1)).build().handbackTimeout());

        // O último valor não cabe em milissegundos: sem o teto, o prazo nunca seria avaliado.
        for (Duration invalid : new Duration[] {Duration.ofSeconds(3601), Duration.ofSeconds(Long.MAX_VALUE - 1)}) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> minimal(base).migrationTimeout(Duration.ofSeconds(Long.MAX_VALUE))
                            .handbackTimeout(invalid).build(), "valor " + invalid);
            assertTrue(error.getMessage().contains("ngrrd.handback.timeout"), error.getMessage());
            assertTrue(error.getMessage().contains("PT1H"), error.getMessage());
            assertTrue(error.getMessage().endsWith(": " + invalid), error.getMessage());
        }
    }

    @Test
    void migracaoComPrazoCurtoContinuaSubindoSemAChaveDaDevolucao(@TempDir Path base) {
        StorageNodeConfig withoutKey = minimal(base).migrationTimeout(Duration.ofSeconds(60)).build();
        assertEquals(Duration.ofSeconds(60), withoutKey.migrationTimeout());
        assertEquals(Duration.ofSeconds(120), withoutKey.handbackTimeout());

        // O limite superior é só de quem sobe o prazo: abaixo ou igual ao padrão, a migração curta não o recusa.
        assertEquals(Duration.ofSeconds(90), minimal(base).migrationTimeout(Duration.ofSeconds(60))
                .handbackTimeout(Duration.ofSeconds(90)).build().handbackTimeout());
        assertThrows(IllegalArgumentException.class, () -> minimal(base).migrationTimeout(Duration.ofSeconds(60))
                .handbackTimeout(Duration.ofSeconds(121)).build());
    }

    @Test
    void seriesObjectPrefixDefaultVemDoOssNaoDeUmLiteral(@TempDir Path base) {
        // MÉDIO-6 do Refuter: o default não pode ser um literal duplicado aqui — precisa vir do próprio
        // ObjectNaming do oss (que hoje resolve para "series").
        StorageNodeConfig config = minimal(base).build();

        assertEquals(new dev.nishisan.utils.oss.definition.ObjectNaming(null, null, null).seriesPrefixOrDefault(),
                config.seriesObjectPrefix());
    }

    @Test
    void seriesObjectPrefixConfiguravelERejeitaVazio(@TempDir Path base) {
        StorageNodeConfig config = minimal(base).seriesObjectPrefix("legacy-series").build();
        assertEquals("legacy-series", config.seriesObjectPrefix());

        assertThrows(IllegalArgumentException.class, () -> minimal(base).seriesObjectPrefix("").build());
        assertThrows(NullPointerException.class, () -> minimal(base).seriesObjectPrefix(null).build());
    }

    @Test
    void seriesObjectPrefixNormalizaBarrasIniciaisEFinais(@TempDir Path base) {
        // BAIXO-D do Refuter: "series/" e "/series/" e "series" são o mesmo prefixo — normalizado já na
        // validação do record, para casar com SeriesObjectKeys/StorageRequestHandler sem surpresas.
        assertEquals("series", minimal(base).seriesObjectPrefix("series/").build().seriesObjectPrefix());
        assertEquals("series", minimal(base).seriesObjectPrefix("/series/").build().seriesObjectPrefix());
        assertEquals("series", minimal(base).seriesObjectPrefix("series").build().seriesObjectPrefix());

        // Só barras (nada sobra após normalizar) continua sendo rejeitado como vazio.
        assertThrows(IllegalArgumentException.class, () -> minimal(base).seriesObjectPrefix("///").build());
    }

    @Test
    void checkpointLocalTemDefaultDesligadoENaoAceitaNulo(@TempDir Path base) {
        assertEquals(LocalCheckpointSettings.disabled(), minimal(base).build().localCheckpoint());
        LocalCheckpointSettings enabled = new LocalCheckpointSettings(true, Duration.ofSeconds(30), 4);
        assertEquals(enabled, minimal(base).localCheckpoint(enabled).build().localCheckpoint());
        assertThrows(NullPointerException.class, () -> minimal(base).localCheckpoint(null).build());
    }

    @Test
    void localCheckpointSettingsValidaIntervaloEMaxInFlight() {
        int processors = Runtime.getRuntime().availableProcessors();
        assertEquals(Math.min(8, Math.max(2, processors)), LocalCheckpointSettings.defaultMaxInFlight());
        assertFalse(LocalCheckpointSettings.disabled().enabled());
        assertEquals(Duration.ofSeconds(300), LocalCheckpointSettings.disabled().interval());
        assertThrows(IllegalArgumentException.class, () -> new LocalCheckpointSettings(true, Duration.ZERO, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new LocalCheckpointSettings(true, Duration.ofSeconds(-1), 1));
        assertThrows(IllegalArgumentException.class,
                () -> new LocalCheckpointSettings(true, Duration.ofSeconds(1), 0));
        assertThrows(NullPointerException.class, () -> new LocalCheckpointSettings(true, null, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new LocalCheckpointSettings(true, Duration.ofSeconds(1), 1, -1, 0.8));
        assertEquals(0, new LocalCheckpointSettings(true, Duration.ofSeconds(1), 1).threads());
        assertEquals(3, new LocalCheckpointSettings(false, Duration.ofSeconds(1), 1, 3, 0.8).threads());
        assertEquals(0.8, new LocalCheckpointSettings(true, Duration.ofSeconds(1), 1).spreadFraction());
        assertEquals(1.0, new LocalCheckpointSettings(true, Duration.ofSeconds(1), 1, 0, 1.0).spreadFraction());
        for (double invalid : new double[] {0.0, -0.1, 1.0001, Double.NaN, Double.POSITIVE_INFINITY}) {
            assertThrows(IllegalArgumentException.class,
                    () -> new LocalCheckpointSettings(true, Duration.ofSeconds(1), 1, 0, invalid),
                    "spreadFraction " + invalid);
        }
    }

    @Test
    void construtorDeCompatibilidadeDa8130DeixaOCheckpointLocalDesligado(@TempDir Path base) {
        StorageNodeConfig c = minimal(base).localCheckpoint(new LocalCheckpointSettings(true, Duration.ofSeconds(9), 1))
                .build();
        StorageNodeConfig legacy = new StorageNodeConfig(c.nodeId(), c.host(), c.port(), c.seed(), c.peers(),
                c.dataDir(), c.priority(), c.volumeDir(), c.volumeName(), c.shardCount(), c.segmentBytes(),
                c.initialShardCapacityBytes(), c.capacityBytes(), c.statusReportInterval(), c.nodeStatusStaleAfter(),
                c.handleIdleTtl(), c.maxOpenHandles(), c.requestTimeout(), c.defaultDurability(),
                c.defaultOnGeometryChange(), c.metricsListener(), c.bootDiscoveryWindow(), c.affinityHandbackMode(),
                c.placementGraceAfterLeadership(), c.rebalanceEnabled(), c.rebalanceInterval(), c.rebalanceMinDelta(),
                c.rebalanceTolerance(), c.maxConcurrentMigrations(), c.maxMovesPerCycle(), c.migrationTimeout(),
                c.migrationChunkBytes(), c.maxSeriesBytes(), c.migrationStatusPollInterval(), c.reconcileInterval(),
                c.orphanGrace(), c.seriesObjectPrefix(), c.distributionMode(), c.weight(), c.migrationBytesPerSecond(),
                c.maxDestinationCatalogLag(), c.quotaMaxSeries(), c.quotaMaxBytes(), c.placementRules(),
                c.placementInspectTimeout(), c.volumeWriteMode());

        assertEquals(LocalCheckpointSettings.disabled(), legacy.localCheckpoint());
        assertEquals(Duration.ofSeconds(120), legacy.handbackTimeout());
        assertEquals(c.volumeWriteMode(), legacy.volumeWriteMode());
        assertEquals(c.nodeId(), legacy.nodeId());
    }

    @Test
    void construtorDeCompatibilidadeDa8150DeixaADefinicaoPersistidaNoPadrao(@TempDir Path base) {
        StorageNodeConfig c = minimal(base).definitions(DefinitionSettings.disabled())
                .handbackTimeout(Duration.ofSeconds(300)).build();
        StorageNodeConfig legacy = new StorageNodeConfig(c.nodeId(), c.host(), c.port(), c.seed(), c.peers(),
                c.dataDir(), c.priority(), c.volumeDir(), c.volumeName(), c.shardCount(), c.segmentBytes(),
                c.initialShardCapacityBytes(), c.capacityBytes(), c.statusReportInterval(), c.nodeStatusStaleAfter(),
                c.handleIdleTtl(), c.maxOpenHandles(), c.requestTimeout(), c.defaultDurability(),
                c.defaultOnGeometryChange(), c.metricsListener(), c.bootDiscoveryWindow(), c.affinityHandbackMode(),
                c.placementGraceAfterLeadership(), c.rebalanceEnabled(), c.rebalanceInterval(), c.rebalanceMinDelta(),
                c.rebalanceTolerance(), c.maxConcurrentMigrations(), c.maxMovesPerCycle(), c.migrationTimeout(),
                c.migrationChunkBytes(), c.maxSeriesBytes(), c.migrationStatusPollInterval(), c.reconcileInterval(),
                c.orphanGrace(), c.seriesObjectPrefix(), c.distributionMode(), c.weight(), c.migrationBytesPerSecond(),
                c.maxDestinationCatalogLag(), c.quotaMaxSeries(), c.quotaMaxBytes(), c.placementRules(),
                c.placementInspectTimeout(), c.volumeWriteMode(), c.localCheckpoint(), c.handleIdleTtlStepFactor());

        assertEquals(DefinitionSettings.defaults(), legacy.definitions());
        assertEquals(WriterFencing.UnfencedWrites.REJECT, legacy.unfencedWrites());
        assertEquals(Duration.ofSeconds(120), legacy.handbackTimeout());
        assertEquals(DefinitionSettings.defaults(), minimal(base).build().definitions());
        assertEquals(c.handleIdleTtlStepFactor(), legacy.handleIdleTtlStepFactor());
    }
}
