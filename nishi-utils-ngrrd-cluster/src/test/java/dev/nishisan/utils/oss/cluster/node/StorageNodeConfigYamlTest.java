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

import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.blob.VolumeWriteMode;
import dev.nishisan.utils.oss.cluster.placement.PlacementRule;
import dev.nishisan.utils.oss.cluster.placement.PlacementRules;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Cobre {@link StorageNodeConfig#fromYaml(String, Function)} (seção 3 da spec do M4). */
class StorageNodeConfigYamlTest {

    private static final Function<String, String> NO_ENV = name -> null;

    @Test
    void yamlCompletoPreencheTodosOsCampos() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  priority: 200
                  dataDir: /var/ngrrd/storage-0/data
                  seed: 127.0.0.1:9000
                  peers:
                    - 127.0.0.1:9101
                    - 127.0.0.1:9102
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                    shardCount: 32
                    segmentBytes: 134217728
                    initialShardCapacityBytes: 134217728
                    capacityBytes: 1073741824
                  statusReportInterval: 5s
                  nodeStatusStaleAfter: 25s
                  handleIdleTtl: 20m
                  maxOpenHandles: 5000
                  requestTimeout: 15s
                  defaultDurability: OS_CACHE
                  defaultOnGeometryChange: RECREATE
                  rebalance:
                    enabled: false
                    interval: 90s
                    minDelta: 25
                    tolerance: 0.20
                    maxConcurrentMigrations: 4
                    maxMovesPerCycle: 100
                    migrationTimeout: 5m
                    chunkBytes: 131072
                    maxBytesPerSecond: 8388608
                    maxSeriesBytes: 33554432
                    maxDestinationCatalogLag: 250
                  reconcile:
                    interval: 15m
                    orphanGrace: 10m
                """;

        StorageNodeConfig config = StorageNodeConfig.fromYaml(yaml, NO_ENV);

        assertEquals("storage-0", config.nodeId());
        assertEquals("127.0.0.1", config.host());
        assertEquals(9100, config.port());
        assertEquals(200, config.priority());
        assertEquals(Path.of("/var/ngrrd/storage-0/data"), config.dataDir());
        assertEquals("127.0.0.1:9000", config.seed());
        assertEquals(List.of("127.0.0.1:9101", "127.0.0.1:9102"), config.peers());
        assertEquals(Path.of("/var/ngrrd/storage-0/volume"), config.volumeDir());
        assertEquals("ngrrd", config.volumeName());
        assertEquals(32, config.shardCount());
        assertEquals(134_217_728L, config.segmentBytes());
        assertEquals(134_217_728L, config.initialShardCapacityBytes());
        assertEquals(1_073_741_824L, config.capacityBytes());
        assertEquals(Duration.ofSeconds(5), config.statusReportInterval());
        assertEquals(Duration.ofSeconds(25), config.nodeStatusStaleAfter());
        assertEquals(Duration.ofMinutes(20), config.handleIdleTtl());
        assertEquals(5000, config.maxOpenHandles());
        assertEquals(Duration.ofSeconds(15), config.requestTimeout());
        assertEquals(Durability.OS_CACHE, config.defaultDurability());
        assertEquals(OnGeometryChange.RECREATE, config.defaultOnGeometryChange());
        assertEquals(false, config.rebalanceEnabled());
        assertEquals(Duration.ofSeconds(90), config.rebalanceInterval());
        assertEquals(25L, config.rebalanceMinDelta());
        assertEquals(0.20, config.rebalanceTolerance());
        assertEquals(4, config.maxConcurrentMigrations());
        assertEquals(100, config.maxMovesPerCycle());
        assertEquals(Duration.ofMinutes(5), config.migrationTimeout());
        assertEquals(131_072L, config.migrationChunkBytes());
        assertEquals(8_388_608L, config.migrationBytesPerSecond());
        assertEquals(33_554_432L, config.maxSeriesBytes());
        assertEquals(250L, config.maxDestinationCatalogLag());
        assertEquals(Duration.ofMinutes(15), config.reconcileInterval());
        assertEquals(Duration.ofMinutes(10), config.orphanGrace());
    }

    @Test
    void seriesObjectPrefixCustomizadoNoYamlEAplicado() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                  seriesObjectPrefix: legacy-series
                """;

        StorageNodeConfig config = StorageNodeConfig.fromYaml(yaml, NO_ENV);

        assertEquals("legacy-series", config.seriesObjectPrefix());
    }

    @Test
    void yamlMinimoUsaOsDefaultsDoBuilder() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                """;

        StorageNodeConfig config = StorageNodeConfig.fromYaml(yaml, NO_ENV);
        StorageNodeConfig defaults = StorageNodeConfig.builder()
                .nodeId("storage-0")
                .port(9100)
                .dataDir(Path.of("/var/ngrrd/storage-0/data"))
                .volumeDir(Path.of("/var/ngrrd/storage-0/volume"))
                .build();

        assertEquals(defaults.handleIdleTtl(), config.handleIdleTtl());
        assertEquals(defaults.rebalanceEnabled(), config.rebalanceEnabled());
        assertEquals(defaults.reconcileInterval(), config.reconcileInterval());
        assertEquals(defaults.orphanGrace(), config.orphanGrace());
        assertEquals(1_000L, config.maxDestinationCatalogLag());
        assertEquals(List.of(), config.peers());
    }

    @Test
    void variaveisDeAmbienteComDefaultSaoInterpoladas() {
        String yaml = """
                node:
                  id: ${NODE_ID:storage-fallback}
                  host: 127.0.0.1
                  port: ${NODE_PORT:9200}
                  dataDir: /var/ngrrd/${NODE_ID:storage-fallback}/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/${NODE_ID:storage-fallback}/volume
                    name: ngrrd
                  reconcile:
                    interval: ${RECONCILE_INTERVAL:10m}
                """;

        // Sem a variável definida: usa o default embutido no placeholder.
        StorageNodeConfig withoutEnv = StorageNodeConfig.fromYaml(yaml, NO_ENV);
        assertEquals("storage-fallback", withoutEnv.nodeId());
        assertEquals(9200, withoutEnv.port());
        assertEquals(Path.of("/var/ngrrd/storage-fallback/data"), withoutEnv.dataDir());
        assertEquals(Duration.ofMinutes(10), withoutEnv.reconcileInterval());

        // Com a variável definida: o valor do ambiente prevalece sobre o default.
        Map<String, String> env = Map.of("NODE_ID", "storage-9", "NODE_PORT", "9333",
                "RECONCILE_INTERVAL", "20m");
        StorageNodeConfig withEnv = StorageNodeConfig.fromYaml(yaml, env::get);
        assertEquals("storage-9", withEnv.nodeId());
        assertEquals(9333, withEnv.port());
        assertEquals(Path.of("/var/ngrrd/storage-9/data"), withEnv.dataDir());
        assertEquals(Duration.ofMinutes(20), withEnv.reconcileInterval());
    }

    @Test
    void secaoNodeAusenteFalhaComMensagemClara() {
        String yaml = """
                ngrrd:
                  volume:
                    dir: /var/ngrrd/x/volume
                    name: ngrrd
                """;

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(yaml, NO_ENV));
        assertTrue(e.getMessage().contains("node"), "mensagem deveria indicar a seção ausente: " + e.getMessage());
    }

    @Test
    void volumeDirAusenteFalhaComMensagemClara() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    name: ngrrd
                """;

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(yaml, NO_ENV));
        assertTrue(e.getMessage().contains("volume.dir"), "mensagem: " + e.getMessage());
    }

    @Test
    void maxDestinationCatalogLagMenosUmDesligaEAbaixoDissoFalha() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                  rebalance:
                    maxDestinationCatalogLag: %d
                """;

        assertEquals(-1L, StorageNodeConfig.fromYaml(yaml.formatted(-1), NO_ENV).maxDestinationCatalogLag());
        assertEquals(0L, StorageNodeConfig.fromYaml(yaml.formatted(0), NO_ENV).maxDestinationCatalogLag());
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(yaml.formatted(-2), NO_ENV));
        assertTrue(e.getMessage().contains("maxDestinationCatalogLag"), "mensagem: " + e.getMessage());
    }

    @Test
    void cotaERegrasDePlacementSaoLidasDoYaml() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                  quota:
                    maxSeries: 200000
                    maxBytes: 68719476736
                  placement:
                    rules:
                      - name: tems-core
                        definition: ifaceStats
                        keyPrefix: "br-sp/"
                        pin: [storage-1, storage-2]
                      - name: no-lab-on-3
                        keyPrefix: "lab/"
                        exclude: [storage-3]
                """;

        StorageNodeConfig config = StorageNodeConfig.fromYaml(yaml, NO_ENV);

        assertEquals(200_000L, config.quotaMaxSeries());
        assertEquals(68_719_476_736L, config.quotaMaxBytes());
        assertEquals(PlacementRules.of(List.of(
                new PlacementRule("tems-core", "ifaceStats", "br-sp/", Set.of("storage-1", "storage-2"), null),
                new PlacementRule("no-lab-on-3", null, "lab/", null, Set.of("storage-3")))),
                config.placementRules());
        assertNotNull(config.placementRules().fingerprint());
    }

    @Test
    void placementInspectTimeoutELidoDoYamlEValidado() {
        String base = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                """;

        assertEquals(Duration.ofMillis(1500), StorageNodeConfig.fromYaml(
                base + "  placement:\n    inspectTimeout: 1500ms\n", NO_ENV).placementInspectTimeout());
        assertEquals(StorageNodeConfig.DEFAULT_PLACEMENT_INSPECT_TIMEOUT,
                StorageNodeConfig.fromYaml(base, NO_ENV).placementInspectTimeout());
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> StorageNodeConfig.fromYaml(
                base + "  placement:\n    inspectTimeout: 0s\n", NO_ENV));
        assertTrue(error.getMessage().contains("ngrrd.placement.inspectTimeout"), error.getMessage());
    }

    @Test
    void prazoDaDevolucaoELidoDoYamlComPadraoEVariavelDeAmbiente() {
        String base = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                """;
        String fromEnv = base + "  handback:\n    timeout: ${HANDBACK_TIMEOUT:240s}\n";

        assertEquals(Duration.ofSeconds(300), StorageNodeConfig.fromYaml(
                base + "  handback:\n    timeout: 300s\n", NO_ENV).handbackTimeout());
        assertEquals(Duration.ofSeconds(120), StorageNodeConfig.fromYaml(base, NO_ENV).handbackTimeout());
        assertEquals(Duration.ofSeconds(120),
                StorageNodeConfig.fromYaml(base + "  handback:\n", NO_ENV).handbackTimeout());
        assertEquals(Duration.ofSeconds(240), StorageNodeConfig.fromYaml(fromEnv, NO_ENV).handbackTimeout());
        assertEquals(Duration.ofMinutes(6), StorageNodeConfig.fromYaml(fromEnv,
                Map.of("HANDBACK_TIMEOUT", "6m")::get).handbackTimeout());
    }

    @Test
    void prazoDaDevolucaoInvalidoNoYamlImpedeASubidaCitandoAChaveEOValor() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                  rebalance:
                    migrationTimeout: 5m
                  handback:
                    timeout: %s
                """;

        for (String[] invalid : new String[][] {{"30s", "PT30S"}, {"0s", "PT0S"}, {"PT-5S", "PT-5S"},
                {"5m", "PT5M"}, {"cinco", "cinco"}}) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> StorageNodeConfig.fromYaml(yaml.formatted(invalid[0]), NO_ENV), invalid[0]);
            assertTrue(error.getMessage().contains("ngrrd.handback.timeout"), error.getMessage());
            assertTrue(error.getMessage().contains(invalid[1]), error.getMessage());
        }
        assertEquals(Duration.ofSeconds(299),
                StorageNodeConfig.fromYaml(yaml.formatted("299s"), NO_ENV).handbackTimeout());
    }

    @Test
    void prazoDaDevolucaoAcimaDeUmaHoraNoYamlImpedeASubida() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                  rebalance:
                    migrationTimeout: 2h
                  handback:
                    timeout: %s
                """;

        assertEquals(Duration.ofHours(1), StorageNodeConfig.fromYaml(yaml.formatted("1h"), NO_ENV).handbackTimeout());
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(yaml.formatted("3601s"), NO_ENV));
        assertTrue(error.getMessage().contains("ngrrd.handback.timeout"), error.getMessage());
        assertTrue(error.getMessage().endsWith(": PT1H1S"), error.getMessage());
    }

    @Test
    void volumeWriteModeELidoDoYamlSemDiferenciarCaixaEAusenteEMmap() {
        String base = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                """;

        assertEquals(VolumeWriteMode.MMAP, StorageNodeConfig.fromYaml(base, NO_ENV).volumeWriteMode());
        assertEquals(VolumeWriteMode.PWRITE, StorageNodeConfig.fromYaml(
                base + "    writeMode: pwrite\n", NO_ENV).volumeWriteMode());
        assertEquals(VolumeWriteMode.PWRITE, StorageNodeConfig.fromYaml(
                base + "    writeMode: PWrite\n", NO_ENV).volumeWriteMode());
        assertEquals(VolumeWriteMode.MMAP, StorageNodeConfig.fromYaml(
                base + "    writeMode: mmap\n", NO_ENV).volumeWriteMode());
        assertEquals(VolumeWriteMode.PWRITE, StorageNodeConfig.fromYaml(
                base + "    writeMode: ${WRITE_MODE:pwrite}\n", NO_ENV).volumeWriteMode());
    }

    @Test
    void volumeWriteModeInvalidoFalhaNoBootComMensagemClara() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                    writeMode: directio
                """;

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(yaml, NO_ENV));
        assertTrue(error.getMessage().contains("ngrrd.volume.writeMode"), error.getMessage());
        assertTrue(error.getMessage().contains("directio"), error.getMessage());
        assertTrue(error.getMessage().contains("mmap") && error.getMessage().contains("pwrite"), error.getMessage());
    }

    @Test
    void volumeWriteModeStringVaziaFalhaNoBootMasValorNuloDoYamlEOmissao() {
        String base = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                """;

        // string vazia explícita: falha a subida com mensagem clara
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(base + "    writeMode: \"\"\n", NO_ENV));
        assertTrue(error.getMessage().contains("ngrrd.volume.writeMode"), error.getMessage());
        assertTrue(error.getMessage().contains("mmap") && error.getMessage().contains("pwrite"), error.getMessage());

        // "${VAR:}" com a variável ausente expande para "writeMode: " (nulo em YAML), igual a omitir a chave,
        // como em todos os demais campos opcionais: cai no default MMAP
        assertEquals(VolumeWriteMode.MMAP, StorageNodeConfig.fromYaml(
                base + "    writeMode: ${WRITE_MODE_AUSENTE:}\n", NO_ENV).volumeWriteMode());
    }

    @Test
    void semCotaNemRegrasOsDefaultsSaoSemLimiteESemRegras() {
        String yaml = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                  quota: {}
                  placement: {}
                """;

        StorageNodeConfig config = StorageNodeConfig.fromYaml(yaml, NO_ENV);

        assertEquals(0L, config.quotaMaxSeries());
        assertEquals(0L, config.quotaMaxBytes());
        assertEquals(PlacementRules.NONE, config.placementRules());
        assertNull(config.placementRules().fingerprint());
    }

    @Test
    void cotaNegativaERegraMalformadaFalhamNoBootComMensagemClara() {
        String base = """
                node:
                  id: storage-0
                  host: 127.0.0.1
                  port: 9100
                  dataDir: /var/ngrrd/storage-0/data
                ngrrd:
                  volume:
                    dir: /var/ngrrd/storage-0/volume
                    name: ngrrd
                """;

        assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(base + "  quota:\n    maxSeries: -1\n", NO_ENV));
        assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(base + "  quota:\n    maxBytes: -5\n", NO_ENV));

        // Regra sem pin nem exclude.
        String semDestino = base + """
                  placement:
                    rules:
                      - name: broken
                        keyPrefix: "lab/"
                """;
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(semDestino, NO_ENV));
        assertTrue(error.getMessage().startsWith("ngrrd.placement.rules[0]: "), error.getMessage());

        // Segunda regra sem critério algum.
        String semCriterio = base + """
                  placement:
                    rules:
                      - name: ok
                        keyPrefix: "lab/"
                        exclude: [storage-3]
                      - name: broken
                        pin: [storage-1]
                """;
        error = assertThrows(IllegalArgumentException.class, () -> StorageNodeConfig.fromYaml(semCriterio, NO_ENV));
        assertTrue(error.getMessage().startsWith("ngrrd.placement.rules[1]: "), error.getMessage());

        // Nomes duplicados.
        String duplicada = base + """
                  placement:
                    rules:
                      - name: dup
                        keyPrefix: "lab/"
                        exclude: [storage-3]
                      - name: dup
                        keyPrefix: "br-sp/"
                        pin: [storage-1]
                """;
        error = assertThrows(IllegalArgumentException.class, () -> StorageNodeConfig.fromYaml(duplicada, NO_ENV));
        assertTrue(error.getMessage().startsWith("ngrrd.placement.rules: "), error.getMessage());
    }

    @Test
    void yamlInvalidoFalhaComMensagemClara() {
        String yaml = "node: [isso não é um objeto";

        assertThrows(IllegalArgumentException.class, () -> StorageNodeConfig.fromYaml(yaml, NO_ENV));
    }

    @Test
    void checkpointLocalAusenteDoYamlFicaDesligadoComOsPadroes() {
        StorageNodeConfig config = StorageNodeConfig.fromYaml(CHECKPOINT_BASE, NO_ENV);

        assertEquals(LocalCheckpointSettings.disabled(), config.localCheckpoint());
        assertFalse(config.localCheckpoint().enabled());
        assertEquals(Duration.ofSeconds(300), config.localCheckpoint().interval());
        assertEquals(LocalCheckpointSettings.defaultMaxInFlight(), config.localCheckpoint().maxInFlight());
    }

    @Test
    void checkpointLocalLigadoNoYamlLeIntervaloEMaxInFlight() {
        StorageNodeConfig config = StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  checkpoint:
                    enabled: true
                    interval: 2m
                    maxInFlight: 3
                """, NO_ENV);

        assertEquals(new LocalCheckpointSettings(true, Duration.ofMinutes(2), 3), config.localCheckpoint());

        LocalCheckpointSettings onlyEnabled = StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  checkpoint:
                    enabled: ${CHECKPOINT_ENABLED:true}
                """, NO_ENV).localCheckpoint();
        assertTrue(onlyEnabled.enabled());
        assertEquals(LocalCheckpointSettings.DEFAULT_INTERVAL, onlyEnabled.interval());
        assertEquals(LocalCheckpointSettings.defaultMaxInFlight(), onlyEnabled.maxInFlight());
    }

    @Test
    void checkpointLocalComValoresInvalidosFalhaNoBootComOCampoNaMensagem() {
        IllegalArgumentException zeroInterval = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                          checkpoint:
                            enabled: true
                            interval: 0s
                        """, NO_ENV));
        assertTrue(zeroInterval.getMessage().contains("ngrrd.checkpoint.interval"), zeroInterval.getMessage());

        IllegalArgumentException badInterval = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                          checkpoint:
                            interval: cinco minutos
                        """, NO_ENV));
        assertTrue(badInterval.getMessage().contains("ngrrd.checkpoint.interval"), badInterval.getMessage());

        IllegalArgumentException zeroInFlight = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                          checkpoint:
                            enabled: true
                            maxInFlight: 0
                        """, NO_ENV));
        assertTrue(zeroInFlight.getMessage().contains("ngrrd.checkpoint.maxInFlight"), zeroInFlight.getMessage());
    }

    @Test
    void checkpointThreadsTemPadraoZeroELeODoYaml() {
        assertEquals(0, StorageNodeConfig.fromYaml(CHECKPOINT_BASE, NO_ENV).localCheckpoint().threads());
        assertEquals(0, LocalCheckpointSettings.disabled().threads());

        LocalCheckpointSettings withPool = StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  checkpoint:
                    threads: 4
                """, NO_ENV).localCheckpoint();
        assertEquals(4, withPool.threads());
        assertFalse(withPool.enabled(), "o pool de force vale mesmo com o checkpoint local desligado");

        assertEquals(2, StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  checkpoint:
                    enabled: true
                    threads: ${CHECKPOINT_THREADS:2}
                """, NO_ENV).localCheckpoint().threads());
    }

    @Test
    void checkpointThreadsNegativoFalhaNoBootComOCampoNaMensagem() {
        IllegalArgumentException negative = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                          checkpoint:
                            threads: -1
                        """, NO_ENV));
        assertTrue(negative.getMessage().contains("ngrrd.checkpoint.threads"), negative.getMessage());
    }

    @Test
    void checkpointSpreadFractionTemPadraoOitentaELeODoYaml() {
        assertEquals(0.8, StorageNodeConfig.fromYaml(CHECKPOINT_BASE, NO_ENV).localCheckpoint().spreadFraction());

        assertEquals(0.5, StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  checkpoint:
                    spreadFraction: 0.5
                """, NO_ENV).localCheckpoint().spreadFraction());
        assertEquals(1.0, StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  checkpoint:
                    spreadFraction: 1
                """, NO_ENV).localCheckpoint().spreadFraction());
    }

    @Test
    void checkpointSpreadFractionForaDaFaixaFalhaNoBootComOCampoNaMensagem() {
        for (String invalid : new String[] {"0", "-0.2", "1.5"}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> StorageNodeConfig.fromYaml(CHECKPOINT_BASE + "  checkpoint:\n    spreadFraction: " + invalid
                            + "\n", NO_ENV));
            assertTrue(e.getMessage().contains("ngrrd.checkpoint.spreadFraction"), e.getMessage());
        }
    }

    @Test
    void handleIdleTtlStepFactorTemPadraoDoisELeOValorDoYaml() {
        assertEquals(2, StorageNodeConfig.fromYaml(CHECKPOINT_BASE, NO_ENV).handleIdleTtlStepFactor());

        assertEquals(0, StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  handleIdleTtlStepFactor: 0
                """, NO_ENV).handleIdleTtlStepFactor());
        assertEquals(5, StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  handleIdleTtlStepFactor: ${STEP_FACTOR:5}
                """, NO_ENV).handleIdleTtlStepFactor());
    }

    @Test
    void handleIdleTtlStepFactorNegativoFalhaNoBootComOCampoNaMensagem() {
        IllegalArgumentException negative = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                          handleIdleTtlStepFactor: -1
                        """, NO_ENV));
        assertTrue(negative.getMessage().contains("handleIdleTtlStepFactor"), negative.getMessage());
    }

    @Test
    void definicoesPersistidasTemPadraoELeemOYaml() {
        assertEquals(DefinitionSettings.defaults(), StorageNodeConfig.fromYaml(CHECKPOINT_BASE, NO_ENV).definitions());
        StorageNodeConfig config = StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  definitions:
                    persist: false
                    bindingCommitInterval: 50ms
                    maxEntries: 7
                    maxYamlBytes: 1024
                    gcGrace: 2h
                """, NO_ENV);
        assertEquals(new DefinitionSettings(false, Duration.ofMillis(50), 7, 1024, Duration.ofHours(2)),
                config.definitions());
        IllegalArgumentException zero = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                          definitions:
                            maxEntries: 0
                        """, NO_ENV));
        assertTrue(zero.getMessage().contains("ngrrd.definitions.maxEntries"), zero.getMessage());
    }

    @Test
    void unfencedWritesTemPadraoRejectELeOYamlSemDiferenciarCaixa() {
        assertEquals(WriterFencing.UnfencedWrites.REJECT,
                StorageNodeConfig.fromYaml(CHECKPOINT_BASE, NO_ENV).unfencedWrites());
        assertEquals(WriterFencing.UnfencedWrites.ACCEPT, StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                  fencing:
                    unfencedWrites: accept
                """, NO_ENV).unfencedWrites());
        IllegalArgumentException invalid = assertThrows(IllegalArgumentException.class,
                () -> StorageNodeConfig.fromYaml(CHECKPOINT_BASE + """
                          fencing:
                            unfencedWrites: maybe
                        """, NO_ENV));
        assertTrue(invalid.getMessage().contains("ngrrd.fencing.unfencedWrites"), invalid.getMessage());
    }

    private static final String CHECKPOINT_BASE = """
            node:
              id: storage-0
              host: 127.0.0.1
              port: 9100
              dataDir: /var/ngrrd/storage-0/data
            ngrrd:
              volume:
                dir: /var/ngrrd/storage-0/volume
                name: ngrrd
            """;
}
