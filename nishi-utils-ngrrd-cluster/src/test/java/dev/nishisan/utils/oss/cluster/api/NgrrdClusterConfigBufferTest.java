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

package dev.nishisan.utils.oss.cluster.api;

import dev.nishisan.utils.oss.cluster.config.NgrrdYamlSupport;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Cobre o limite do buffer por nó (T10) na configuração: parse, conflito de chaves, padrão e compatibilidade. */
@SuppressWarnings("deprecation")
class NgrrdClusterConfigBufferTest {

    private static final Function<String, String> NO_ENV = name -> null;

    private static NgrrdClusterConfig fromYaml(String clientLines) {
        String yaml = "client:\n  id: c1\n  host: 127.0.0.1\n  seed: 127.0.0.1:9000\n" + clientLines;
        return NgrrdClusterConfig.fromYaml(yaml, NO_ENV);
    }

    private static NgrrdClusterConfig.Builder base() {
        return NgrrdClusterConfig.builder().clientId("c1").host("127.0.0.1").seed("127.0.0.1:9000");
    }

    @Test
    void padraoPreservaOComportamentoAnterior() {
        NgrrdClusterConfig config = base().build();

        assertEquals(new BufferLimit.Samples(100_000L), config.maxBufferedPerNode());
        assertEquals(100_000L, config.maxBufferedSamplesPerNode());
        assertEquals(4, config.reopenParallelism());
        assertEquals(NgrrdClusterConfig.BufferFullPolicy.BLOCK, config.bufferFullPolicy());
        assertEquals(config, fromYaml(""), "o YAML mínimo produz o mesmo padrão do builder, salvo o clientId");
    }

    @Test
    void construtorComAAssinaturaDaOitoQuinzeVirouLimiteEmAmostras() {
        NgrrdClusterConfig legacy = new NgrrdClusterConfig("c1", "127.0.0.1", 0, "127.0.0.1:9000", List.of(), null,
                500, Duration.ofMillis(200), 100_000L, NgrrdClusterConfig.BufferFullPolicy.BLOCK,
                Duration.ofSeconds(20), Duration.ofMinutes(5), Duration.ofMillis(100), Duration.ofSeconds(2),
                Duration.ofSeconds(30), Duration.ofSeconds(30), 2_000, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER);

        assertEquals(base().build(), legacy);
        assertThrows(IllegalArgumentException.class, () -> new NgrrdClusterConfig("c1", "127.0.0.1", 0,
                "127.0.0.1:9000", List.of(), null, 500, Duration.ofMillis(200), 0L,
                NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(20), Duration.ofMinutes(5),
                Duration.ofMillis(100), Duration.ofSeconds(2), Duration.ofSeconds(30), Duration.ofSeconds(30), 2_000,
                null, NgrrdClusterConfig.WriteFailureReporting.BARRIER));
    }

    @Test
    void clientMetricsSnapshotAindaAceitaAAssinaturaDaOitoQuinzeEVeioSemMetricasPorNo() {
        ClientMetricsSnapshot snapshot = new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5,
                LatencySnapshot.EMPTY, 6L, 7L, 8L, Map.of(), 9, 10L, 11);

        assertEquals(11, snapshot.internedDefinitions());
        assertTrue(snapshot.bufferByNode().isEmpty());
    }

    @Test
    void acessorLegadoConverteCadaTipoDeLimite() {
        assertEquals(500L, base().maxBufferedPerNode(new BufferLimit.Samples(500)).build().maxBufferedSamplesPerNode());
        assertEquals(4L, base().maxBufferedPerNode(new BufferLimit.Bytes(256)).build().maxBufferedSamplesPerNode());
        assertEquals(1L, base().maxBufferedPerNode(new BufferLimit.Bytes(10)).build().maxBufferedSamplesPerNode());
        assertEquals(1_000L, base().maxBufferedPerNode(new BufferLimit.Duration(Duration.ofSeconds(60))).build()
                .maxBufferedSamplesPerNode());
    }

    @Test
    void builderLegadoEmAmostrasEquivaleASamplesEValidaMaiorQueZero() {
        assertEquals(new BufferLimit.Samples(42L), base().maxBufferedSamplesPerNode(42L).build().maxBufferedPerNode());
        assertThrows(IllegalArgumentException.class, () -> base().maxBufferedSamplesPerNode(0L));
        assertThrows(IllegalArgumentException.class, () -> new BufferLimit.Bytes(0L));
        assertThrows(IllegalArgumentException.class, () -> new BufferLimit.Duration(Duration.ZERO));
        assertThrows(NullPointerException.class, () -> base().maxBufferedPerNode(null).build());
    }

    @Test
    void yamlInteiroSemUnidadeSignificaAmostras() {
        assertEquals(new BufferLimit.Samples(50_000L),
                fromYaml("  maxBufferedPerNode: 50000\n").maxBufferedPerNode());
    }

    @Test
    void yamlComUnidadeBinariaSignificaBytes() {
        assertEquals(new BufferLimit.Bytes(256L << 20), fromYaml("  maxBufferedPerNode: 256MiB\n").maxBufferedPerNode());
        assertEquals(new BufferLimit.Bytes(1L << 30), fromYaml("  maxBufferedPerNode: 1GiB\n").maxBufferedPerNode());
    }

    @Test
    void yamlComSufixoDeTempoSignificaJanela() {
        assertEquals(new BufferLimit.Duration(Duration.ofSeconds(60)),
                fromYaml("  maxBufferedPerNode: 60s\n").maxBufferedPerNode());
        assertEquals(new BufferLimit.Duration(Duration.ofMinutes(5)),
                fromYaml("  maxBufferedPerNode: 5m\n").maxBufferedPerNode());
    }

    @Test
    void yamlComUnidadeSiELimiteInvalidoSaoRecusados() {
        IllegalArgumentException si = assertThrows(IllegalArgumentException.class,
                () -> fromYaml("  maxBufferedPerNode: 256MB\n"));
        assertTrue(si.getMessage().contains("SI"), si.getMessage());
        assertThrows(IllegalArgumentException.class, () -> fromYaml("  maxBufferedPerNode: 256mib\n"));
        assertThrows(IllegalArgumentException.class, () -> fromYaml("  maxBufferedPerNode: abc\n"));
        assertThrows(IllegalArgumentException.class, () -> fromYaml("  maxBufferedPerNode: 0\n"));
    }

    @Test
    void yamlComSufixoAmbiguoSemBERecusadoComMensagemDeTamanho() {
        for (String ambiguous : List.of("256M", "1G", "256K", "1Mi", "2T")) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> fromYaml("  maxBufferedPerNode: " + ambiguous + "\n"), ambiguous);
            assertTrue(e.getMessage().contains("unidade ambígua") && e.getMessage().contains("KiB/MiB/GiB/TiB"),
                    e.getMessage());
        }
        IllegalArgumentException decimal = assertThrows(IllegalArgumentException.class,
                () -> fromYaml("  maxBufferedPerNode: 1.5GiB\n"));
        assertTrue(decimal.getMessage().contains("tamanho inválido"), decimal.getMessage());
        assertEquals(new BufferLimit.Duration(Duration.ofMinutes(5)), fromYaml("  maxBufferedPerNode: 5m\n").maxBufferedPerNode());
        assertEquals(new BufferLimit.Duration(Duration.ofSeconds(30)), fromYaml("  maxBufferedPerNode: 30s\n").maxBufferedPerNode());
        assertEquals(new BufferLimit.Duration(Duration.ofHours(2)), fromYaml("  maxBufferedPerNode: 2h\n").maxBufferedPerNode());
    }

    @Test
    void yamlComAsDuasChavesDeBufferEErroNaSubida() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> fromYaml("  maxBufferedPerNode: 1000\n  maxBufferedSamplesPerNode: 2000\n"));
        assertTrue(e.getMessage().contains("mutuamente exclusivos"), e.getMessage());
    }

    @Test
    void yamlDaChaveLegadaContinuaValendoEmAmostras() {
        NgrrdClusterConfig config = fromYaml("  maxBufferedSamplesPerNode: 777\n");

        assertEquals(new BufferLimit.Samples(777L), config.maxBufferedPerNode());
        assertEquals(777L, config.maxBufferedSamplesPerNode());
    }

    @Test
    void reopenParallelismVemDoYamlEDoBuilderEExigeAoMenosUm() {
        assertEquals(16, fromYaml("  reopenParallelism: 16\n").reopenParallelism());
        assertEquals(8, base().reopenParallelism(8).build().reopenParallelism());
        assertThrows(IllegalArgumentException.class, () -> base().reopenParallelism(0).build());
    }

    @Test
    void bytesAceitaUnidadesBinariasERecusaSiEInteiroPuro() {
        assertEquals(10L, NgrrdYamlSupport.bytes("10B", "f"));
        assertEquals(2L << 10, NgrrdYamlSupport.bytes("2KiB", "f"));
        assertEquals(3L << 20, NgrrdYamlSupport.bytes(" 3 MiB ", "f"));
        assertEquals(4L << 30, NgrrdYamlSupport.bytes("4GiB", "f"));
        assertEquals(5L << 40, NgrrdYamlSupport.bytes("5TiB", "f"));
        assertNull(NgrrdYamlSupport.bytes(null, "f"));
        assertNull(NgrrdYamlSupport.bytes("  ", "f"));
        for (String si : List.of("1KB", "1MB", "1GB", "1TB", "1kB")) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> NgrrdYamlSupport.bytes(si, "campo.x"));
            assertTrue(e.getMessage().contains("campo.x") && e.getMessage().contains("SI"), e.getMessage());
        }
        for (String bad : List.of("100", "1mib", "1 Mi", "MiB", "-1MiB", "1.5GiB")) {
            assertThrows(IllegalArgumentException.class, () -> NgrrdYamlSupport.bytes(bad, "f"), bad);
        }
        assertThrows(IllegalArgumentException.class, () -> NgrrdYamlSupport.bytes("9999999999TiB", "f"));
    }
}
