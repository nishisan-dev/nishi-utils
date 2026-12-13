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

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Chaves de configuração da rota efêmera e do checkpoint global (8.17, §9.5): padrão, valor válido e recusa. */
class NgrrdClusterConfigRoutesTest {

    private static final Function<String, String> NO_ENV = name -> null;

    private static NgrrdClusterConfig fromYaml(String clientLines) {
        String yaml = "client:\n  id: c1\n  host: 127.0.0.1\n  seed: 127.0.0.1:9000\n" + clientLines;
        return NgrrdClusterConfig.fromYaml(yaml, NO_ENV);
    }

    private static NgrrdClusterConfig.Builder base() {
        return NgrrdClusterConfig.builder().clientId("c1").host("127.0.0.1").seed("127.0.0.1:9000");
    }

    private static void assertRefused(Runnable action, String key) {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, action::run);
        assertTrue(error.getMessage().contains(key), error.getMessage());
    }

    @Test
    void padroesDeTodasAsChavesNovasPeloBuilderEPeloYaml() {
        for (NgrrdClusterConfig config : List.of(base().build(), fromYaml(""))) {
            assertEquals(2_097_152, config.routesMaxEntries());
            assertEquals(1_048_576, config.routesMaxActive());
            assertEquals(Duration.ofSeconds(30), config.routesActiveIdleTtl());
            assertEquals(Duration.ofMillis(1), config.routesLookupLinger());
            assertEquals(100_000, config.routesMaxUnreportedFailures());
            assertEquals(0, config.handlesMaxOpen());
            assertEquals(Duration.ZERO, config.handlesIdleTtl());
            assertEquals(Duration.ofMinutes(5), config.checkpointAllTimeout());
        }
    }

    @Test
    void construtoresAnterioresMantidosUsamOsPadroes() {
        NgrrdClusterConfig legacy = new NgrrdClusterConfig("c1", "127.0.0.1", 0, "127.0.0.1:9000", List.of(), null,
                500, Duration.ofMillis(200), new BufferLimit.Samples(100_000L), NgrrdClusterConfig.BufferFullPolicy.BLOCK,
                Duration.ofSeconds(20), Duration.ofMinutes(5), Duration.ofMillis(100), Duration.ofSeconds(2),
                Duration.ofSeconds(30), Duration.ofSeconds(30), 2_000, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, 4, NgrrdClusterConfig.SPILL_MAX_BYTES_AUTO,
                NgrrdClusterConfig.SPILL_MAX_BYTES_AUTO, NgrrdClusterConfig.DEFAULT_MAINTENANCE_TIMEOUT, false);
        assertEquals(base().build().routesMaxEntries(), legacy.routesMaxEntries());
        assertEquals(base().build().routesMaxActive(), legacy.routesMaxActive());
        assertEquals(Duration.ofMinutes(5), legacy.checkpointAllTimeout());
    }

    @Test
    void routesMaxEntriesConfiguradoEPadraoDeMaxActiveAcompanha() {
        NgrrdClusterConfig built = base().routesMaxEntries(1_000).build();
        assertEquals(1_000, built.routesMaxEntries());
        assertEquals(500, built.routesMaxActive());
        NgrrdClusterConfig yaml = fromYaml("  routes:\n    maxEntries: 1000\n");
        assertEquals(1_000, yaml.routesMaxEntries());
        assertEquals(500, yaml.routesMaxActive());
        // Cache de uma entrada: o derivado nunca chega a zero.
        assertEquals(1, base().routesMaxEntries(1).build().routesMaxActive());
        // Cache grande: o derivado fica no teto de 1048576.
        assertEquals(1_048_576, base().routesMaxEntries(Integer.MAX_VALUE).build().routesMaxActive());
    }

    @Test
    void routesMaxEntriesInvalidoERecusadoComMensagemClara() {
        assertRefused(() -> base().routesMaxEntries(0).build(), "client.routes.maxEntries");
        assertRefused(() -> base().routesMaxEntries(-5).build(), "client.routes.maxEntries");
        assertRefused(() -> fromYaml("  routes:\n    maxEntries: 0\n"), "client.routes.maxEntries");
    }

    @Test
    void routesMaxActiveConfiguradoEValidacaoCruzadaComMaxEntries() {
        assertEquals(10, base().routesMaxEntries(100).routesMaxActive(10).build().routesMaxActive());
        assertEquals(100, base().routesMaxEntries(100).routesMaxActive(100).build().routesMaxActive());
        assertEquals(10, fromYaml("  routes:\n    maxEntries: 100\n    maxActive: 10\n").routesMaxActive());

        assertRefused(() -> base().routesMaxEntries(100).routesMaxActive(101).build(), "client.routes.maxActive");
        assertRefused(() -> fromYaml("  routes:\n    maxEntries: 100\n    maxActive: 101\n"),
                "client.routes.maxActive");
        // Só maxActive explícito acima do padrão de maxEntries também é recusado.
        assertRefused(() -> base().routesMaxActive(2_097_153).build(), "client.routes.maxActive");
        assertRefused(() -> base().routesMaxActive(0).build(), "client.routes.maxActive");
    }

    @Test
    void routesActiveIdleTtlConfiguradoEInvalidoRecusado() {
        assertEquals(Duration.ofMinutes(2), base().routesActiveIdleTtl(Duration.ofMinutes(2)).build()
                .routesActiveIdleTtl());
        assertEquals(Duration.ofSeconds(90), fromYaml("  routes:\n    activeIdleTtl: 90s\n").routesActiveIdleTtl());
        assertRefused(() -> base().routesActiveIdleTtl(Duration.ZERO).build(), "client.routes.activeIdleTtl");
        assertRefused(() -> base().routesActiveIdleTtl(Duration.ofSeconds(-1)).build(),
                "client.routes.activeIdleTtl");
        assertRefused(() -> fromYaml("  routes:\n    activeIdleTtl: muito\n"), "client.routes.activeIdleTtl");
        assertThrows(NullPointerException.class, () -> base().routesActiveIdleTtl(null).build());
    }

    @Test
    void routesLookupLingerConfiguradoZeroPermitidoENegativoRecusado() {
        assertEquals(Duration.ofMillis(5), base().routesLookupLinger(Duration.ofMillis(5)).build()
                .routesLookupLinger());
        assertEquals(Duration.ofMillis(5), fromYaml("  routes:\n    lookupLinger: 5ms\n").routesLookupLinger());
        assertEquals(Duration.ZERO, base().routesLookupLinger(Duration.ZERO).build().routesLookupLinger());
        assertEquals(Duration.ZERO, fromYaml("  routes:\n    lookupLinger: 0ms\n").routesLookupLinger());
        assertRefused(() -> base().routesLookupLinger(Duration.ofMillis(-1)).build(), "client.routes.lookupLinger");
        assertRefused(() -> fromYaml("  routes:\n    lookupLinger: rapido\n"), "client.routes.lookupLinger");
        assertThrows(NullPointerException.class, () -> base().routesLookupLinger(null).build());
    }

    @Test
    void routesMaxUnreportedFailuresConfiguradoEInvalidoRecusado() {
        assertEquals(500, base().routesMaxUnreportedFailures(500).build().routesMaxUnreportedFailures());
        assertEquals(500, fromYaml("  routes:\n    maxUnreportedFailures: 500\n").routesMaxUnreportedFailures());
        assertRefused(() -> base().routesMaxUnreportedFailures(0).build(), "client.routes.maxUnreportedFailures");
        assertRefused(() -> fromYaml("  routes:\n    maxUnreportedFailures: -1\n"),
                "client.routes.maxUnreportedFailures");
    }

    @Test
    void handlesMaxOpenConfiguradoZeroSemTetoENegativoRecusado() {
        assertEquals(1_000, base().handlesMaxOpen(1_000).build().handlesMaxOpen());
        assertEquals(1_000, fromYaml("  handles:\n    maxOpen: 1000\n").handlesMaxOpen());
        assertEquals(0, fromYaml("  handles:\n    maxOpen: 0\n").handlesMaxOpen());
        assertRefused(() -> base().handlesMaxOpen(-1).build(), "client.handles.maxOpen");
        assertRefused(() -> fromYaml("  handles:\n    maxOpen: -1\n"), "client.handles.maxOpen");
    }

    @Test
    void handlesIdleTtlConfiguradoZeroDesligadoENegativoRecusado() {
        assertEquals(Duration.ofMinutes(10), base().handlesIdleTtl(Duration.ofMinutes(10)).build().handlesIdleTtl());
        assertEquals(Duration.ofMinutes(10), fromYaml("  handles:\n    idleTtl: 10m\n").handlesIdleTtl());
        assertEquals(Duration.ZERO, fromYaml("  handles:\n    idleTtl: 0s\n").handlesIdleTtl());
        assertRefused(() -> base().handlesIdleTtl(Duration.ofSeconds(-1)).build(), "client.handles.idleTtl");
        assertRefused(() -> fromYaml("  handles:\n    idleTtl: nunca\n"), "client.handles.idleTtl");
        assertThrows(NullPointerException.class, () -> base().handlesIdleTtl(null).build());
    }

    @Test
    void checkpointAllTimeoutConfiguradoEInvalidoRecusado() {
        assertEquals(Duration.ofMinutes(10), base().checkpointAllTimeout(Duration.ofMinutes(10)).build()
                .checkpointAllTimeout());
        assertEquals(Duration.ofMinutes(10), fromYaml("  checkpointAllTimeout: 10m\n").checkpointAllTimeout());
        assertRefused(() -> base().checkpointAllTimeout(Duration.ZERO).build(), "client.checkpointAllTimeout");
        assertRefused(() -> base().checkpointAllTimeout(Duration.ofSeconds(-1)).build(),
                "client.checkpointAllTimeout");
        assertRefused(() -> fromYaml("  checkpointAllTimeout: depois\n"), "client.checkpointAllTimeout");
        assertThrows(NullPointerException.class, () -> base().checkpointAllTimeout(null).build());
    }
}
