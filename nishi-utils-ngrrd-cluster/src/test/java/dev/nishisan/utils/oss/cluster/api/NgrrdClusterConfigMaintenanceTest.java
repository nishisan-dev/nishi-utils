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

import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Cobre {@code client.maintenanceTimeout} (T9, §4.3.5): padrão, builder, YAML, validação e o construtor da 8.15. */
class NgrrdClusterConfigMaintenanceTest {

    private static final Function<String, String> NO_ENV = name -> null;

    private static NgrrdClusterConfig fromYaml(String clientLines) {
        String yaml = "client:\n  id: c1\n  host: 127.0.0.1\n  seed: 127.0.0.1:9000\n" + clientLines;
        return NgrrdClusterConfig.fromYaml(yaml, NO_ENV);
    }

    private static NgrrdClusterConfig.Builder base() {
        return NgrrdClusterConfig.builder().clientId("c1").host("127.0.0.1").seed("127.0.0.1:9000");
    }

    @Test
    void padraoEQuinzeMinutosPeloBuilderEPeloYaml() {
        assertEquals(Duration.ofMinutes(15), NgrrdClusterConfig.DEFAULT_MAINTENANCE_TIMEOUT);
        assertEquals(Duration.ofMinutes(15), base().build().maintenanceTimeout());
        assertEquals(Duration.ofMinutes(15), fromYaml("").maintenanceTimeout());
    }

    @Test
    void valorConfiguradoPeloBuilderEPeloYaml() {
        assertEquals(Duration.ofMinutes(30), base().maintenanceTimeout(Duration.ofMinutes(30)).build()
                .maintenanceTimeout());
        assertEquals(Duration.ofMinutes(30), fromYaml("  maintenanceTimeout: 30m\n").maintenanceTimeout());
        assertEquals(Duration.ofSeconds(90), fromYaml("  maintenanceTimeout: 90s\n").maintenanceTimeout());
    }

    @Test
    void valorNuloZeroOuNegativoERecusado() {
        assertThrows(NullPointerException.class, () -> base().maintenanceTimeout(null).build());
        assertThrows(IllegalArgumentException.class, () -> base().maintenanceTimeout(Duration.ZERO).build());
        assertThrows(IllegalArgumentException.class, () -> base().maintenanceTimeout(Duration.ofSeconds(-1)).build());
        IllegalArgumentException invalid = assertThrows(IllegalArgumentException.class,
                () -> fromYaml("  maintenanceTimeout: quinze\n"));
        assertTrue(invalid.getMessage().contains("client.maintenanceTimeout"), invalid.getMessage());
    }

    @Test
    @SuppressWarnings("deprecation")
    void construtorComAAssinaturaDaOitoQuinzeUsaOPadrao() {
        // D32: a assinatura exata da 8.15 continua compilando e preenche maintenanceTimeout com o padrão.
        NgrrdClusterConfig legacy = new NgrrdClusterConfig("c1", "127.0.0.1", 0, "127.0.0.1:9000", List.of(), null,
                500, Duration.ofMillis(200), 100_000L, NgrrdClusterConfig.BufferFullPolicy.BLOCK,
                Duration.ofSeconds(20), Duration.ofMinutes(5), Duration.ofMillis(100), Duration.ofSeconds(2),
                Duration.ofSeconds(30), Duration.ofSeconds(30), 2_000, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER);

        assertEquals(NgrrdClusterConfig.DEFAULT_MAINTENANCE_TIMEOUT, legacy.maintenanceTimeout());
        assertEquals(base().build(), legacy);
    }

    @Test
    void clientMetricsSnapshotComAAssinaturaDaOitoQuinzeVemSemMetricasDeManutencao() {
        // D32: a assinatura da 8.15 de ClientMetricsSnapshot continua e zera maintenance.heldNodes/extendedOperations.
        ClientMetricsSnapshot snapshot = new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5,
                LatencySnapshot.EMPTY, 6L, 7L, 8L, Map.of(), 9, 10L, 11);

        assertEquals(0, snapshot.maintenanceHeldNodes());
        assertEquals(0L, snapshot.maintenanceExtendedOperations());
    }
}
