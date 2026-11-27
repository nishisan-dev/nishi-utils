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

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Configuração da política {@code SPILL} (T11): {@code dataDir} obrigatório, tetos {@code auto}/fixos e YAML. */
class NgrrdClusterConfigSpillTest {

    private static final Function<String, String> NO_ENV = name -> null;
    private static final long GIB = 1L << 30;

    private static NgrrdClusterConfig fromYaml(String clientLines) {
        String yaml = "client:\n  id: c1\n  host: 127.0.0.1\n  seed: 127.0.0.1:9000\n" + clientLines;
        return NgrrdClusterConfig.fromYaml(yaml, NO_ENV);
    }

    private static NgrrdClusterConfig.Builder base() {
        return NgrrdClusterConfig.builder().clientId("c1").host("127.0.0.1").seed("127.0.0.1:9000");
    }

    @Test
    void spillSemDataDirFalhaNaSubidaComMensagemClara() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> base().bufferFullPolicy(NgrrdClusterConfig.BufferFullPolicy.SPILL).build());
        assertTrue(error.getMessage().contains("dataDir"), error.getMessage());

        NgrrdClusterConfig config = base().bufferFullPolicy(NgrrdClusterConfig.BufferFullPolicy.SPILL)
                .dataDir(Path.of("dados-cliente")).build();
        assertEquals(NgrrdClusterConfig.BufferFullPolicy.SPILL, config.bufferFullPolicy());
    }

    @Test
    void tetosDoSpillComecamEmAutoTambemPeloConstrutorDaOitoQuinze() {
        assertEquals(NgrrdClusterConfig.SPILL_MAX_BYTES_AUTO, base().build().spillMaxBytesPerNode());
        assertEquals(NgrrdClusterConfig.SPILL_MAX_BYTES_AUTO, base().build().spillMaxBytesTotal());

        @SuppressWarnings("deprecation")
        NgrrdClusterConfig legacy = new NgrrdClusterConfig("c1", "127.0.0.1", 0, "127.0.0.1:9000", List.of(), null,
                500, Duration.ofMillis(200), 100_000L, NgrrdClusterConfig.BufferFullPolicy.BLOCK,
                Duration.ofSeconds(20), Duration.ofMinutes(5), Duration.ofMillis(100), Duration.ofSeconds(2),
                Duration.ofSeconds(30), Duration.ofSeconds(30), 2_000, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        assertEquals(NgrrdClusterConfig.SPILL_MAX_BYTES_AUTO, legacy.spillMaxBytesPerNode());
        assertEquals(NgrrdClusterConfig.SPILL_MAX_BYTES_AUTO, legacy.spillMaxBytesTotal());
    }

    @Test
    void tetosFixosPeloBuilderEValidacao() {
        NgrrdClusterConfig config = base().spillMaxBytesPerNode(4 * GIB).spillMaxBytesTotal(10 * GIB).build();
        assertEquals(4 * GIB, config.spillMaxBytesPerNode());
        assertEquals(10 * GIB, config.spillMaxBytesTotal());
        assertThrows(IllegalArgumentException.class, () -> base().spillMaxBytesPerNode(-1).build());
        assertThrows(IllegalArgumentException.class, () -> base().spillMaxBytesTotal(-1).build());
    }

    @Test
    void yamlAceitaAutoETamanhoBinarioERecusaUnidadeSi() {
        NgrrdClusterConfig config = fromYaml("  dataDir: dados-cliente\n  bufferFullPolicy: spill\n"
                + "  spill:\n    maxBytesPerNode: 4GiB\n    maxBytesTotal: auto\n");
        assertEquals(NgrrdClusterConfig.BufferFullPolicy.SPILL, config.bufferFullPolicy());
        assertEquals(4 * GIB, config.spillMaxBytesPerNode());
        assertEquals(NgrrdClusterConfig.SPILL_MAX_BYTES_AUTO, config.spillMaxBytesTotal());

        IllegalArgumentException si = assertThrows(IllegalArgumentException.class,
                () -> fromYaml("  spill:\n    maxBytesPerNode: 4GB\n"));
        assertTrue(si.getMessage().contains("client.spill.maxBytesPerNode"), si.getMessage());
        assertThrows(IllegalArgumentException.class, () -> fromYaml("  spill:\n    maxBytesTotal: 0B\n"));
        assertThrows(IllegalArgumentException.class, () -> fromYaml("  bufferFullPolicy: SPILL\n"));
    }
}
