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

package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.DefinitionRef;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre as entradas públicas de {@link DefinitionRef} no cliente real (8.17, §6.1): {@code definition(String)},
 * {@code definition(Path)}, {@code open(DefinitionRef, ...)}, {@code open(String, ...)} como atalho, a recusa de
 * implementação da aplicação e a ordem das recusas de {@code open(String, ...)}.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class DefinitionRefClientClusterTest {

    private static final Path FIXTURE = Path.of("src/test/resources/iface-traffic-blob.yaml");
    private static final String INVALID_YAML = "metadata: [nao fecha";

    private NgrrdClusterTestHarness harness;
    private NgrrdClusterClient client;
    private String yaml;

    @BeforeAll
    void startCluster(@TempDir Path base) throws IOException {
        yaml = Files.readString(FIXTURE, StandardCharsets.UTF_8);
        harness = NgrrdClusterTestHarness.start(base, 1, builder -> builder.rebalanceEnabled(false));
        harness.awaitNodeStatuses(1);
        client = harness.connectClient(builder -> { });
    }

    @AfterAll
    void stopCluster() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void definitionDeTextoEDeArquivoDevolvemAMesmaReferenciaQueAbreASerie() throws IOException {
        DefinitionRef fromText = client.definition(yaml);
        DefinitionRef fromFile = client.definition(FIXTURE);
        Map<String, String> tags = Map.of("deviceId", "ref", "interfaceId", "eth0");

        assertSame(fromText, fromFile, "mesmo conteúdo, mesma referência internada");
        assertEquals("iface-traffic-blob", fromText.definitionName());
        try (var handle = client.open(fromText, tags, null, null)) {
            assertEquals(fromText.seriesKey(tags), handle.seriesKey());
            handle.write("in_octets", new Sample(1_700_000_100_000L, 1000));
            handle.checkpoint();
        }
    }

    @Test
    void openComYamlEhAtalhoDoOpenPorReferencia() {
        Map<String, String> tags = Map.of("deviceId", "atalho", "interfaceId", "eth1");

        String viaYaml;
        try (var handle = client.open(yaml, tags)) {
            viaYaml = handle.seriesKey();
        }
        try (var handle = client.open(client.definition(yaml), tags, null, null)) {
            assertEquals(viaYaml, handle.seriesKey());
        }
        assertEquals(client.definition(yaml).seriesKey(tags), viaYaml);
    }

    @Test
    void openPorReferenciaRecusaImplementacaoDaAplicacao() {
        DefinitionRef genuine = client.definition(yaml);
        DefinitionRef foreign = new DefinitionRef() {
            @Override
            public String hash() {
                return genuine.hash();
            }

            @Override
            public String definitionName() {
                return genuine.definitionName();
            }

            @Override
            public String geometryId() {
                return genuine.geometryId();
            }

            @Override
            public String seriesKey(Map<String, String> tags) {
                return genuine.seriesKey(tags);
            }
        };

        IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
                () -> client.open(foreign, Map.of("deviceId", "estranha", "interfaceId", "eth0"), null, null));
        assertTrue(refused.getMessage().contains("NgrrdClusterClient#definition"), refused.getMessage());
    }

    @Test
    void openComYamlETagsNuloLancaNpeAntesDeInterpretarOYaml() {
        NullPointerException refused = assertThrows(NullPointerException.class,
                () -> client.open(INVALID_YAML, null));
        assertEquals("tags", refused.getMessage());
    }

    @Test
    void clienteFechadoRecusaAntesDeOlharOYaml() {
        NgrrdClusterClient closed = harness.connectClient(builder -> { });
        DefinitionRef ref = closed.definition(yaml);
        closed.close();

        for (Executable call : List.<Executable>of(
                () -> closed.open(INVALID_YAML, Map.of()),
                () -> closed.open((String) null, null),
                () -> closed.definition(INVALID_YAML),
                () -> closed.definition(FIXTURE),
                () -> closed.open(ref, Map.of("deviceId", "fechado", "interfaceId", "eth0"), null, null))) {
            NgrrdClusterException refused = assertThrows(NgrrdClusterException.class, call);
            assertEquals(ErrorCode.CLOSED, refused.code());
        }
    }
}
