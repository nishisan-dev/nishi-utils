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

import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Cenário 1 de §12.2 da spec 8.16 (R5(a)): 3 storage nodes e um cliente escrevendo em 2.000 séries; o dono de parte
 * delas reinicia (limpo) e volta a receber escritas sem nenhum {@code NOT_OPEN}: cada série é reaberta pelo vínculo do
 * journal, depois de uma confirmação forte de dono no líder. Um segundo restart sobre as mesmas séries (já reabertas
 * pelo journal) repete o resultado.
 *
 * <p>As variantes de subida sem líder e de queda abrupta estão em {@code NodeRestartReopenVariantsClusterTest}.</p>
 */
@Timeout(value = 600, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class NodeRestartReopenClusterTest {

    private static final int SERIES = 2_000;
    private static final long BASE_STEP_MS = 300_000L;
    private static final long T0 = 1_700_000_000_000L - (1_700_000_000_000L % BASE_STEP_MS);
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(120);

    private NgrrdClusterTestHarness harness;

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void reinicioDoDonoReabreAsSeriesPeloDiscoSemNotOpen(@TempDir Path base) throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        NgrrdClusterClient client = harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(10))
                .retryTimeout(Duration.ofSeconds(60))
                .closeTimeout(Duration.ofSeconds(60)));

        List<NgrrdHandle> handles = new ArrayList<>(SERIES);
        for (int i = 0; i < SERIES; i++) {
            handles.add(client.open(yaml, Map.of("deviceId", "r" + i, "interfaceId", "eth0",
                    "region", "br-sp", "vendor", "x", "role", "core")));
        }
        writeStep(handles, 0);
        client.flushAll();
        harness.awaitPlacements(SERIES);

        // Reinicia um dono que não é o líder (evita a eleição no meio do teste) e conta as séries dele.
        Map<String, SeriesPlacement> placements = harness.leaderNode().catalog().placementsLocal();
        int restartedIndex = -1;
        for (int i = 0; i < harness.nodes().size(); i++) {
            if (!harness.nodes().get(i).isLeader()) {
                restartedIndex = i;
                break;
            }
        }
        String restartedId = harness.nodes().get(restartedIndex).nodeId();
        long owned = placements.values().stream().filter(p -> p.isOwnedBy(restartedId)).count();
        assertTrue(owned > 0, "o nó reiniciado precisa ser dono de alguma série");
        // O commit em grupo dos vínculos já passou da janela (200 ms) muito antes daqui; o close do nó drena o resto.
        long notOpenRetriesBefore = client.metrics().retriesByStatus().getOrDefault(SeriesStatus.NOT_OPEN, 0L);

        NgrrdStorageNode restarted = harness.restartStorageNode(restartedIndex);
        harness.awaitMeshStable();
        awaitTrue(restartedId + " com a réplica local do catálogo reconvergida", () ->
                restarted.catalog().placementsLocal().size() == SERIES);

        writeStep(handles, 1);
        client.flushAll();

        Map<String, Long> lifecycle = restarted.metricsSnapshot().lifecycleMetrics();
        assertEquals(0L, lifecycle.getOrDefault("notOpen.restart", -1L), "lifecycle=" + lifecycle);
        assertEquals(0L, restarted.metricsSnapshot().errorsByStatus().getOrDefault(SeriesStatus.NOT_OPEN, 0L));
        assertEquals(owned, lifecycle.get("reopen.fromJournal"), "lifecycle=" + lifecycle);
        assertEquals(owned, lifecycle.get("reopen.ownerConfirmations"), "lifecycle=" + lifecycle);
        assertEquals(0L, lifecycle.get("reopen.ownerRefused"));
        assertEquals(0L, lifecycle.get("definitions.unboundSeries"), "toda série aberta nesta versão ganha vínculo");
        assertEquals(notOpenRetriesBefore,
                client.metrics().retriesByStatus().getOrDefault(SeriesStatus.NOT_OPEN, 0L),
                "nenhum OPEN do cliente por NOT_OPEN depois do restart");
        assertEquals(0L, client.metrics().samplesFailed());

        // Restart #2 sobre séries que já foram reabertas pelo journal: o vínculo sobreviveu às gravações de receipts e
        // ao fechamento, e elas reabrem de novo sem NOT_OPEN.
        NgrrdStorageNode second = harness.restartStorageNode(restartedIndex);
        harness.awaitMeshStable();
        awaitTrue(restartedId + " com a réplica local do catálogo reconvergida (restart #2)", () ->
                second.catalog().placementsLocal().size() == SERIES);
        String expectedHash = DefinitionHash.hex(yaml);
        for (Map.Entry<String, SeriesPlacement> placement : placements.entrySet()) {
            if (!placement.getValue().isOwnedBy(restartedId)) continue;
            SeriesLifecycleJournal.Entry entry = second.registry().lifecycle().journal().get(placement.getKey());
            assertEquals(expectedHash, entry.definition() == null ? null : entry.definition().definitionHash(),
                    "vínculo de " + placement.getKey() + " depois de dois restarts");
        }
        writeStep(handles, 2);
        client.flushAll();
        Map<String, Long> secondLifecycle = second.metricsSnapshot().lifecycleMetrics();
        assertEquals(0L, secondLifecycle.getOrDefault("notOpen.restart", -1L), "lifecycle=" + secondLifecycle);
        assertEquals(0L, second.metricsSnapshot().errorsByStatus().getOrDefault(SeriesStatus.NOT_OPEN, 0L));
        assertEquals(owned, secondLifecycle.get("reopen.fromJournal"), "lifecycle=" + secondLifecycle);
        assertEquals(notOpenRetriesBefore,
                client.metrics().retriesByStatus().getOrDefault(SeriesStatus.NOT_OPEN, 0L));
        assertEquals(0L, client.metrics().samplesFailed());
        client.close();
    }

    private static void writeStep(List<NgrrdHandle> handles, int step) {
        long ts = T0 + step * BASE_STEP_MS;
        for (NgrrdHandle handle : handles) {
            handle.write("in_octets", new Sample(ts, 1_000d * (step + 1)));
            handle.write("out_octets", new Sample(ts, 500d * (step + 1)));
        }
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(200L);
        }
        if (!condition.getAsBoolean()) {
            fail("Condição não satisfeita a tempo (" + AWAIT_TIMEOUT + "): " + description);
        }
    }
}
