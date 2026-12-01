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
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Cenário 6 da 8.16 (§12.2): com o dono da série em manutenção e parado, o {@code flush} espera além do
 * {@code retryTimeout} até o {@code maintenanceTimeout} e então lança {@code TIMEOUT} com a mensagem de manutenção;
 * a escrita continua retida no buffer do cliente, sem falha.
 */
@Timeout(value = 180, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class MaintenanceTimeoutClusterTest {

    private static final int STORAGE_NODE_COUNT = 3;
    private static final int SERIES_COUNT = 6;
    private static final long BASE_STEP_MS = 300_000L;
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration RETRY_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration MAINTENANCE_TIMEOUT = Duration.ofSeconds(10);

    private NgrrdClusterTestHarness harness;

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void flushComODonoEmManutencaoLancaTimeoutDeManutencaoEAEscritaContinuaRetida(@TempDir Path base)
            throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        harness = NgrrdClusterTestHarness.start(base, STORAGE_NODE_COUNT, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        harness.awaitNodeStatuses(STORAGE_NODE_COUNT);
        NgrrdClusterClient client = harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(1))
                .retryTimeout(RETRY_TIMEOUT)
                .maintenanceTimeout(MAINTENANCE_TIMEOUT)
                .closeTimeout(Duration.ofSeconds(3)));

        Map<String, NgrrdHandle> handles = new LinkedHashMap<>();
        for (int i = 0; i < SERIES_COUNT; i++) {
            Map<String, String> tags = Map.of("deviceId", "maint-timeout" + i, "interfaceId", "eth0",
                    "region", "br-sp", "vendor", "x", "role", "core");
            NgrrdHandle handle = retryUntilSuccess(() -> client.open(yaml, tags));
            long t0 = alignedBase(handle.seriesKey());
            handle.write("in_octets", new Sample(t0, 1_000d));
            handle.checkpoint();
            handles.put(handle.seriesKey(), handle);
        }
        harness.awaitPlacements(SERIES_COUNT);

        // Dono que não é o líder: a parada dele não troca a liderança no meio do teste.
        String leaderId = harness.leaderNode().nodeId();
        Map<String, SeriesPlacement> placements = harness.leaderNode().catalog().placementsLocal();
        String seriesKey = handles.keySet().stream()
                .filter(key -> placements.containsKey(key) && !leaderId.equals(placements.get(key).ownerNodeId()))
                .findFirst().orElseThrow(() -> new AssertionError("nenhuma série fora do líder: " + placements));
        String target = placements.get(seriesKey).ownerNodeId();
        int targetIndex = indexOf(harness.nodes(), target);

        StorageNodeStatus marked = client.maintenanceNode(target, true, "teste de maintenanceTimeout");
        assertTrue(marked.inMaintenance(), "o líder deveria ter marcado a manutenção: " + marked);
        awaitTrue("todos os storage nodes veem " + target + " em manutenção", () -> harness.nodes().stream()
                .allMatch(node -> node.catalog().nodeStatusLocal(target)
                        .map(StorageNodeStatus::inMaintenance).orElse(false)));
        harness.stopStorageNode(targetIndex);
        NgrrdHandle handle = handles.get(seriesKey);
        long t1 = alignedBase(seriesKey) + BASE_STEP_MS;
        int written = 5;
        for (int i = 0; i < written; i++) {
            handle.write("in_octets", new Sample(t1 + i * BASE_STEP_MS, 2_000d + i));
        }
        // Espera ativa até a réplica do catálogo no cliente enxergar a manutenção: o dispatcher só retém o lote (e
        // conta o nó em maintenance.heldNodes) quando a view do cliente vê o dono em manutenção.
        awaitTrue("o cliente vê " + target + " em manutenção", () -> client.metrics().maintenanceHeldNodes() == 1);

        long startedAt = System.nanoTime();
        NgrrdClusterException timeout = assertThrows(NgrrdClusterException.class, handle::flush);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

        assertEquals(ErrorCode.TIMEOUT, timeout.code(), String.valueOf(timeout));
        assertTrue(timeout.getMessage().startsWith("nó " + target + " em manutenção desde "), timeout.getMessage());
        assertTrue(timeout.getMessage().endsWith("; maintenanceTimeout=" + MAINTENANCE_TIMEOUT + " esgotado"),
                timeout.getMessage());
        assertTrue(elapsedMs >= MAINTENANCE_TIMEOUT.toMillis() - 1_000L,
                "o flush deveria esperar até o maintenanceTimeout, não só o retryTimeout: " + elapsedMs + " ms");

        ClientMetricsSnapshot metrics = client.metrics();
        Long buffered = metrics.bufferedSamples().get(target);
        assertNotNull(buffered, "sem buffer para " + target + ": " + metrics.bufferedSamples());
        assertTrue(buffered >= written, "a escrita deveria continuar retida: " + buffered);
        assertEquals(0L, metrics.samplesFailed(), "o estouro do prazo não descarta escrita");
        assertEquals(1, metrics.maintenanceHeldNodes(), "o nó parado em manutenção segura a escrita");
        assertTrue(metrics.maintenanceExtendedOperations() >= 1L, "o flush foi estendido: " + metrics);
    }

    private static int indexOf(List<NgrrdStorageNode> nodes, String nodeId) {
        for (int i = 0; i < nodes.size(); i++) {
            if (nodes.get(i).nodeId().equals(nodeId)) {
                return i;
            }
        }
        throw new AssertionError("nó desconhecido: " + nodeId);
    }

    private static long alignedBase(String seriesKey) {
        long base = 1_700_000_000_000L + Math.floorMod(seriesKey.hashCode(), 1000) * BASE_STEP_MS;
        return base - (base % BASE_STEP_MS);
    }

    private static <T> T retryUntilSuccess(Supplier<T> action) throws InterruptedException {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT.toMillis();
        NgrrdClusterException lastFailure;
        do {
            try {
                return action.get();
            } catch (NgrrdClusterException e) {
                lastFailure = e;
                Thread.sleep(200L);
            }
        } while (System.currentTimeMillis() < deadline);
        throw lastFailure;
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100L);
        }
        fail("Condição não satisfeita a tempo (" + AWAIT_TIMEOUT + "): " + description);
    }
}
