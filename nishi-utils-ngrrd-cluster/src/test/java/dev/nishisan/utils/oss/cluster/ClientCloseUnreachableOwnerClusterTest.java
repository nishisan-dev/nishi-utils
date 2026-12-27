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
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.DataPoint;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code close()} do cliente completo, com muitos handles abertos e escritas ainda no buffer para um nó desligado: com
 * as séries já em outro dono, nada se perde e o fechamento cabe no {@code closeTimeout}; com as séries ainda dele, o
 * orçamento é um só para todos os handles, e o que ficou retido é contado como falha.
 */
@Timeout(value = 300, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ClientCloseUnreachableOwnerClusterTest {

    private static final int STORAGE_NODE_COUNT = 3;
    private static final int SERIES_COUNT = 90;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration RETRY_TIMEOUT = Duration.ofSeconds(5);
    /** O que o {@code close()} gasta depois do orçamento: esperas fixas dos pools e o fechamento do nó cliente. */
    private static final Duration CLOSE_TAIL = Duration.ofSeconds(12);
    private static final Duration SETUP_TIMEOUT = Duration.ofSeconds(90);
    private static final long STEP_MS = 300_000L;
    private static final long BASE_TS = 1_700_000_100_000L;
    private static final int WINDOW_STEPS = 20;

    private final List<NgrrdHandle> handles = new ArrayList<>();
    private NgrrdClusterTestHarness harness;
    private String yaml;
    private NgrrdClusterClient client;
    private NgrrdClusterClient reader;
    private int targetIndex;
    private String targetId;
    private List<Integer> onTarget;

    @BeforeEach
    void setUp() throws IOException {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"))
                .replace("type: COUNTER", "type: GAUGE");
    }

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void fechaDentroDoPrazoELevaTudoAoDonoNovoComONoDrenadoDesligado(@TempDir Path base) throws Exception {
        Duration closeTimeout = Duration.ofSeconds(20);
        start(base, closeTimeout);
        drainTarget();
        harness.stopStorageNode(targetIndex);
        awaitLeaderAmongAlive();

        writeAll();
        long closedInMs = closeClient();

        ClientMetricsSnapshot metrics = client.metrics();
        assertTrue(closedInMs <= closeTimeout.toMillis(), "fechou em " + closedInMs + " ms");
        assertEquals(0L, metrics.samplesFailed(), "nada se perde: " + metrics);
        for (int series = 0; series < SERIES_COUNT; series++) {
            assertTrue(readSteps(series).contains(1), "amostra da série " + series + " no dono novo");
        }
    }

    @Test
    void orcamentoDoFechamentoEUmSoComONoMortoAindaDono(@TempDir Path base) throws Exception {
        Duration closeTimeout = Duration.ofSeconds(4);
        start(base, closeTimeout);
        harness.stopStorageNode(targetIndex);
        awaitLeaderAmongAlive();

        writeAll();
        long closedInMs = closeClient();

        ClientMetricsSnapshot metrics = client.metrics();
        assertTrue(closedInMs <= closeTimeout.plus(CLOSE_TAIL).toMillis(), "fechou em " + closedInMs + " ms com "
                + onTarget.size() + " handles do nó morto");
        assertEquals(onTarget.size(), metrics.samplesFailed(), "o que ficou retido é contado: " + metrics);
        for (int series = 0; series < SERIES_COUNT; series++) {
            if (!onTarget.contains(series)) {
                assertTrue(readSteps(series).contains(1), "amostra da série " + series + ", de um nó são");
            }
        }
    }

    // ------------------------------------------------------------------ apoio

    /** Sobe a malha e abre todas as séries, com uma amostra confirmada em cada; o nó alvo não é o líder. */
    private void start(Path base, Duration closeTimeout) throws Exception {
        harness = NgrrdClusterTestHarness.start(base, STORAGE_NODE_COUNT,
                builder -> builder.rebalanceEnabled(false).rebalanceMinDelta(1L));
        harness.awaitLeader();
        harness.awaitNodeStatuses(STORAGE_NODE_COUNT);
        reader = harness.connectClient(builder -> builder.clientId("client-reader").requestTimeout(REQUEST_TIMEOUT)
                .retryTimeout(Duration.ofSeconds(30)));
        client = harness.connectClient(builder -> builder.clientId("client-close").requestTimeout(REQUEST_TIMEOUT)
                .retryTimeout(RETRY_TIMEOUT).closeTimeout(closeTimeout));
        for (int series = 0; series < SERIES_COUNT; series++) {
            NgrrdHandle handle = client.open(yaml, tags(series));
            write(handle, 0);
            handles.add(handle);
        }
        client.flushAll();
        harness.awaitPlacements(SERIES_COUNT);
        NgrrdStorageNode leader = harness.leaderNode();
        targetIndex = IntStream.range(0, STORAGE_NODE_COUNT)
                .filter(i -> !harness.nodes().get(i).nodeId().equals(leader.nodeId())).findFirst().orElseThrow();
        targetId = harness.nodes().get(targetIndex).nodeId();
        onTarget = IntStream.range(0, SERIES_COUNT).boxed().filter(series -> leader.catalog()
                .placementStrong(key(series)).orElseThrow().ownerNodeId().equals(targetId)).toList();
        assertFalse(onTarget.isEmpty(), "nenhuma série no nó alvo");
    }

    private void drainTarget() throws InterruptedException {
        long startedAt = System.nanoTime();
        long nextTriggerAt = 0L;
        while (!drained()) {
            long elapsed = elapsedMs(startedAt);
            assertTrue(elapsed < SETUP_TIMEOUT.toMillis(), "drenagem não terminou em " + SETUP_TIMEOUT);
            if (elapsed >= nextTriggerAt) {
                try {
                    reader.drainNode(targetId);
                } catch (NgrrdClusterException e) {
                    System.out.println("CLIENT_CLOSE drain será repetido: " + e);
                }
                nextTriggerAt = elapsed + 5_000L;
            }
            Thread.sleep(100L);
        }
    }

    private boolean drained() {
        CatalogService catalog = harness.leaderNode().catalog();
        return catalog.nodeStatusStrong(targetId).map(status -> status.state() == NodeState.DRAINED).orElse(false)
                && catalog.placementsLocal().values().stream().allMatch(placement ->
                        placement.state() == PlacementState.ACTIVE && !placement.ownerNodeId().equals(targetId));
    }

    private void awaitLeaderAmongAlive() throws InterruptedException {
        List<NgrrdStorageNode> alive = new ArrayList<>(harness.nodes());
        alive.remove(targetIndex);
        await("líder entre os nós vivos", () -> alive.stream().anyMatch(NgrrdStorageNode::isLeader));
    }

    private void writeAll() {
        for (NgrrdHandle handle : handles) {
            write(handle, 1);
        }
    }

    private long closeClient() {
        long startedAt = System.nanoTime();
        client.close();
        long closedInMs = elapsedMs(startedAt);
        System.out.println("CLIENT_CLOSE handles=" + handles.size() + " no nó morto=" + onTarget.size() + " ms="
                + closedInMs + " métricas=" + client.metrics());
        return closedInMs;
    }

    /** Passos com amostra no dono atual, lidos por um cliente que não escreveu. */
    private List<Integer> readSteps(int series) {
        try (NgrrdHandle handle = reader.open(yaml, tags(series))) {
            handle.checkpoint();
            ViewQuery query = new ViewQuery(Duration.ofMillis(WINDOW_STEPS * STEP_MS), (int) (STEP_MS / 1_000L),
                    ConsolidationFunction.AVERAGE, 100);
            return handle.read("in_bps", query, BASE_TS + WINDOW_STEPS * STEP_MS)
                    .points().stream().filter(point -> !Double.isNaN(point.value()))
                    .map(DataPoint::value).map(Double::intValue).toList();
        }
    }

    /** O valor é o índice do passo. */
    private static void write(NgrrdHandle handle, int step) {
        handle.write("in_octets", new Sample(BASE_TS + step * STEP_MS, step));
    }

    private static Map<String, String> tags(int series) {
        return Map.of("deviceId", "ds" + series, "interfaceId", "eth0", "region", "br-sp", "vendor", "x",
                "role", "core");
    }

    private static String key(int series) {
        return "device:ds" + series + "/iface:eth0";
    }

    private static long elapsedMs(long startedAtNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAtNanos);
    }

    private static void await(String description, BooleanSupplier condition) throws InterruptedException {
        long startedAt = System.nanoTime();
        while (!condition.getAsBoolean()) {
            assertTrue(elapsedMs(startedAt) < SETUP_TIMEOUT.toMillis(), "não aconteceu a tempo: " + description);
            Thread.sleep(100L);
        }
    }
}
