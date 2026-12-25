package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.DataPoint;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.WriterOptions;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** Como {@link OwnerUnreachableBarriersClusterTest}, com a mesma época de escritor e nas janelas internas do corte. */
@Timeout(value = 400, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class OwnerUnreachableEpochClusterTest {

    private static final long STEP_MS = 300_000L;
    private static final long BASE_TS = 1_700_000_100_000L;
    private static final long EPOCH = 5L;

    private NgrrdClusterTestHarness harness;

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void loteComAMesmaEpocaERecusadoEmANoCorteDepoisDeleEDepoisDoReinicio(@TempDir Path base) throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"))
                .replaceFirst("type: COUNTER", "type: GAUGE");
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        NgrrdClusterClient client = harness.connectClient(builder -> builder.requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(60)));
        String leaderId = harness.leaderNode().nodeId();
        NgrrdHandle handle = null;
        String source = leaderId;
        String generation = null;
        for (int attempt = 0; attempt < 40 && source.equals(leaderId); attempt++) {
            handle = client.open(yaml, Map.of("deviceId", "epoch-" + attempt, "interfaceId", "eth0", "region", "br-sp",
                    "vendor", "x", "role", "core"), Ngrrd.OpenOptions.defaults(), WriterOptions.epoch(EPOCH));
            var placement = harness.leaderNode().catalog().placementStrong(handle.seriesKey()).orElseThrow();
            source = placement.ownerNodeId();
            generation = placement.generationId();
        }
        assertNotEquals(leaderId, source);
        NgrrdHandle series = handle;
        String key = series.seriesKey();
        String a = source;
        String currentGeneration = generation;
        String b = harness.nodes().stream().map(NgrrdStorageNode::nodeId)
                .filter(id -> !id.equals(leaderId) && !id.equals(a)).findFirst().orElseThrow();
        assertEquals(SeriesStatus.OK, send(a, key, currentGeneration, 1));

        AtomicReference<SeriesStatus> afterPrepare = new AtomicReference<>();
        AtomicReference<SeriesStatus> afterCede = new AtomicReference<>();
        node(a).migrationExecutor().custodyHooks(new MigrationExecutor.CustodyHooks() {
            @Override
            public void afterPrepare(String seriesKey, String migrationId) {
                afterPrepare.compareAndSet(null, send(a, key, currentGeneration, 2));
            }

            @Override
            public void afterCede(String seriesKey, String migrationId) {
                // O gancho pode rodar com o stripe da série na mão: o envio vai noutra thread, com prazo.
                Thread sender = Thread.ofPlatform().daemon().start(() -> afterCede.set(send(a, key, currentGeneration, 3)));
                try {
                    sender.join(3_000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        harness.awaitCatalogReplicaCaughtUp(b);
        var result = harness.leaderNode().migrationCoordinator().migrate(key, a, b).get(120, TimeUnit.SECONDS);
        assertEquals(MigrationCoordinator.MigrationOutcome.COMPLETED, result.outcome(), result.reason());
        awaitTrue("resposta do lote enviado depois da marca", () -> afterCede.get() != null);
        awaitTrue("FINISH em A", () -> !node(a).volume().storage().exists("series/" + key + ".ngrr"));
        SeriesStatus finished = send(a, key, currentGeneration, 4);
        harness.restartStorageNode(harness.nodes().indexOf(node(a)));
        harness.awaitMeshStable();
        SeriesStatus restarted = send(a, key, currentGeneration, 4);
        series.write("in_octets", new Sample(BASE_TS + 6 * STEP_MS, 6d));
        series.checkpoint();
        TreeMap<Integer, Double> stored = new TreeMap<>();
        for (DataPoint point : series.read("in_bps", new ViewQuery(Duration.ofMillis(20 * STEP_MS), 300,
                ConsolidationFunction.AVERAGE, 100), BASE_TS + 20 * STEP_MS).points()) {
            if (!Double.isNaN(point.value())) {
                stored.put((int) ((point.tsEpochMs() - BASE_TS) / STEP_MS), point.value());
            }
        }
        System.out.println("OWNER_UNREACHABLE [época] depois do PREPARE=" + afterPrepare.get() + " depois da marca="
                + afterCede.get() + " depois do FINISH=" + finished + " depois do reinício=" + restarted
                + " gravadas=" + stored);
        assertEquals(afterPrepare.get() == SeriesStatus.OK, stored.containsKey(2), "OK de A equivale a estar em B");
        assertNotEquals(SeriesStatus.OK, afterCede.get());
        assertNotEquals(SeriesStatus.OK, finished);
        assertNotEquals(SeriesStatus.OK, restarted);
        assertFalse(stored.containsKey(3) || stored.containsKey(4), "recusadas não aparecem");
        assertTrue(stored.containsKey(1) && stored.containsKey(6), "aceitas aparecem");
    }

    private SeriesStatus send(String target, String key, String generation, int step) {
        WriteBatchResponse response = harness.leaderNode().rpc().call(NodeId.of(target), Commands.WRITE_BATCH,
                new WriteBatchRequest(List.of(new SeriesWrite(key, "in_octets", BASE_TS + step * STEP_MS, step,
                        generation)), Map.of(key, EPOCH)), WriteBatchResponse.class);
        return response.statusBySeries().get(key);
    }

    private NgrrdStorageNode node(String id) {
        return harness.nodes().stream().filter(node -> node.nodeId().equals(id)).findFirst().orElseThrow();
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100L);
        }
        fail("não aconteceu a tempo: " + description);
    }
}
