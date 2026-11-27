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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationOutcome;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationResult;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Cenário 3 de §12.2 da spec 8.16 (T4): a migração leva o vínculo, o YAML e o epoch para o destino, que passa a
 * aceitar escritas da série sem nenhum OPEN do cliente, inclusive depois de um restart dele (reabertura pelo journal,
 * com a barreira de dono). Com a origem "sem vínculo", o destino grava vínculo nulo (D28), responde {@code NOT_OPEN}
 * e o cliente reabre pelo OPEN normal.
 *
 * <p>Um segundo cenário prova que o epoch recebido na migração fica durável antes da resposta: o destino cai de forma
 * abrupta logo depois do {@code MIGRATE_COMMIT} e, ao voltar, cerca ({@code FENCED}) um OPEN de epoch menor.</p>
 *
 * <p>As escritas "sem OPEN" vão direto ao destino por RPC de outro storage node, sem passar pelo cliente: um
 * {@code OK} só é possível se o destino reabriu a série sozinho.</p>
 */
@Timeout(value = 300, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class MigrationDefinitionClusterTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(60);
    private static final long BASE_STEP_MS = 300_000L;
    private static final long T0 = 1_700_000_000_000L - (1_700_000_000_000L % BASE_STEP_MS);

    private NgrrdClusterTestHarness harness;

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void destinoEscreveSemOpenDoClienteInclusiveAposRestartEOrigemSemVinculoForcaReabertura(@TempDir Path base)
            throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        NgrrdClusterClient client = harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(30))
                .closeTimeout(Duration.ofSeconds(20)));

        // ---- série com vínculo: o destino reabre sozinho
        NgrrdHandle bound = client.open(yaml, tags("bound"));
        String boundKey = bound.seriesKey();
        writeStep(bound, 0);
        bound.checkpoint();
        String sourceId = ownerOf(boundKey);
        NgrrdStorageNode source = node(sourceId);
        awaitTrue("vínculo durável no journal da origem", () -> {
            SeriesLifecycleJournal.Entry entry = source.registry().lifecycle().journal().get(boundKey);
            return entry != null && entry.definition() != null;
        });
        String destinationId = destinationFor(sourceId);
        migrate(boundKey, sourceId, destinationId);

        SeriesLifecycleJournal.Entry migrated = node(destinationId).registry().lifecycle().journal().get(boundKey);
        assertNotNull(migrated, "entrada do destino");
        assertNotNull(migrated.definition(), "a migração leva o vínculo");
        assertEquals(DefinitionHash.hex(yaml), migrated.definition().definitionHash());
        assertEquals(SeriesStatus.OK, rawWrite(destinationId, boundKey, 1), "escrita no destino sem OPEN do cliente");
        assertTrue(lifecycleMetric(destinationId, "reopen.fromJournal") >= 1L);

        int destinationIndex = indexOf(destinationId);
        NgrrdStorageNode restarted = harness.restartStorageNode(destinationIndex);
        harness.awaitMeshStable();
        awaitTrue(destinationId + " com a réplica do catálogo reconvergida", () -> isActiveOn(restarted, boundKey,
                destinationId));
        assertEquals(SeriesStatus.OK, rawWrite(destinationId, boundKey, 2), "escrita no destino reiniciado sem OPEN");
        assertEquals(1L, lifecycleMetric(destinationId, "reopen.fromJournal"));
        assertEquals(0L, lifecycleMetric(destinationId, "notOpen.restart"));

        // ---- origem sem vínculo: vínculo nulo no destino, e o cliente reabre
        NgrrdHandle unbound = client.open(yaml, tags("unbound"));
        String unboundKey = unbound.seriesKey();
        writeStep(unbound, 0);
        unbound.checkpoint();
        String unboundSourceId = ownerOf(unboundKey);
        NgrrdStorageNode unboundSource = node(unboundSourceId);
        SeriesLifecycleJournal sourceJournal = unboundSource.registry().lifecycle().journal();
        awaitTrue("vínculo durável na origem", () -> sourceJournal.get(unboundKey).definition() != null);
        // Simula uma origem sem vínculo (8.15, ou série fria sem OPEN depois do upgrade): o CLOSE do cliente tira o
        // vínculo em memória, e o do journal é zerado à mão.
        unbound.close();
        sourceJournal.putWithDefinition(unboundKey, sourceJournal.get(unboundKey).withDefinition(null));
        awaitTrue("origem sem vínculo", () -> unboundSource.registry().definitionRef(unboundKey).isEmpty());
        String unboundDestinationId = destinationFor(unboundSourceId);
        migrate(unboundKey, unboundSourceId, unboundDestinationId);

        SeriesLifecycleJournal.Entry unboundEntry = node(unboundDestinationId).registry().lifecycle().journal()
                .get(unboundKey);
        assertNotNull(unboundEntry);
        assertNull(unboundEntry.definition(), "D28: origem sem vínculo grava vínculo nulo no destino");
        assertEquals(SeriesStatus.NOT_OPEN, rawWrite(unboundDestinationId, unboundKey, 1));

        NgrrdHandle reopened = client.open(yaml, tags("unbound"));
        assertEquals(unboundKey, reopened.seriesKey());
        writeStep(reopened, 2);
        reopened.checkpoint();
        assertEquals(0L, client.metrics().samplesFailed());
        client.close();
    }

    @Test
    void epochLevadoNaMigracaoSobreviveAQuedaDoDestinoECercaOOpenDeEpochMenor(@TempDir Path base) throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        NgrrdClusterClient client = harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(30))
                .closeTimeout(Duration.ofSeconds(20)));
        NgrrdHandle handle = client.open(yaml, tags("fenced"));
        String seriesKey = handle.seriesKey();
        writeStep(handle, 0);
        handle.checkpoint();
        String sourceId = ownerOf(seriesKey);
        // Um escritor com epoch 7 na origem (OPEN direto, como o de um cliente com WriterOptions).
        SeriesStatusResponse raised = rawOpen(sourceId, seriesKey, yaml, 7L);
        assertEquals(SeriesStatus.OK, raised.status(), raised.message());
        assertEquals(7L, node(sourceId).registry().lifecycle().journal().get(seriesKey).writerEpoch());

        String destinationId = destinationFor(sourceId);
        migrate(seriesKey, sourceId, destinationId);
        assertEquals(7L, node(destinationId).registry().lifecycle().journal().get(seriesKey).writerEpoch());

        // Queda abrupta do destino logo depois do MIGRATE_COMMIT: o commit em grupo pendente se perde, mas o epoch
        // recebido já estava durável quando o destino respondeu COMMITTED.
        NgrrdStorageNode restarted = harness.restartStorageNodeAfter(indexOf(destinationId),
                NodeTestHooks::closeAbruptly);
        harness.awaitMeshStable();
        awaitTrue(destinationId + " com a réplica do catálogo reconvergida",
                () -> isActiveOn(restarted, seriesKey, destinationId));
        assertEquals(7L, restarted.registry().lifecycle().journal().get(seriesKey).writerEpoch());

        SeriesStatusResponse fenced = rawOpen(destinationId, seriesKey, yaml, 5L);
        assertEquals(SeriesStatus.FENCED, fenced.status(), fenced.message());
        assertEquals(7L, fenced.writerEpoch());
        SeriesStatusResponse current = rawOpen(destinationId, seriesKey, yaml, 7L);
        assertEquals(SeriesStatus.OK, current.status(), current.message());
        client.close();
    }

    /** OPEN direto ao nó, com epoch, enviado por outro storage node. */
    private SeriesStatusResponse rawOpen(String targetId, String seriesKey, String yaml, long writerEpoch) {
        NgrrdStorageNode sender = harness.nodes().stream().filter(n -> !n.nodeId().equals(targetId)).findFirst()
                .orElseThrow();
        return sender.rpc().call(NodeId.of(targetId), Commands.OPEN,
                new OpenRequest(seriesKey, yaml, tags("fenced"), null, null, null, null, writerEpoch),
                SeriesStatusResponse.class);
    }

    private void migrate(String seriesKey, String sourceId, String destinationId) throws Exception {
        harness.awaitCatalogReplicaCaughtUp(destinationId);
        MigrationResult result = harness.leaderNode().migrationCoordinator()
                .migrate(seriesKey, sourceId, destinationId).get(60, TimeUnit.SECONDS);
        assertEquals(MigrationOutcome.COMPLETED, result.outcome(), result.reason());
        awaitTrue("placement forte em ACTIVE(" + destinationId + ")", () -> {
            var strong = harness.leaderNode().catalog().placementStrong(seriesKey);
            return strong.isPresent() && strong.get().state() == PlacementState.ACTIVE
                    && destinationId.equals(strong.get().ownerNodeId());
        });
        NgrrdStorageNode destination = node(destinationId);
        awaitTrue("réplica do destino em ACTIVE(" + destinationId + ")",
                () -> isActiveOn(destination, seriesKey, destinationId));
    }

    private static boolean isActiveOn(NgrrdStorageNode node, String seriesKey, String ownerId) {
        SeriesPlacement local = node.catalog().placementsLocal().get(seriesKey);
        return local != null && local.state() == PlacementState.ACTIVE && ownerId.equals(local.ownerNodeId());
    }

    /** {@code WRITE_BATCH} direto ao nó, enviado por outro storage node (sem cliente e sem OPEN). */
    private SeriesStatus rawWrite(String targetId, String seriesKey, int step) {
        NgrrdStorageNode sender = harness.nodes().stream().filter(n -> !n.nodeId().equals(targetId)).findFirst()
                .orElseThrow();
        WriteBatchResponse response = sender.rpc().call(NodeId.of(targetId), Commands.WRITE_BATCH,
                new WriteBatchRequest(List.of(new SeriesWrite(seriesKey, "in_octets", T0 + step * BASE_STEP_MS,
                        1_000d * (step + 1)))), WriteBatchResponse.class);
        return response.statusBySeries().get(seriesKey);
    }

    /** Um destino que não é o líder (o restart do destino não provoca eleição) nem a origem. */
    private String destinationFor(String sourceId) {
        return harness.nodes().stream()
                .filter(n -> !n.nodeId().equals(sourceId) && !n.isLeader())
                .map(NgrrdStorageNode::nodeId)
                .findFirst().orElseThrow();
    }

    private String ownerOf(String seriesKey) {
        return harness.leaderNode().catalog().placementStrong(seriesKey).orElseThrow().ownerNodeId();
    }

    private long lifecycleMetric(String nodeId, String name) {
        Map<String, Long> metrics = node(nodeId).metricsSnapshot().lifecycleMetrics();
        Long value = metrics.get(name);
        assertNotNull(value, name + " ausente em " + metrics);
        return value;
    }

    private NgrrdStorageNode node(String nodeId) {
        return harness.nodes().get(indexOf(nodeId));
    }

    private int indexOf(String nodeId) {
        for (int i = 0; i < harness.nodes().size(); i++) {
            if (harness.nodes().get(i).nodeId().equals(nodeId)) {
                return i;
            }
        }
        throw new AssertionError("nó desconhecido: " + nodeId);
    }

    private static Map<String, String> tags(String device) {
        return Map.of("deviceId", device, "interfaceId", "eth0", "region", "br-sp", "vendor", "x", "role", "core");
    }

    private static void writeStep(NgrrdHandle handle, int step) {
        long ts = T0 + step * BASE_STEP_MS;
        handle.write("in_octets", new Sample(ts, 1_000d * (step + 1)));
        handle.write("out_octets", new Sample(ts, 500d * (step + 1)));
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100L);
        }
        if (!condition.getAsBoolean()) {
            fail("Condição não satisfeita a tempo (" + AWAIT_TIMEOUT + "): " + description);
        }
    }
}
