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
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.node.StorageRequestHandler;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationOutcome;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Cenário 2 de §12.2 da spec 8.16 (A2): a origem de uma migração cai entre o {@code MIGRATE_FINISH} e o delete local
 * (a cópia sobrevive no volume dela) e volta com a réplica do catálogo atrasada, ainda dizendo {@code ACTIVE(origem)}.
 * O journal da origem continua com a entrada {@code ACTIVE} e o vínculo da série. A origem não pode reabrir a cópia
 * órfã: a barreira de dono confirma no líder, recebe o destino como dono e responde {@code WRONG_OWNER} com a dica;
 * as escritas do cliente vão ao destino.
 */
@Timeout(value = 300, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class StaleSourceRestartClusterTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(60);

    private NgrrdClusterTestHarness harness;

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void origemReiniciadaComCopiaEReplicaAtrasadaNaoReabreASerie(@TempDir Path base) throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        Map<String, String> tags = Map.of("deviceId", "stale-src", "interfaceId", "eth0",
                "region", "br-sp", "vendor", "x", "role", "core");
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitNodeStatuses(3);
        NgrrdClusterClient client = harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(30))
                .closeTimeout(Duration.ofSeconds(20)));

        NgrrdHandle handle = client.open(yaml, tags);
        String seriesKey = handle.seriesKey();
        long t0 = 1_700_000_000_000L;
        handle.write("in_octets", new Sample(t0, 1_000d));
        handle.write("out_octets", new Sample(t0, 500d));
        handle.checkpoint();

        SeriesPlacement before = harness.leaderNode().catalog().placementStrong(seriesKey).orElseThrow();
        String sourceId = before.ownerNodeId();
        int sourceIndex = indexOf(sourceId);
        String destinationId = harness.nodes().stream().map(NgrrdStorageNode::nodeId)
                .filter(id -> !id.equals(sourceId)).findFirst().orElseThrow();
        String objectKey = "series/" + seriesKey + ".ngrr";
        NgrrdStorageNode source = harness.nodes().get(sourceIndex);
        awaitTrue("vínculo durável no journal da origem", () -> {
            SeriesLifecycleJournal.Entry entry = source.registry().lifecycle().journal().get(seriesKey);
            return entry != null && entry.definition() != null;
        });
        byte[] image = source.volume().storage().get(objectKey).orElseThrow();

        harness.awaitCatalogReplicaCaughtUp(destinationId);
        MigrationResult migrated = harness.leaderNode().migrationCoordinator()
                .migrate(seriesKey, sourceId, destinationId).get(60, TimeUnit.SECONDS);
        assertEquals(MigrationOutcome.COMPLETED, migrated.outcome(), migrated.reason());
        awaitTrue("placement forte em ACTIVE(" + destinationId + ")", () -> {
            var strong = harness.leaderNode().catalog().placementStrong(seriesKey);
            return strong.isPresent() && strong.get().state() == PlacementState.ACTIVE
                    && destinationId.equals(strong.get().ownerNodeId());
        });
        awaitTrue("objeto apagado da origem", () -> !source.volume().storage().exists(objectKey));
        SeriesLifecycleJournal.Entry sourceEntry = source.registry().lifecycle().journal().get(seriesKey);
        assertEquals(SeriesLifecycleJournal.Phase.ACTIVE, sourceEntry.phase(),
                "a origem não apaga a própria entrada do journal depois do MIGRATE_FINISH");
        assertNotNull(sourceEntry.definition());

        // A origem "cai" antes do delete local: a cópia volta ao volume dela, e o processo novo sobe com a réplica do
        // catálogo presa no placement anterior à migração. Só o líder conhece o dono de verdade.
        NgrrdStorageNode restarted = harness.restartStorageNode(sourceIndex, config -> {
            try (BlobVolumeRegistry volumes = NgrrdBlob.registry().basePath(config.volumeDir())
                    .shardCount(config.shardCount()).segmentBytes(config.segmentBytes())
                    .initialShardCapacityBytes(config.initialShardCapacityBytes())
                    .volume(config.volumeName()).build()) {
                volumes.require(config.volumeName()).storage().put(objectKey, image);
            }
        }, delegate -> new StaleLocalReplica(delegate, seriesKey, before));
        harness.awaitMeshStable();
        assertTrue(restarted.volume().storage().exists(objectKey), "a cópia órfã está no volume da origem");

        // Um cliente com cache velho escreve direto na origem.
        WriteBatchResponse stale = harness.nodes().get(indexOf(destinationId)).rpc().call(NodeId.of(sourceId),
                Commands.WRITE_BATCH, new WriteBatchRequest(List.of(
                        new SeriesWrite(seriesKey, "in_octets", t0 + 300_000L, 2_000d))), WriteBatchResponse.class);
        assertEquals(SeriesStatus.WRONG_OWNER, stale.statusBySeries().get(seriesKey));
        assertEquals(destinationId, stale.ownerBySeries().get(seriesKey));
        assertFalse(restarted.registry().isOpen(seriesKey), "a origem não reabre a cópia órfã");
        Map<String, Long> lifecycle = restarted.metricsSnapshot().lifecycleMetrics();
        assertEquals(0L, lifecycle.get("reopen.fromJournal"), "lifecycle=" + lifecycle);
        // 8.16.0 (marca "cedida"): a origem cortou a migração com custódia e ficou marcada. A recusa vem da marca,
        // antes da barreira de dono, com a dica do destino; a barreira continua coberta para séries sem custódia.
        assertTrue(lifecycle.get("custody.refusals") >= 1L, "lifecycle=" + lifecycle);

        // O cliente normal segue pelo destino.
        long t1 = t0 + 300_000L;
        handle.write("in_octets", new Sample(t1, 2_000d));
        handle.write("out_octets", new Sample(t1, 1_000d));
        handle.checkpoint();
        assertFalse(restarted.registry().isOpen(seriesKey));
        SeriesResult result = handle.read("in_bps", new ViewQuery(Duration.ofDays(1), 300,
                ConsolidationFunction.AVERAGE, 500), t1 + 300_000L);
        assertTrue(result.points().stream().anyMatch(p -> Double.isFinite(p.value())), "resultado=" + result);
        assertEquals(0L, client.metrics().samplesFailed());
        client.close();
    }

    private int indexOf(String nodeId) {
        for (int i = 0; i < harness.nodes().size(); i++) {
            if (harness.nodes().get(i).nodeId().equals(nodeId)) {
                return i;
            }
        }
        throw new AssertionError("nó desconhecido: " + nodeId);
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

    /** Réplica local presa no placement anterior à migração para uma série; o resto delega. */
    private record StaleLocalReplica(StorageRequestHandler.PlacementLookup delegate, String seriesKey,
            SeriesPlacement stale) implements StorageRequestHandler.PlacementLookup {

        @Override public Optional<SeriesPlacement> placementLocal(String key) {
            return key.equals(seriesKey) ? Optional.of(stale) : delegate.placementLocal(key);
        }

        @Override public Optional<SeriesPlacement> placementStrong(String key) {
            return delegate.placementStrong(key);
        }

        @Override public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> keys, Duration maxWait) {
            return delegate.placementsAtLeader(keys, maxWait);
        }

        @Override public boolean localIsAuthoritative() {
            return delegate.localIsAuthoritative();
        }

        @Override public boolean leaderKnown() {
            return delegate.leaderKnown();
        }
    }
}
