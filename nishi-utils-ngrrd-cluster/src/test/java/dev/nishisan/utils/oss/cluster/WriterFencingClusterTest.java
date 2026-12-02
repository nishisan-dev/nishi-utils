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

import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.WriterOptions;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationOutcome;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Cenário 4 de §12.2 da spec 8.16 (T7): cerca por escritor de ponta a ponta, com nós reais em processo.
 * <ul>
 *   <li>A (epoch 5) × B (6): A recebe {@code FENCED} e B grava;</li>
 *   <li>o epoch sobrevive ao restart do dono e vai na migração;</li>
 *   <li>delete e recriação zeram o epoch, e a escrita velha de A é barrada pela geração;</li>
 *   <li>B com amostras pendentes sob 6 e {@code open(7)}: a drenagem envia as de 6 antes do OPEN com 7, sem falha
 *       (D31).</li>
 * </ul>
 */
@Timeout(value = 300, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class WriterFencingClusterTest {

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
    void zumbiECercadoOEpochSobreviveAoRestartEAMigracaoEOOpenMaiorDrenaAntes(@TempDir Path base)
            throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        NgrrdClusterClient writerA = connect();
        // B segura as amostras no buffer (lote grande, sem flush por tempo): só barreiras e a drenagem enviam.
        NgrrdClusterClient writerB = harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(30))
                .closeTimeout(Duration.ofSeconds(20))
                .batchMaxSamples(10_000)
                .batchMaxDelay(Duration.ofMinutes(10)));

        // ---- A (5) × B (6)
        NgrrdHandle a5 = open(writerA, yaml, "zombie", 5L);
        String seriesKey = a5.seriesKey();
        writeStep(a5, 0);
        a5.checkpoint();
        NgrrdHandle b6 = open(writerB, yaml, "zombie", 6L);
        writeStep(b6, 1);
        b6.checkpoint();
        writeStep(a5, 2);
        NgrrdClusterException fenced = assertThrows(NgrrdClusterException.class, a5::checkpoint);
        assertEquals(ErrorCode.FENCED, fenced.code(), fenced.getMessage());
        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class, () -> writeStep(a5, 3)).code());
        assertTrue(writerA.metrics().fenced() >= 2L, "amostras de A cercadas: " + writerA.metrics().fenced());
        writeStep(b6, 3);
        b6.checkpoint();
        assertEquals(0L, writerB.metrics().samplesFailed());

        // ---- o epoch sobrevive ao restart do dono
        String ownerId = ownerOf(seriesKey);
        NgrrdStorageNode restarted = harness.restartStorageNode(indexOf(ownerId));
        harness.awaitMeshStable();
        awaitTrue(ownerId + " com a réplica do catálogo reconvergida", () -> isActiveOn(restarted, seriesKey, ownerId));
        assertEquals(6L, restarted.registry().lifecycle().journal().get(seriesKey).writerEpoch());
        NgrrdClusterException afterRestart = assertThrows(NgrrdClusterException.class,
                () -> open(writerA, yaml, "zombie", 5L));
        assertEquals(ErrorCode.FENCED, afterRestart.code(), afterRestart.getMessage());
        assertTrue(afterRestart.getMessage().contains("6"), afterRestart.getMessage());
        writeStep(b6, 4);
        b6.checkpoint();

        // ---- o epoch vai na migração
        String destinationId = destinationFor(ownerId);
        migrate(seriesKey, ownerId, destinationId);
        assertEquals(6L, node(destinationId).registry().lifecycle().journal().get(seriesKey).writerEpoch());
        NgrrdClusterException afterMigration = assertThrows(NgrrdClusterException.class,
                () -> open(writerA, yaml, "zombie", 5L));
        assertEquals(ErrorCode.FENCED, afterMigration.code(), afterMigration.getMessage());
        writeStep(b6, 5);
        b6.checkpoint();

        // ---- B com amostras pendentes sob 6 e open(7): a drenagem envia as de 6 antes do OPEN com 7
        long drainedBefore = writerB.metrics().fencingDrainedOnReopen();
        writeStep(b6, 6);
        writeStep(b6, 7);
        NgrrdHandle b7 = open(writerB, yaml, "zombie", 7L);
        assertSame(b6, b7, "o mesmo handle sobe o epoch");
        assertEquals(4L, writerB.metrics().fencingDrainedOnReopen() - drainedBefore,
                "as quatro amostras de 6 saíram na drenagem");
        writeStep(b7, 8);
        b7.checkpoint();
        assertEquals(7L, node(destinationId).registry().lifecycle().journal().get(seriesKey).writerEpoch());

        // ---- um leitor com WriterOptions é recusado e não cerca o escritor
        IllegalArgumentException reader = assertThrows(IllegalArgumentException.class, () -> writerA.open(yaml,
                tags("zombie"), Ngrrd.OpenOptions.defaults().withCreateIfMissing(false), WriterOptions.epoch(99L)));
        assertTrue(reader.getMessage().contains("WriterOptions exige handle gravável"), reader.getMessage());
        writeStep(b7, 9);
        b7.checkpoint();
        assertEquals(7L, node(destinationId).registry().lifecycle().journal().get(seriesKey).writerEpoch(),
                "o leitor recusado não subiu o epoch");
        assertEquals(0L, writerB.metrics().samplesFailed(), "nenhuma amostra de B falhou");
        assertEquals(0L, writerB.metrics().fenced());
        writerA.close();
        writerB.close();
    }

    @Test
    void deleteERecriacaoZeramOEpochEAEscritaVelhaEBarradaPelaGeracao(@TempDir Path base) throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        NgrrdClusterClient writerA = connect();
        NgrrdClusterClient admin = connect();

        NgrrdHandle a8 = open(writerA, yaml, "recreated", 8L);
        String seriesKey = a8.seriesKey();
        writeStep(a8, 0);
        a8.checkpoint();
        SeriesPlacement before = harness.leaderNode().catalog().placementStrong(seriesKey).orElseThrow();
        NgrrdStorageNode owner = node(before.ownerNodeId());
        assertEquals(8L, owner.registry().lifecycle().journal().get(seriesKey).writerEpoch());
        long cutoff = owner.registry().lifecycle().journal().get(seriesKey).receivedThrough() + 1;
        assertEquals(DeleteStatus.DELETED, admin.deleteSeries(seriesKey, new DeletePrecondition(cutoff)).status());

        // Geração nova: o epoch recomeça em 0, e um escritor com epoch 1 abre e grava.
        NgrrdHandle recreated = open(admin, yaml, "recreated", 1L);
        writeStep(recreated, 1);
        recreated.checkpoint();
        SeriesPlacement after = harness.leaderNode().catalog().placementStrong(seriesKey).orElseThrow();
        assertNotEquals(before.generationId(), after.generationId());
        assertEquals(1L, node(after.ownerNodeId()).registry().lifecycle().journal().get(seriesKey).writerEpoch());

        // A escrita velha de A (geração anterior, epoch 8) é barrada pela geração, não pelo epoch.
        NgrrdClusterException stale = assertThrows(NgrrdClusterException.class, () -> {
            writeStep(a8, 2);
            a8.checkpoint();
        });
        assertEquals(ErrorCode.SERIES_DELETED, stale.code(), stale.getMessage());
        assertEquals(0L, writerA.metrics().fenced());
        writerA.close();
        admin.close();
    }

    private NgrrdClusterClient connect() {
        return harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(30))
                .closeTimeout(Duration.ofSeconds(20)));
    }

    private static NgrrdHandle open(NgrrdClusterClient client, String yaml, String device, long epoch) {
        return client.open(yaml, tags(device), Ngrrd.OpenOptions.defaults(), WriterOptions.epoch(epoch));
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

    /** Um destino que não é o líder nem a origem. */
    private String destinationFor(String sourceId) {
        return harness.nodes().stream()
                .filter(n -> !n.nodeId().equals(sourceId) && !n.isLeader())
                .map(NgrrdStorageNode::nodeId)
                .findFirst().orElseThrow();
    }

    private String ownerOf(String seriesKey) {
        return harness.leaderNode().catalog().placementStrong(seriesKey).orElseThrow().ownerNodeId();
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
