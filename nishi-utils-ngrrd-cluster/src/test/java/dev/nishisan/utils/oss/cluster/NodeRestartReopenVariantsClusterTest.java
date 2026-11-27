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
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.DefinitionSettings;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.node.StorageRequestHandler;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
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
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Variantes do cenário 1 de §12.2 da spec 8.16: o dono reinicia (a) e sobe sem líder visível para a barreira de
 * dono, ou (b) cai de forma abrupta com vínculos ainda na janela do commit em grupo.
 */
@Timeout(value = 600, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class NodeRestartReopenVariantsClusterTest {

    private static final long BASE_STEP_MS = 300_000L;
    private static final long T0 = 1_700_000_000_000L - (1_700_000_000_000L % BASE_STEP_MS);
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(120);

    private NgrrdClusterTestHarness harness;
    private String yaml;

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
        }
    }

    /**
     * Subida sem líder: enquanto a barreira não consegue confirmar o dono, a série responde {@code NOT_OPEN} e nada é
     * reaberto pelo journal; com o líder de volta, a mesma escrita reabre pelo journal.
     */
    @Test
    void semLiderNaSubidaRespondeNotOpenEReabrePeloJournalQuandoOLiderVolta(@TempDir Path base) throws Exception {
        start(base, Duration.ofMillis(200));
        NgrrdClusterClient client = connect();
        List<NgrrdHandle> handles = openSeries(client, "nl", 60);
        writeStep(handles, 0);
        client.flushAll();
        int index = nonLeaderIndex();
        String nodeId = harness.nodes().get(index).nodeId();
        List<String> owned = ownedBy(nodeId);
        assertFalse(owned.isEmpty(), "o nó reiniciado precisa ser dono de alguma série");

        AtomicBoolean noLeader = new AtomicBoolean(true);
        NgrrdStorageNode restarted = harness.restartStorageNode(index, config -> { },
                delegate -> new LeaderlessLookup(delegate, noLeader));
        harness.awaitMeshStable();
        awaitTrue("réplica local reconvergida", () -> restarted.catalog().placementsLocal().size() == 60);
        NgrrdStorageNode peer = harness.nodes().get(index == 0 ? 1 : 0);

        WriteBatchResponse blocked = writeDirect(peer, nodeId, owned, 1);
        owned.forEach(key -> assertEquals(SeriesStatus.NOT_OPEN, blocked.statusBySeries().get(key), key));
        Map<String, Long> during = restarted.metricsSnapshot().lifecycleMetrics();
        assertEquals(0L, during.get("reopen.fromJournal"), "lifecycle=" + during);
        assertEquals((long) owned.size(), during.get("reopen.ownerRefused"), "lifecycle=" + during);
        assertEquals(0L, during.get("notOpen.restart"), "o vínculo persistido existe: a causa é reopenFailed");
        owned.forEach(key -> assertFalse(restarted.registry().isOpen(key), key));

        noLeader.set(false);
        WriteBatchResponse reopened = writeDirect(peer, nodeId, owned, 1);
        owned.forEach(key -> assertEquals(SeriesStatus.OK, reopened.statusBySeries().get(key), key));
        Map<String, Long> after = restarted.metricsSnapshot().lifecycleMetrics();
        assertEquals((long) owned.size(), after.get("reopen.fromJournal"), "lifecycle=" + after);
        assertEquals((long) owned.size(), after.get("reopen.ownerConfirmations"), "lifecycle=" + after);
        client.close();
    }

    /**
     * Queda abrupta com vínculos na janela: as séries com vínculo já durável reabrem pelo journal; as da janela
     * perdida respondem {@code NOT_OPEN}, o cliente reabre, e nenhum vínculo fica corrompido.
     */
    @Test
    void quedaAbruptaReabrePeloJournalOQueEraDuravelEOClienteReabreOResto(@TempDir Path base) throws Exception {
        // Janela de 1 h: nada é gravado em grupo até o close (ou a queda) do nó.
        start(base, Duration.ofHours(1));
        NgrrdClusterClient client = connect();
        List<NgrrdHandle> durable = openSeries(client, "dur", 60);
        writeStep(durable, 0);
        client.flushAll();
        int index = nonLeaderIndex();
        String nodeId = harness.nodes().get(index).nodeId();
        // Restart limpo: o close drena a janela, e os vínculos das séries "dur" ficam duráveis.
        harness.restartStorageNode(index);
        harness.awaitMeshStable();

        List<NgrrdHandle> windowed = openSeries(client, "win", 60);
        writeStep(windowed, 0);
        client.flushAll();
        List<String> durableOwned = ownedBy(nodeId).stream().filter(key -> key.contains("dur")).toList();
        List<String> windowOwned = ownedBy(nodeId).stream().filter(key -> key.contains("win")).toList();
        assertFalse(durableOwned.isEmpty(), "o nó precisa ser dono de séries com vínculo durável");
        assertFalse(windowOwned.isEmpty(), "o nó precisa ser dono de séries com vínculo na janela");

        NgrrdStorageNode restarted = harness.restartStorageNodeAfter(index, NodeTestHooks::closeAbruptly);
        harness.awaitMeshStable();
        awaitTrue("réplica local reconvergida", () -> restarted.catalog().placementsLocal().size() == 120);
        String hash = DefinitionHash.hex(yaml);
        SeriesLifecycleJournal journal = restarted.registry().lifecycle().journal();
        durableOwned.forEach(key -> assertEquals(hash, journal.get(key).definition().definitionHash(), key));
        windowOwned.forEach(key -> assertEquals(null, journal.get(key).definition(),
                "vínculo da janela perdido na queda: " + key));

        List<NgrrdHandle> all = new ArrayList<>(durable);
        all.addAll(windowed);
        writeStep(all, 1);
        client.flushAll();
        Map<String, Long> lifecycle = restarted.metricsSnapshot().lifecycleMetrics();
        assertEquals((long) durableOwned.size(), lifecycle.get("reopen.fromJournal"), "lifecycle=" + lifecycle);
        assertTrue(lifecycle.get("notOpen.restart") >= windowOwned.size(), "lifecycle=" + lifecycle);
        assertEquals(0L, client.metrics().samplesFailed());
        // Nenhum vínculo corrompido: as duráveis seguem com o hash do YAML; as da janela voltam sem vínculo ou com ele.
        for (String key : durableOwned) assertEquals(hash, journal.get(key).definition().definitionHash(), key);
        for (String key : windowOwned) {
            var definition = journal.get(key).definition();
            assertTrue(definition == null || hash.equals(definition.definitionHash()), key + " -> " + definition);
            assertTrue(restarted.registry().isOpen(key), "o OPEN do cliente reabriu " + key);
        }
        client.close();
    }

    private void start(Path base, Duration commitInterval) throws Exception {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false)
                .definitions(new DefinitionSettings(true, commitInterval, 10_000, 262_144, Duration.ofHours(24))));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
    }

    private NgrrdClusterClient connect() {
        return harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(10))
                .retryTimeout(Duration.ofSeconds(60))
                .closeTimeout(Duration.ofSeconds(60)));
    }

    private List<NgrrdHandle> openSeries(NgrrdClusterClient client, String prefix, int count) {
        List<NgrrdHandle> handles = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            handles.add(client.open(yaml, Map.of("deviceId", prefix + i, "interfaceId", "eth0",
                    "region", "br-sp", "vendor", "x", "role", "core")));
        }
        return handles;
    }

    private int nonLeaderIndex() {
        for (int i = 0; i < harness.nodes().size(); i++) {
            if (!harness.nodes().get(i).isLeader()) {
                return i;
            }
        }
        throw new AssertionError("todos os nós se dizem líderes");
    }

    private List<String> ownedBy(String nodeId) {
        List<String> owned = new ArrayList<>();
        for (Map.Entry<String, SeriesPlacement> placement : harness.leaderNode().catalog().placementsLocal().entrySet()) {
            if (placement.getValue().isOwnedBy(nodeId)) owned.add(placement.getKey());
        }
        return owned;
    }

    private static WriteBatchResponse writeDirect(NgrrdStorageNode from, String target, List<String> keys, int step) {
        List<SeriesWrite> writes = new ArrayList<>(keys.size());
        for (String key : keys) writes.add(new SeriesWrite(key, "in_octets", T0 + step * BASE_STEP_MS, 1_000d));
        return from.rpc().call(NodeId.of(target), Commands.WRITE_BATCH, new WriteBatchRequest(writes),
                WriteBatchResponse.class);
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

    /** Sem líder para a barreira enquanto a flag estiver ligada; o resto delega. */
    private record LeaderlessLookup(StorageRequestHandler.PlacementLookup delegate, AtomicBoolean noLeader)
            implements StorageRequestHandler.PlacementLookup {

        @Override public Optional<SeriesPlacement> placementLocal(String key) {
            return delegate.placementLocal(key);
        }

        @Override public Optional<SeriesPlacement> placementStrong(String key) {
            return delegate.placementStrong(key);
        }

        @Override public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> keys, Duration maxWait) {
            if (noLeader.get()) throw new IllegalStateException("sem líder (teste)");
            return delegate.placementsAtLeader(keys, maxWait);
        }

        @Override public boolean localIsAuthoritative() {
            return delegate.localIsAuthoritative();
        }

        @Override public boolean leaderKnown() {
            return !noLeader.get() && delegate.leaderKnown();
        }
    }
}
