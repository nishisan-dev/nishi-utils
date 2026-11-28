package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.*;
import dev.nishisan.utils.oss.cluster.catalog.*;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.SeriesDeleteHandler;
import dev.nishisan.utils.oss.cluster.protocol.*;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(180)
class SeriesDeleteClusterTest {
    @TempDir Path base;
    private static Map<String, String> tags(String device) {
        return Map.of("deviceId", device, "interfaceId", "eth0", "region", "br-sp", "vendor", "x", "role", "core");
    }
    private static String key(String device) { return "device:" + device + "/iface:eth0"; }
    private String yaml() throws Exception { return Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml")); }
    private NgrrdStorageNode owner(NgrrdClusterTestHarness h, String key) {
        String id = h.leaderNode().catalog().placementStrong(key).orElseThrow().ownerNodeId();
        return h.nodes().stream().filter(n -> n.config().nodeId().equals(id)).findFirst().orElseThrow();
    }
    @Test void deletionBatchGenerationAndRestart() throws Exception {
        var migrationReady = new CountDownLatch(1);
        var releaseMigration = new CountDownLatch(1);
        var hook = new MigrationCoordinator.MigrationHooks() {
            @Override public void beforeStart(String seriesKey, String migrationId) {
                migrationReady.countDown();
                try {
                    if (!releaseMigration.await(30, TimeUnit.SECONDS)) throw new IllegalStateException("migration test release timed out");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        };
        try (var h = NgrrdClusterTestHarness.start(base, 3, b -> b.rebalanceEnabled(false), index -> hook)) {
            h.awaitLeader(); h.awaitMeshStable(); h.awaitNodeStatuses(3);
            var client = h.connectClient(b -> b.retryTimeout(Duration.ofSeconds(30)));
            var producer = h.connectClient(b -> b.retryTimeout(Duration.ofSeconds(30)));
            NgrrdHandle deleted = producer.open(yaml(), tags("deleted"));
            NgrrdHandle recent = producer.open(yaml(), tags("recent"));
            NgrrdHandle migrating = producer.open(yaml(), tags("migrating"));
            long now = System.currentTimeMillis();
            deleted.write("in_octets", new Sample(now, 10)); deleted.checkpoint();
            recent.write("in_octets", new Sample(now - Duration.ofDays(40).toMillis(), 20)); recent.checkpoint();
            NgrrdStorageNode storage = owner(h, key("deleted"));
            var oldPlacement = h.leaderNode().catalog().placementStrong(key("deleted")).orElseThrow();
            byte[] duplicate = storage.volume().storage().get("series/" + key("deleted") + ".ngrr").orElseThrow();
            for (var copy : h.nodes()) if (copy != storage) copy.volume().storage().put("series/" + key("deleted") + ".ngrr", duplicate);
            long used = Arrays.stream(storage.volume().stats().shardUsedBytes()).sum();
            long cutoff = storage.registry().lifecycle().journal().get(key("deleted")).receivedThrough() + 1;
            var migrationPlacement = h.leaderNode().catalog().placementStrong(key("migrating")).orElseThrow();
            String target = h.nodes().stream().map(n -> n.config().nodeId()).filter(id -> !id.equals(migrationPlacement.ownerNodeId())).findFirst().orElseThrow();
            h.awaitCatalogReplicaCaughtUp(target);
            var migration = h.leaderNode().migrationCoordinator().migrate(key("migrating"), migrationPlacement.ownerNodeId(), target);
            assertTrue(migrationReady.await(20, TimeUnit.SECONDS), "real migration must reserve its placement before deletion");
            Map<String, DeleteResult> results;
            try {
                results = client.deleteSeriesBatch(new LinkedHashMap<>(Map.of(
                        key("deleted"), new DeletePrecondition(cutoff), key("recent"), new DeletePrecondition(now),
                        key("migrating"), new DeletePrecondition(cutoff), "absent", new DeletePrecondition(now))));
                // Measure reclamation before the unrelated migration can allocate in this volume.
                assertFalse(storage.volume().storage().exists("series/" + key("deleted") + ".ngrr"));
                assertTrue(Arrays.stream(storage.volume().stats().shardUsedBytes()).sum() < used);
            } finally {
                releaseMigration.countDown();
            }
            assertEquals(DeleteStatus.DELETED, results.get(key("deleted")).status(), results.toString());
            assertEquals(DeleteStatus.REFUSED_RECENT_WRITE, results.get(key("recent")).status());
            assertEquals(DeleteStatus.REFUSED_MIGRATING, results.get(key("migrating")).status());
            assertEquals(DeleteStatus.NOT_FOUND, results.get("absent").status());
            assertEquals(MigrationCoordinator.MigrationOutcome.COMPLETED, migration.get(60, TimeUnit.SECONDS).outcome());
            for (var copy : h.nodes()) assertFalse(copy.volume().storage().exists("series/" + key("deleted") + ".ngrr"));
            assertFalse(client.exists(key("deleted")));
            assertTrue(h.leaderNode().catalog().placementStrong(key("deleted")).isEmpty());
            assertEquals(DeleteStatus.NOT_FOUND, client.deleteSeries(key("deleted"), new DeletePrecondition(cutoff)).status());
            // Só o coordenador (líder) conta a exclusão: uma operação concluída em todo o cluster.
            long completed = h.nodes().stream()
                    .mapToLong(n -> n.metricsSnapshot().lifecycleMetrics().getOrDefault("seriesDelete.completed", 0L)).sum();
            assertEquals(1L, completed);
            var stale = assertThrows(NgrrdClusterException.class, deleted::checkpoint);
            assertEquals(ErrorCode.SERIES_DELETED, stale.code());
            assertEquals(ErrorCode.SERIES_DELETED, assertThrows(NgrrdClusterException.class,
                    () -> deleted.write("in_octets", new Sample(now + 1, 11))).code());
            int index = h.nodes().indexOf(storage);
            h.restartStorageNode(index); h.awaitMeshStable(); h.awaitNodeStatuses(3);
            assertTrue(h.leaderNode().catalog().placementStrong(key("deleted")).isEmpty());
            assertFalse(h.nodes().get(index).volume().storage().exists("series/" + key("deleted") + ".ngrr"));
            var recreated = producer.open(yaml(), tags("deleted"));
            recreated.write("in_octets", new Sample(now + 300_000, 100)); recreated.checkpoint();
            assertNotEquals(oldPlacement.generationId(), h.leaderNode().catalog().placementStrong(key("deleted")).orElseThrow().generationId());
            assertEquals(ErrorCode.SERIES_DELETED, assertThrows(NgrrdClusterException.class, deleted::checkpoint).code());
        }
    }
    @Test void lostCatalogQuarantinesAndExplicitAdoptionPreservesData() throws Exception {
        try (var h = NgrrdClusterTestHarness.start(base, 3, b -> b.rebalanceEnabled(false))) {
            h.awaitLeader(); h.awaitMeshStable(); h.awaitNodeStatuses(3);
            var client = h.connectClient(b -> b.retryTimeout(Duration.ofSeconds(20)));
            var handle = client.open(yaml(), tags("quarantine"));
            handle.write("in_octets", new Sample(System.currentTimeMillis(), 42)); handle.checkpoint();
            var storage = owner(h, key("quarantine"));
            handle.close();
            byte[] before = storage.volume().storage().get("series/" + key("quarantine") + ".ngrr").orElseThrow();
            h.leaderNode().catalog().removePlacement(key("quarantine"));
            for (var node : h.nodes()) {
                node.localReconciler().reconcileOnce(); node.localReconciler().reconcileOnce();
            }
            assertEquals(ErrorCode.QUARANTINED, assertThrows(NgrrdClusterException.class,
                    () -> client.open(yaml(), tags("quarantine"))).code());
            assertTrue(h.leaderNode().catalog().placementStrong(key("quarantine")).isEmpty());
            var report = client.reconcile(storage.config().nodeId(), new ReconcileRequest(ReconcileRequest.Action.REPORT, null));
            assertEquals("QUARANTINED", report.results().get(key("quarantine")));
            assertTrue(report.quarantinedBytes() > 0);
            for (var node : h.nodes()) client.reconcile(node.config().nodeId(), new ReconcileRequest(ReconcileRequest.Action.ADOPT, null));
            assertArrayEquals(before, storage.volume().storage().get("series/" + key("quarantine") + ".ngrr").orElseThrow());
            var restored = client.open(yaml(), tags("quarantine"));
            restored.write("in_octets", new Sample(System.currentTimeMillis() + 300_000, 52)); restored.checkpoint();
            assertTrue(h.leaderNode().catalog().placementStrong(key("quarantine")).isPresent());
        }
    }

    /**
     * Reserva de exclusão confirmada para uma chave que nenhum nó tem (sem journal e sem objeto em todos): é o estado
     * real de uma reserva ressuscitada. O laço de recuperação do líder sonda, pula todos e conclui.
     */
    @Test void reservaConfirmadaSemDadosEmNenhumNoConcluiPelaRecuperacao() throws Exception {
        try (var h = NgrrdClusterTestHarness.start(base, 3, b -> b.rebalanceEnabled(false));
             var pending = LogCapture.of(Level.WARNING, "NGRRD_DELETE_PENDING")) {
            h.awaitLeader(); h.awaitMeshStable(); h.awaitNodeStatuses(3);
            var client = h.connectClient(b -> b.retryTimeout(Duration.ofSeconds(30)));
            String key = key("ghost");
            List<String> participants = h.nodes().stream().map(n -> n.config().nodeId()).sorted().toList();
            NgrrdStorageNode leader = h.leaderNode();
            String owner = participants.get(0);
            long now = System.currentTimeMillis();
            SeriesPlacement reservation = SeriesPlacement.active(owner, now - 3_600_000L).withDeletion(
                    new SeriesDeletion("op-ghost", now - 3_600_000L, participants, true), now);
            leader.catalog().putPlacement(key, reservation);
            leader.catalog().notePendingDeletion(key);

            await("exclusão concluída pela recuperação", () -> leader.catalog().placementStrong(key).isEmpty());

            // find lê primeiro a réplica local (eventual) do cliente: a remoção chega a ela com atraso.
            await("cliente vê a série removida", () -> client.find(key).isEmpty());
            assertTrue(metric(h, "seriesDelete.participantSkipped") > 0);
            assertEquals(1L, metric(h, "seriesDelete.completed"));
            assertEquals(0L, metric(h, "seriesDelete.conflicted"));
            assertTrue(pending.messages().isEmpty(), pending.messages().toString());
            var ownerNode = h.nodes().stream().filter(n -> n.config().nodeId().equals(owner)).findFirst().orElseThrow();
            // O reconciliador lê a réplica local (eventual) do dono: a remoção chega a ela com atraso.
            await("remoção na réplica local do dono", () -> ownerNode.catalog().placementLocal(key).isEmpty());
            assertEquals(0, ownerNode.localReconciler().reconcileOnce().missing(), "sem MISSING_SERIES");
            // A chave volta a aceitar PLACE e OPEN.
            NgrrdHandle recreated = client.open(yaml(), tags("ghost"));
            recreated.write("in_octets", new Sample(now, 1)); recreated.checkpoint();
            assertNotEquals(reservation.generationId(), leader.catalog().placementStrong(key).orElseThrow().generationId());
        }
    }

    /**
     * Reserva confirmada de outra geração sobre uma série viva: o dono tem os bytes da geração real. O líder para com
     * {@code NGRRD_DELETE_STUCK}, preserva o objeto e mantém o gauge {@code seriesDelete.conflicted}.
     */
    @Test void reservaDeOutraGeracaoSobreSerieVivaParaEAlarma() throws Exception {
        try (var h = NgrrdClusterTestHarness.start(base, 3, b -> b.rebalanceEnabled(false));
             var stuck = LogCapture.of(Level.SEVERE, "NGRRD_DELETE_STUCK")) {
            h.awaitLeader(); h.awaitMeshStable(); h.awaitNodeStatuses(3);
            var client = h.connectClient(b -> b.retryTimeout(Duration.ofSeconds(30)));
            String key = key("live");
            NgrrdHandle handle = client.open(yaml(), tags("live"));
            long now = System.currentTimeMillis();
            handle.write("in_octets", new Sample(now, 5)); handle.checkpoint();
            handle.close();
            NgrrdStorageNode leader = h.leaderNode();
            NgrrdStorageNode storage = owner(h, key);
            String object = "series/" + key + ".ngrr";
            byte[] before = storage.volume().storage().get(object).orElseThrow();
            var live = leader.catalog().placementStrong(key).orElseThrow();
            List<String> participants = h.nodes().stream().map(n -> n.config().nodeId()).sorted().toList();
            SeriesPlacement other = new SeriesPlacement(live.ownerNodeId(), null, PlacementState.ACTIVE, null,
                    live.createdAtEpochMs(), now, live.geometryId(), live.geometryConfirmed(), live.definitionName(),
                    UUID.randomUUID().toString(), new SeriesDeletion("op-conflict", now, participants, true));
            leader.catalog().putPlacement(key, other);
            leader.catalog().notePendingDeletion(key);

            await("alarme de conflito", () -> !stuck.messages().isEmpty()
                    && metric(h, "seriesDelete.conflicted") == 1L);

            String alarm = stuck.messages().get(0);
            assertTrue(alarm.contains("motivo=GENERATION_CONFLICT") && alarm.contains("nó=" + storage.config().nodeId())
                    && alarm.contains("geraçãoLocal=" + live.generationId()), alarm);
            assertTrue(metric(h, "seriesDelete.attemptFailed.GENERATION_CONFLICT") >= 1L);
            assertEquals(0L, metric(h, "seriesDelete.completed"));
            assertArrayEquals(before, storage.volume().storage().get(object).orElseThrow(), "objeto preservado");
            var current = leader.catalog().placementStrong(key).orElseThrow();
            assertEquals(other.generationId(), current.generationId(), "a reserva continua pendente");
            assertNotNull(current.deletion());
        }
    }

    /** Soma da métrica em todos os nós: só o líder conta, e a soma não depende de quem ele é no momento. */
    private static long metric(NgrrdClusterTestHarness h, String name) {
        return h.nodes().stream().mapToLong(n -> n.metricsSnapshot().lifecycleMetrics().getOrDefault(name, 0L)).sum();
    }

    private static void await(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) fail("tempo esgotado aguardando " + description);
            Thread.sleep(100);
        }
    }

    /** Mensagens de um nível e prefixo emitidas pelo logger de {@link SeriesDeleteHandler} (todos os nós do processo). */
    private static final class LogCapture extends Handler implements AutoCloseable {
        private static final Logger LOGGER = Logger.getLogger(SeriesDeleteHandler.class.getName());
        private final Level level;
        private final String prefix;
        private final List<String> messages = new CopyOnWriteArrayList<>();

        private LogCapture(Level level, String prefix) { this.level = level; this.prefix = prefix; }

        static LogCapture of(Level level, String prefix) {
            LogCapture capture = new LogCapture(level, prefix);
            LOGGER.addHandler(capture);
            return capture;
        }

        List<String> messages() { return messages; }

        @Override public void publish(LogRecord record) {
            if (record.getLevel() == level && record.getMessage() != null && record.getMessage().startsWith(prefix))
                messages.add(record.getMessage());
        }

        @Override public void flush() { }

        @Override public void close() { LOGGER.removeHandler(this); }
    }
}
