package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStartRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Marca "cedida" em cluster real in-process (8.16.0, desenho da trilha A, §9 "Cluster"): FINISH perdido pela queda do
 * líder com o catálogo regredido depois, abort depois do FINISH, destino parado no corte e a volta A → B → A. A
 * regressão do catálogo é simulada por um {@code putPlacement} no líder (a perda real de cauda in-process não foi
 * verificada).
 */
@Timeout(value = 400, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CustodyMarkClusterTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(150);
    private static final long T0 = 1_700_000_000_000L;
    /**
     * Janela da varredura {@code resumeInFlight} do líder recém-eleito (20 tentativas de 500 ms em
     * {@code MigrationCoordinator}, mais folga para o fence do catálogo). Nela, todo {@code MIGRATING} sem
     * {@code COMMITTED} no destino é abortado; um {@code MIGRATING} gravado à mão pelo teste precisa vir depois dela.
     */
    private static final Duration LEADER_RESUME_SCAN_WINDOW = Duration.ofSeconds(15);
    private NgrrdClusterTestHarness harness;
    private NgrrdClusterClient client;
    private long leaderElectedAtMs;

    /**
     * Espera a varredura {@code resumeInFlight} do líder eleito na subida terminar: sem isso, o {@code MIGRATING} gravado
     * à mão, com o commit segurado pelo teste, é abortado pelo coordenador ({@code NGRRD_MIGRATION_BACKOFF
     * motivo=abortWithMark}), e o resolvedor da origem cerca e libera a marca com o destino ainda de pé.
     */
    private void awaitLeaderResumeScan() throws InterruptedException {
        long remainingMs = leaderElectedAtMs + LEADER_RESUME_SCAN_WINDOW.toMillis() - System.currentTimeMillis();
        if (remainingMs > 0) Thread.sleep(remainingMs);
    }

    @AfterEach
    void tearDown() {
        if (client != null) client.close();
        if (harness != null) harness.close();
    }

    @Test
    void finishPerdidoPelaQuedaDoLiderEOCatalogoRegredidoConvergemParaODestino(@TempDir Path base) throws Exception {
        BlockOnce hook = new BlockOnce();
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false), index -> hook);
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        client = connect();
        NgrrdHandle handle = openOnNonLeader();
        String key = handle.seriesKey();
        NgrrdStorageNode leader = harness.leaderNode();
        String src = owner(key);
        String dst = otherThan(leader.nodeId(), src);
        harness.awaitCatalogReplicaCaughtUp(dst);
        CompletableFuture<MigrationCoordinator.MigrationResult> migration =
                leader.migrationCoordinator().migrate(key, src, dst);
        assertTrue(hook.blocked.await(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS), "o destino confirmou COMMITTED");
        assertTrue(journal(src).get(key).marked(), "a origem está marcada desde o corte");
        String deadLeader = leader.nodeId();
        leader.close(); // o FINISH se perde com o líder
        awaitTrue("novo líder", () -> survivors(deadLeader).anyMatch(NgrrdStorageNode::isLeader));
        awaitTrue("o novo líder conclui (E1/poll) e o FINISH apaga a origem", () ->
                isActive(key, dst, deadLeader) && !node(src).volume().storage().exists(objectKey(key)));
        assertTrue(journal(src).get(key).marked(), "a marca fica depois do FINISH");
        migration.cancel(true);

        // Regressão do catálogo no líder novo: o placement volta para a origem marcada, sem objeto.
        NgrrdStorageNode newLeader = survivors(deadLeader).filter(NgrrdStorageNode::isLeader).findFirst().orElseThrow();
        SeriesPlacement onDst = newLeader.catalog().placementStrong(key).orElseThrow();
        newLeader.catalog().putPlacement(key, SeriesPlacement.reassigned(onDst, src, System.currentTimeMillis()));
        SeriesStatusResponse stale = node(dst).rpc().call(NodeId.of(src), Commands.OPEN, new OpenRequest(key, yaml(),
                tags(key), null, null, null, true), SeriesStatusResponse.class);
        assertEquals(SeriesStatus.MIGRATING, stale.status(), "a origem marcada recusa, sem recriar a série (4b)");
        awaitTrue("o resolvedor pede o reflip e o líder volta o placement para o destino",
                () -> isActive(key, dst, deadLeader));
        assertFalse(node(src).volume().storage().exists(objectKey(key)), "a origem nunca recria a série");
        writeAndCheckpoint(handle, 2);
        assertReadable(handle);
    }

    @Test
    void abortDepoisDoFinishMantemACopiaDoDestinoEOReflipVoltaParaEle(@TempDir Path base) throws Exception {
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        leaderElectedAtMs = System.currentTimeMillis();
        harness.awaitNodeStatuses(3);
        client = connect();
        NgrrdHandle handle = openOnNonLeader();
        String key = handle.seriesKey();
        String src = owner(key);
        String dst = otherThan(harness.leaderNode().nodeId(), src);
        harness.awaitCatalogReplicaCaughtUp(dst);
        awaitLeaderResumeScan();
        String id = UUID.randomUUID().toString();
        SeriesPlacement active = placement(key);
        SeriesPlacement migrating = SeriesPlacement.migrating(active, dst, id, System.currentTimeMillis());
        put(key, migrating);
        assertEquals(MigrateStatus.OK, call(src, Commands.MIGRATE_START, new MigrateStartRequest(key, id, dst)).status());
        awaitTrue("COMMITTED no destino", () -> statusOrNull(dst, key, id) == MigrateStatus.COMMITTED);
        put(key, SeriesPlacement.completed(migrating, System.currentTimeMillis()));
        call(src, Commands.MIGRATE_FINISH, new MigrateControlRequest(key, id));
        awaitTrue("FINISH apagou a origem", () -> !node(src).volume().storage().exists(objectKey(key)));

        // Um líder atrasado aborta a migração já concluída: reverte o catálogo e manda ABORT aos dois lados.
        put(key, SeriesPlacement.aborted(migrating, System.currentTimeMillis()));
        MigrateResponse atSource = call(src, Commands.MIGRATE_ABORT, new MigrateControlRequest(key, id));
        assertTrue(atSource.declaresCeded(), "a origem declara a marca");
        call(dst, Commands.MIGRATE_ABORT, new MigrateControlRequest(key, id));
        assertTrue(node(dst).volume().storage().exists(objectKey(key)), "o ABORT no destino nunca apaga a cópia");
        awaitTrue("reflip para o destino pela cadeia de tags", () -> isActive(key, dst, null));
        assertTrue(node(dst).volume().storage().exists(objectKey(key)), "a limpeza sem prova mantém a cópia");
        writeAndCheckpoint(handle, 3);
        assertReadable(handle);
    }

    @Test
    void destinoParadoNoCorteDeixaAOrigemRecusandoAteVoltarEDepoisLibera(@TempDir Path base) throws Exception {
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        leaderElectedAtMs = System.currentTimeMillis();
        harness.awaitNodeStatuses(3);
        client = connect();
        NgrrdHandle handle = openOnNonLeader();
        String key = handle.seriesKey();
        String src = owner(key);
        String dst = otherThan(harness.leaderNode().nodeId(), src);
        int dstIndex = indexOf(dst);
        harness.awaitCatalogReplicaCaughtUp(dst);
        CountDownLatch ceded = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean once = new AtomicBoolean();
        node(src).migrationExecutor().custodyHooks(new MigrationExecutor.CustodyHooks() {
            @Override public void afterCede(String seriesKey, String migrationId) {
                if (!once.compareAndSet(false, true)) return;
                ceded.countDown();
                try {
                    release.await(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        // A migração pode falhar antes do corte (por exemplo, a releitura da custódia do destino estoura o
        // placementInspectTimeout num host carregado, E7): sem marca, o teste reverte e tenta de novo.
        awaitLeaderResumeScan();
        String id = null;
        SeriesPlacement migrating = null;
        for (int attempt = 0; attempt < 5 && ceded.getCount() > 0; attempt++) {
            id = UUID.randomUUID().toString();
            migrating = SeriesPlacement.migrating(placement(key), dst, id, System.currentTimeMillis());
            put(key, migrating);
            assertEquals(MigrateStatus.OK, call(src, Commands.MIGRATE_START, new MigrateStartRequest(key, id, dst)).status());
            String current = id;
            awaitTrue("corte ou falha antes dele", () -> ceded.getCount() == 0
                    || statusOrNull(src, key, current) == MigrateStatus.ERROR);
            if (ceded.getCount() > 0) {
                assertFalse(journal(src).get(key).marked(), "falha antes do corte não deixa marca");
                put(key, SeriesPlacement.aborted(migrating, System.currentTimeMillis()));
                call(src, Commands.MIGRATE_ABORT, new MigrateControlRequest(key, current));
                call(dst, Commands.MIGRATE_ABORT, new MigrateControlRequest(key, current));
            }
        }
        assertEquals(0L, ceded.getCount(), "marca gravada");
        String cutId = id;
        SeriesPlacement cutMigrating = migrating;
        harness.stopStorageNode(dstIndex); // o destino cai antes de receber o commit
        release.countDown();
        awaitTrue("a origem desiste do commit", () -> statusOrNull(src, key, cutId) == MigrateStatus.ERROR);
        put(key, SeriesPlacement.aborted(cutMigrating, System.currentTimeMillis()));
        call(src, Commands.MIGRATE_ABORT, new MigrateControlRequest(key, cutId));
        assertTrue(journal(src).get(key).marked(), "N2: com o destino fora, a origem fica marcada e recusa");
        SeriesStatusResponse refused = harness.leaderNode().rpc().call(NodeId.of(src), Commands.OPEN,
                new OpenRequest(key, yaml(), tags(key), null, null, null, true), SeriesStatusResponse.class);
        assertEquals(SeriesStatus.MIGRATING, refused.status());
        harness.startStorageNode(dstIndex);
        harness.awaitMeshStable();
        awaitTrue("o destino volta, cerca X e a origem libera", () -> !journal(src).get(key).marked());
        assertTrue(node(src).volume().storage().exists(objectKey(key)));
        assertFalse(node(dst).volume().storage().exists(objectKey(key)), "um único aceitante: a origem");
        writeAndCheckpoint(handle, 4);
        assertReadable(handle);
    }

    @Test
    void voltaAParaBParaAZeraAMarcaEPreservaOsDados(@TempDir Path base) throws Exception {
        harness = NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        client = connect();
        NgrrdHandle handle = openOnNonLeader();
        String key = handle.seriesKey();
        String a = owner(key);
        String b = otherThan(harness.leaderNode().nodeId(), a);
        harness.awaitCatalogReplicaCaughtUp(b);
        var there = harness.leaderNode().migrationCoordinator().migrate(key, a, b).get(120, TimeUnit.SECONDS);
        assertEquals(MigrationCoordinator.MigrationOutcome.COMPLETED, there.outcome(), there.reason());
        awaitTrue("FINISH em A", () -> !node(a).volume().storage().exists(objectKey(key)));
        writeAndCheckpoint(handle, 5);
        harness.awaitCatalogReplicaCaughtUp(a);
        var back = harness.leaderNode().migrationCoordinator().migrate(key, b, a).get(120, TimeUnit.SECONDS);
        assertEquals(MigrationCoordinator.MigrationOutcome.COMPLETED, back.outcome(), back.reason());
        awaitTrue("FINISH em B", () -> !node(b).volume().storage().exists(objectKey(key)));
        SeriesLifecycleJournal.Entry atA = journal(a).get(key);
        assertFalse(atA.marked(), "o commit-in de volta zera a marca de A");
        assertNotEquals(0L, atA.custody().inTag(), "A reivindica a geração pela volta");
        assertTrue(journal(b).get(key).marked(), "B fica marcada, sem objeto");
        writeAndCheckpoint(handle, 6);
        assertReadable(handle);
    }

    // ------------------------------------------------------------------ apoio

    private NgrrdClusterClient connect() {
        return harness.connectClient(builder -> builder.requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(60)).closeTimeout(Duration.ofSeconds(20)));
    }

    private static String yaml() throws Exception {
        return Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
    }

    private static Map<String, String> tags(String seed) {
        return Map.of("deviceId", "custody-" + seed.hashCode(), "interfaceId", "eth0", "region", "br-sp",
                "vendor", "x", "role", "core");
    }

    /** Abre, escreve e faz checkpoint de uma série cujo dono não é o líder. */
    private NgrrdHandle openOnNonLeader() throws Exception {
        String leaderId = harness.leaderNode().nodeId();
        String yaml = yaml();
        for (int i = 0; i < 20; i++) {
            Map<String, String> tags = Map.of("deviceId", "custody" + i, "interfaceId", "eth0", "region", "br-sp",
                    "vendor", "x", "role", "core");
            NgrrdHandle handle = client.open(yaml, tags);
            handle.write("in_octets", new Sample(T0, 1_000d));
            handle.write("out_octets", new Sample(T0, 500d));
            handle.checkpoint();
            if (!owner(handle.seriesKey()).equals(leaderId)) return handle;
        }
        throw new AssertionError("nenhuma série caiu fora do líder");
    }

    private void writeAndCheckpoint(NgrrdHandle handle, int step) throws InterruptedException {
        long ts = T0 + step * 300_000L;
        handle.write("in_octets", new Sample(ts, 1_000d + step));
        handle.write("out_octets", new Sample(ts, 500d + step));
        awaitTrue("checkpoint depois do passo " + step, () -> {
            try {
                handle.checkpoint();
                return true;
            } catch (RuntimeException e) {
                return false;
            }
        });
    }

    private void assertReadable(NgrrdHandle handle) {
        ViewQuery query = new ViewQuery(Duration.ofDays(1), 300, ConsolidationFunction.AVERAGE, 500);
        SeriesResult result = handle.read("in_bps", query, T0 + 10 * 300_000L);
        assertTrue(result.points().stream().anyMatch(p -> Double.isFinite(p.value())), "dados preservados: " + result);
    }

    private String owner(String key) {
        return placement(key).ownerNodeId();
    }

    private SeriesPlacement placement(String key) {
        return harness.leaderNode().catalog().placementStrong(key).orElseThrow();
    }

    private void put(String key, SeriesPlacement placement) {
        harness.leaderNode().catalog().putPlacement(key, placement);
    }

    private MigrateResponse call(String target, String command, Object body) {
        return harness.leaderNode().rpc().call(NodeId.of(target), command, body, MigrateResponse.class);
    }

    private MigrateStatus statusOrNull(String target, String key, String id) {
        try {
            return call(target, Commands.MIGRATE_STATUS, new MigrateControlRequest(key, id)).status();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private boolean isActive(String key, String owner, String excluded) {
        try {
            NgrrdStorageNode reader = survivors(excluded).findFirst().orElseThrow();
            Optional<SeriesPlacement> current = reader.catalog().placementStrong(key);
            return current.isPresent() && current.get().state() == PlacementState.ACTIVE
                    && current.get().isOwnedBy(owner);
        } catch (RuntimeException e) {
            return false;
        }
    }

    private java.util.stream.Stream<NgrrdStorageNode> survivors(String excluded) {
        return harness.nodes().stream().filter(n -> excluded == null || !n.nodeId().equals(excluded));
    }

    private NgrrdStorageNode node(String id) {
        return harness.nodes().get(indexOf(id));
    }

    private int indexOf(String id) {
        for (int i = 0; i < harness.nodes().size(); i++) if (harness.nodes().get(i).nodeId().equals(id)) return i;
        throw new AssertionError("nó desconhecido: " + id);
    }

    private SeriesLifecycleJournal journal(String id) {
        return node(id).registry().lifecycle().journal();
    }

    private String otherThan(String a, String b) {
        return harness.nodes().stream().map(NgrrdStorageNode::nodeId).filter(id -> !id.equals(a) && !id.equals(b))
                .findFirst().orElseThrow();
    }

    private static String objectKey(String key) {
        return "series/" + key + ".ngrr";
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(200L);
        }
        fail("Condição não satisfeita a tempo: " + description);
    }

    /** Segura o primeiro {@code beforeComplete} (o destino já confirmou COMMITTED) até o teste derrubar o líder. */
    private static final class BlockOnce implements MigrationCoordinator.MigrationHooks {
        final CountDownLatch blocked = new CountDownLatch(1);
        private final AtomicBoolean first = new AtomicBoolean();

        @Override public void beforeComplete(String migrationId) {
            if (!first.compareAndSet(false, true)) return;
            blocked.countDown();
            try {
                new CountDownLatch(1).await(AWAIT_TIMEOUT.toSeconds() * 2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
