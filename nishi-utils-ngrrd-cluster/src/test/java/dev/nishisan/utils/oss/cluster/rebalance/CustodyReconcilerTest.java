package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.CustodyWorker;
import dev.nishisan.utils.oss.cluster.node.MigrationTag;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static org.junit.jupiter.api.Assertions.*;

/** Reflip no líder pela cadeia de tags e liberação administrativa (8.16.0, §6.3, §4, §9 itens 6, 12 e 15). */
class CustodyReconcilerTest {
    @TempDir Path base;
    private CustodyHarness h;

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        for (String id : new String[] {"a", "b", "c"}) h.add(id);
        h.leaderAt("leader");
    }

    @AfterEach
    void tearDown() {
        h.close();
    }

    /** Migração completa (commit, flip e FINISH). */
    private void move(String key, String src, String dst, String id) throws Exception {
        assertEquals(MigrateStatus.COMMITTED, h.migrate(key, src, dst, id));
        assertEquals(MigrateStatus.OK, h.complete(key, src, id).status());
    }

    /** O catálogo regride para {@code ACTIVE(owner)} (cauda perdida do líder antigo, simulada no líder novo). */
    private void regressTo(String key, String owner) {
        h.catalog.put(key, SeriesPlacement.reassigned(h.catalog.placementStrong(key).orElseThrow(), owner, 1L));
    }

    @Test
    void reflipPelaCadeiaDeTagsVaiAoUltimoNoProvado() throws Exception {
        h.seed("k", "a", image(4_000, 1));
        move("k", "a", "b", "x");
        move("k", "b", "c", "y");
        regressTo("k", "a");
        assertEquals(CustodyReconciler.Outcome.REFLIPPED, h.leader.reconcileOnce("k"));
        assertTrue(h.catalog.isActive("k", "c"), "A → B (X) → C (Y): o último provado é C");
        assertEquals(1L, h.leader.metrics().get("custody.reflips"));
        assertEquals(CustodyReconciler.Outcome.NOTHING, h.leader.reconcileOnce("k"), "C não tem marca: nada mais");
    }

    @Test
    void flipPerdidoERepetidoComOMesmoDesfecho() throws Exception {
        h.seed("k", "a", image(4_000, 2));
        move("k", "a", "b", "x");
        regressTo("k", "a");
        assertEquals(CustodyReconciler.Outcome.REFLIPPED, h.leader.reconcileOnce("k"));
        assertTrue(h.catalog.isActive("k", "b"));
        regressTo("k", "a"); // o flip se perde de novo
        assertTrue(h.side("a").entry("k").marked(), "o reflip não remove a marca de A");
        assertEquals(CustodyReconciler.Outcome.REFLIPPED, h.leader.reconcileOnce("k"));
        assertTrue(h.catalog.isActive("k", "b"));
    }

    @Test
    void f3FlipParaOIntermediarioProvadoEDepoisOResolvedorDeleLibera() throws Exception {
        h.seed("k", "a", image(4_000, 3));
        move("k", "a", "b", "x");
        // B corta Y para C, mas o commit nunca chega: B fica marcada com a imagem.
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "perdido");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "b", "c", "y"));
        h.rpc.interceptor = (target, command, body) -> { };
        assertTrue(h.side("b").entry("k").marked());
        h.catalog.put("k", SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 1L));
        regressTo("k", "a");
        assertEquals(CustodyReconciler.Outcome.REFLIPPED, h.leader.reconcileOnce("k"));
        assertTrue(h.catalog.isActive("k", "b"), "flip para o intermediário provado, mesmo com marca");
        h.side("b").registry.clearMigrating("k");
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("b").worker.resolveOnce("k"));
        assertNull(h.side("b").lifecycle.gate("k", null), "B serve");
        assertNotNull(h.side("a").lifecycle.gate("k", null), "A segue recusando");
    }

    @Test
    void holderSemObjetoESemHandleEAmbiguousSemFlip() throws Exception {
        h.seed("k", "a", image(4_000, 4));
        move("k", "a", "b", "x");
        h.side("b").volume.storage().delete(CustodyHarness.objectKey("k"));
        regressTo("k", "a");
        assertEquals(CustodyReconciler.Outcome.AMBIGUOUS, h.leader.reconcileOnce("k"));
        assertTrue(h.catalog.isActive("k", "a"), "sem flip");
        assertEquals(1L, h.leader.metrics().get("custody.reflipAmbiguous"));
    }

    @Test
    void provaPeloPrevInTagQuandoONoRecebeuDeNovo() throws Exception {
        h.seed("k", "a", image(4_000, 5));
        move("k", "a", "b", "x");
        move("k", "b", "c", "y");
        move("k", "c", "b", "z");
        var b = h.side("b").entry("k").custody();
        assertEquals(MigrationTag.of("z"), b.inTag());
        assertEquals(MigrationTag.of("x"), b.prev().inTag(), "o prev guarda a reivindicação de X");
        regressTo("k", "a");
        assertEquals(CustodyReconciler.Outcome.REFLIPPED, h.leader.reconcileOnce("k"));
        assertTrue(h.catalog.isActive("k", "b"));
    }

    @Test
    void doisLideresCalculamOMesmoFlipEOCasDeixaPassarSoUm() throws Exception {
        h.seed("k", "a", image(4_000, 6));
        move("k", "a", "b", "x");
        regressTo("k", "a");
        CustodyReconciler other = new CustodyReconciler(new CustodyHarness.FakeTransport(
                dev.nishisan.utils.ngrid.common.NodeId.of("leader-2")), h.catalog, h.rpc,
                CustodyHarness.alwaysLeader("leader-2"), Clock.systemUTC(), Duration.ofSeconds(5));
        try {
            CountDownLatch bothProved = new CountDownLatch(2);
            AtomicInteger asked = new AtomicInteger();
            h.rpc.interceptor = (target, command, body) -> {
                if (Commands.SERIES_CUSTODY.equals(command) && target.value().equals("b")
                        && asked.incrementAndGet() <= 2) {
                    bothProved.countDown();
                    assertTrue(bothProved.await(10, TimeUnit.SECONDS));
                }
            };
            var first = CompletableFuture.supplyAsync(() -> h.leader.reconcileOnce("k"));
            var second = CompletableFuture.supplyAsync(() -> other.reconcileOnce("k"));
            var outcomes = java.util.List.of(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS));
            assertTrue(outcomes.contains(CustodyReconciler.Outcome.REFLIPPED), outcomes.toString());
            assertTrue(outcomes.contains(CustodyReconciler.Outcome.CHANGED), "o segundo CAS falha: " + outcomes);
            assertTrue(h.catalog.isActive("k", "b"));
        } finally {
            other.close();
        }
    }

    // ------------------------------------------------------------------ liberação administrativa (D6)

    /** A cede X e o commit se perde; o catálogo volta para A. */
    private void cededLost(String key, String id) throws Exception {
        h.seed(key, "a", image(4_000, key.hashCode()));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "perdido");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate(key, "a", "b", id));
        h.rpc.interceptor = (target, command, body) -> { };
        h.abort(key, "a", "b", id);
    }

    @Test
    void liberacaoAdministrativaRegravaOPlacementAntesDeLiberarAOrigem() throws Exception {
        cededLost("k", "x");
        SeriesPlacement before = h.catalog.placementStrong("k").orElseThrow();
        AtomicBoolean touchedFirst = new AtomicBoolean();
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.CUSTODY_RELEASE.equals(command)) {
                SeriesPlacement now = h.catalog.placements.get("k");
                touchedFirst.set(now.updatedAtEpochMs() != before.updatedAtEpochMs() && now.isOwnedBy("a"));
            }
        };
        AdminCustodyReleaseResponse released = h.leader.adminRelease(new AdminCustodyReleaseRequest("a", "k", false));
        assertEquals("RELEASED", released.status(), released.message());
        assertTrue(touchedFirst.get(), "D6: primeiro regrava p, depois libera A");
        assertFalse(h.side("a").entry("k").marked());
        assertNotNull(released.marked());
        assertNotNull(released.destination());
        assertTrue(released.message().contains("épocaDestino="), released.message());
    }

    @Test
    void destinoQueRecebeuOuSeqDiferenteExigemForce() throws Exception {
        // RECEIVED: B tem X.
        h.seed("r", "a", image(4_000, 7));
        move("r", "a", "b", "x");
        regressTo("r", "a");
        AdminCustodyReleaseResponse refused = h.leader.adminRelease(new AdminCustodyReleaseRequest("a", "r", false));
        assertEquals("REFUSED_NEEDS_FORCE", refused.status());
        assertTrue(h.side("a").entry("r").marked());
        assertEquals("RELEASED", h.leader.adminRelease(new AdminCustodyReleaseRequest("a", "r", true)).status());
        // seq de B mudou depois do corte.
        cededLost("s", "y");
        String gen = h.side("a").entry("s").generationId();
        h.side("b").journal.markOutgoing("s", new SeriesLifecycleJournal.Entry(gen, 1L,
                SeriesLifecycleJournal.Phase.ACTIVE, null), gen, 77L);
        assertEquals("REFUSED_NEEDS_FORCE",
                h.leader.adminRelease(new AdminCustodyReleaseRequest("a", "s", false)).status());
        // Destino inalcançável: também exige force.
        cededLost("t", "z");
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command) && target.value().equals("b"))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "b fora");
        };
        assertEquals("REFUSED_NEEDS_FORCE",
                h.leader.adminRelease(new AdminCustodyReleaseRequest("a", "t", false)).status());
        h.rpc.interceptor = (target, command, body) -> { };
        assertEquals("NOT_MARKED", h.leader.adminRelease(new AdminCustodyReleaseRequest("b", "t", false)).status());
    }

    @Test
    void liberacaoAdministrativaConcorrenteInvalidaOReflipEmVooPeloUpdatedAt() throws Exception {
        h.seed("k", "a", image(4_000, 8));
        move("k", "a", "b", "x");
        regressTo("k", "a");
        CustodyReconciler admin = new CustodyReconciler(new CustodyHarness.FakeTransport(
                dev.nishisan.utils.ngrid.common.NodeId.of("leader-2")), h.catalog, h.rpc,
                CustodyHarness.alwaysLeader("leader-2"), Clock.systemUTC(), Duration.ofSeconds(5));
        try {
            AtomicBoolean once = new AtomicBoolean();
            h.rpc.interceptor = (target, command, body) -> {
                if (Commands.SERIES_CUSTODY.equals(command) && target.value().equals("b")
                        && Thread.currentThread().getName().startsWith("reflip") && once.compareAndSet(false, true)) {
                    AdminCustodyReleaseResponse released = admin.adminRelease(
                            new AdminCustodyReleaseRequest("a", "k", true));
                    assertEquals("RELEASED", released.status(), released.message());
                }
            };
            var reflip = CompletableFuture.supplyAsync(() -> h.leader.reconcileOnce("k"),
                    runnable -> new Thread(runnable, "reflip").start());
            assertEquals(CustodyReconciler.Outcome.CHANGED, reflip.get(20, TimeUnit.SECONDS),
                    "o reflip calculado sobre o p antigo falha no CAS");
            assertTrue(h.catalog.isActive("k", "a"));
        } finally {
            admin.close();
        }
    }

    // ------------------------------------------------------------------ D2 + cadeia

    /**
     * §9 item 12 (D2): A cedeu X a B; na volta B → A (X2), A cai entre a troca do objeto e o journal. A fica marcada
     * (X → B) com a imagem de X2 e sem nenhuma escrita deste processo registrada: a queda é simulada gravando a imagem
     * de X2 direto no volume de A, sem passar pelo commit-in.
     */
    @Test
    void commitInQueCaiEntreATrocaEOJournalLevaAAmbiguousEOReflipVaiParaB() throws Exception {
        h.seed("k", "a", image(4_000, 9));
        move("k", "a", "b", "x");
        byte[] written = image(4_000, 99); // escritas em B depois de X: a imagem de X2 difere da de X
        h.side("b").volume.storage().atomicReplace(CustodyHarness.objectKey("k"), written);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command) && target.value().equals("a"))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "queda de A no commit-in");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "b", "a", "x2"));
        h.rpc.interceptor = (target, command, body) -> { };
        h.abort("k", "b", "a", "x2"); // libera a reserva de A; o catálogo volta para B
        h.side("a").volume.storage().put(CustodyHarness.objectKey("k"), written); // a troca que a queda deixou
        h.restart("a");
        assertTrue(h.side("a").entry("k").marked(), "A ficou marcada (X → B) com a imagem de X2");
        regressTo("k", "a");
        assertEquals(CustodyWorker.Outcome.AMBIGUOUS, h.side("a").worker.resolveOnce("k"), "D2: nunca libera");
        assertEquals(CustodyReconciler.Outcome.REFLIPPED, h.leader.reconcileOnce("k"));
        assertTrue(h.catalog.isActive("k", "b"));
        h.side("b").registry.clearMigrating("k");
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("b").worker.resolveOnce("k"),
                "B cerca X2 em A e libera a própria marca");
        assertNull(h.side("b").lifecycle.gate("k", null), "um único aceitante: B");
        assertNotNull(h.side("a").lifecycle.gate("k", null));
        MigrateResponse late = (MigrateResponse) h.side("a").executor.handleLocal(Commands.MIGRATE_STATUS,
                new dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest("k", "x2"));
        assertEquals(MigrateStatus.ERROR, late.status(), "X2 está cercado em A");
    }
}
