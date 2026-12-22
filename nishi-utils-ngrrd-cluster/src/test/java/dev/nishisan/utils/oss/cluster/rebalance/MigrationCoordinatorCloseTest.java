package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.DefinitionBinding;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationOutcome;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code close()} do {@link MigrationCoordinator} no líder que também é a origem da migração: o {@code MIGRATE_FINISH} a si
 * mesmo roda na thread da condução, que apaga a cópia (WAL do volume) e grava no journal de lifecycle. Interrompê-la
 * fecharia o {@code FileChannel} para o nó inteiro.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class MigrationCoordinatorCloseTest {
    private static final DefinitionBinding BINDING = new DefinitionBinding("ab".repeat(32), Durability.FSYNC);
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final Duration SHORT = Duration.ofMillis(50);
    private static final Duration PROMPT = Duration.ofSeconds(10);

    @TempDir Path base;
    private CustodyHarness h;
    private MigrationCoordinator coordinator;
    private final ThreadGate gate = new ThreadGate();

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        for (String id : List.of("a", "b", "c")) h.add(id);
        coordinator = coordinator(4, MigrationCoordinator.NO_OP_HOOKS);
    }

    @AfterEach
    void tearDown() {
        gate.open();
        coordinator.close();
        h.close();
    }

    /** Coordenador do nó {@code a}, que é o líder. */
    private MigrationCoordinator coordinator(int concurrency, MigrationCoordinator.MigrationHooks hooks) {
        return new MigrationCoordinator(h.catalog, h.new NodeRpc("a"), CustodyHarness.alwaysLeader("a"), concurrency,
                Duration.ofMillis(10), Duration.ofSeconds(60), Clock.systemUTC(), hooks);
    }

    private static MigrationResult outcome(CompletableFuture<MigrationResult> migration) throws Exception {
        return migration.get(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS), "ponto não alcançado");
    }

    private void closeWhileHeld() throws InterruptedException {
        Thread closer = ThreadGate.closing(coordinator::close);
        gate.open();
        ThreadGate.join(closer);
    }

    // ------------------------------------------------------------------ gravação durável

    @Test
    void fecharDuranteOForceDoFinishLocalNaoDerrubaOJournalNemPerdeVinculo() throws Exception {
        // A recebe a série de B e a manda para C sem custódia no par: o FINISH zera a reivindicação de A no journal.
        h.seed("k", "b", image(6_000, 1));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "b", "a", "x"));
        h.complete("k", "b", "x");
        h.rpc.rewriter = (command, response) -> Commands.MIGRATE_PREPARE.equals(command)
                ? new MigrateResponse(((MigrateResponse) response).status(), null, 0L) : response;
        var a = h.side("a");
        SeriesPlacement other = h.seed("other", "a", image(6_000, 2));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_FINISH.equals(command)) NodeTestHooks.beforeJournalForce(a.journal, gate);
        };

        var migration = coordinator.migrate("k", "a", "c");
        assertEquals("ngrrd-migration-coord", gate.awaitHolder().getName(), "o FINISH local está no force");
        CompletableFuture<Void> pending = a.committer.submit("other",
                new SeriesLifecycleJournal.BindingUpdate(other.generationId(), BINDING, 0L), false);
        closeWhileHeld();
        outcome(migration);

        boolean journalFailed = a.journal.isFailed();
        var reopened = h.restart("a");
        assertAll(
                () -> assertFalse(journalFailed, "journal em falha até o restart"),
                () -> assertDoesNotThrow(() -> pending.get(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS),
                        "vínculo pendente recusado pelo journal"),
                () -> assertEquals(BINDING, reopened.entry("other").definition(), "vínculo perdido depois de reabrir"),
                () -> assertEquals(0L, reopened.entry("k").custody().inTag(), "a gravação em voo ficou durável"));
    }

    @Test
    void fecharDuranteOFinishLocalNaoDerrubaOWalDoVolume() throws Exception {
        h.seed("k", "a", image(6_000, 1));
        var a = h.side("a");
        // O FINISH relê o placement forte na thread da condução, logo antes de apagar a cópia.
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_FINISH.equals(command)) h.catalog.beforeStrongRead = gate;
        };
        var migration = coordinator.migrate("k", "a", "b");
        assertEquals("ngrrd-migration-coord", gate.awaitHolder().getName());
        closeWhileHeld();
        MigrationResult result = outcome(migration);

        assertFalse(a.hasObject("k"), "o FINISH em curso apagou a cópia");
        assertAll(
                () -> assertDoesNotThrow(() -> a.volume.storage().put(CustodyHarness.objectKey("new"), image(100, 3)),
                        "WAL do volume em falha: nenhuma série nova até reabrir"),
                () -> assertFalse(a.hasObjectAfterCrash("k"), "a exclusão confirmada (" + result.outcome()
                        + ") sumiu depois de reabrir"));
    }

    @Test
    void finishLocalQuePassaDoLimiteTerminaSemDerrubarOWalDoVolume() throws Exception {
        h.seed("k", "a", image(6_000, 1));
        var a = h.side("a");
        coordinator.closeTimeoutForTests(SHORT);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_FINISH.equals(command)) h.catalog.beforeStrongRead = gate;
        };
        var migration = coordinator.migrate("k", "a", "b");
        gate.awaitHolder();
        coordinator.close(); // o prazo vence com o FINISH em curso
        assertFalse(migration.isDone());
        gate.open();
        outcome(migration);
        assertFalse(a.hasObject("k"), "o FINISH em curso apagou a cópia");
        assertDoesNotThrow(() -> a.volume.storage().put(CustodyHarness.objectKey("new"), image(100, 3)),
                "a espera vencida interrompeu a gravação no WAL do volume");
    }

    // ------------------------------------------------------------------ esperas

    @Test
    void fecharAcordaAEsperaDeRpcEAMigracaoFicaParaOProximoLider() throws Exception {
        h.seed("k", "b", image(6_000, 1));
        coordinator.closeTimeoutForTests(LONG);
        CountDownLatch waiting = new CountDownLatch(1);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_START.equals(command)) {
                waiting.countDown();
                new CountDownLatch(1).await();
            }
        };
        var migration = coordinator.migrate("k", "b", "c");
        await(waiting);
        assertTimeoutPreemptively(PROMPT, coordinator::close);
        assertEquals(MigrationOutcome.FAILED, outcome(migration).outcome());
        assertEquals(PlacementState.MIGRATING, h.catalog.placementStrong("k").orElseThrow().state());
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_ABORT), "nenhum abort depois do close()");
    }

    @Test
    void fecharAcordaOBackoffDoFinishENaoReenvia() throws Exception {
        h.seed("k", "b", image(6_000, 1));
        coordinator.closeTimeoutForTests(LONG);
        CountDownLatch failed = new CountDownLatch(2);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_FINISH.equals(command)) {
                failed.countDown();
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "origem fora");
            }
        };
        var migration = coordinator.migrate("k", "b", "c");
        await(failed);
        assertTimeoutPreemptively(Duration.ofSeconds(4), coordinator::close, "as 20 tentativas somam 10 s");
        long sent = h.rpc.count(Commands.MIGRATE_FINISH);
        assertTrue(sent <= 3L, "FINISH reenviado durante o close(): " + sent);
        assertEquals(MigrationOutcome.COMPLETED, outcome(migration).outcome(), "o flip do catálogo decidiu a migração");
        assertEquals("c", h.catalog.placementStrong("k").orElseThrow().ownerNodeId());
    }

    // ------------------------------------------------------------------ fila e limite

    @Test
    void asMigracoesNaFilaSaemSemLerNemGravarNada() throws Exception {
        coordinator.close();
        coordinator = coordinator(1, new MigrationCoordinator.MigrationHooks() {
            @Override
            public void beforeStart(String seriesKey, String migrationId) {
                gate.run();
            }
        });
        for (int i = 0; i < 4; i++) h.seed("k" + i, "b", image(6_000, i));
        List<CompletableFuture<MigrationResult>> migrations = new ArrayList<>();
        migrations.add(coordinator.migrate("k0", "b", "c"));
        gate.awaitHolder();
        for (int i = 1; i < 4; i++) migrations.add(coordinator.migrate("k" + i, "b", "c"));
        List<String> lateReads = new CopyOnWriteArrayList<>();
        h.catalog.beforeStrongRead = () -> {
            if (Thread.currentThread().getName().equals("ngrrd-migration-coord")) lateReads.add("leitura");
        };
        closeWhileHeld();
        for (var migration : migrations) assertNotEquals(MigrationOutcome.COMPLETED, outcome(migration).outcome());
        assertEquals(List.of(), lateReads, "leitura do catálogo depois do close()");
        assertEquals(0, h.rpc.calls.size(), "RPC depois do close()");
        for (int i = 1; i < 4; i++) assertTrue(h.catalog.isActive("k" + i, "b"), "catálogo intocado");
    }

    @Test
    void fecharAcordaAPausaEntreConsultasDeStatus() throws Exception {
        coordinator.close();
        coordinator = new MigrationCoordinator(h.catalog, h.new NodeRpc("a"), CustodyHarness.alwaysLeader("a"), 4, LONG,
                Duration.ofMinutes(10), Clock.systemUTC(), MigrationCoordinator.NO_OP_HOOKS);
        coordinator.closeTimeoutForTests(LONG);
        h.seed("k", "b", image(6_000, 1));
        CountDownLatch polled = new CountDownLatch(2); // destino e origem: a pausa vem em seguida
        h.rpc.rewriter = (command, response) -> {
            if (!Commands.MIGRATE_STATUS.equals(command)) return response;
            polled.countDown();
            return MigrateResponse.of(MigrateStatus.PARTIAL, null);
        };
        var migration = coordinator.migrate("k", "b", "c");
        await(polled);
        assertTimeoutPreemptively(PROMPT, coordinator::close);
        assertEquals(MigrationOutcome.FAILED, outcome(migration).outcome());
    }

    @Test
    void conducaoQuePassaDoLimiteParaSemRpcNemEscritaNoCatalogo() throws Exception {
        coordinator.close();
        coordinator = coordinator(4, new MigrationCoordinator.MigrationHooks() {
            @Override
            public void beforeComplete(String migrationId) {
                gate.run();
            }
        });
        coordinator.closeTimeoutForTests(SHORT);
        h.seed("k", "a", image(6_000, 1));
        var migration = coordinator.migrate("k", "a", "b");
        gate.awaitHolder();
        assertTimeoutPreemptively(PROMPT, coordinator::close);
        assertFalse(migration.isDone(), "a condução ainda está presa");
        gate.open();
        assertEquals(MigrationOutcome.FAILED, outcome(migration).outcome());
        assertEquals(PlacementState.MIGRATING, h.catalog.placementStrong("k").orElseThrow().state());
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_FINISH) + h.rpc.count(Commands.MIGRATE_ABORT));
    }

    @Test
    void trocaDeLiderancaDepoisDoCloseNaoRetomaMigracoes() {
        SeriesPlacement placement = h.seed("k", "b", image(6_000, 1));
        h.catalog.put("k", SeriesPlacement.migrating(placement, "c", "x", 1L));
        coordinator.close();
        assertDoesNotThrow(() -> coordinator.onLeaderChanged(h.side("a").nodeId));
        assertEquals(0, h.rpc.calls.size());
    }

    @Test
    void perderALiderancaParaAConducaoSemEsperarOClose() throws Exception {
        coordinator.close();
        AtomicBoolean leader = new AtomicBoolean(true);
        coordinator = new MigrationCoordinator(h.catalog, h.new NodeRpc("a"), CustodyHarness.leaderView("a", leader::get), 4,
                Duration.ofMillis(10), Duration.ofSeconds(60), Clock.systemUTC(), MigrationCoordinator.NO_OP_HOOKS);
        h.seed("k", "b", image(6_000, 1));
        h.rpc.rewriter = (command, response) -> {
            if (!Commands.MIGRATE_STATUS.equals(command)) return response;
            leader.set(false);
            return MigrateResponse.of(MigrateStatus.PARTIAL, null);
        };
        assertEquals(MigrationOutcome.FAILED, outcome(coordinator.migrate("k", "b", "c")).outcome());
        assertEquals(PlacementState.MIGRATING, h.catalog.placementStrong("k").orElseThrow().state());
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_ABORT) + h.rpc.count(Commands.MIGRATE_FINISH));
    }
}
