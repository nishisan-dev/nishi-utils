package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.DefinitionBinding;
import dev.nishisan.utils.oss.cluster.node.NodeStatusReporter;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code close()} de um componente com a thread dele dentro do {@code force} do journal de lifecycle. Interromper essa
 * thread fecharia o {@code FileChannel} do journal: a gravação em voo falha, o journal fica em falha até o restart e o
 * vínculo de definição que esperava a vez no committer se perde.
 */
class CloseDuringJournalForceTest {
    private static final DefinitionBinding BINDING = new DefinitionBinding("ab".repeat(32), Durability.FSYNC);

    @TempDir Path base;
    private CustodyHarness h;
    private final ThreadGate gate = new ThreadGate();

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        h.add("a");
        h.add("b");
    }

    @AfterEach
    void tearDown() {
        gate.open();
        h.close();
    }

    /** A cede a série "k" a B, o commit se perde e o coordenador aborta: A fica marcada e o resolvedor tem trabalho. */
    private void ceded() throws Exception {
        h.seed("k", "a", image(6_000, 1));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "commit perdido");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "a", "b", "x"));
        h.rpc.interceptor = (target, command, body) -> { };
        h.abort("k", "a", "b", "x");
        assertTrue(h.side("a").entry("k").marked());
    }

    @Test
    void gravacaoDeCustodiaQuePassaDoLimiteTerminaSemDerrubarOJournal() throws Exception {
        var a = h.side("a");
        ceded();
        NodeTestHooks.closeTimeout(a.worker, Duration.ofMillis(50));
        NodeTestHooks.beforeJournalForce(a.journal, gate);
        a.worker.hold(false);
        a.worker.resolve("k");
        Thread survivor = gate.awaitHolder();
        a.worker.close(); // o prazo vence com a gravação no force
        assertTrue(survivor.isAlive());
        gate.open();
        ThreadGate.join(survivor);
        assertFalse(a.journal.isFailed(), "a espera vencida interrompeu a gravação");
        assertFalse(h.restart("a").entry("k").marked(), "a liberação em voo ficou durável");
    }

    @Test
    void fecharOTrabalhoDeCustodiaDuranteOForceNaoDerrubaOJournalNemPerdeVinculo() throws Exception {
        var a = h.side("a");
        ceded();
        SeriesPlacement other = h.seed("other", "a", image(6_000, 2));

        NodeTestHooks.beforeJournalForce(a.journal, gate);
        a.worker.hold(false);
        a.worker.resolve("k");
        assertEquals("ngrrd-custody-worker", gate.awaitHolder().getName(), "a liberação da marca está no force");
        CompletableFuture<Void> pending = submitBinding(a, "other", other);
        closeWhileForcing(a.worker::close);

        boolean journalFailed = a.journal.isFailed();
        var reopened = h.restart("a");
        assertAll(
                () -> assertFalse(journalFailed, "journal em falha até o restart"),
                () -> assertDurable(pending),
                () -> assertEquals(BINDING, reopened.entry("other").definition(), "vínculo perdido depois de reabrir"),
                () -> assertFalse(reopened.entry("k").marked(), "a liberação em voo ficou durável"));
    }

    @Test
    void fecharOExecutorDeMigracaoDuranteOForceNaoDerrubaOJournalNemPerdeVinculo() throws Exception {
        var a = h.side("a");
        h.seed("k", "a", image(6_000, 1));
        SeriesPlacement other = h.seed("other", "a", image(6_000, 2));

        NodeTestHooks.beforeJournalForce(a.journal, gate);
        assertEquals(MigrateStatus.OK, h.start("k", "a", "b", "x").status());
        assertEquals("ngrrd-migration-src", gate.awaitHolder().getName(), "a marca \"cedida\" está no force");
        CompletableFuture<Void> pending = submitBinding(a, "other", other);
        closeWhileForcing(a.executor::close);

        boolean journalFailed = a.journal.isFailed();
        var reopened = h.restart("a");
        assertAll(
                () -> assertFalse(journalFailed, "journal em falha até o restart"),
                () -> assertDurable(pending),
                () -> assertEquals(BINDING, reopened.entry("other").definition(), "vínculo perdido depois de reabrir"),
                () -> assertTrue(reopened.entry("k").marked(), "a marca em voo ficou durável: A não aceita mais"),
                () -> assertEquals(MigrateStatus.COMMITTED, h.status("b", "k", "x").status(),
                        "com a marca durável, o commit sai"));
    }

    /** A recebe "k" de B e a passa para C; o {@code MIGRATE_FINISH} se perde, e a autocura de A tem trabalho. */
    private void finishLost() throws Exception {
        h.add("c");
        h.seed("k", "b", image(6_000, 1));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "b", "a", "x"));
        h.complete("k", "b", "x");
        // Sem custódia no par, A não marca a série como cedida: a autocura é que tira a reivindicação dela.
        h.rpc.rewriter = (command, response) -> Commands.MIGRATE_PREPARE.equals(command)
                ? new MigrateResponse(((MigrateResponse) response).status(), null, 0L) : response;
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "c", "y"));
        h.catalog.put("k", SeriesPlacement.completed(h.catalog.placementStrong("k").orElseThrow(), 2L));
    }

    /**
     * O relatório de status de A autocura a migração e zera a reivindicação de A no journal, na thread do tick. Volta com
     * ela presa no {@code force}.
     */
    private NodeStatusReporter reporterHealingInForce() throws Exception {
        finishLost();
        var a = h.side("a");
        assertNotEquals(0L, a.entry("k").custody().inTag());
        NodeTestHooks.beforeJournalForce(a.journal, gate);
        var handlerMetrics = a.storageHandler().metricsSnapshot();
        NodeStatusReporter reporter = new NodeStatusReporter(h.catalog, a.volume, a.registry, "a", 1L << 30,
                Duration.ofMillis(20), Clock.systemUTC(), () -> handlerMetrics, () -> false, null, a.executor,
                Duration.ZERO);
        reporter.start();
        assertEquals("ngrrd-status-reporter", gate.awaitHolder().getName(), "a autocura está no force");
        return reporter;
    }

    @Test
    void fecharORelatorioDeStatusDuranteOForceNaoDerrubaOJournalNemPerdeVinculo() throws Exception {
        SeriesPlacement other = h.seed("other", "a", image(6_000, 2));
        NodeStatusReporter reporter = reporterHealingInForce();
        var a = h.side("a");
        CompletableFuture<Void> pending = submitBinding(a, "other", other);
        reporter.close(); // o limite de 5 s vence com a gravação no force
        gate.open();

        assertDurable(pending);
        boolean journalFailed = a.journal.isFailed();
        var reopened = h.restart("a");
        assertAll(
                () -> assertFalse(gate.wasInterrupted(), "o fechamento interrompeu quem gravava"),
                () -> assertFalse(journalFailed, "journal em falha até o restart"),
                () -> assertEquals(BINDING, reopened.entry("other").definition(), "vínculo perdido depois de reabrir"),
                () -> assertEquals(0L, reopened.entry("k").custody().inTag(), "a gravação em voo ficou durável"));
    }

    @Test
    void interrupcaoDeQuemFechaNaoEncurtaAEsperaPeloRelatorioDeStatus() throws Exception {
        NodeStatusReporter reporter = reporterHealingInForce();
        AtomicBoolean released = new AtomicBoolean();
        AtomicBoolean releasedOnReturn = new AtomicBoolean();
        AtomicBoolean flag = new AtomicBoolean();
        Thread closer = ThreadGate.closing(() -> {
            reporter.close();
            releasedOnReturn.set(released.get());
            flag.set(Thread.currentThread().isInterrupted());
        });
        closer.interrupt();
        closer.join(Duration.ofMillis(500)); // folga para um fechamento encurtado voltar; bem abaixo do limite de 5 s
        released.set(true);
        gate.open();
        ThreadGate.join(closer);
        assertTrue(releasedOnReturn.get(), "o fechamento voltou com a gravação ainda no force");
        assertTrue(flag.get(), "flag de interrupção perdida");
    }

    @Test
    void autocuraNaoComecaAGravarDepoisDoSinalDeFechamento() throws Exception {
        finishLost();
        var a = h.side("a");
        long inTag = a.entry("k").custody().inTag();
        h.catalog.beforeStrongRead = a.executor::signalClose; // o fechamento chega durante a consulta ao líder
        assertEquals(0, a.executor.healStuckMigrations(Duration.ofMillis(-1)));
        assertTrue(a.hasObject("k"), "a autocura apagou a cópia depois do sinal");
        assertEquals(inTag, a.entry("k").custody().inTag(), "a autocura gravou no journal depois do sinal");
    }

    private void closeWhileForcing(Runnable close) throws InterruptedException {
        Thread closer = ThreadGate.closing(close);
        gate.open();
        ThreadGate.join(closer);
    }

    private static CompletableFuture<Void> submitBinding(CustodyHarness.Side side, String key, SeriesPlacement placement) {
        return side.committer.submit(key,
                new SeriesLifecycleJournal.BindingUpdate(placement.generationId(), BINDING, 0L), false);
    }

    private static void assertDurable(CompletableFuture<Void> pending) {
        assertDoesNotThrow(() -> pending.get(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS),
                "vínculo pendente recusado pelo journal");
    }
}
