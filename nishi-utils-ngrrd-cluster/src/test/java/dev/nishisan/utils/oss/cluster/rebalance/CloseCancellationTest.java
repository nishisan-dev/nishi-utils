package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.CustodyWorker;
import dev.nishisan.utils.oss.cluster.node.MigrationTag;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigratePrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStartRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Cancelamento no {@code close()} do {@link CustodyWorker} e do {@link MigrationExecutor}: o que acorda na hora, o que sai
 * da fila sem rodar e o que uma thread que passou do limite ainda pode fazer depois de o nó fechar.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class CloseCancellationTest {
    /** Limite que nenhum caso que acorda na hora pode atingir. */
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final Duration SHORT = Duration.ofMillis(50);
    private static final Duration PROMPT = Duration.ofSeconds(10);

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

    /** A cede a série a B, o commit se perde e o coordenador aborta: A fica marcada e o resolvedor tem trabalho. */
    private void ceded(String key) throws Exception {
        h.seed(key, "a", image(6_000, key.hashCode()));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "commit perdido");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate(key, "a", "b", "x-" + key));
        h.rpc.interceptor = (target, command, body) -> { };
        h.abort(key, "a", "b", "x-" + key);
        assertTrue(h.side("a").entry(key).marked());
        h.rpc.calls.clear();
    }

    /** Prende a primeira chamada de {@code command} até uma interrupção, como a espera real por uma resposta. */
    private CountDownLatch waitForeverOn(String command) {
        CountDownLatch waiting = new CountDownLatch(1);
        h.rpc.interceptor = (target, called, body) -> {
            if (command.equals(called)) {
                waiting.countDown();
                new CountDownLatch(1).await();
            }
        };
        return waiting;
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS), "ponto não alcançado");
    }

    private byte[] journalFile(String node) throws Exception {
        return Files.readAllBytes(base.resolve(node).resolve("lifecycle").resolve("series-lifecycle.wal"));
    }

    // ------------------------------------------------------------------ esperas

    @Test
    void fecharOTrabalhoDeCustodiaAcordaAEsperaDeRpc() throws Exception {
        ceded("k");
        var a = h.side("a");
        NodeTestHooks.closeTimeout(a.worker, LONG);
        CountDownLatch waiting = waitForeverOn(Commands.SERIES_CUSTODY);
        a.worker.hold(false);
        a.worker.resolve("k");
        await(waiting);
        assertTimeoutPreemptively(PROMPT, a.worker::close);
        assertTrue(a.entry("k").marked(), "sem resposta do destino, nada é liberado");
        assertFalse(a.journal.isFailed());
    }

    @Test
    void fecharOExecutorDeMigracaoAcordaAEsperaDeRpcEALimitacaoDeBanda() throws Exception {
        h.seed("k", "a", image(6_000, 1));
        var a = h.side("a");
        a.executor.closeTimeoutForTests(LONG);
        CountDownLatch waiting = waitForeverOn(Commands.MIGRATE_CHUNK);
        assertEquals(MigrateStatus.OK, h.start("k", "a", "b", "x").status());
        await(waiting);
        assertTimeoutPreemptively(PROMPT, a.executor::close);
        assertFalse(a.entry("k").marked());

        // 1 byte/s: o segundo chunk esperaria mais de uma hora pela banda.
        h.rpc.interceptor = (target, command, body) -> { };
        h.rpc.calls.clear();
        h.seed("slow", "a", image(9_000, 2));
        var slow = new MigrationExecutor(new CustodyHarness.FakeTransport(a.nodeId), a.registry, a.volume, h.rpc, h.catalog,
                a.nodeId, "series", 4_096L, CustodyHarness.MAX_SERIES_BYTES, 1L, Clock.systemUTC());
        slow.closeTimeoutForTests(LONG);
        h.rpc.register(a.nodeId, slow);
        h.catalog.put("slow", SeriesPlacement.migrating(
                h.catalog.placementStrong("slow").orElseThrow(), "b", "y", 1L));
        slow.handleLocal(Commands.MIGRATE_START,
                new MigrateStartRequest("slow", "y", "b"));
        CustodyHarness.awaitTrue("primeiro chunk", () -> h.rpc.count(Commands.MIGRATE_CHUNK) == 1L);
        assertTimeoutPreemptively(PROMPT, slow::close);
        assertEquals(1L, h.rpc.count(Commands.MIGRATE_CHUNK));
    }

    // ------------------------------------------------------------------ fila

    @Test
    void oQueEstavaNaFilaDaCustodiaSaiSemRodar() throws Exception {
        ceded("k1");
        ceded("k2");
        ceded("k3");
        var a = h.side("a");
        NodeTestHooks.closeTimeout(a.worker, LONG);
        // k3 falha uma vez e fica no backoff; k1 prende a thread; k2 já venceu e espera a vez na fila.
        CountDownLatch failed = new CountDownLatch(1);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command)) {
                failed.countDown();
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "destino inalcançável");
            }
        };
        a.worker.hold(false);
        a.worker.resolve("k3");
        await(failed);
        h.rpc.interceptor = (target, command, body) -> { };
        NodeTestHooks.beforeJournalForce(a.journal, gate);
        a.worker.resolve("k1");
        gate.awaitHolder();
        a.worker.resolve("k2");
        h.rpc.calls.clear();
        Thread closer = ThreadGate.closing(a.worker::close);
        gate.open();
        ThreadGate.join(closer);

        assertFalse(a.entry("k1").marked(), "a rodada em curso termina a gravação que começou");
        assertTrue(a.entry("k2").marked(), "o que estava na fila não roda");
        assertTrue(a.entry("k3").marked(), "o que esperava o backoff não roda");
        assertEquals(0, h.rpc.calls.size(), "nem uma RPC depois do close()");
        a.worker.resolve("k2");
        assertEquals(0, h.rpc.calls.size(), "pedido depois do close() é ignorado");
    }

    @Test
    void tarefaEmBackoffLongoNaoAtrasaOFechamento() throws Exception {
        ceded("k");
        ceded("last");
        var a = h.side("a");
        NodeTestHooks.closeTimeout(a.worker, LONG);
        // A imagem mudou depois da marca: a decisão é ambígua e o gatilho seguinte só roda 30 s depois.
        a.volume.storage().put(CustodyHarness.objectKey("k"), image(6_000, 9));
        a.worker.hold(false);
        a.worker.resolve("k");
        a.worker.resolve("last"); // uma thread só: quando esta termina, a rodada de k já acabou
        CustodyHarness.awaitTrue("last liberada", () -> !a.entry("last").marked());
        a.worker.resolve("k");
        assertTimeoutPreemptively(PROMPT, a.worker::close);
        assertTrue(a.entry("k").marked());
    }

    // ------------------------------------------------------------------ thread que passa do limite

    @Test
    void trabalhoDeCustodiaQuePassaDoLimiteNaoLiberaNadaDepoisDeONoFechar() throws Exception {
        ceded("k");
        var a = h.side("a");
        NodeTestHooks.closeTimeout(a.worker, SHORT);
        a.worker.hooks(new CustodyWorker.Hooks() {
            @Override public void beforeStep3(String seriesKey) { gate.run(); }
        });
        a.worker.hold(false);
        a.worker.resolve("k");
        Thread survivor = gate.awaitHolder(); // já tem a resposta que autorizaria a liberação
        var reopened = h.restart("a");
        byte[] before = journalFile("a");
        gate.open();
        ThreadGate.join(survivor);
        assertArrayEquals(before, journalFile("a"), "nenhum byte depois do fechamento");
        assertFalse(a.journal.isFailed(), "nem chegou a tentar");
        assertTrue(reopened.entry("k").marked());
        assertEquals(CustodyWorker.Outcome.RELEASED, reopened.worker.resolveOnce("k"), "a próxima subida decide com prova");
    }

    @Test
    void limpezaQuePassaDoLimiteNaoRevogaNemApagaDepoisDeONoFechar() throws Exception {
        // B recebeu a série, a migração foi abortada e o operador liberou A: a origem prova, e a cópia de B pode sair.
        h.seed("k", "a", image(6_000, 1));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        h.catalog.put("k", SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 2L));
        long tag = MigrationTag.of("x");
        assertTrue(h.side("a").journal.releaseCededAdmin("k", tag));
        var b = h.side("b");
        NodeTestHooks.closeTimeout(b.worker, SHORT);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command) && target.value().equals("a")) gate.run();
        };
        var cleanup = CompletableFuture.supplyAsync(() -> b.worker.cleanupOnce("k", tag), h.async);
        gate.awaitHolder(); // a resposta da origem, que autoriza a exclusão, chega depois do close()
        byte[] before = journalFile("b");
        assertTimeoutPreemptively(PROMPT, b.worker::close);
        gate.open();
        assertEquals(CustodyWorker.Outcome.RETRY, cleanup.get(15, TimeUnit.SECONDS));
        assertArrayEquals(before, journalFile("b"), "nenhum byte depois do fechamento");
        assertEquals(tag, b.entry("k").custody().inTag(), "a reivindicação fica para a próxima subida");
        assertTrue(b.hasObject("k"), "a cópia fica para a próxima subida");
    }

    @Test
    void transferenciaQuePassaDoLimiteAntesDaMarcaNaoCedeDepoisDeONoFechar() throws Exception {
        h.seed("k", "a", image(6_000, 1));
        var a = h.side("a");
        a.executor.closeTimeoutForTests(SHORT);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command)) gate.run(); // a releitura do destino, logo antes da marca
        };
        assertEquals(MigrateStatus.OK, h.start("k", "a", "b", "x").status());
        Thread survivor = gate.awaitHolder();
        var reopened = h.restart("a");
        byte[] before = journalFile("a");
        gate.open();
        ThreadGate.join(survivor);
        assertArrayEquals(before, journalFile("a"), "nenhum byte depois do fechamento");
        assertFalse(a.journal.isFailed(), "nem chegou a tentar");
        assertFalse(reopened.entry("k").marked());
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_COMMIT), "sem marca durável, nenhum commit sai");
    }

    @Test
    void transferenciaQuePassaDoLimiteComAMarcaDuravelDeixaUmSoAceitante() throws Exception {
        h.seed("k", "a", image(6_000, 1));
        var a = h.side("a");
        a.executor.closeTimeoutForTests(SHORT);
        a.executor.custodyHooks(new MigrationExecutor.CustodyHooks() {
            @Override public void afterCede(String seriesKey, String migrationId) { gate.run(); }
        });
        assertEquals(MigrateStatus.OK, h.start("k", "a", "b", "x").status());
        Thread survivor = gate.awaitHolder();
        var reopened = h.restart("a");
        byte[] before = journalFile("a");
        gate.open();
        ThreadGate.join(survivor);
        assertArrayEquals(before, journalFile("a"), "a origem não grava depois do fechamento");
        assertTrue(reopened.entry("k").marked(), "A segue recusando a série");
        assertEquals(MigrateStatus.COMMITTED, h.status("b", "k", "x").status(), "B é o único aceitante");
    }

    // ------------------------------------------------------------------ repetição e ociosidade

    @Test
    void fecharSemTrabalhoOuDeNovoNaoEspera() throws Exception {
        var a = h.side("a");
        NodeTestHooks.closeTimeout(a.worker, LONG);
        a.executor.closeTimeoutForTests(LONG);
        a.worker.startFenceCollector(Duration.ofHours(1), Duration.ofHours(1));
        assertTimeoutPreemptively(PROMPT, () -> {
            a.worker.close();
            a.worker.close();
            a.executor.close();
            a.executor.close();
        });
    }

    @Test
    void fecharDeNovoComAThreadAindaPresaNaoEsperaOutraVez() throws Exception {
        ceded("k");
        var a = h.side("a");
        a.worker.hooks(new CustodyWorker.Hooks() {
            @Override public void afterStep1(String seriesKey) { gate.run(); }
        });
        NodeTestHooks.closeTimeout(a.worker, SHORT);
        a.worker.hold(false);
        a.worker.resolve("k");
        gate.awaitHolder();
        a.worker.close();
        NodeTestHooks.closeTimeout(a.worker, LONG);
        assertTimeoutPreemptively(PROMPT, a.worker::close);
    }

    @Test
    void reservasDeEntradaSaemNoFechamento() {
        var b = h.side("b");
        h.seed("k", "a", image(6_000, 1));
        h.catalog.put("k", SeriesPlacement.migrating(
                h.catalog.placementStrong("k").orElseThrow(), "b", "x", 1L));
        var prepared = (MigrateResponse) b.executor.handleLocal(
                Commands.MIGRATE_PREPARE, new MigratePrepareRequest("k", "x",
                        CustodyHarness.objectKey("k"), 6_000L, true));
        assertEquals(MigrateStatus.COPY_READY, prepared.status(), prepared.message());
        assertTrue(b.volume.storage().reservedBytes() > 0L);
        b.executor.close();
        assertEquals(0L, b.volume.storage().reservedBytes());
    }

    @Test
    void reservaAdmitidaDuranteAEsperaTambemSaiNoFechamento() throws Exception {
        var a = h.side("a");
        a.executor.closeTimeoutForTests(LONG);
        h.seed("out", "a", image(6_000, 1));
        h.seed("in", "b", image(6_000, 2));
        a.executor.custodyHooks(new MigrationExecutor.CustodyHooks() {
            @Override public void afterCede(String seriesKey, String migrationId) { gate.run(); }
        });
        assertEquals(MigrateStatus.OK, h.start("out", "a", "b", "x").status());
        gate.awaitHolder();
        Thread closer = ThreadGate.closing(a.executor::close);
        h.catalog.put("in", SeriesPlacement.migrating(
                h.catalog.placementStrong("in").orElseThrow(), "a", "y", 1L));
        var prepared = (MigrateResponse) a.executor.handleLocal(
                Commands.MIGRATE_PREPARE, new MigratePrepareRequest("in", "y",
                        CustodyHarness.objectKey("in"), 6_000L, true));
        assertEquals(MigrateStatus.COPY_READY, prepared.status(), prepared.message());
        gate.open();
        ThreadGate.join(closer);
        assertEquals(0L, a.volume.storage().reservedBytes());
    }
}
