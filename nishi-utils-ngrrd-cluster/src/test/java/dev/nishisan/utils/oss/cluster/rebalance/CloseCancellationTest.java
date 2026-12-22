package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.node.CustodyWorker;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Cancelamento no {@code close()} do {@link CustodyWorker}: o que acorda na hora, o que sai da fila sem rodar e o que uma thread que passou do limite ainda pode fazer depois de o nó fechar.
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

    // ------------------------------------------------------------------ repetição e ociosidade

    @Test
    void fecharSemTrabalhoOuDeNovoNaoEspera() throws Exception {
        var a = h.side("a");
        NodeTestHooks.closeTimeout(a.worker, LONG);
        a.worker.startFenceCollector(Duration.ofHours(1), Duration.ofHours(1));
        assertTimeoutPreemptively(PROMPT, () -> {
            a.worker.close();
            a.worker.close();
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
}
