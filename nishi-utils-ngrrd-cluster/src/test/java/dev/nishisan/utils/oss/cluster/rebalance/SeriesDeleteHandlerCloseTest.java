package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteResult;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.DefinitionBinding;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.node.SeriesDeleteHandler;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.DeleteControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.DeleteRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code close()} do {@link SeriesDeleteHandler} com a thread de recuperação no meio de uma fase local: ela grava no
 * journal de lifecycle e apaga do volume, e interrompê-la fecharia o {@code FileChannel} para o nó inteiro.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class SeriesDeleteHandlerCloseTest {
    private static final String RECOVERY = "ngrrd-series-deletion-recovery";
    private static final DefinitionBinding BINDING = new DefinitionBinding("ab".repeat(32), Durability.FSYNC);
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final Duration SHORT = Duration.ofMillis(50);
    private static final Duration PROMPT = Duration.ofSeconds(10);

    @TempDir Path base;
    private CustodyHarness h;
    private CustodyHarness.Side a;
    private SeriesDeleteHandler handler;
    private final ThreadGate gate = new ThreadGate();

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        a = h.add("a");
        h.add("b");
        h.leaderId = "a";
    }

    @AfterEach
    void tearDown() {
        gate.open();
        if (handler != null) handler.close();
        h.close();
    }

    /** Handler do nó {@code a} com a recuperação ligada; as fases endereçadas a {@code a} rodam na thread de quem chama. */
    private void start(boolean leader) {
        var rpc = h.new NodeRpc("a");
        handler = new SeriesDeleteHandler(new CustodyHarness.FakeTransport(a.nodeId), h.catalog, rpc, a.lifecycle,
                () -> leader, () -> true, Clock.systemUTC(), Set::of, Duration.ofSeconds(1));
        rpc.local.add(handler);
        handler.start();
    }

    /** Reserva de exclusão de {@code key}, já preparada no journal de {@code a}. */
    private SeriesPlacement prepared(String key, List<String> participants, boolean committed) {
        SeriesPlacement placement = h.seed(key, "a", image(6_000, 1));
        SeriesPlacement reserved = placement.withDeletion(
                new SeriesDeletion("op-" + key, Long.MAX_VALUE, participants, false), 2L);
        h.catalog.put(key, reserved);
        assertEquals(DeleteStatus.DELETED, a.lifecycle.prepare(new DeleteControlRequest(key, reserved)).status());
        if (!committed) return reserved;
        SeriesPlacement confirmed = reserved.withDeletion(reserved.deletion().commit(), 3L);
        h.catalog.put(key, confirmed);
        return confirmed;
    }

    private void closeWhileHeld() throws InterruptedException {
        Thread recovery = gate.awaitHolder();
        assertEquals(RECOVERY, recovery.getName());
        Thread closer = ThreadGate.closing(handler::close);
        gate.open();
        ThreadGate.join(closer);
        ThreadGate.join(recovery);
    }

    // ------------------------------------------------------------------ gravação durável

    @Test
    void fecharDuranteOForceDaRecuperacaoNaoDerrubaOJournalNemPerdeVinculo() throws Exception {
        SeriesPlacement reserved = prepared("k", List.of("a"), false);
        h.catalog.put("k", reserved.withDeletion(null, 3L)); // a reserva sumiu: a recuperação volta a série para ACTIVE
        SeriesPlacement other = h.seed("other", "a", image(6_000, 2));
        NodeTestHooks.beforeJournalForce(a.journal, gate);
        start(false);
        gate.awaitHolder();
        CompletableFuture<Void> pending = a.committer.submit("other",
                new SeriesLifecycleJournal.BindingUpdate(other.generationId(), BINDING, 0L), false);
        closeWhileHeld();

        boolean journalFailed = a.journal.isFailed();
        var reopened = h.restart("a");
        assertAll(
                () -> assertFalse(journalFailed, "journal em falha até o restart"),
                () -> assertDoesNotThrow(() -> pending.get(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS),
                        "vínculo pendente recusado pelo journal"),
                () -> assertEquals(BINDING, reopened.entry("other").definition(), "vínculo perdido depois de reabrir"),
                () -> assertEquals(SeriesLifecycleJournal.Phase.ACTIVE, reopened.entry("k").phase(),
                        "a gravação em voo ficou durável"));
    }

    @Test
    void fecharDuranteODeleteApplyLocalNaoDerrubaOWalDoVolume() throws Exception {
        prepared("k", List.of("a"), true);
        // O APPLY confere a reserva no catálogo na thread da recuperação, logo antes de apagar o objeto.
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.DELETE_APPLY.equals(command)) h.catalog.beforeStrongRead = gate;
        };
        start(true);
        closeWhileHeld();

        assertFalse(a.hasObject("k"), "o APPLY em curso apagou o objeto");
        assertAll(
                () -> assertDoesNotThrow(() -> a.volume.storage().put(CustodyHarness.objectKey("new"), image(100, 3)),
                        "WAL do volume em falha: nenhuma série nova até reabrir"),
                () -> assertFalse(a.hasObjectAfterCrash("k"), "a série apagada voltou depois de reabrir"),
                () -> assertEquals(SeriesLifecycleJournal.Phase.DELETED, a.entry("k").phase(), "o APPLY em curso terminou"));
    }

    // ------------------------------------------------------------------ esperas

    @Test
    void fecharAcordaAEsperaDeOutroParticipanteENaoComecaFaseNova() throws Exception {
        prepared("k", List.of("a", "b"), true);
        CountDownLatch waiting = new CountDownLatch(1);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.DELETE_COMMIT.equals(command) && target.value().equals("b")) {
                waiting.countDown();
                new CountDownLatch(1).await();
            }
        };
        start(true);
        NodeTestHooks.closeTimeout(handler, LONG);
        assertTrue(waiting.await(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS), "a recuperação não chegou a B");
        assertTimeoutPreemptively(PROMPT, handler::close);
        assertEquals(SeriesLifecycleJournal.Phase.COMMITTED, a.entry("k").phase(), "sem B, nada é apagado");
        assertTrue(a.hasObject("k"));
        assertTrue(h.catalog.placementStrong("k").orElseThrow().deletion().committed(), "a reserva fica para a retomada");
        assertFalse(a.journal.isFailed());
    }

    @Test
    void fecharNaoCancelaAFaseEmCursoDeUmPedidoDeCliente() throws Exception {
        prepared("k", List.of("a", "b"), true);
        ThreadGate atPeer = new ThreadGate();
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.DELETE_COMMIT.equals(command) && target.value().equals("b")) atPeer.run();
        };
        start(true);
        // Antes do primeiro ciclo (1 s), o pedido do cliente já está na fase remota, com o lock da série.
        CompletableFuture<Boolean> interrupted = new CompletableFuture<>();
        CompletableFuture<DeleteResult> client = CompletableFuture.supplyAsync(() -> {
            DeleteResult result = handler.delete(new DeleteRequest("k", new DeletePrecondition(Long.MAX_VALUE), "op-k"));
            interrupted.complete(Thread.currentThread().isInterrupted());
            return result;
        }, h.async);
        Thread waiting = atPeer.awaitHolder();
        assertNotEquals(RECOVERY, waiting.getName());
        NodeTestHooks.closeTimeout(handler, SHORT);
        handler.close();
        atPeer.open();
        assertEquals(DeleteStatus.ERROR, client.get(15, TimeUnit.SECONDS).status(), "nenhuma fase nova depois do close()");
        assertFalse(atPeer.wasInterrupted(), "o close() interrompeu o pedido do cliente");
        assertFalse(interrupted.get(15, TimeUnit.SECONDS));
        assertTrue(a.hasObject("k"));
    }

    // ------------------------------------------------------------------ limite

    @Test
    void cicloQuePassaDoLimiteParaNaProximaEntradaSemFaseNova() throws Exception {
        for (String key : List.of("k1", "k2")) {
            h.catalog.put(key, prepared(key, List.of("a"), false).withDeletion(null, 3L));
        }
        NodeTestHooks.beforeJournalForce(a.journal, gate);
        start(false);
        NodeTestHooks.closeTimeout(handler, SHORT);
        Thread recovery = gate.awaitHolder();
        assertTimeoutPreemptively(PROMPT, handler::close);
        assertTrue(recovery.isAlive(), "a gravação em curso não foi interrompida");
        gate.open();
        ThreadGate.join(recovery);
        assertFalse(a.journal.isFailed());
        assertEquals(1L, List.of("k1", "k2").stream()
                .filter(key -> a.entry(key).phase() == SeriesLifecycleJournal.Phase.PREPARED).count(),
                "só a entrada em curso foi gravada");
    }
}
