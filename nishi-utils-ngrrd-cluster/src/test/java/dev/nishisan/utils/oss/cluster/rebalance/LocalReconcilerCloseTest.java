package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.DefinitionBinding;
import dev.nishisan.utils.oss.cluster.node.LocalReconciler;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code close()} do {@link LocalReconciler} com um ciclo no meio de uma gravação: a quarentena vai ao journal de lifecycle
 * e a exclusão de uma órfã ao WAL do volume, e interromper a thread fecharia o {@code FileChannel} para o nó inteiro.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class LocalReconcilerCloseTest {
    private static final String WORKER = "ngrrd-local-reconciler";
    private static final DefinitionBinding BINDING = new DefinitionBinding("ab".repeat(32), Durability.FSYNC);
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final Duration SHORT = Duration.ofMillis(50);
    private static final Duration PROMPT = Duration.ofSeconds(10);

    @TempDir Path base;
    private CustodyHarness h;
    private CustodyHarness.Side a;
    private LocalReconciler reconciler;
    private final ThreadGate gate = new ThreadGate();

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        a = h.add("a");
        h.add("b");
        h.leaderId = "a";
        reconciler = new LocalReconciler(a.volume, h.catalog, h.new NodeRpc("a"), a.registry, "a", "series", Duration.ZERO,
                Duration.ofMillis(20), () -> true, Clock.systemUTC());
    }

    @AfterEach
    void tearDown() {
        gate.open();
        reconciler.close();
        h.close();
    }

    /** Objeto no volume de {@code a} sem placement no catálogo: o ciclo o põe em quarentena. */
    private void unplaced(String key) {
        h.seed(key, "a", image(6_000, 1));
        h.catalog.removePlacement(key);
    }

    /** Cópia de {@code key} em {@code a} com o placement e o objeto em {@code b}: órfã a partir do segundo ciclo. */
    private void orphan(String key) {
        h.seed(key, "b", image(6_000, 1));
        a.volume.storage().put(CustodyHarness.objectKey(key), image(6_000, 1));
    }

    private void closeWhileHeld() throws InterruptedException {
        Thread worker = gate.awaitHolder();
        assertEquals(WORKER, worker.getName());
        Thread closer = ThreadGate.closing(reconciler::close);
        gate.open();
        ThreadGate.join(closer);
        ThreadGate.join(worker);
    }

    // ------------------------------------------------------------------ gravação durável

    @Test
    void fecharDuranteOForceDaQuarentenaNaoDerrubaOJournalNemPerdeVinculo() throws Exception {
        unplaced("k");
        SeriesPlacement other = h.seed("other", "a", image(6_000, 2));
        NodeTestHooks.beforeJournalForce(a.journal, gate);
        reconciler.start();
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
                () -> assertEquals(SeriesLifecycleJournal.Phase.QUARANTINED, reopened.entry("k").phase(),
                        "a quarentena em voo ficou durável"));
    }

    @Test
    void fecharDuranteAExclusaoDeOrfaNaoDerrubaOWalDoVolume() throws Exception {
        orphan("k");
        // Confirmada a cópia no dono, o ciclo relê o placement sob o stripe e apaga, na mesma thread.
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_EXISTS.equals(command)) h.catalog.beforeStrongRead = gate;
        };
        reconciler.start();
        closeWhileHeld();

        assertDoesNotThrow(() -> a.volume.storage().put(CustodyHarness.objectKey("new"), image(100, 3)),
                "WAL do volume em falha: nenhuma série nova até reabrir");
        assertEquals(a.hasObject("k"), a.hasObjectAfterCrash("k"), "a exclusão só valeu em memória");
    }

    // ------------------------------------------------------------------ esperas

    @Test
    void fecharAcordaAEsperaDeRpcESemRespostaNadaEApagado() throws Exception {
        orphan("k");
        NodeTestHooks.closeTimeout(reconciler, LONG);
        CountDownLatch waiting = new CountDownLatch(1);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_EXISTS.equals(command)) {
                waiting.countDown();
                new CountDownLatch(1).await();
            }
        };
        reconciler.start();
        assertTrue(waiting.await(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS), "o ciclo não perguntou ao dono");
        assertTimeoutPreemptively(PROMPT, reconciler::close);
        assertTrue(a.hasObject("k"));
    }

    // ------------------------------------------------------------------ limite e fila

    @Test
    void cicloQuePassaDoLimiteNaoApagaAOrfaDepoisDeSolto() throws Exception {
        orphan("k");
        NodeTestHooks.closeTimeout(reconciler, SHORT);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_EXISTS.equals(command)) h.catalog.beforeStrongRead = gate;
        };
        reconciler.start();
        Thread worker = gate.awaitHolder();
        assertTimeoutPreemptively(PROMPT, reconciler::close);
        assertTrue(worker.isAlive());
        gate.open();
        ThreadGate.join(worker);
        assertTrue(a.hasObject("k"), "exclusão começada depois do close()");
    }

    @Test
    void quarentenaQuePassaDoLimiteTerminaSemDerrubarOJournal() throws Exception {
        unplaced("k");
        NodeTestHooks.closeTimeout(reconciler, SHORT);
        NodeTestHooks.beforeJournalForce(a.journal, gate);
        reconciler.start();
        Thread worker = gate.awaitHolder();
        reconciler.close(); // o prazo vence com a gravação no force
        assertTrue(worker.isAlive());
        gate.open();
        ThreadGate.join(worker);
        assertFalse(a.journal.isFailed(), "a espera vencida interrompeu a gravação");
        assertEquals(SeriesLifecycleJournal.Phase.QUARANTINED, h.restart("a").entry("k").phase());
    }

    @Test
    void cicloEmCursoParaNaProximaSerieEOsAgendadosNaoRodam() throws Exception {
        for (String key : List.of("k1", "k2", "k3")) unplaced(key);
        NodeTestHooks.beforeJournalForce(a.journal, gate);
        reconciler.start();
        gate.awaitHolder();
        reconciler.onLeaderChanged(a.nodeId); // mais um ciclo na fila
        closeWhileHeld();
        assertEquals(1L, List.of("k1", "k2", "k3").stream()
                .filter(key -> a.entry(key).phase() == SeriesLifecycleJournal.Phase.QUARANTINED).count(),
                "só a quarentena em curso foi gravada");
        assertDoesNotThrow(() -> reconciler.onLeaderChanged(a.nodeId), "troca de liderança depois do close()");
        assertFalse(a.journal.isFailed());
    }
}
