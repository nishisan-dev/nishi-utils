package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.LocalReconciler;
import dev.nishisan.utils.oss.cluster.node.MigrationTag;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReleaseRequest;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReleaseResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.objectKey;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Guarda de entrega do reconciliador local (A4.1, §5.8): uma cópia com marca "cedida" só é apagada como órfã quando o
 * dono forte é o {@code cededTo} da marca e prova, por {@code SERIES_CUSTODY}, que tem a reivindicação da marca na mesma
 * geração e com o objeto. O catálogo forte pode regredir (líder novo atrasado; a replicação do NGrid é assíncrona), e a
 * cópia marcada pode ser a única atual. Variantes v1 a v7 da sonda do Refuter, mais o objeto ausente no destino, a
 * troca da marca entre a prova e o delete, o gauge e o alerta por idade.
 */
class CustodyRetainedCopyGuardTest {
    private static final String RETAINED_GAUGE = "custody.retainedMarkedCopies";

    @TempDir Path base;
    private CustodyHarness h;
    private final List<String> warnings = new CopyOnWriteArrayList<>();
    private final Logger reconcilerLogger = Logger.getLogger(LocalReconciler.class.getName());
    private final Handler capture = new Handler() {
        @Override public void publish(LogRecord record) {
            if (record.getMessage() != null) warnings.add(record.getMessage());
        }
        @Override public void flush() { }
        @Override public void close() { }
    };

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        h.add("a");
        h.add("b");
        h.add("c");
        reconcilerLogger.addHandler(capture);
    }

    @AfterEach
    void tearDown() {
        reconcilerLogger.removeHandler(capture);
        h.close();
    }

    // ------------------------------------------------------------------ cenários

    /** {@code from}→A sem custódia (par 8.15), FINISH perdido: {@code from} fica com uma órfã velha sem marca. */
    private SeriesPlacement uncustodiedToA(String key, String from) throws Exception {
        SeriesPlacement onFrom = h.seed(key, from, image(6_000, 1));
        h.rpc.rewriter = (command, response) -> Commands.MIGRATE_PREPARE.equals(command)
                ? new MigrateResponse(((MigrateResponse) response).status(), ((MigrateResponse) response).message(), 0L)
                : response;
        assertEquals(MigrateStatus.COMMITTED, h.migrate(key, from, "a", "y"));
        h.rpc.rewriter = (command, response) -> response;
        SeriesPlacement migrating = h.catalog.placementStrong(key).orElseThrow();
        h.catalog.put(key, SeriesPlacement.completed(migrating, System.currentTimeMillis())); // FINISH perdido
        assertFalse(h.side(from).entry(key).marked(), "corte sem custódia: origem sem marca");
        assertTrue(h.side(from).hasObject(key));
        writeOnlyAtA(key, 2);
        return onFrom;
    }

    /** C→A com custódia, FINISH perdido: C fica marcada Y→A com a órfã velha. */
    private SeriesPlacement custodiedCtoA(String key) throws Exception {
        SeriesPlacement onC = h.seed(key, "c", image(6_000, 1));
        assertEquals(MigrateStatus.COMMITTED, h.migrate(key, "c", "a", "y"));
        SeriesPlacement migrating = h.catalog.placementStrong(key).orElseThrow();
        h.catalog.put(key, SeriesPlacement.completed(migrating, System.currentTimeMillis())); // FINISH perdido
        assertTrue(h.side("c").entry(key).marked());
        writeOnlyAtA(key, 2);
        return onC;
    }

    /** A escreve depois do corte: a imagem nova existe só em A. */
    private void writeOnlyAtA(String key, int seed) {
        h.side("a").volume.storage().atomicReplace(objectKey(key), image(6_000, seed));
        h.side("a").registry.recordObjectWrite(key);
    }

    /** A→B com custódia, COMMIT perdido e abort: A marcada X→B e com a única cópia atual. */
    private void cededCommitLost(String key) throws Exception {
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "perdido");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate(key, "a", "b", "x"));
        h.rpc.interceptor = (target, command, body) -> { };
        h.abort(key, "a", "b", "x");
        assertTrue(h.side("a").entry(key).marked());
    }

    /**
     * A→B com custódia entregue (B com {@code inTag X} e o objeto), FINISH perdido e o forte em {@code ACTIVE(B)} antigo;
     * A reinicia (sem o estado em memória da migração, só o reconciliador limpa a cópia).
     */
    private void deliveredFinishLost(String key) throws Exception {
        h.seed(key, "a", image(6_000, 3));
        assertEquals(MigrateStatus.COMMITTED, h.migrate(key, "a", "b", "x"));
        SeriesPlacement migrating = h.catalog.placementStrong(key).orElseThrow();
        h.catalog.put(key, SeriesPlacement.completed(migrating, 1L)); // FINISH perdido; updatedAt antigo
        h.restart("a");
        assertTrue(h.side("a").entry(key).marked());
        assertEquals(MigrationTag.of("x"), h.side("b").entry(key).custody().inTag());
    }

    /** Dois ciclos no mesmo reconciliador (o primeiro nunca apaga); devolve as órfãs apagadas no segundo. */
    private static int reconcileTwice(LocalReconciler reconciler) {
        reconciler.reconcileOnce();
        return reconciler.reconcileOnce().orphansDeleted();
    }

    private static long retained(LocalReconciler reconciler) {
        return reconciler.custodyMetrics().get(RETAINED_GAUGE);
    }

    private long warningsWith(String marker) {
        return warnings.stream().filter(message -> message.startsWith(marker + " ")).count();
    }

    // ------------------------------------------------------------------ v1–v7

    @Test
    void v1CatalogoRegredidoParaActiveCComOrfaSemMarcaNaoApagaAUnicaCopiaDeA() throws Exception {
        SeriesPlacement onC = uncustodiedToA("s1", "c");
        cededCommitLost("s1");
        assertFalse(h.side("b").hasObject("s1"), "B não recebeu X");
        h.catalog.put("s1", onC); // líder novo atrasado: ACTIVE(C) de antes do flip C→A
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s1"), "a cópia marcada de A é a única atual; C só tem a órfã velha");
        assertEquals(1L, retained(reconciler));
        assertTrue(warnings.stream().anyMatch(message -> message.startsWith("NGRRD_CUSTODY_COPY_RETAINED ")
                && message.contains("motivo=donoDiferenteDoCededTo")));
    }

    @Test
    void v2CatalogoRegredidoParaActiveCComBRecebidoMantemACopiaDeA() throws Exception {
        SeriesPlacement onC = uncustodiedToA("s2", "c");
        assertEquals(MigrateStatus.COMMITTED, h.migrate("s2", "a", "b", "x"));
        SeriesPlacement migrating = h.catalog.placementStrong("s2").orElseThrow();
        h.catalog.put("s2", SeriesPlacement.completed(migrating, System.currentTimeMillis())); // FINISH X perdido
        h.catalog.put("s2", onC);
        h.restart("a"); // sem o estado em memória da migração X, a coleta chega à cópia marcada
        assertTrue(h.side("a").entry("s2").marked());
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s2"), "o dono forte (C) não é o cededTo (B): sem prova, não apaga");
        assertTrue(h.side("b").hasObject("s2"), "B guarda X (N4)");
        assertEquals(1L, retained(reconciler));
    }

    @Test
    void v3HistoricoComCustodiaDeixaCMarcadaEANaoApaga() throws Exception {
        SeriesPlacement onC = custodiedCtoA("s3");
        cededCommitLost("s3");
        h.catalog.put("s3", onC);
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s3"));
    }

    @Test
    void v4MigratingAntigoNaoApaga() throws Exception {
        SeriesPlacement onC = uncustodiedToA("s4", "c");
        cededCommitLost("s4");
        h.catalog.put("s4", SeriesPlacement.migrating(onC, "a", "y", 2L));
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s4"));
        assertEquals(0L, retained(reconciler), "MIGRATING nem chega à guarda");
    }

    @Test
    void v5CatalogoRegredidoParaActiveBAntigoOndeBEOCededToSemTerRecebidoXNaoApaga() throws Exception {
        SeriesPlacement onB = uncustodiedToA("s5", "b");
        cededCommitLost("s5");
        assertTrue(h.side("b").hasObject("s5"), "B tem a órfã velha, sem a reivindicação de X");
        h.catalog.put("s5", onB);
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s5"), "dono forte == cededTo, mas B não tem inTag X: a cópia de A é a única atual");
        assertEquals(1L, retained(reconciler));
        assertTrue(warnings.stream().anyMatch(message -> message.startsWith("NGRRD_CUSTODY_COPY_RETAINED ")
                && message.contains("motivo=semReivindicaçãoDaMarca")));
    }

    @Test
    void v6FinishPerdidoComActiveBRecebidoApagaACopiaDeAComARpcForaDoStripe() throws Exception {
        deliveredFinishLost("s6");
        AtomicBoolean asked = new AtomicBoolean();
        AtomicBoolean stripeFree = new AtomicBoolean(true);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command) && "b".equals(target.value())) {
                asked.set(true);
                if (!h.stripeFree("a", "s6")) stripeFree.set(false);
            }
        };
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(1, reconcileTwice(reconciler));
        assertTrue(asked.get(), "a prova consulta a custódia do dono forte");
        assertTrue(stripeFree.get(), "a RPC da prova sai fora do stripe");
        assertFalse(h.side("a").hasObject("s6"), "vivacidade: com prova de entrega no cededTo, a cópia sai");
        assertTrue(h.side("b").hasObject("s6"));
        assertEquals(0L, retained(reconciler));
    }

    @Test
    void v7CadeiaABCComFinishPerdidoEmAERestartRetemACopiaEOGaugeSobe() throws Exception {
        h.seed("s7", "a", image(6_000, 4));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("s7", "a", "b", "x"));
        SeriesPlacement migrating = h.catalog.placementStrong("s7").orElseThrow();
        h.catalog.put("s7", SeriesPlacement.completed(migrating, 1L)); // FINISH X perdido em A
        assertEquals(MigrateStatus.COMMITTED, h.migrate("s7", "b", "c", "z"));
        h.complete("s7", "b", "z");
        SeriesPlacement onC = h.catalog.placementStrong("s7").orElseThrow();
        h.catalog.put("s7", SeriesPlacement.reassigned(onC, "c", 1L));
        h.restart("a");
        long tag = h.side("a").entry("s7").custody().cededTag();
        assertEquals(MigrationTag.of("x"), tag);

        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s7"), "resíduo de vivacidade: dono forte (C) != cededTo (B), A retém");
        assertTrue(h.side("c").hasObject("s7"));
        assertEquals(1L, retained(reconciler), "o gauge conta a cópia retida");
        assertEquals(1L, warningsWith("NGRRD_CUSTODY_COPY_RETAINED"));
        assertEquals(0, reconciler.reconcileOnce().orphansDeleted(), "retida para sempre sem ação");
        assertEquals(1L, retained(reconciler));
        assertEquals(1L, warningsWith("NGRRD_CUSTODY_COPY_RETAINED"), "o WARN de retenção sai só na entrada");

        // Saída: liberação administrativa da marca; sem marca, a regra das órfãs (dono forte com o objeto) volta a valer.
        CustodyReleaseResponse released = (CustodyReleaseResponse) h.side("a").executor.handleLocal(
                Commands.CUSTODY_RELEASE, new CustodyReleaseRequest("s7", tag));
        assertTrue(released.released());
        assertEquals(1, reconciler.reconcileOnce().orphansDeleted());
        assertFalse(h.side("a").hasObject("s7"));
        assertEquals(0L, retained(reconciler));
    }

    // ------------------------------------------------------------------ prova incompleta e corrida

    @Test
    void destinoComInTagXSemOObjetoNaoProvaAEntregaEACopiaFica() throws Exception {
        deliveredFinishLost("s8");
        h.side("b").volume.storage().delete(objectKey("s8"));
        // O objeto de B some entre o SERIES_EXISTS e o SERIES_CUSTODY: o EXISTS ainda o confirma.
        h.rpc.stub = (target, command, body) -> Commands.SERIES_EXISTS.equals(command)
                ? new SeriesExistsResponse(true, -1L) : null;
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s8"), "inTag X sem o objeto não prova a entrega");
        assertEquals(1L, retained(reconciler));
        assertTrue(warnings.stream().anyMatch(message -> message.startsWith("NGRRD_CUSTODY_COPY_RETAINED ")
                && message.contains("motivo=semObjeto")));
    }

    @Test
    void marcaTrocadaEntreAProvaEODeleteNaoApagaARechecagemSobOStripe() throws Exception {
        deliveredFinishLost("s9");
        var a = h.side("a");
        String generation = a.entry("s9").generationId();
        long newTag = MigrationTag.of("w");
        LocalReconciler reconciler = a.reconciler(Duration.ZERO);
        reconciler.reconcileOnce(); // o primeiro ciclo nunca apaga
        AtomicBoolean swapped = new AtomicBoolean();
        h.rpc.rewriter = (command, response) -> {
            if (Commands.SERIES_CUSTODY.equals(command) && swapped.compareAndSet(false, true)) {
                // Depois da prova de X (B responde inTag X), antes do delete: a marca de A passa a ser W→B.
                assertTrue(a.journal.releaseCededAdmin("s9", MigrationTag.of("x")));
                assertTrue(a.journal.cede("s9", null, generation, newTag, "b", 0L, 0L, 0L, System.currentTimeMillis()));
            }
            return response;
        };
        assertEquals(0, reconciler.reconcileOnce().orphansDeleted(), "a prova é de X; a marca agora é W");
        assertTrue(swapped.get());
        assertTrue(a.hasObject("s9"), "a cópia marcada W→B é a única atual");
        assertEquals(newTag, a.entry("s9").custody().cededTag());
        h.rpc.rewriter = (command, response) -> response;
        assertEquals(0, reconciler.reconcileOnce().orphansDeleted(), "B não tem W: o ciclo seguinte retém");
        assertTrue(a.hasObject("s9"));
        assertEquals(1L, retained(reconciler));
    }

    @Test
    void provaDeEntregaUsaOPrazoDeInspecaoEmCadaChamada() throws Exception {
        deliveredFinishLost("s11");
        Duration inspect = Duration.ofMillis(1_234);
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        reconciler.custodyProofTimeout(inspect);
        String thread = Thread.currentThread().getName();
        assertEquals(1, reconcileTwice(reconciler));
        long proofs = h.rpc.calls(Commands.SERIES_CUSTODY).stream().filter(call -> call.thread().equals(thread)).count();
        List<CustodyHarness.TimedCall> timed = h.rpc.timedCalls.stream()
                .filter(call -> call.command().equals(Commands.SERIES_CUSTODY) && call.thread().equals(thread)).toList();
        assertTrue(proofs >= 1, "a guarda consultou a custódia do dono forte");
        assertEquals(proofs, timed.size(), "toda prova sai pela sobrecarga com prazo");
        assertTrue(timed.stream().allMatch(call -> call.timeout().equals(inspect)), "prazo de inspeção: " + timed);
    }

    @Test
    void provaComPrazoEstouradoRetemACopiaUnica() throws Exception {
        SeriesPlacement onB = uncustodiedToA("s12", "b");
        cededCommitLost("s12");
        h.catalog.put("s12", onB);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command) && "b".equals(target.value()))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "prazo de inspeção");
        };
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        reconciler.custodyProofTimeout(Duration.ofMillis(50));
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s12"), "prazo estourado na prova é ausência de prova: a única cópia fica");
        assertEquals(1L, retained(reconciler));
        assertTrue(warnings.stream().anyMatch(message -> message.startsWith("NGRRD_CUSTODY_COPY_RETAINED ")
                && message.contains("motivo=custódiaInalcançável")));
        h.rpc.interceptor = (target, command, body) -> { };
        assertEquals(0, reconciler.reconcileOnce().orphansDeleted(), "com resposta, B segue sem a reivindicação de X");
        assertTrue(h.side("a").hasObject("s12"));
    }

    @Test
    void provaComPrazoEstouradoSoAdiaACopiaRedundante() throws Exception {
        deliveredFinishLost("s13");
        AtomicBoolean slow = new AtomicBoolean(true);
        h.rpc.interceptor = (target, command, body) -> {
            if (slow.get() && Commands.SERIES_CUSTODY.equals(command) && "b".equals(target.value()))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "prazo de inspeção");
        };
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO);
        assertEquals(0, reconcileTwice(reconciler));
        assertTrue(h.side("a").hasObject("s13"), "sem resposta, nem a cópia redundante sai");
        assertEquals(1L, retained(reconciler));
        slow.set(false);
        assertEquals(1, reconciler.reconcileOnce().orphansDeleted(), "o ciclo seguinte, com a prova, apaga");
        assertFalse(h.side("a").hasObject("s13"));
        assertEquals(0L, retained(reconciler));
    }

    // ------------------------------------------------------------------ alerta por idade

    @Test
    void copiaRetidaAlemDoPrazoAlertaComLimiteDeTaxa() throws Exception {
        SeriesPlacement onC = uncustodiedToA("s10", "c");
        cededCommitLost("s10");
        h.catalog.put("s10", onC);
        MovableClock clock = new MovableClock();
        LocalReconciler reconciler = h.side("a").reconciler(Duration.ZERO, clock);
        reconcileTwice(reconciler);
        assertEquals(1L, retained(reconciler));
        assertEquals(0L, warningsWith("NGRRD_CUSTODY_COPY_RETAINED_STALE"), "dentro do prazo: sem alerta");

        clock.advance(LocalReconciler.RETAINED_STALE_AFTER.plusMinutes(1));
        reconciler.reconcileOnce();
        assertEquals(1L, warningsWith("NGRRD_CUSTODY_COPY_RETAINED_STALE"));
        assertTrue(warnings.stream().anyMatch(message -> message.startsWith("NGRRD_CUSTODY_COPY_RETAINED_STALE ")
                && message.contains("séries=1") && message.contains("s10") && message.contains("--release")));
        reconciler.reconcileOnce();
        assertEquals(1L, warningsWith("NGRRD_CUSTODY_COPY_RETAINED_STALE"), "limite de taxa");

        clock.advance(LocalReconciler.RETAINED_STALE_LOG_INTERVAL);
        reconciler.reconcileOnce();
        assertEquals(2L, warningsWith("NGRRD_CUSTODY_COPY_RETAINED_STALE"), "periódico enquanto a cópia segue retida");
        assertTrue(h.side("a").hasObject("s10"));
    }

    /** Relógio do sistema com deslocamento ajustável. */
    private static final class MovableClock extends Clock {
        private final AtomicLong offsetMs = new AtomicLong();

        void advance(Duration duration) {
            offsetMs.addAndGet(duration.toMillis());
        }

        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public long millis() { return System.currentTimeMillis() + offsetMs.get(); }
        @Override public Instant instant() { return Instant.ofEpochMilli(millis()); }
    }
}
