package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.CustodyFenceStore;
import dev.nishisan.utils.oss.cluster.node.CustodyWorker;
import dev.nishisan.utils.oss.cluster.node.MigrationTag;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.CustodyOutcome;
import dev.nishisan.utils.oss.cluster.protocol.DeleteControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateCommitRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.objectKey;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Resolvedor no nó marcado e cercamento durável no destino (8.16.0, §6.2, §2.5, §7.4, §9 itens 4, 5, 9, 10, 18, 19,
 * 20 e 21), com intercalações determinísticas nos pontos F1 (commit atrasado), E1 (depois da primeira etapa) e E2
 * (depois da RPC, antes da terceira etapa).
 */
class CustodyResolverTest {
    @TempDir Path base;
    private CustodyHarness h;
    private final AtomicReference<MigrateCommitRequest> lostCommit = new AtomicReference<>();

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        h.add("a");
        h.add("b");
        h.add("c");
        h.leaderAt("c");
    }

    @AfterEach
    void tearDown() {
        h.close();
    }

    /** A cede X a B, o commit se perde (guardado em {@link #lostCommit}) e o coordenador aborta: A fica marcada. */
    private SeriesPlacement cededButNotCommitted(String key, String migrationId) throws Exception {
        SeriesPlacement placement = cededCommitHeld(key, migrationId);
        MigrateResponse[] aborted = h.abort(key, "a", "b", migrationId);
        assertTrue(aborted[0].declaresCeded(), "o ABORT da origem declara a marca (E3)");
        return placement;
    }

    /** Como {@link #cededButNotCommitted}, sem o abort: o catálogo segue {@code MIGRATING(X)}. */
    private SeriesPlacement cededCommitHeld(String key, String migrationId) throws Exception {
        SeriesPlacement placement = h.seed(key, "a", image(6_000, key.hashCode()));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) {
                lostCommit.set((MigrateCommitRequest) body);
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "commit perdido");
            }
        };
        assertEquals(MigrateStatus.ERROR, h.migrate(key, "a", "b", migrationId));
        h.rpc.interceptor = (target, command, body) -> { };
        assertTrue(h.side("a").entry(key).marked());
        assertEquals(h.side("a").entry(key).custody().cededTag(), MigrationTag.of(migrationId));
        return placement;
    }

    private MigrateResponse deliverLostCommit() {
        return (MigrateResponse) h.side("b").executor.handleLocal(Commands.MIGRATE_COMMIT, lostCommit.get());
    }

    @Test
    void naoRecebidoCercadoNaMesmaEpocaESeqLiberaEOCommitTardioERecusado() throws Exception {
        cededButNotCommitted("k", "x");
        assertEquals(dev.nishisan.utils.oss.cluster.protocol.SeriesStatus.MIGRATING,
                h.side("a").lifecycle.gate("k", null), "I4: marcada, A recusa");
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce("k"));
        assertFalse(h.side("a").entry("k").marked());
        assertNull(h.side("a").lifecycle.gate("k", null), "A volta a servir");
        assertTrue(h.side("b").journal.fences().isFenced("k", MigrationTag.of("x")));
        // I5: o COMMIT X entregue depois do cercamento é recusado (cercamento antes de tudo, e sem staging).
        MigrateResponse late = deliverLostCommit();
        assertEquals(MigrateStatus.ERROR, late.status());
        assertFalse(h.side("b").hasObject("k"));
        assertNull(h.side("b").entry("k"));
    }

    @Test
    void f1CommitAtrasadoPeloTransporteChegaDepoisDoCercamentoESoAOrigemAceita() throws Exception {
        h.seed("k", "a", image(6_000, 1));
        CountDownLatch commitHeld = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) {
                commitHeld.countDown();
                assertTrue(release.await(15, TimeUnit.SECONDS));
            }
        };
        assertEquals(MigrateStatus.OK, h.start("k", "a", "b", "x").status());
        assertTrue(commitHeld.await(15, TimeUnit.SECONDS), "o commit está preso no transporte");
        // O líder perdeu a paciência: reverte o catálogo e avisa só a origem (o ABORT ao destino se perde).
        h.catalog.put("k", SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 2L));
        h.side("a").executor.handleLocal(Commands.MIGRATE_ABORT,
                new dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest("k", "x"));
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce("k"));
        release.countDown();
        assertEquals(MigrateStatus.ERROR, h.awaitOutcome("a", "k", "x"), "o commit atrasado é recusado");
        assertFalse(h.side("b").hasObject("k"), "um único aceitante: A");
        assertNull(h.side("a").lifecycle.gate("k", null));
    }

    /** O coordenador desiste e reverte o catálogo; o ABORT ao destino se perde. */
    private void abortOnlyAtSource(String key, String migrationId) {
        h.catalog.put(key, SeriesPlacement.aborted(h.catalog.placementStrong(key).orElseThrow(), 2L));
        h.side("a").executor.handleLocal(Commands.MIGRATE_ABORT,
                new dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest(key, migrationId));
    }

    @Test
    void commitQueChegouAntesDoCercamentoRespondeRecebidoEPedeReconciliacao() throws Exception {
        cededCommitHeld("k", "x");
        assertEquals(MigrateStatus.COMMITTED, deliverLostCommit().status(), "B instala X antes da pergunta");
        abortOnlyAtSource("k", "x");
        h.rpc.calls.clear();
        assertEquals(CustodyWorker.Outcome.RECONCILE_REQUESTED, h.side("a").worker.resolveOnce("k"));
        assertTrue(h.side("a").entry("k").marked(), "RECEIVED nunca libera");
        assertEquals(1L, h.rpc.count(Commands.CUSTODY_RECONCILE));
        assertFalse(h.side("b").journal.fences().isFenced("k", MigrationTag.of("x")), "recebido não é cercado");
        // O líder recebe o pedido, segue a cadeia e regrava o placement para B.
        CustodyHarness.awaitTrue("reflip para B", () -> h.catalog.isActive("k", "b"));
        assertEquals(1L, h.leader.metrics().get("custody.reflips"));
        assertEquals(CustodyReconciler.Outcome.NOTHING, h.leader.reconcileOnce("k"), "B não tem marca: nada mais");
    }

    @Test
    void e1ECadaEventoConcorrenteEntreAsEtapasAbortaATerceira() throws Exception {
        String[] names = {"liberação administrativa", "FINISH ou coleta (objeto apagado)", "troca de geração",
                "escrita deste processo no objeto", "commit-in"};
        var a = h.side("a");
        for (int i = 0; i < names.length; i++) {
            for (boolean atE2 : new boolean[] {false, true}) {
                String key = "k" + i + (atE2 ? "e2" : "e1");
                String id = "x-" + key;
                cededButNotCommitted(key, id);
                Runnable event = event(i, a, key, a.entry(key).generationId(), MigrationTag.of(id));
                a.worker.hooks(atE2 ? new CustodyWorker.Hooks() {
                    @Override public void beforeStep3(String seriesKey) { event.run(); }
                } : new CustodyWorker.Hooks() {
                    @Override public void afterStep1(String seriesKey) { event.run(); }
                });
                CustodyWorker.Outcome outcome = a.worker.resolveOnce(key);
                assertNotEquals(CustodyWorker.Outcome.RELEASED, outcome, names[i] + (atE2 ? " na E2" : " na E1"));
                assertEquals(CustodyWorker.Outcome.RETRY, outcome, names[i] + (atE2 ? " na E2" : " na E1"));
            }
        }
        a.worker.hooks(CustodyWorker.Hooks.NONE);
    }

    /** Evento local concorrente com o resolvedor (§6.2): todos mudam a marca, o seq, a geração, o objeto ou o writeCount. */
    private static Runnable event(int index, CustodyHarness.Side a, String key, String gen, long tag) {
        return switch (index) {
            case 0 -> () -> assertTrue(a.journal.releaseCededAdmin(key, tag));
            case 1 -> () -> { a.volume.storage().delete(objectKey(key)); a.registry.recordObjectWrite(key); };
            case 2 -> () -> a.journal.put(key, new SeriesLifecycleJournal.Entry("g-new", 1L,
                    SeriesLifecycleJournal.Phase.ACTIVE, null));
            case 3 -> () -> { a.volume.storage().atomicReplace(objectKey(key), image(6_000, 77)); a.registry.recordObjectWrite(key); };
            default -> () -> a.journal.commitIn(key, new SeriesLifecycleJournal.Entry(gen, 1L,
                    SeriesLifecycleJournal.Phase.ACTIVE, null), new SeriesLifecycleJournal.CustodyIn(5L, "b", 1L));
        };
    }

    @Test
    void imagemDiferenteSemEscritaDesteProcessoLevaAAmbiguousENuncaLibera() throws Exception {
        cededButNotCommitted("k", "x");
        // D2: a imagem muda sem passar por um caminho desta versão (outra versão, ou commit-in interrompido por queda).
        h.side("a").volume.storage().atomicReplace(objectKey("k"), image(6_000, 99));
        assertEquals(CustodyWorker.Outcome.AMBIGUOUS, h.side("a").worker.resolveOnce("k"));
        assertTrue(h.side("a").entry("k").marked(), "nunca invalida nem libera");
        assertTrue(h.side("a").worker.isAmbiguous("k"));
        assertEquals(1L, h.side("a").worker.metrics().get("custody.ambiguous"));
        assertFalse(h.side("b").journal.fences().isFenced("k", MigrationTag.of("x")), "nem chega a perguntar ao destino");
    }

    @Test
    void erroComJournalDoDestinoEmFalhaNaoDecide() throws Exception {
        cededButNotCommitted("k", "x");
        Field failed = SeriesLifecycleJournal.class.getDeclaredField("failed");
        failed.setAccessible(true);
        failed.set(h.side("b").journal, true);
        assertEquals(CustodyWorker.Outcome.RETRY, h.side("a").worker.resolveOnce("k"));
        assertTrue(h.side("a").entry("k").marked());
        assertFalse(h.side("b").journal.fences().isFenced("k", MigrationTag.of("x")), "F4: com o journal em falha, B não cerca");
    }

    @Test
    void destinoComEpocaNovaPelaPerdaDoArquivoDeCercamentosLevaAAmbiguousE2() throws Exception {
        cededButNotCommitted("k", "x");
        long before = h.side("b").journal.custodyEpoch();
        h.side("b").close();
        h.sides.remove("b");
        Files.delete(base.resolve("b").resolve("lifecycle").resolve(CustodyFenceStore.FILE_NAME));
        h.add("b");
        assertNotEquals(before, h.side("b").journal.custodyEpoch(), "arquivo perdido: época nova");
        assertEquals(CustodyWorker.Outcome.AMBIGUOUS, h.side("a").worker.resolveOnce("k"));
        assertTrue(h.side("a").entry("k").marked(), "época diferente: a liberação não passa");
    }

    @Test
    void seqDoDestinoDiferenteDoLidoAntesDoCorteLevaAAmbiguous() throws Exception {
        SeriesPlacement placement = cededButNotCommitted("k", "x");
        var b = h.side("b");
        b.journal.markOutgoing("k", new SeriesLifecycleJournal.Entry(placement.generationId(), 1L,
                SeriesLifecycleJournal.Phase.ACTIVE, null), placement.generationId(), 321L);
        assertEquals(CustodyWorker.Outcome.AMBIGUOUS, h.side("a").worker.resolveOnce("k"));
        assertTrue(h.side("a").entry("k").marked());
    }

    @Test
    void exclusaoTentadaQueCriaAEntradaNoDestinoNaoSobeOSeqEALiberacaoPassaE6() throws Exception {
        SeriesPlacement placement = cededButNotCommitted("k", "x");
        var b = h.side("b");
        SeriesPlacement reserved = placement.withDeletion(new SeriesDeletion("op", Long.MAX_VALUE, List.of("a", "b"),
                false), 3L);
        h.catalog.put("k", reserved);
        b.lifecycle.prepare(new DeleteControlRequest("k", reserved));
        assertEquals(SeriesLifecycleJournal.Phase.PREPARED, b.entry("k").phase());
        assertEquals(0L, b.entry("k").custodySeq(), "nascimento sem subir o seq");
        h.catalog.put("k", reserved.withDeletion(null, 4L));
        b.lifecycle.abort(new DeleteControlRequest("k", reserved));
        assertEquals(SeriesLifecycleJournal.Phase.ACTIVE, b.entry("k").phase());
        assertEquals(0L, b.entry("k").custodySeq());
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce("k"));
    }

    // ------------------------------------------------------------------ cercamento em B (§2.5)

    @Test
    void retencaoDosCercamentosEMaxDe24hE10VezesTVidaEAColetaDoNoUsaAGeracaoDoJournal() throws Exception {
        assertEquals(Duration.ofHours(24), CustodyWorker.fenceRetention(Duration.ofMinutes(20)));
        assertEquals(Duration.ofHours(50), CustodyWorker.fenceRetention(Duration.ofHours(5)));
        SeriesPlacement placement = h.seed("k", "b", image(2_000, 9));
        h.custody("b", "k", "outra-geracao", 5L);
        h.custody("b", "k", placement.generationId(), 6L);
        // Com T_vida zero, só o cercamento de outra geração sai (regra b); o da geração corrente fica.
        assertEquals(1, h.side("b").worker.collectFences(Duration.ZERO));
        assertFalse(h.side("b").journal.fences().isFenced("k", 5L));
        assertTrue(h.side("b").journal.fences().isFenced("k", 6L));
    }

    @Test
    void cercamentoSobreviveAoTtlDosEstadosAoRestartAoCommitInEAoRevokeIn() throws Exception {
        SeriesPlacement placement = cededButNotCommitted("k", "x");
        String gen = placement.generationId();
        long x = MigrationTag.of("x");
        SeriesCustodyResponse first = h.custody("b", "k", gen, x);
        assertEquals(CustodyOutcome.NOT_RECEIVED_FENCED, first.outcome());
        // Queda de A entre E2 e E3: a repetição devolve o mesmo seq, sem gravar de novo.
        long appends = h.side("b").journal.fences().size();
        SeriesCustodyResponse again = h.custody("b", "k", gen, x);
        assertEquals(CustodyOutcome.NOT_RECEIVED_FENCED, again.outcome());
        assertEquals(first.seq(), again.seq());
        assertEquals(appends, h.side("b").journal.fences().size());
        // TTL dos estados em memória e restart de B.
        h.side("b").executor.sweepExpiredStates(Duration.ZERO);
        assertEquals(MigrateStatus.ERROR, deliverLostCommit().status());
        h.restart("b");
        assertTrue(h.side("b").journal.fences().isFenced("k", x), "durável");
        assertEquals(MigrateStatus.ERROR, deliverLostCommit().status(), "commit X reentregue depois do restart");
        // Um segundo tag na mesma chave, um commit-in e um revokeIn em B não apagam os cercamentos.
        h.custody("b", "k", gen, MigrationTag.of("x-prime"));
        var b = h.side("b");
        b.journal.commitIn("k", new SeriesLifecycleJournal.Entry(gen, 1L, SeriesLifecycleJournal.Phase.ACTIVE, null),
                new SeriesLifecycleJournal.CustodyIn(42L, "c", 1L));
        assertTrue(b.journal.revokeIn("k", gen, 42L, b.entry("k").custodySeq()));
        assertTrue(b.journal.fences().isFenced("k", x));
        assertTrue(b.journal.fences().isFenced("k", MigrationTag.of("x-prime")));
        assertEquals(MigrateStatus.ERROR, deliverLostCommit().status());
    }

    @Test
    void prepareEChunkDeMigracaoCercadaSaoRecusados() throws Exception {
        SeriesPlacement placement = h.seed("k", "a", image(4_000, 3));
        h.custody("b", "k", placement.generationId(), MigrationTag.of("x"));
        MigrateResponse started = h.start("k", "a", "b", "x");
        assertEquals(MigrateStatus.ERROR, started.status());
        assertTrue(started.message().contains("cercada"), started.message());
        MigrateResponse chunk = (MigrateResponse) h.side("b").executor.handleLocal(Commands.MIGRATE_CHUNK,
                new dev.nishisan.utils.oss.cluster.protocol.MigrateChunkRequest("k", "x", 0, 1, new byte[] {1}));
        assertEquals(MigrateStatus.ERROR, chunk.status());
        // E1 de handleStatus: X cercado responde ERROR.
        assertEquals(MigrateStatus.ERROR, h.status("b", "k", "x").status());
    }

    @Test
    void tetoDeCercamentosNaoEAlcancadoPorRepeticaoEPrepareRecusadoSinalizaBackoffE3() throws Exception {
        String key = "hot";
        h.seed(key, "a", image(4_000, 4));
        int fencedAttempts = 0;
        boolean limited = false;
        for (int attempt = 0; attempt < 20 && !limited; attempt++) {
            String id = "m" + attempt;
            h.rpc.interceptor = (target, command, body) -> {
                if (Commands.MIGRATE_COMMIT.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "falha");
            };
            MigrateResponse started = h.start(key, "a", "b", id);
            if (started.status() != MigrateStatus.OK) {
                h.rpc.interceptor = (target, command, body) -> { };
                assertTrue(started.declaresFenceLimit(), "recusa por cercamentos demais: " + started.message());
                limited = true;
                h.catalog.put(key, SeriesPlacement.aborted(h.catalog.placementStrong(key).orElseThrow(), 1L));
                break;
            }
            assertEquals(MigrateStatus.ERROR, h.awaitOutcome("a", key, id));
            h.rpc.interceptor = (target, command, body) -> { };
            h.abort(key, "a", "b", id);
            assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce(key));
            fencedAttempts++;
        }
        assertTrue(limited, "a recusa acontece antes do teto");
        assertEquals(CustodyFenceStore.PREPARE_REFUSAL_THRESHOLD, fencedAttempts);
        assertTrue(h.side("b").journal.fences().liveFences(key) < CustodyFenceStore.MAX_LIVE_PER_KEY_GENERATION);
    }

    @Test
    void recercarUmTagJaCercadoComOStoreCheioOuEmFalhaRespondeNaoRecebidoCercado() throws Exception {
        SeriesPlacement placement = h.seed("k", "a", image(2_000, 5));
        String gen = placement.generationId();
        for (long tag = 1; tag <= CustodyFenceStore.MAX_LIVE_PER_KEY_GENERATION; tag++)
            assertEquals(CustodyOutcome.NOT_RECEIVED_FENCED, h.custody("b", "k", gen, tag).outcome());
        assertEquals(CustodyOutcome.ERROR, h.custody("b", "k", gen, 999L).outcome(), "teto: ERROR");
        assertEquals(CustodyOutcome.NOT_RECEIVED_FENCED, h.custody("b", "k", gen, 3L).outcome(), "recercar: OK");
    }

    // ------------------------------------------------------------------ E4 (LocalReconciler sob o stripe)

    @Test
    void deleteDoReconciliadorConcorrenteComOResolvedorAbortaATerceiraEtapaE4() throws Exception {
        // B recebe X por um commit-in real (inTag X e o objeto); a origem nunca soube, e o coordenador abortou só nela.
        cededCommitHeld("k", "x");
        assertEquals(MigrateStatus.COMMITTED, deliverLostCommit().status(), "B instala X");
        abortOnlyAtSource("k", "x");
        var a = h.side("a");
        var reconciler = a.reconciler(Duration.ZERO);
        reconciler.reconcileOnce(); // o primeiro ciclo nunca apaga
        SeriesPlacement onA = h.catalog.placementStrong("k").orElseThrow();
        long writesBefore = a.registry.objectWriteCount("k");
        int[] deleted = {0};
        a.worker.hooks(new CustodyWorker.Hooks() {
            @Override public void afterStep1(String seriesKey) {
                // Na janela entre E1 e E3, o forte aponta B (o cededTo, que prova a entrega de X) e o reconciliador
                // apaga a cópia marcada sob o stripe; depois o forte volta a ACTIVE(A).
                h.catalog.put("k", SeriesPlacement.reassigned(onA, "b", 1L));
                deleted[0] = reconciler.reconcileOnce().orphansDeleted();
                h.catalog.put("k", onA);
            }
        });
        assertEquals(CustodyWorker.Outcome.RETRY, a.worker.resolveOnce("k"), "E3 vê a mudança e aborta");
        assertEquals(1, deleted[0], "com a prova de entrega no cededTo, o reconciliador apaga");
        assertFalse(a.hasObject("k"), "o reconciliador apagou a cópia marcada com ACTIVE(outro)");
        assertTrue(a.registry.objectWriteCount("k") > writesBefore, "o delete sobe o writeCount");
        assertTrue(a.entry("k").marked(), "a marca fica sem objeto");
        assertTrue(h.side("b").hasObject("k"), "B guarda X");
    }

    // ------------------------------------------------------------------ quedas (§7.4)

    @Test
    void quedaDaOrigemComAMarcaGravadaEOCommitNaoEntregueLiberaDepoisDoRestart() throws Exception {
        cededButNotCommitted("k", "x");
        h.restart("a");
        assertTrue(h.side("a").entry("k").marked(), "a marca é durável");
        assertEquals(dev.nishisan.utils.oss.cluster.protocol.SeriesStatus.MIGRATING, h.side("a").lifecycle.gate("k", null));
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce("k"));
    }

    @Test
    void quedaDaOrigemAntesDoCorteNaoDeixaMarca() throws Exception {
        h.seed("k", "a", image(4_000, 6));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "queda");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "a", "b", "x"));
        h.rpc.interceptor = (target, command, body) -> { };
        h.restart("a");
        h.catalog.put("k", SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 2L));
        assertFalse(h.side("a").entry("k").marked());
        assertNull(h.side("a").lifecycle.gate("k", null), "o abort devolve ACTIVE(A) e A serve");
    }

    @Test
    void quedaDoDestinoEntreATrocaDoObjetoEOJournalDeixaImagemSemCustodiaELibera() throws Exception {
        h.seed("k", "a", image(6_000, 7));
        h.side("b").executor.custodyHooks(new MigrationExecutor.CustodyHooks() {
            @Override public void afterCommitSwap(String seriesKey, String migrationId) {
                throw new SimulatedCrash();
            }
        });
        CompletableFuture<MigrateStatus> outcome = CompletableFuture.supplyAsync(() -> {
            try {
                return h.migrate("k", "a", "b", "x");
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        assertEquals(MigrateStatus.ERROR, outcome.get(20, TimeUnit.SECONDS));
        assertTrue(h.side("b").hasObject("k"), "a queda não restaura: a imagem órfã fica em B");
        h.restart("b");
        h.abort("k", "a", "b", "x");
        assertNull(h.side("b").entry("k"), "sem journal: sem custódia em B");
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce("k"));
    }

    @Test
    void destinoParadoMantemARecusaAteVoltarEDepoisLibera() throws Exception {
        cededButNotCommitted("k", "x");
        h.side("b").close();
        h.sides.remove("b");
        assertEquals(CustodyWorker.Outcome.RETRY, h.side("a").worker.resolveOnce("k"), "N2: falha fechada");
        assertTrue(h.side("a").entry("k").marked());
        h.add("b");
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce("k"));
    }

    @Test
    void quedaDoDestinoLogoDepoisDoAppendDoCercamentoAntesDaResposta() throws Exception {
        SeriesPlacement placement = cededButNotCommitted("k", "x");
        long x = MigrationTag.of("x");
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command) && target.value().equals("b")) {
                h.custody("b", "k", placement.generationId(), x); // B cerca e cai antes de responder
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "queda de B");
            }
        };
        assertEquals(CustodyWorker.Outcome.RETRY, h.side("a").worker.resolveOnce("k"));
        h.rpc.interceptor = (target, command, body) -> { };
        h.restart("b");
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce("k"));
        assertEquals(MigrateStatus.ERROR, deliverLostCommit().status(), "commit X tardio recusado depois do restart");
    }

    @Test
    void quedaDaOrigemEntreE2EE3RepeteEAsEtapasEOCercamentoIdempotenteLibera() throws Exception {
        cededButNotCommitted("k", "x");
        h.side("a").worker.hooks(new CustodyWorker.Hooks() {
            @Override public void beforeStep3(String seriesKey) {
                throw new SimulatedCrash();
            }
        });
        assertThrows(SimulatedCrash.class, () -> h.side("a").worker.resolveOnce("k"));
        h.restart("a");
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("a").worker.resolveOnce("k"));
    }

    @Test
    void destinoQueGravouXRespondeCommittedPelaCustodiaDepoisDoRestartE1() throws Exception {
        cededCommitHeld("k", "x");
        assertEquals(MigrateStatus.COMMITTED, deliverLostCommit().status());
        h.restart("b");
        MigrateResponse status = h.status("b", "k", "x");
        assertEquals(MigrateStatus.COMMITTED, status.status(), "sem estado em memória, pela custódia durável");
        assertEquals(6_000L, status.bytes());
        assertEquals(MigrateStatus.UNKNOWN, h.status("b", "k", "other").status());
    }

    @Test
    void destinoComReivindicacaoDeXMasSemObjetoNaoRespondeCommittedPeloE1() throws Exception {
        cededCommitHeld("k", "x");
        assertEquals(MigrateStatus.COMMITTED, deliverLostCommit().status());
        h.restart("b");
        h.side("b").volume.storage().delete(objectKey("k"));
        assertEquals(MigrationTag.of("x"), h.side("b").entry("k").custody().inTag(), "a reivindicação continua");
        assertEquals(MigrateStatus.UNKNOWN, h.status("b", "k", "x").status(), "E1 exige o objeto (mutante M14)");
    }

    /** Queda simulada: um {@link Error} não é capturado pelos {@code catch (RuntimeException)} do caminho. */
    static final class SimulatedCrash extends Error {
        SimulatedCrash() {
            super("queda simulada");
        }
    }
}
