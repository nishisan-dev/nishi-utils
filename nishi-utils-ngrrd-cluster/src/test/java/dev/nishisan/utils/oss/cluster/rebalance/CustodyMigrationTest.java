package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.MigrationTag;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateCommitRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStartRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.objectKey;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Gravação da custódia na migração (8.16.0, desenho da marca "cedida", §3 e §9 itens 2, 3, 13, 16, 17 e 22): ativação
 * pelo par, ordem na origem, FINISH com identidade, START em duas etapas e releitura antes do corte.
 */
class CustodyMigrationTest {
    @TempDir Path base;
    private CustodyHarness h;

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        h.add("a");
        h.add("b");
        h.add("c");
    }

    @AfterEach
    void tearDown() {
        h.close();
    }

    @Test
    void migracaoComCustodiaGravaAMarcaNaOrigemAntesDoCommitEAReivindicacaoNoDestino() throws Exception {
        SeriesPlacement placement = h.seed("k", "a", image(10_000, 1));
        long tag = MigrationTag.of("x");
        AtomicBoolean markedBeforeCommit = new AtomicBoolean();
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) {
                var entry = h.side("a").entry("k");
                markedBeforeCommit.set(entry.marked() && entry.custody().cededTag() == tag);
                assertTrue(((MigrateCommitRequest) body).carriesCustody(), "commit com custody=true");
                assertEquals(h.side("a").journal.custodyEpoch(), ((MigrateCommitRequest) body).sourceCustodyEpoch());
            }
        };
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        assertTrue(markedBeforeCommit.get(), "I1: a marca é durável antes de o commit sair");
        var source = h.side("a").entry("k").custody();
        assertEquals(tag, source.cededTag());
        assertEquals(tag, source.outTag());
        assertEquals("b", source.cededTo());
        assertEquals(h.side("b").journal.custodyEpoch(), source.cededToEpoch());
        assertEquals(0L, source.cededToSeq(), "B não tinha entrada da chave");
        assertEquals(MigrationTag.image(image(10_000, 1)), source.cededImage());
        var target = h.side("b").entry("k");
        assertEquals(tag, target.custody().inTag());
        assertEquals("a", target.custody().inFrom());
        assertEquals(h.side("a").journal.custodyEpoch(), target.custody().inFromEpoch());
        assertEquals(1L, target.custodySeq());
        assertEquals(placement.generationId(), target.generationId());
        assertEquals(1L, h.rpc.count(Commands.MIGRATE_COMMIT));

        // FINISH: a cópia de A sai, a marca fica (a série foi cedida).
        assertEquals(MigrateStatus.OK, h.complete("k", "a", "x").status());
        assertFalse(h.side("a").hasObject("k"));
        assertTrue(h.side("a").entry("k").marked());
        // A recusa a série; com a réplica local em ACTIVE(B), responde WRONG_OWNER com a dica.
        assertEquals(SeriesStatus.WRONG_OWNER, h.side("a").lifecycle.gate("k", null));
        assertEquals("b", h.side("a").lifecycle.custodyOwnerHint("k"));
    }

    @Test
    void parSemCustodiaNaoGravaMarcaEOCommitVaiSemCustodia() throws Exception {
        h.seed("k", "a", image(5_000, 2));
        h.rpc.rewriter = (command, response) -> Commands.MIGRATE_PREPARE.equals(command)
                ? new MigrateResponse(((MigrateResponse) response).status(), ((MigrateResponse) response).message(), 0L)
                : response;
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        var source = h.side("a").entry("k");
        assertFalse(source.marked(), "sem época do destino no PREPARE, sem marca (F7)");
        assertEquals(MigrationTag.of("x"), source.custody().outTag(), "E1: o outTag é gravado com qualquer par");
        assertEquals(0L, h.rpc.count(Commands.SERIES_CUSTODY), "sem releitura do destino");
        MigrateCommitRequest commit = (MigrateCommitRequest) h.rpc.calls(Commands.MIGRATE_COMMIT).get(0).body();
        assertFalse(commit.carriesCustody());
        var target = h.side("b").entry("k");
        assertEquals(SeriesLifecycleJournal.Custody.empty(), target.custody(), "commit-in sem custódia: custódia vazia");
        assertEquals(1L, target.custodySeq());
    }

    @Test
    void geracaoLocalDivergenteFalhaAMigracaoSemCommitEEntradaAusenteECriadaComAMarca() throws Exception {
        h.seed("k", "a", image(5_000, 3));
        h.side("a").journal.put("k", new SeriesLifecycleJournal.Entry("other-generation", 1L,
                SeriesLifecycleJournal.Phase.ACTIVE, null));
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "a", "b", "x"));
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_COMMIT), "geração divergente: nenhum commit");
        assertFalse(h.side("a").entry("k").marked());

        // Série sem entrada no journal (só objeto e placement): o corte cria a entrada da geração do MIGRATING.
        SeriesPlacement placement = SeriesPlacement.active("a", 1L);
        h.catalog.put("fresh", placement);
        h.side("a").volume.storage().put(objectKey("fresh"), image(3_000, 4));
        assertNull(h.side("a").entry("fresh"));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("fresh", "a", "b", "y"));
        var created = h.side("a").entry("fresh");
        assertEquals(placement.generationId(), created.generationId());
        assertEquals(SeriesLifecycleJournal.Phase.ACTIVE, created.phase());
        assertTrue(created.marked());
    }

    @Test
    void finishDeMigracaoSemMarcaZeraAReivindicacaoDoHolder() throws Exception {
        h.seed("k", "a", image(5_000, 5));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        h.complete("k", "a", "x");
        assertEquals(MigrationTag.of("x"), h.side("b").entry("k").custody().inTag());
        // B → C sem custódia no par (C como 8.15): B fica só com o outTag.
        h.rpc.rewriter = (command, response) -> Commands.MIGRATE_PREPARE.equals(command)
                ? new MigrateResponse(((MigrateResponse) response).status(), null, 0L) : response;
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "b", "c", "y"));
        long seq = h.side("b").entry("k").custodySeq();
        h.complete("k", "b", "y");
        var holder = h.side("b").entry("k");
        assertEquals(0L, holder.custody().inTag(), "a reivindicação de holder sai com o FINISH sem marca");
        assertEquals(seq + 1, holder.custodySeq());
        assertFalse(h.side("b").hasObject("k"));
    }

    @Test
    void finishAtrasadoDeOutraMigracaoNaoApagaAImagemRecemInstaladaD7() throws Exception {
        h.seed("k", "a", image(5_000, 6));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x1"));
        h.complete("k", "a", "x1");
        // B → A com X2: A recebe a série de volta (commit-in zera a marca e o outTag).
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "b", "a", "x2"));
        h.complete("k", "b", "x2");
        byte[] installed = h.side("a").object("k");
        assertNotNull(installed);
        var entry = h.side("a").entry("k");
        assertFalse(entry.marked());
        assertEquals(MigrationTag.of("x2"), entry.custody().inTag());
        // FINISH(X1) atrasado chega a A com o forte em ACTIVE(B) (simulado).
        SeriesPlacement onA = h.catalog.placementStrong("k").orElseThrow();
        h.catalog.put("k", SeriesPlacement.reassigned(onA, "b", 9L));
        assertEquals(MigrateStatus.OK, h.finish("a", "k", "x1").status(), "responde OK para o coordenador parar");
        assertArrayEquals(installed, h.side("a").object("k"), "a imagem nova fica");
        assertEquals(MigrationTag.of("x2"), h.side("a").entry("k").custody().inTag(), "inTag intacto");
    }

    @Test
    void finishX0ReenviadoDepoisDoCommitInXNoMesmoNoNaoApagaE1a() throws Exception {
        h.seed("k", "b", image(5_000, 7));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "b", "a", "x0"));
        h.complete("k", "b", "x0"); // a resposta do FINISH se perde para o coordenador
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        byte[] installed = h.side("b").object("k");
        assertEquals(0L, h.side("b").entry("k").custody().outTag(), "o commit-in zera o outTag");
        // FINISH X0 reenviado (messageId novo) chega antes do flip de X.
        assertEquals(MigrateStatus.OK, h.finish("b", "k", "x0").status());
        assertArrayEquals(installed, h.side("b").object("k"), "B não apaga a imagem de X");
    }

    @Test
    void origemDeParSemCustodiaReiniciaEOFinishDepoisDoRestartBateComOOutTagE1b() throws Exception {
        h.seed("k", "b", image(5_000, 8));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "b", "a", "x0"));
        h.complete("k", "b", "x0");
        assertEquals(MigrationTag.of("x0"), h.side("a").entry("k").custody().inTag());
        h.rpc.rewriter = (command, response) -> Commands.MIGRATE_PREPARE.equals(command)
                ? new MigrateResponse(((MigrateResponse) response).status(), null, 0L) : response;
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "c", "x"));
        SeriesPlacement migrating = h.catalog.placementStrong("k").orElseThrow();
        h.catalog.put("k", SeriesPlacement.completed(migrating, 10L));
        h.restart("a");
        assertEquals(MigrateStatus.OK, h.finish("a", "k", "x").status());
        assertFalse(h.side("a").hasObject("k"), "a cópia velha sai");
        assertEquals(0L, h.side("a").entry("k").custody().inTag(), "a reivindicação zera");
        // FINISH repetido com o mesmo outTag: idempotente.
        long seq = h.side("a").entry("k").custodySeq();
        assertEquals(MigrateStatus.OK, h.finish("a", "k", "x").status());
        assertEquals(seq, h.side("a").entry("k").custodySeq());
    }

    @Test
    void finishSemCustodiaNaEntradaSegueOComportamentoAnterior() throws Exception {
        h.seed("k", "a", image(4_000, 9));
        assertNull(h.side("a").entry("k").custody(), "série anterior à 8.16");
        h.catalog.put("k", SeriesPlacement.reassigned(h.catalog.placementStrong("k").orElseThrow(), "b", 3L));
        assertEquals(MigrateStatus.OK, h.finish("a", "k", "anything").status());
        assertFalse(h.side("a").hasObject("k"), "sem custódia, o FINISH apaga como antes");
    }

    // ------------------------------------------------------------------ START em duas etapas (D4, E7)

    @Test
    void prepareSaiSemOStripeDaOrigemEStartDuplicadoNaJanelaEIdempotente() throws Exception {
        h.seed("k", "a", image(5_000, 10));
        AtomicReference<MigrateResponse> duplicate = new AtomicReference<>();
        AtomicBoolean stripeFree = new AtomicBoolean();
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_PREPARE.equals(command) && duplicate.get() == null) {
                stripeFree.set(h.stripeFree("a", "k"));
                duplicate.set((MigrateResponse) h.side("a").executor.handleLocal(Commands.MIGRATE_START,
                        new MigrateStartRequest("k", "x", "b")));
            }
        };
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        assertTrue(stripeFree.get(), "nenhuma RPC entre nós sai segurando o stripe da série (F9)");
        assertEquals(MigrateStatus.OK, duplicate.get().status(), "START X duplicado na janela: OK");
        assertEquals(1L, h.rpc.count(Commands.MIGRATE_PREPARE));
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void escritaNaSerieDuranteOPrepareNaoEsperaOStripeDaOrigem() throws Exception {
        String yaml = java.nio.file.Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        var a = h.side("a");
        SeriesPlacement placement = SeriesPlacement.active("a", 1L);
        h.catalog.put("live", placement);
        a.lifecycle.initialize("live", placement);
        var handle = a.registry.open("live", yaml, dev.nishisan.utils.oss.Ngrrd.OpenOptions.defaults());
        long t0 = 1_700_000_000_000L - (1_700_000_000_000L % 300_000L);
        handle.write("in_octets", new dev.nishisan.utils.oss.api.Sample(t0, 1d));
        handle.checkpoint();
        AtomicReference<dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse> during = new AtomicReference<>();
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_PREPARE.equals(command) && during.get() == null) {
                // Outra thread escreve na série enquanto o PREPARE está em voo: o stripe da origem está livre.
                during.set(CompletableFuture.supplyAsync(() -> (dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse)
                        a.storageHandler().handleLocal(Commands.WRITE_BATCH,
                                new dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest(List.of(
                                        new dev.nishisan.utils.oss.cluster.protocol.SeriesWrite("live", "in_octets",
                                                t0 + 300_000L, 2d))))).get(10, TimeUnit.SECONDS));
            }
        };
        assertEquals(MigrateStatus.COMMITTED, h.migrate("live", "a", "b", "x"));
        assertNotNull(during.get(), "a escrita terminou com o PREPARE em voo, sem esperar o stripe");
        assertEquals(SeriesStatus.OK, during.get().statusBySeries().get("live"));
    }

    @Test
    void abortAntecipadoNaJanelaDoPrepareLimpaACopiaSemTransferir() throws Exception {
        h.seed("k", "a", image(5_000, 11));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_PREPARE.equals(command)) {
                h.abort("k", "a", "b", "x");
            }
        };
        MigrateResponse started = h.start("k", "a", "b", "x");
        assertEquals(MigrateStatus.ERROR, started.status());
        assertFalse(h.side("a").registry.isMigrating("k"), "clearMigrating na retomada");
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_CHUNK), "sem transferência");
        assertFalse(h.side("a").entry("k").marked());
    }

    @Test
    void prepareRecusadoRemoveOTokenELimpaACopiaParaUmaNovaMigracaoE7() throws Exception {
        h.seed("k", "a", image(5_000, 12));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_PREPARE.equals(command)) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "destino fora");
            }
        };
        assertEquals(MigrateStatus.ERROR, h.start("k", "a", "b", "x").status());
        assertFalse(h.side("a").registry.isMigrating("k"));
        assertEquals(MigrateStatus.UNKNOWN, h.status("a", "k", "x").status(), "o token saiu");
        h.rpc.interceptor = (target, command, body) -> { };
        h.catalog.put("k", SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 2L));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "y"), "uma nova migração da chave começa");
    }

    @Test
    void releituraDaCustodiaDoDestinoQueFalhaLevaAFailedSemCommitE7() throws Exception {
        h.seed("k", "a", image(5_000, 13));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.SERIES_CUSTODY.equals(command) && ((SeriesCustodyRequest) body).fenceTag() == 0L) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "placementInspectTimeout");
            }
        };
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "a", "b", "x"));
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_COMMIT));
        assertFalse(h.side("a").entry("k").marked(), "sem marca: o corte não aconteceu");
    }

    @Test
    void epocaDoDestinoQueMudaEntrePrepareECorteFalhaSemCommit() throws Exception {
        h.seed("k", "a", image(5_000, 14));
        // O PREPARE anuncia uma época que não é a que o destino tem na releitura antes do corte.
        h.rpc.rewriter = (command, response) -> Commands.MIGRATE_PREPARE.equals(command)
                ? new MigrateResponse(MigrateStatus.COPY_READY, null, 0L, 12345L, 0L, null, null) : response;
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "a", "b", "x"));
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_COMMIT), "época diferente da do PREPARE: sem commit");
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void duasMigracoesCruzadasNoMesmoIndiceDeStripeTerminamSemDeadlock() throws Exception {
        String[] keys = CustodyHarness.sameStripeKeys("cross");
        h.seed(keys[0], "a", image(6_000, 15));
        h.seed(keys[1], "b", image(6_000, 16));
        CyclicBarrier bothPreparing = new CyclicBarrier(2);
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_PREPARE.equals(command)) {
                bothPreparing.await(10, TimeUnit.SECONDS); // os dois PREPAREs em voo ao mesmo tempo
            }
        };
        CompletableFuture<MigrateStatus> first = CompletableFuture.supplyAsync(() -> migrateQuietly(keys[0], "a", "b", "x1"));
        CompletableFuture<MigrateStatus> second = CompletableFuture.supplyAsync(() -> migrateQuietly(keys[1], "b", "a", "x2"));
        assertEquals(MigrateStatus.COMMITTED, first.get(40, TimeUnit.SECONDS));
        assertEquals(MigrateStatus.COMMITTED, second.get(40, TimeUnit.SECONDS));
    }

    // ------------------------------------------------------------------ sem retentativa (I5)

    @Test
    void comandosDaMigracaoNaoTemRetentativaNoNo() throws Exception {
        for (String command : List.of(Commands.MIGRATE_PREPARE, Commands.MIGRATE_CHUNK, Commands.MIGRATE_COMMIT)) {
            String key = "no-retry-" + command;
            h.seed(key, "a", image(9_000, command.hashCode()));
            h.rpc.calls.clear();
            h.rpc.interceptor = (target, cmd, body) -> {
                if (cmd.equals(command)) throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "falha injetada");
            };
            MigrateResponse started = h.start(key, "a", "b", "m-" + command);
            if (started.status() == MigrateStatus.OK) {
                assertEquals(MigrateStatus.ERROR, h.awaitOutcome("a", key, "m-" + command));
            }
            assertEquals(1L, h.rpc.count(command), command + " é enviado uma vez só");
        }
        // PATCH: a imagem muda durante a cópia; um PATCH recusado não é reenviado.
        String key = "no-retry-patch";
        h.seed(key, "a", image(9_000, 99));
        h.rpc.calls.clear();
        h.rpc.interceptor = (target, cmd, body) -> {
            if (Commands.MIGRATE_CHUNK.equals(cmd)) {
                h.side("a").volume.storage().put(objectKey(key), image(9_000, 100));
            }
            if (Commands.MIGRATE_PATCH.equals(cmd)) throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "falha");
        };
        assertEquals(MigrateStatus.OK, h.start(key, "a", "b", "m-patch").status());
        assertEquals(MigrateStatus.ERROR, h.awaitOutcome("a", key, "m-patch"));
        assertEquals(1L, h.rpc.count(Commands.MIGRATE_PATCH));
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_COMMIT));
    }

    /**
     * D4 (mutante M13): o ABORT chega só à origem, depois de o destino aceitar o PREPARE e antes de a origem retomar o
     * stripe. A retomada confere o token: o START responde ERROR, nada é transferido e a cópia online é desfeita.
     */
    @Test
    void abortSoNaOrigemEntreOPrepareEARetomadaNaoTransfere() throws Exception {
        h.seed("k", "a", image(5_000, 21));
        var a = h.side("a");
        AtomicBoolean once = new AtomicBoolean();
        a.executor.custodyHooks(new MigrationExecutor.CustodyHooks() {
            @Override public void afterPrepare(String seriesKey, String migrationId) {
                if (!once.compareAndSet(false, true)) return;
                h.catalog.put(seriesKey, SeriesPlacement.aborted(h.catalog.placementStrong(seriesKey).orElseThrow(), 3L));
                a.executor.handleLocal(Commands.MIGRATE_ABORT,
                        new dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest(seriesKey, migrationId));
            }
        });
        MigrateResponse started = h.start("k", "a", "b", "x");
        assertEquals(MigrateStatus.ERROR, started.status(), "a retomada vê o token trocado pelo ABORT");
        assertFalse(a.registry.isMigrating("k"), "a cópia online foi desfeita");
        Thread.sleep(200L);
        assertEquals(0L, h.rpc.count(Commands.MIGRATE_CHUNK), "nada transferido");
        assertEquals(MigrateStatus.ERROR, h.status("a", "k", "x").status(), "o estado é o do ABORT");
    }

    /**
     * I5 (mutante M6): com o staging ainda presente e X cercado (o cercamento é a primeira barreira; a limpeza do
     * staging, a segunda), o COMMIT X é recusado antes do catálogo e nada é instalado.
     */
    @Test
    void commitComStagingPresenteEXCercadoERecusado() throws Exception {
        SeriesPlacement placement = h.seed("k", "a", image(5_000, 22));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) {
                // O cercamento chega ao store sem passar pela limpeza do staging (defesa em profundidade).
                assertEquals(dev.nishisan.utils.oss.cluster.node.CustodyFenceStore.FenceResult.FENCED,
                        h.side("b").journal.fences().fence("k", placement.generationId(), MigrationTag.of("x"), 1L));
            }
        };
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "a", "b", "x"));
        assertFalse(h.side("b").hasObject("k"), "nada instalado");
        assertNull(h.side("b").entry("k"), "nenhuma reivindicação de X");
    }

    /**
     * A2: o destino recusa com um status negativo (não COPY_READY, não OK, não COMMITTED), sem exceção. PREPARE, CHUNK,
     * PATCH e COMMIT são enviados uma vez só: nenhum laço repete o envio por causa do status.
     */
    @Test
    void destinoQueRecusaRecebeCadaComandoUmaVezSo() throws Exception {
        for (String command : List.of(Commands.MIGRATE_PREPARE, Commands.MIGRATE_CHUNK, Commands.MIGRATE_PATCH,
                Commands.MIGRATE_COMMIT)) {
            String key = "refused-" + command;
            h.seed(key, "a", image(9_000, 7 + command.length()));
            h.rpc.calls.clear();
            h.rpc.interceptor = (target, cmd, body) -> {
                if (Commands.MIGRATE_PATCH.equals(command) && Commands.MIGRATE_CHUNK.equals(cmd)) {
                    h.side("a").volume.storage().put(objectKey(key), image(9_000, 200)); // força patches
                }
            };
            h.rpc.stub = (target, cmd, body) -> cmd.equals(command)
                    ? MigrateResponse.of(MigrateStatus.ERROR, "recusa do destino") : null;
            MigrateResponse started = h.start(key, "a", "b", "r-" + command);
            if (started.status() == MigrateStatus.OK) {
                assertEquals(MigrateStatus.ERROR, h.awaitOutcome("a", key, "r-" + command));
            } else {
                assertEquals(Commands.MIGRATE_PREPARE, command, started.message());
            }
            assertEquals(1L, h.rpc.count(command), command + " recusado é enviado uma vez só");
            h.rpc.stub = (target, cmd, body) -> null;
            h.rpc.interceptor = (target, cmd, body) -> { };
        }
    }

    private MigrateStatus migrateQuietly(String key, String src, String dst, String migrationId) {
        try {
            return h.migrate(key, src, dst, migrationId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
