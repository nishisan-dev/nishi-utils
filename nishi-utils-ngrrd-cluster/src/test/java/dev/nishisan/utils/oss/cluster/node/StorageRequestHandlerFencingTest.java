/*
 *  Copyright (C) 2020-2025 Lucas Nishimura <lucas.nishimura at gmail.com>
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>
 */

package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cerca por escritor no storage node (8.16, T6): tabela de §3.3.1 no OPEN e no {@code WRITE_BATCH}, {@code ERROR}
 * para o cliente 8.15 (sem {@code writerEpochs}), durabilidade antes do OK (D27), adoção do epoch no fsync de
 * {@code receipts()} e commit em grupo das subidas de epoch. Desde a 8.17, também a forma compacta do lote
 * ({@code batchWriterEpoch} com o mapa de exceções) e o eco de leitura {@code batchWriterEpochHonored}.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class StorageRequestHandlerFencingTest {

    private static final String SELF = "node-self";
    private static final NodeId SOURCE = NodeId.of("node-client");
    private static final long HOUR = 3_600_000L;
    private static final long T0 = 1_700_000_100_000L;

    @TempDir Path base;
    private String yaml;
    private long now = Instant.parse("2026-11-26T10:00:00Z").toEpochMilli();
    private final Clock clock = new Clock() {
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(now); }
    };
    private final Map<String, SeriesPlacement> leader = new ConcurrentHashMap<>();
    /** Leituras fortes do placement por série, no catálogo do lifecycle. */
    private final Map<String, AtomicInteger> strongReads = new ConcurrentHashMap<>();
    /** Placement devolvido pelas leituras fortes depois da primeira (simula delete e recriação entre elas). */
    private final Map<String, SeriesPlacement> afterFirstStrongRead = new ConcurrentHashMap<>();
    private final LookupFake lookup = new LookupFake();
    private final Duration commitInterval = Duration.ofHours(1);
    private WriterFencing.UnfencedWrites policy = WriterFencing.UnfencedWrites.REJECT;
    /** Cerca ligada no próximo {@link Node} (desligada: lifecycle sem {@link WriterFencing}). */
    private boolean fencingEnabled = true;
    private final ExecutorService pool = Executors.newCachedThreadPool();
    private Node node;

    @BeforeEach
    void setUp() throws IOException {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        node = new Node();
    }

    @AfterEach
    void tearDown() {
        pool.shutdownNow();
        if (node != null) node.close();
    }

    // ------------------------------------------------------------------ OPEN

    @Test
    void openSegueATabelaDeEpochEOkSoSaiComOEpochDuravel() {
        String key = "s-open";
        place(key);
        SeriesStatusResponse first = open(key, 5L);
        assertEquals(SeriesStatus.OK, first.status());
        assertEquals(Boolean.TRUE, first.writerEpochAccepted());
        assertEquals(5L, first.writerEpoch());
        assertEquals(5L, node.journal.get(key).writerEpoch(), "o OK do OPEN que sobe o epoch só sai depois do fsync");

        SeriesStatusResponse zombie = open(key, 4L);
        assertEquals(SeriesStatus.FENCED, zombie.status());
        assertEquals(5L, zombie.writerEpoch());
        assertEquals("FENCED série=" + key + " epoch=4 atual=5", zombie.message());

        SeriesStatusResponse unfenced = open(key, null);
        assertEquals(SeriesStatus.OK, unfenced.status());
        assertNull(unfenced.writerEpochAccepted(), "OPEN sem epoch não confirma cerca");
        assertEquals(5L, node.journal.get(key).writerEpoch());

        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        assertEquals(SeriesStatus.OK, open(key, 6L).status());
        assertEquals(6L, node.journal.get(key).writerEpoch());
        Map<String, Long> metrics = node.lifecycle.metrics();
        assertEquals(1L, metrics.get("fencing.rejectedOpens"));
        // O OPEN que cria a entrada já a grava com o epoch (5): só a subida para 6 passa pelo commit durável.
        assertEquals(1L, metrics.get("fencing.epochRaises"));
    }

    @Test
    void openCercadoNaoTocaAImagemNemAbreOHandle() throws Exception {
        String key = "s-zombie";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 6L).status());
        node.registry.discard(key);
        byte[] before = node.volume.storage().seriesStaticSection("series/" + key + ".ngrr").orElseThrow();

        String v2 = yaml.replace("metadata:\n", "metadata:\n  schemaRevision: 2\n").replace("rows: 8640", "rows: 864");
        SeriesStatusResponse zombie = (SeriesStatusResponse) node.handler.handle(Commands.OPEN,
                new OpenRequest(key, v2, Map.of(), null, OnGeometryChange.RECREATE, null, true, 5L), SOURCE);
        assertEquals(SeriesStatus.FENCED, zombie.status());
        assertFalse(node.registry.isOpen(key), "o OPEN cercado não chega a registry.open");
        assertArrayEquals(before, node.volume.storage().seriesStaticSection("series/" + key + ".ngrr").orElseThrow());
    }

    @Test
    void openComOMesmoEpochPendenteEsperaOMesmoFsyncEEscritaMenorJaECercada() throws Exception {
        String key = "s-pending";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        ReentrantLock commitLock = commitLock(node.committer);
        commitLock.lock();
        Future<SeriesStatusResponse> first;
        Future<SeriesStatusResponse> retry;
        try {
            first = pool.submit(() -> open(key, 8L));
            awaitPending(node.committer);
            retry = pool.submit(() -> open(key, 8L));
            Thread.sleep(300);
            assertFalse(first.isDone(), "nenhum OK antes do fsync do epoch novo");
            assertFalse(retry.isDone(), "o retry com o epoch pendente espera o mesmo future");
            // O epoch novo já vale em memória para as escritas.
            assertEquals(SeriesStatus.FENCED, write(key, Map.of(key, 7L)).statusBySeries().get(key));
            assertEquals(5L, node.journal.get(key).writerEpoch());
        } finally {
            commitLock.unlock();
        }
        assertEquals(SeriesStatus.OK, first.get(10, TimeUnit.SECONDS).status());
        assertEquals(SeriesStatus.OK, retry.get(10, TimeUnit.SECONDS).status());
        assertEquals(8L, node.journal.get(key).writerEpoch());
    }

    @Test
    void quedaAntesDoFsyncNaoDevolveOkEOEpochPendenteSoCercaEmMemoria() throws Exception {
        String key = "s-crash";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        ReentrantLock commitLock = commitLock(node.committer);
        commitLock.lock();
        Future<SeriesStatusResponse> raising;
        try {
            raising = pool.submit(() -> open(key, 9L));
            awaitPending(node.committer);
            node.journal.close();
        } finally {
            commitLock.unlock();
        }
        SeriesStatusResponse failed = raising.get(10, TimeUnit.SECONDS);
        assertEquals(SeriesStatus.ERROR, failed.status(), "falha de I/O no commit: o OPEN não responde OK");
        // O epoch pendente continua valendo em memória: só cerca mais.
        assertEquals(SeriesStatus.FENCED, write(key, Map.of(key, 8L)).statusBySeries().get(key));

        restart();
        assertEquals(5L, node.journal.get(key).writerEpoch());
        // Sem repositório de definições neste teste, a série volta pelo OPEN do cliente (sem epoch: não muda nada).
        assertEquals(SeriesStatus.OK, open(key, null).status());
        // Nenhum OK com 9 saiu: depois do restart, o escritor com 8 é aceito.
        assertEquals(SeriesStatus.OK, write(key, Map.of(key, 8L)).statusBySeries().get(key));
        assertEquals(8L, node.journal.get(key).writerEpoch());
    }

    @Test
    void retryDepoisDeFalhaDeIoReenviaEmVezDeReaproveitarOFutureFalho() throws Exception {
        String key = "s-retry-io";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        ReentrantLock commitLock = commitLock(node.committer);
        commitLock.lock();
        Future<SeriesStatusResponse> raising;
        try {
            raising = pool.submit(() -> open(key, 9L));
            awaitPending(node.committer);
            node.journal.close();
        } finally {
            commitLock.unlock();
        }
        assertEquals(SeriesStatus.ERROR, raising.get(10, TimeUnit.SECONDS).status());
        assertEquals(1L, node.committer.failedCommitCount());
        // O retry com o mesmo epoch não reaproveita o future falho: reenvia (e o journal, ainda indisponível, falha de
        // novo — sem o reenvio, o OPEN ficaria em ERROR até o fim do processo mesmo com o journal de volta).
        assertEquals(SeriesStatus.ERROR, open(key, 9L).status());
        assertEquals(2L, node.committer.failedCommitCount());
    }

    @Test
    void openQueEsperaOFsyncAlemDoPrazoRespondeErro() throws Exception {
        String key = "s-timeout";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        node.handler.durabilityTimeout(Duration.ofMillis(200));
        ReentrantLock commitLock = commitLock(node.committer);
        commitLock.lock();
        SeriesStatusResponse timedOut;
        try {
            timedOut = open(key, 9L);
        } finally {
            commitLock.unlock();
        }
        assertEquals(SeriesStatus.ERROR, timedOut.status());
        assertTrue(timedOut.message().contains("200 ms"), timedOut.message());
        // O commit segue e conclui depois: o retry com o mesmo epoch responde OK sem novo pedido.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (node.journal.get(key).writerEpoch() != 9L) {
            assertTrue(System.nanoTime() < deadline);
            Thread.sleep(5);
        }
        assertEquals(SeriesStatus.OK, open(key, 9L).status());
    }

    @Test
    void openComEpochCujaGeracaoFoiSubstituidaAntesDoCommitRespondeMigratingNuncaOk() throws Exception {
        String key = "s-stale-gen";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        ReentrantLock commitLock = commitLock(node.committer);
        commitLock.lock();
        Future<SeriesStatusResponse> raising;
        try {
            raising = pool.submit(() -> open(key, 9L));
            awaitPending(node.committer);
            // Geração nova antes do commit (exclusão e recriação): o pedido de epoch fica obsoleto.
            node.journal.put(key, new SeriesLifecycleJournal.Entry("geracao-nova", 1L,
                    SeriesLifecycleJournal.Phase.ACTIVE, null));
        } finally {
            commitLock.unlock();
        }
        SeriesStatusResponse response = raising.get(10, TimeUnit.SECONDS);
        assertEquals(SeriesStatus.MIGRATING, response.status(), "waiter Stale: o cliente repete o OPEN, nunca OK");
        assertNull(response.writerEpochAccepted());
        assertEquals(0L, node.journal.get(key).writerEpoch(), "o epoch da geração antiga não vai para a nova");
        assertEquals(1L, node.committer.staleCount());
    }

    @Test
    void muitosOpensQueSobemOEpochPagamPoucosFsyncs() throws Exception {
        int series = 40;
        for (int i = 0; i < series; i++) {
            place("g" + i);
            assertEquals(SeriesStatus.OK, open("g" + i, null).status());
        }
        long before = node.journal.fsyncCount();
        List<Future<SeriesStatusResponse>> opens = new ArrayList<>();
        for (int i = 0; i < series; i++) {
            String key = "g" + i;
            opens.add(pool.submit(() -> open(key, 10L)));
        }
        for (Future<SeriesStatusResponse> response : opens) {
            assertEquals(SeriesStatus.OK, response.get(30, TimeUnit.SECONDS).status());
        }
        long fsyncs = node.journal.fsyncCount() - before;
        assertTrue(fsyncs < series, "commit em grupo: " + fsyncs + " fsyncs para " + series + " OPENs");
        for (int i = 0; i < series; i++) assertEquals(10L, node.journal.get("g" + i).writerEpoch());
    }

    @Test
    void criacaoDeSerieComCercaGravaOEpochNoMesmoFsyncDaEntrada() {
        place("s-plain-birth");
        place("s-fenced-birth");
        long fsyncs = node.journal.fsyncCount();
        long committed = node.committer.committedCount();
        assertEquals(SeriesStatus.OK, open("s-plain-birth", null).status());
        long plainFsyncs = node.journal.fsyncCount() - fsyncs;
        long plainCommits = node.committer.committedCount() - committed;

        fsyncs = node.journal.fsyncCount();
        committed = node.committer.committedCount();
        SeriesStatusResponse created = open("s-fenced-birth", 7L);
        assertEquals(SeriesStatus.OK, created.status());
        assertEquals(Boolean.TRUE, created.writerEpochAccepted());
        assertEquals(7L, created.writerEpoch());
        assertEquals(7L, node.journal.get("s-fenced-birth").writerEpoch(), "durável antes do OK do OPEN");
        assertEquals(plainFsyncs, node.journal.fsyncCount() - fsyncs,
                "criar com cerca custa os mesmos fsyncs de criar sem cerca (a entrada já nasce com o epoch)");
        assertEquals(plainCommits, node.committer.committedCount() - committed,
                "nenhum commit extra do BindingCommitter para o epoch da criação");
        assertEquals(0L, node.lifecycle.metrics().get("fencing.epochRaises"), "criação não é subida de epoch");
        // A entrada nascida com o epoch cerca o escritor menor.
        assertEquals(SeriesStatus.FENCED, open("s-fenced-birth", 6L).status());
        assertEquals(SeriesStatus.FENCED, write("s-fenced-birth", Map.of("s-fenced-birth", 6L))
                .statusBySeries().get("s-fenced-birth"));
    }

    @Test
    void criacaoSemEpochOuComEpochZeroNascePorEpochZero() {
        place("s-null-birth");
        place("s-zero-birth");
        assertEquals(SeriesStatus.OK, open("s-null-birth", null).status());
        assertEquals(0L, node.journal.get("s-null-birth").writerEpoch());
        assertEquals(SeriesStatus.OK, open("s-zero-birth", 0L).status());
        assertEquals(0L, node.journal.get("s-zero-birth").writerEpoch());
    }

    @Test
    void reabrirSerieExistenteComEpochMaiorContinuaPedindoCommitEEsperandoODuravel() throws Exception {
        String key = "s-reopen-raise";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        long committed = node.committer.committedCount();
        ReentrantLock commitLock = commitLock(node.committer);
        commitLock.lock();
        Future<SeriesStatusResponse> raising;
        try {
            raising = pool.submit(() -> open(key, 9L));
            awaitPending(node.committer);
            Thread.sleep(200);
            assertFalse(raising.isDone(), "nenhum OK antes do fsync do epoch novo (D27)");
            assertEquals(5L, node.journal.get(key).writerEpoch());
        } finally {
            commitLock.unlock();
        }
        assertEquals(SeriesStatus.OK, raising.get(10, TimeUnit.SECONDS).status());
        assertEquals(9L, node.journal.get(key).writerEpoch());
        assertEquals(1L, node.lifecycle.metrics().get("fencing.epochRaises"));
        assertEquals(committed + 1, node.committer.committedCount());
    }

    @Test
    void recuperacaoDoJournalDevolveOEpochGravadoNaCriacao() throws Exception {
        String key = "s-birth-restart";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 7L).status());
        restart();
        assertEquals(7L, node.journal.get(key).writerEpoch(), "o epoch da criação sobrevive ao reinício");
        SeriesStatusResponse zombie = open(key, 6L);
        assertEquals(SeriesStatus.FENCED, zombie.status());
        assertEquals(7L, zombie.writerEpoch());
        assertEquals(SeriesStatus.OK, open(key, 7L).status());
    }

    @Test
    void openEmSerieEmMigracaoSemEntradaNaoGravaOEpochNaCriacao() {
        String key = "s-birth-migrating";
        place(key);
        assertNull(node.journal.get(key));
        node.registry.markMigrating(key);
        SeriesStatusResponse migrating = open(key, 7L);
        assertEquals(SeriesStatus.MIGRATING, migrating.status());
        assertEquals(0L, node.journal.get(key).writerEpoch(),
                "nenhum OPEN muda o epoch de uma série em migração, nem na criação da entrada");
        assertEquals(0L, node.lifecycle.metrics().get("fencing.epochRaises"));

        node.registry.clearMigrating(key);
        assertEquals(SeriesStatus.OK, open(key, 6L).status(),
                "o epoch 7 do OPEN recusado por MIGRATING não pode cercar o escritor de epoch 6");
        assertEquals(6L, node.journal.get(key).writerEpoch());
    }

    /**
     * Falha de I/O no {@code force} do journal durante a criação da entrada com epoch: o OPEN não responde OK e o
     * journal fica indisponível até o restart. O registro já havia sido anexado ao arquivo antes do {@code force}, então
     * depois do restart a entrada volta com o epoch 7. Isso é aceitável: é o mesmo que acontece com um commit de epoch
     * que falha no {@code force} (o epoch pode ficar gravado sem ter havido OK), e o efeito é só cercar mais (um
     * escritor de epoch menor é recusado), nunca cercar menos. O escritor que recebeu o erro repete o OPEN com o mesmo
     * epoch e é aceito.
     */
    @Test
    void falhaDeIoNoForceDaCriacaoComEpochNaoDaOkEDepoisDoRestartSoCercaMais() throws Exception {
        String key = "s-birth-io";
        place(key);
        node.journal.failNextForceForTests();
        try {
            assertNotEquals(SeriesStatus.OK, open(key, 7L).status(), "falha de I/O na criação: nenhum OK");
        } catch (java.io.UncheckedIOException expected) {
            // A falha pode subir como exceção em vez de resposta ERROR: em ambos os casos não há OK.
        }
        restart();
        assertEquals(7L, node.journal.get(key).writerEpoch(), "o registro anexado antes do force sobrevive ao restart");
        assertEquals(SeriesStatus.FENCED, open(key, 6L).status(), "só cerca mais");
        assertEquals(SeriesStatus.OK, open(key, 7L).status(), "o retry com o mesmo epoch é aceito");
    }

    // ------------------------------------------------------------------ WRITE_BATCH

    @Test
    void escritaSegueATabelaEAdotaEpochMaiorNoFsyncDeReceipts() {
        String key = "s-write";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());

        assertEquals(SeriesStatus.OK, write(key, Map.of(key, 5L)).statusBySeries().get(key));
        WriteBatchResponse fenced = write(key, Map.of(key, 4L));
        assertEquals(SeriesStatus.FENCED, fenced.statusBySeries().get(key));
        assertEquals("FENCED série=" + key + " epoch=4 atual=5", fenced.errorBySeries().get(key));
        long fsyncs = node.journal.fsyncCount();
        assertEquals(SeriesStatus.OK, write(key, Map.of(key, 7L)).statusBySeries().get(key));
        assertEquals(7L, node.journal.get(key).writerEpoch(), "adotado no mesmo putAll de receipts()");
        assertEquals(fsyncs + 1, node.journal.fsyncCount(), "sem fsync extra além do de receipts()");
        assertEquals(SeriesStatus.FENCED, write(key, Map.of(key, 5L)).statusBySeries().get(key));

        // Sem epoch: cliente 8.16 (campo presente, vazio) recebe FENCED; cliente 8.15 (campo ausente) recebe ERROR.
        assertEquals(SeriesStatus.FENCED, write(key, Map.of()).statusBySeries().get(key));
        WriteBatchResponse legacy = (WriteBatchResponse) node.handler.handle(Commands.WRITE_BATCH,
                new WriteBatchRequest(List.of(new SeriesWrite(key, "in_octets", T0, 1d))), SOURCE);
        assertEquals(SeriesStatus.ERROR, legacy.statusBySeries().get(key));
        assertEquals("FENCED série=" + key + " epoch=0 atual=7", legacy.errorBySeries().get(key));

        Map<String, Long> metrics = node.lifecycle.metrics();
        assertEquals(3L, metrics.get("fencing.rejectedWrites"));
        assertEquals(1L, metrics.get("fencing.legacyRejected"));
        assertEquals(1L, metrics.get("fencing.epochAdoptedOnWrite"));
        assertEquals(4L, node.handler.metricsSnapshot().samplesFailed());
    }

    @Test
    void escritaSemEpochEmSerieSemEpochEComPoliticaAcceptEAceita() throws Exception {
        String plain = "s-plain";
        place(plain);
        assertEquals(SeriesStatus.OK, open(plain, null).status());
        assertEquals(SeriesStatus.OK, write(plain, null).statusBySeries().get(plain));

        node.close();
        policy = WriterFencing.UnfencedWrites.ACCEPT;
        node = new Node();
        String key = "s-accept";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        assertEquals(SeriesStatus.OK, write(key, null).statusBySeries().get(key));
        assertEquals(SeriesStatus.OK, write(key, Map.of()).statusBySeries().get(key));
    }

    @Test
    void writerEpochsNuloEPreservadoENaoViraVazio() throws Exception {
        List<SeriesWrite> writes = List.of(new SeriesWrite("k", "in_octets", T0, 1d));
        assertNull(new WriteBatchRequest(writes).writerEpochs());
        assertNull(new WriteBatchRequest(writes, null).writerEpochs());
        assertEquals(Map.of(), new WriteBatchRequest(writes, Map.of()).writerEpochs());
        ObjectMapper mapper = new ObjectMapper();
        assertNull(mapper.readValue(mapper.writeValueAsBytes(new WriteBatchRequest(writes)), WriteBatchRequest.class)
                .writerEpochs());
        assertNull(mapper.readValue("{\"writes\":[]}", WriteBatchRequest.class).writerEpochs());
        assertEquals(Map.of("k", 3L), mapper.readValue(mapper.writeValueAsBytes(
                new WriteBatchRequest(writes, Map.of("k", 3L))), WriteBatchRequest.class).writerEpochs());
        assertEquals(Map.of(), mapper.readValue(mapper.writeValueAsBytes(
                new WriteBatchRequest(writes, Map.of())), WriteBatchRequest.class).writerEpochs());
    }

    @Test
    void ecoDoLoteSaiSoParaQuemMandouWriterEpochs() throws Exception {
        String key = "s-echo";
        place(key);
        assertEquals(SeriesStatus.OK, open(key, 5L).status());
        WriteBatchResponse fenced = write(key, Map.of(key, 5L));
        assertEquals(SeriesStatus.OK, fenced.statusBySeries().get(key));
        assertEquals(Boolean.TRUE, fenced.writerEpochsHonored(), "cliente 8.16 com epoch: eco no lote");
        WriteBatchResponse refused = write(key, Map.of(key, 4L));
        assertEquals(SeriesStatus.FENCED, refused.statusBySeries().get(key));
        assertEquals(Boolean.TRUE, refused.writerEpochsHonored(), "o gate rodou também na série recusada");

        String plain = "s-echo-plain";
        place(plain);
        assertEquals(SeriesStatus.OK, open(plain, null).status());
        assertEquals(Boolean.TRUE, write(plain, Map.of()).writerEpochsHonored(), "campo presente e vazio: eco");
        WriteBatchResponse legacy = write(plain, null);
        assertEquals(SeriesStatus.OK, legacy.statusBySeries().get(plain));
        assertNull(legacy.writerEpochsHonored(), "cliente 8.15 (sem writerEpochs) nunca recebe o eco");

        // Compatível nos dois sentidos: o campo novo some para um leitor da 8.15 e chega nulo da resposta da 8.15.
        ObjectMapper mapper = new ObjectMapper()
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        byte[] json = mapper.writeValueAsBytes(fenced);
        assertEquals(Map.of(key, SeriesStatus.OK),
                mapper.readValue(json, LegacyWriteBatchResponse.class).statusBySeries());
        byte[] legacyJson = mapper.writeValueAsBytes(new LegacyWriteBatchResponse(Map.of(key, SeriesStatus.OK),
                Map.of(), Map.of()));
        assertNull(mapper.readValue(legacyJson, WriteBatchResponse.class).writerEpochsHonored());
        assertEquals(Boolean.TRUE, mapper.readValue(json, WriteBatchResponse.class).writerEpochsHonored());
        assertNull(new WriteBatchResponse(Map.of(), Map.of(), Map.of()).writerEpochsHonored(),
                "construtor da 8.15 sem eco");
    }

    @Test
    void escritaComEpochSemEntradaNoJournalAdotaOEpochEOEcoNaoMente() {
        // Série com placement ACTIVE(self) e sem entrada no journal (nenhum OPEN passou por beforeOpen aqui):
        // receipts() cria a entrada inicial, e a escrita com epoch precisa adotá-lo nesse mesmo putAll.
        String key = "s-sem-entrada";
        place(key);
        assertNull(node.journal.get(key));
        WriterFencing.WriteDecision decision = node.lifecycle.fencing().onWrite(key, 5L, true);
        assertNull(decision.status());
        assertEquals(5L, decision.adopt(), "sem entrada, o epoch da escrita é adotado na criação da entrada");
        node.lifecycle.receipts(List.of(key), Map.of(key, decision.adopt()));
        assertEquals(5L, node.journal.get(key).writerEpoch());
        assertEquals(SeriesStatus.FENCED, node.lifecycle.fencing().onWrite(key, 4L, true).status(),
                "um escritor de epoch menor passa a ser cercado");
        assertEquals(0L, node.lifecycle.fencing().onWrite("s-sem-entrada-2", null, true).adopt(),
                "sem epoch, nada a adotar");
    }

    @Test
    void escritaDeGeracaoMortaSemEntradaNoJournalNaoCriaNemSemeiaAEntrada() {
        // D7: a geração nova começa em epoch 0. Uma escrita com epoch de uma geração morta, numa série ainda sem
        // entrada no journal, é recusada antes de receipts(), sem criar a entrada da geração atual nem semear nela.
        String key = "s-geracao-morta";
        place(key);
        assertNull(node.journal.get(key));
        WriteBatchResponse response = (WriteBatchResponse) node.handler.handle(Commands.WRITE_BATCH,
                new WriteBatchRequest(List.of(new SeriesWrite(key, "in_octets", T0, 1d, "g-morta")),
                        Map.of(key, 9L)), SOURCE);
        assertEquals(SeriesStatus.SERIES_DELETED, response.statusBySeries().get(key));
        assertNull(node.journal.get(key), "a escrita recusada não cria nem semeia a entrada");
        assertEquals(0L, node.lifecycle.fencing().currentEpoch(key));
    }

    @Test
    void entradaDeSerieSemJournalNasceComOPlacementLidoNoGateENaoComUmaSegundaLeitura() {
        // Delete e recriação entre o gate de geração e a criação da entrada: a segunda leitura forte veria a geração
        // seguinte. A entrada nasce com o placement do gate, e o epoch do lote nunca semeia a geração seguinte.
        String key = "s-placement-do-gate";
        place(key);
        String gateGeneration = leader.get(key).generationId();
        SeriesPlacement recreated = SeriesPlacement.active(SELF, now);
        afterFirstStrongRead.put(key, recreated);
        assertNull(node.journal.get(key));

        node.handler.handle(Commands.WRITE_BATCH, new WriteBatchRequest(
                List.of(new SeriesWrite(key, "in_octets", T0, 1d, gateGeneration)), Map.of(key, 9L)), SOURCE);

        SeriesLifecycleJournal.Entry entry = node.journal.get(key);
        assertNotNull(entry, "receipts() criou a entrada da série");
        assertEquals(gateGeneration, entry.generationId(), "a entrada nasce na geração conferida pelo gate");
        assertNotEquals(recreated.generationId(), entry.generationId(), "nada é semeado na geração seguinte");

        // O mesmo contrato direto no serviço: receipts() usa o placement do gate, sem ler de novo.
        String other = "s-placement-do-gate-2";
        place(other);
        SeriesLifecycleService.EntryGate gate = node.lifecycle.gateWithoutEntry(other,
                Set.of(leader.get(other).generationId()));
        assertNull(gate.status());
        String expected = gate.placement().orElseThrow().generationId();
        leader.put(other, SeriesPlacement.active(SELF, now));
        node.lifecycle.receipts(List.of(other), Map.of(other, 4L), Map.of(other, gate.placement()));
        assertEquals(expected, node.journal.get(other).generationId());
        assertEquals(4L, node.journal.get(other).writerEpoch());
    }

    @Test
    void gateDeGeracaoDaOMesmoResultadoComESemEntradaNoJournal() {
        // Com a entrada no journal o handler nem chama gateWithoutEntry (o conjunto de gerações não é montado); o
        // resultado para gerações variadas é o mesmo de antes: o gate de lifecycle decide pela geração da entrada.
        String withEntry = "s-gate-com-entrada";
        String withoutEntry = "s-gate-sem-entrada";
        place(withEntry);
        place(withoutEntry);
        assertEquals(SeriesStatus.OK, open(withEntry, null).status());
        String live = node.journal.get(withEntry).generationId();
        assertNull(node.journal.get(withoutEntry));

        // Entrada existente: o direto no serviço devolve "não lido" para qualquer conjunto, sem consultar o placement.
        int readsBefore = strongReadsOf(withEntry);
        for (Set<String> generations : List.of(Set.of(live), Set.of("g-morta"), new java.util.HashSet<>(
                java.util.Arrays.asList(null, live)))) {
            SeriesLifecycleService.EntryGate gate = node.lifecycle.gateWithoutEntry(withEntry, generations);
            assertNull(gate.status());
            assertNull(gate.placement(), "com entrada, nada é lido");
        }
        assertEquals(readsBefore, strongReadsOf(withEntry));

        // Pelo handler: geração viva e sem geração passam; geração morta é SERIES_DELETED, com ou sem entrada.
        assertEquals(SeriesStatus.OK, writeGenerations(withEntry, live, null).statusBySeries().get(withEntry));
        assertEquals(SeriesStatus.SERIES_DELETED,
                writeGenerations(withEntry, live, "g-morta").statusBySeries().get(withEntry));
        assertEquals(SeriesStatus.SERIES_DELETED,
                writeGenerations(withoutEntry, leader.get(withoutEntry).generationId(), "g-morta")
                        .statusBySeries().get(withoutEntry));
        assertNull(node.journal.get(withoutEntry), "a recusa não cria a entrada");
        assertEquals(live, node.journal.get(withEntry).generationId());
    }

    // ------------------------------------------------------------------ WRITE_BATCH compacto (8.17, §8.4)

    @Test
    void epocaPadraoValeParaTodaSerieForaDoMapa() {
        String a = "s-padrao-a";
        String b = "s-padrao-b";
        openAll(5L, a, b);

        WriteBatchResponse stale = compact(List.of(a, b), Map.of(), 4L);
        assertEquals(SeriesStatus.FENCED, stale.statusBySeries().get(a));
        assertEquals(SeriesStatus.FENCED, stale.statusBySeries().get(b));
        assertEquals("FENCED série=" + a + " epoch=4 atual=5", stale.errorBySeries().get(a));

        WriteBatchResponse current = compact(List.of(a, b), Map.of(), 5L);
        assertEquals(SeriesStatus.OK, current.statusBySeries().get(a));
        assertEquals(SeriesStatus.OK, current.statusBySeries().get(b));

        long fsyncs = node.journal.fsyncCount();
        WriteBatchResponse raised = compact(List.of(a, b), Map.of(), 7L);
        assertEquals(SeriesStatus.OK, raised.statusBySeries().get(a));
        assertEquals(SeriesStatus.OK, raised.statusBySeries().get(b));
        assertEquals(7L, node.journal.get(a).writerEpoch(), "a época padrão é adotada como a do mapa");
        assertEquals(7L, node.journal.get(b).writerEpoch());
        assertEquals(fsyncs + 1, node.journal.fsyncCount(), "adoção no mesmo fsync de receipts()");
        assertEquals(3L, node.lifecycle.metrics().get("fencing.batchEpochBatches"));
    }

    @Test
    void excecaoNoMapaComOutraEpocaVenceAEpocaPadrao() {
        String common = "s-excecao-comum";
        String other = "s-excecao-outra";
        openAll(5L, common);
        openAll(9L, other);

        WriteBatchResponse ok = compact(List.of(common, other), Map.of(other, 9L), 5L);
        assertEquals(SeriesStatus.OK, ok.statusBySeries().get(common));
        assertEquals(SeriesStatus.OK, ok.statusBySeries().get(other), "a exceção leva a época dela, não a padrão");

        WriteBatchResponse mixed = compact(List.of(common, other), Map.of(other, 8L), 5L);
        assertEquals(SeriesStatus.OK, mixed.statusBySeries().get(common));
        assertEquals(SeriesStatus.FENCED, mixed.statusBySeries().get(other));
        assertEquals("FENCED série=" + other + " epoch=8 atual=9", mixed.errorBySeries().get(other));
        assertEquals(9L, node.journal.get(other).writerEpoch());
        assertEquals(5L, node.journal.get(common).writerEpoch());
    }

    @Test
    void excecaoZeroEEscritaSemEpoca() {
        String fenced = "s-zero-cercada";
        String plain = "s-zero-livre";
        String common = "s-zero-comum";
        openAll(5L, fenced, common);
        openAll(null, plain);

        WriteBatchResponse response = compact(List.of(fenced, plain, common), Map.of(fenced, 0L, plain, 0L), 5L);
        assertEquals(SeriesStatus.FENCED, response.statusBySeries().get(fenced),
                "0 no mapa é sem época: série cercada recusa com FENCED (cliente que conhece a cerca)");
        assertEquals("FENCED série=" + fenced + " epoch=0 atual=5", response.errorBySeries().get(fenced));
        assertEquals(SeriesStatus.OK, response.statusBySeries().get(plain));
        assertEquals(0L, node.journal.get(plain).writerEpoch(), "a época padrão não vale para a exceção 0");
        assertEquals(SeriesStatus.OK, response.statusBySeries().get(common));
        assertEquals(0L, node.lifecycle.metrics().get("fencing.legacyRejected"));
    }

    @Test
    void pedidoSoComBatchWriterEpochContaComoClienteQueConheceACerca() {
        String key = "s-so-padrao";
        openAll(5L, key);

        // writerEpochs nulo com batchWriterEpoch presente e sem valor (0): sem época, mas cliente 8.17.
        WriteBatchResponse noDefault = compact(List.of(key), null, 0L);
        assertEquals(SeriesStatus.FENCED, noDefault.statusBySeries().get(key), "FENCED, e não o ERROR do 8.15");
        assertEquals(Boolean.TRUE, noDefault.writerEpochsHonored());
        assertEquals(Boolean.TRUE, noDefault.batchWriterEpochHonored());

        WriteBatchResponse withDefault = compact(List.of(key), null, 5L);
        assertEquals(SeriesStatus.OK, withDefault.statusBySeries().get(key));
        assertEquals(Boolean.TRUE, withDefault.writerEpochsHonored());
        assertEquals(0L, node.lifecycle.metrics().get("fencing.legacyRejected"));
    }

    @Test
    void ecoDeLeituraDaEpocaPadraoComACercaLigadaEDesligada() throws Exception {
        String key = "s-eco-padrao";
        openAll(5L, key);
        WriteBatchResponse compactResponse = compact(List.of(key), Map.of(), 5L);
        assertEquals(Boolean.TRUE, compactResponse.batchWriterEpochHonored());
        assertEquals(Boolean.TRUE, compactResponse.writerEpochsHonored());
        WriteBatchResponse refused = compact(List.of(key), Map.of(), 4L);
        assertEquals(SeriesStatus.FENCED, refused.statusBySeries().get(key));
        assertEquals(Boolean.TRUE, refused.batchWriterEpochHonored(), "o eco de leitura sai também na recusa");
        WriteBatchResponse legacyForm = write(key, Map.of(key, 5L));
        assertNull(legacyForm.batchWriterEpochHonored(), "forma da 8.16: sem eco de leitura");
        assertEquals(Boolean.TRUE, legacyForm.writerEpochsHonored());

        node.close();
        fencingEnabled = false;
        node = new Node();
        String unfenced = "s-eco-sem-cerca";
        openAll(null, unfenced);
        WriteBatchResponse off = compact(List.of(unfenced), Map.of(), 5L);
        assertEquals(SeriesStatus.OK, off.statusBySeries().get(unfenced));
        assertEquals(Boolean.TRUE, off.batchWriterEpochHonored(), "D25: leu o campo, com a cerca desligada");
        assertNull(off.writerEpochsHonored(), "cerca desligada: sem o eco da cerca");
        assertNull(write(unfenced, Map.of()).batchWriterEpochHonored());
    }

    @Test
    void loteSemEpocaNenhumaEMapaVazioNaoConsultamOMapaPorSerie() {
        String a = "s-rapido-a";
        String b = "s-rapido-b";
        openAll(null, a, b);
        String fencedKey = "s-rapido-cercada";
        openAll(5L, fencedKey);

        // Mapa vazio que falha em qualquer consulta: nenhum dos dois caminhos pode ler o mapa por série.
        WriteBatchResponse none = compact(List.of(a, b), new UnreadableEmptyMap(), 0L);
        assertEquals(SeriesStatus.OK, none.statusBySeries().get(a));
        assertEquals(SeriesStatus.OK, none.statusBySeries().get(b));
        assertEquals(0L, node.journal.get(a).writerEpoch(), "sem época, nada adotado");
        assertEquals(0L, node.lifecycle.metrics().get("fencing.epochAdoptedOnWrite"));

        WriteBatchResponse withDefault = compact(List.of(fencedKey), new UnreadableEmptyMap(), 5L);
        assertEquals(SeriesStatus.OK, withDefault.statusBySeries().get(fencedKey),
                "mapa vazio: a época de toda série é a padrão, sem consulta");

        WriteBatchResponse legacy = write(a, Map.of());
        assertEquals(SeriesStatus.OK, legacy.statusBySeries().get(a), "forma da 8.16 sem época continua igual");
        assertNull(legacy.batchWriterEpochHonored());
    }

    /** Mapa vazio que lança em qualquer leitura por chave (prova que o handler não o consulta). */
    private static final class UnreadableEmptyMap extends java.util.AbstractMap<String, Long> {
        @Override public Set<Entry<String, Long>> entrySet() { return Set.of(); }
        @Override public Long get(Object key) { throw new AssertionError("consulta por série ao mapa: " + key); }
        @Override public Long getOrDefault(Object key, Long fallback) {
            throw new AssertionError("consulta por série ao mapa: " + key);
        }
        @Override public boolean containsKey(Object key) {
            throw new AssertionError("consulta por série ao mapa: " + key);
        }
    }

    private void openAll(Long epoch, String... keys) {
        for (String key : keys) {
            place(key);
            assertEquals(SeriesStatus.OK, open(key, epoch).status());
        }
    }

    private WriteBatchResponse compact(List<String> keys, Map<String, Long> exceptions, Long batchWriterEpoch) {
        List<SeriesWrite> writes = new ArrayList<>();
        for (String key : keys) writes.add(new SeriesWrite(key, "in_octets", T0, 1d));
        return (WriteBatchResponse) node.handler.handle(Commands.WRITE_BATCH,
                new WriteBatchRequest(writes, exceptions, batchWriterEpoch), SOURCE);
    }

    private int strongReadsOf(String key) {
        AtomicInteger reads = strongReads.get(key);
        return reads == null ? 0 : reads.get();
    }

    private WriteBatchResponse writeGenerations(String key, String... generations) {
        List<SeriesWrite> writes = new java.util.ArrayList<>();
        long ts = T0;
        for (String generation : generations) {
            writes.add(new SeriesWrite(key, "in_octets", ts, 1d, generation));
            ts += 1_000L;
        }
        return (WriteBatchResponse) node.handler.handle(Commands.WRITE_BATCH, new WriteBatchRequest(writes), SOURCE);
    }

    /** Forma da resposta na 8.15, sem o eco. */
    record LegacyWriteBatchResponse(Map<String, SeriesStatus> statusBySeries, Map<String, String> ownerBySeries,
            Map<String, String> errorBySeries) {
    }

    // ------------------------------------------------------------------ helpers

    private void restart() throws IOException {
        node.close();
        node = null;
        node = new Node();
    }

    private void place(String key) {
        SeriesPlacement placement = SeriesPlacement.active(SELF, now);
        leader.put(key, placement);
        lookup.local.put(key, placement);
    }

    private SeriesStatusResponse open(String key, Long epoch) {
        return (SeriesStatusResponse) node.handler.handle(Commands.OPEN,
                new OpenRequest(key, yaml, Map.of(), null, null, null, null, epoch), SOURCE);
    }

    private WriteBatchResponse write(String key, Map<String, Long> epochs) {
        return (WriteBatchResponse) node.handler.handle(Commands.WRITE_BATCH,
                new WriteBatchRequest(List.of(new SeriesWrite(key, "in_octets", T0, 1d)), epochs), SOURCE);
    }

    private static ReentrantLock commitLock(BindingCommitter committer) throws ReflectiveOperationException {
        Field field = BindingCommitter.class.getDeclaredField("commitLock");
        field.setAccessible(true);
        return (ReentrantLock) field.get(committer);
    }

    private static void awaitPending(BindingCommitter committer) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (committer.pendingCount() == 0) {
            if (System.nanoTime() > deadline) throw new AssertionError("pedido não chegou ao committer");
            Thread.sleep(5);
        }
    }

    private CatalogView catalog() {
        return (CatalogView) Proxy.newProxyInstance(CatalogView.class.getClassLoader(), new Class<?>[]{CatalogView.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "placementStrong" -> {
                        // A partir da 2ª leitura forte, o placement de afterFirstStrongRead (delete e recriação no meio).
                        int reads = strongReads.computeIfAbsent((String) args[0], k -> new AtomicInteger()).incrementAndGet();
                        SeriesPlacement replaced = afterFirstStrongRead.get(args[0]);
                        yield Optional.ofNullable(reads > 1 && replaced != null ? replaced : leader.get(args[0]));
                    }
                    case "placementLocal" -> Optional.ofNullable(leader.get(args[0]));
                    case "placementLock" -> leader;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    /** Um "processo" do storage node sobre os diretórios de {@link #base}, com a cerca ligada. */
    private final class Node {
        final BlobVolumeRegistry volumes;
        final BlobVolume volume;
        final SeriesHandleRegistry registry;
        final SeriesLifecycleJournal journal;
        final DefinitionStore store;
        final BindingCommitter committer;
        final SeriesLifecycleService lifecycle;
        final StorageRequestHandler handler;

        Node() throws IOException {
            volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
            volume = volumes.require("ngrrd");
            registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 2, 10_000, clock);
            journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
            lifecycle = new SeriesLifecycleService(journal, volume, catalog(), registry, SELF, "series", clock, HOUR);
            registry.lifecycle(lifecycle);
            committer = new BindingCommitter(journal, commitInterval);
            if (fencingEnabled) lifecycle.fencing(new WriterFencing(journal, committer, policy));
            store = null;
            registry.definitions(null, committer, Durability.FSYNC);
            handler = new StorageRequestHandler(new FakeTransport(NodeId.of(SELF)), lookup, registry, volume,
                    "series", NodeId.of(SELF), Durability.FSYNC, OnGeometryChange.FAIL, clock);
        }

        void close() {
            if (committer != null) committer.close();
            try {
                registry.close();
            } catch (IllegalStateException ignored) {
                // Writer abandonado em algum teste: o agregado da 8.15 não interessa aqui.
            }
            if (store != null) store.close();
            volumes.close();
        }
    }

    /** Réplica local em {@link #local}; o líder é {@link #leader} do teste. */
    private final class LookupFake implements StorageRequestHandler.PlacementLookup {
        final Map<String, SeriesPlacement> local = new ConcurrentHashMap<>();
        final List<List<String>> batches = new CopyOnWriteArrayList<>();
        volatile boolean leaderKnown = true;
        volatile RuntimeException failure;

        @Override public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            return Optional.ofNullable(local.get(seriesKey));
        }

        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return Optional.ofNullable(leader.get(seriesKey));
        }

        @Override public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys, Duration maxWait) {
            batches.add(List.copyOf(seriesKeys));
            RuntimeException current = failure;
            if (current != null) throw current;
            Map<String, SeriesPlacement> found = new java.util.LinkedHashMap<>();
            seriesKeys.forEach(key -> {
                SeriesPlacement placement = leader.get(key);
                if (placement != null) found.put(key, placement);
            });
            return found;
        }

        @Override public boolean leaderKnown() {
            return leaderKnown;
        }
    }

    private static final class FakeTransport implements Transport {
        private final NodeInfo local;

        FakeTransport(NodeId id) {
            this.local = new NodeInfo(id, "127.0.0.1", 0);
        }

        @Override public void start() { }
        @Override public NodeInfo local() { return local; }
        @Override public Collection<NodeInfo> peers() { return List.of(); }
        @Override public void addListener(TransportListener listener) { }
        @Override public void removeListener(TransportListener listener) { }
        @Override public void broadcast(ClusterMessage message) { }
        @Override public void send(ClusterMessage message) { }
        @Override public CompletableFuture<ClusterMessage> sendAndAwait(ClusterMessage message) {
            return new CompletableFuture<>();
        }
        @Override public boolean isConnected(NodeId nodeId) { return false; }
        @Override public boolean isReachable(NodeId nodeId) { return false; }
        @Override public void addPeer(NodeInfo peer) { }
        @Override public void close() { }
    }
}
