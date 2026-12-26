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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.NodeBufferMetrics;
import dev.nishisan.utils.oss.cluster.api.WriteMark;
import dev.nishisan.utils.oss.cluster.api.WriteMarkResult;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.client.SpillBlockCodec.Sample;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Política {@code SPILL} do {@link WriteDispatcher} (T11, spec 8.16.0, §5.3.2 e §12.1): transbordo com o nó
 * parado, ordem por série com redirecionamento e troca de geração, pausa por identidade, varredura do spill parado,
 * teto em disco, spill efêmero, thread própria e {@code close}.
 */
class WriteDispatcherSpillTest {

    private static final Duration AWAIT = Duration.ofSeconds(30);
    private static final String A = "storage-a";
    private static final String B = "storage-b";
    private static final String C = "storage-c";
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40));
    private static final long MIB = 1L << 20;

    @TempDir
    Path tempDir;
    /** Com valor, o spill fica neste diretório, e não no {@link #tempDir}. */
    private Path smallDiskRoot;

    private FakeCluster cluster;
    private WriteDispatcher dispatcher;
    private RecordingDisk disk;
    private final Map<String, String> generations = new ConcurrentHashMap<>();

    @AfterEach
    void tearDown() {
        if (dispatcher != null) {
            long violations = dispatcher.spillOrderViolations();
            long ceilingViolations = dispatcher.spillCeilingViolations();
            dispatcher.close(Duration.ofSeconds(2));
            assertEquals(0L, violations, "invariante de ordem do spill violado");
            assertEquals(0L, ceilingViolations, "uso do spill acima do teto");
        }
    }

    private Path spillRoot() {
        return smallDiskRoot != null ? smallDiskRoot.resolve("spill") : tempDir.resolve("spill");
    }

    private WriteDispatcher newDispatcher(long capacity, int batch, long maxBytesPerNode, RecordingDisk probe,
            Function<String, Boolean> reopener) {
        return newDispatcher(capacity, batch, maxBytesPerNode, probe, reopener,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER);
    }

    private WriteDispatcher newDispatcher(long capacity, int batch, long maxBytesPerNode, RecordingDisk probe,
            Function<String, Boolean> reopener, NgrrdClusterConfig.WriteFailureReporting reporting) {
        return newDispatcher(capacity, batch, maxBytesPerNode, probe, reopener, reporting, Duration.ofMillis(10));
    }

    private WriteDispatcher newDispatcher(long capacity, int batch, long maxBytesPerNode, RecordingDisk probe,
            Function<String, Boolean> reopener, NgrrdClusterConfig.WriteFailureReporting reporting,
            Duration batchMaxDelay) {
        return newDispatcher(capacity, batch, maxBytesPerNode, 1L << 30, probe, reopener, reporting, batchMaxDelay);
    }

    private WriteDispatcher newDispatcher(long capacity, int batch, long maxBytesPerNode, long maxBytesTotal,
            RecordingDisk probe, Function<String, Boolean> reopener,
            NgrrdClusterConfig.WriteFailureReporting reporting, Duration batchMaxDelay) {
        return newDispatcher(capacity, batch, maxBytesPerNode, maxBytesTotal, probe, reopener, reporting,
                batchMaxDelay, Clock.systemUTC());
    }

    private WriteDispatcher newDispatcher(long capacity, int batch, long maxBytesPerNode, long maxBytesTotal,
            RecordingDisk probe, Function<String, Boolean> reopener,
            NgrrdClusterConfig.WriteFailureReporting reporting, Duration batchMaxDelay, Clock clock) {
        cluster = new FakeCluster();
        disk = probe;
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget(cluster::respond);
        WriteDispatcher.SpillSettings settings = new WriteDispatcher.SpillSettings(spillRoot(), maxBytesPerNode,
                maxBytesTotal, Duration.ofMinutes(15), probe);
        dispatcher = new WriteDispatcher(rpc, new UnusedPlacementLookup(), RETRY, batch, batchMaxDelay,
                new BufferLimit.Samples(capacity), NgrrdClusterConfig.BufferFullPolicy.SPILL, Duration.ofSeconds(5),
                reopener, (key, owner) -> { }, clock, null, null, reporting, 2, settings);
        return dispatcher;
    }

    private WriteDispatcher newDispatcher(long capacity, int batch) {
        return newDispatcher(capacity, batch, 64 * MIB, new RecordingDisk(), key -> true);
    }

    private void open(String key, String generation, String owner) {
        generations.put(key, generation);
        dispatcher.beginGeneration(key, generation, owner);
    }

    private void write(String key, long ts) {
        dispatcher.enqueue(A, new SeriesWrite(key, "in", ts, ts, generations.get(key)));
    }

    private NodeBufferMetrics metrics(String node) {
        return dispatcher.bufferMetrics().get(node);
    }

    /**
     * Espera as {@code total} amostras admitidas ficarem entre a memória do nó e o spill, com todos os blocos do
     * spill já gravados em disco. A divisão exata entre memória e spill depende do lote em voo no momento do
     * transbordo; devolve as amostras no spill.
     */
    private long awaitSpilledOnDisk(String node, long total) {
        Await.untilTrue("spill de " + node + " gravado em disco", AWAIT, () -> {
            NodeSpill spill = dispatcher.nodeSpill(node);
            return spill != null && spill.liveSamples() > 0 && spill.liveBytes() > 0 && spill.samplesInMemory() == 0
                    && metrics(node).bufferSamples() + spill.liveSamples() == total;
        });
        return dispatcher.nodeSpill(node).liveSamples();
    }

    /**
     * Amostras em memória no spill, depois de 300 ms sem mudar. Enquanto a principal passa para uma faixa, a cauda
     * enche e esvazia a cada lote, e uma leitura só pega um valor de passagem.
     */
    private static long settledInMemory(NodeSpill spill) throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT.toNanos();
        long last = spill.samplesInMemory();
        for (int same = 0; same < 30; ) {
            assertTrue(System.nanoTime() < deadline, "amostras em memória não param de mudar: " + last);
            Thread.sleep(10L);
            long now = spill.samplesInMemory();
            same = now == last ? same + 1 : 0;
            last = now;
        }
        return last;
    }

    private static void sleepQuietly(long millis) throws InterruptedException {
        Thread.sleep(millis);
    }

    private static void assertInOrder(List<Long> actual, long from, long toInclusive) {
        List<Long> expected = new ArrayList<>();
        for (long ts = from; ts <= toInclusive; ts++) {
            expected.add(ts);
        }
        assertEquals(expected, actual);
    }

    @Test
    void transbordaParaDiscoComONoParadoEVoltaParaMemoriaNaOrdem() throws IOException {
        newDispatcher(20, 5);
        cluster.down.add(A);
        for (String key : List.of("s1", "s2", "s3")) {
            open(key, "g-" + key, A);
        }
        for (long ts = 0; ts < 100; ts++) {
            for (String key : List.of("s1", "s2", "s3")) {
                write(key, ts);
            }
        }
        Await.untilTrue("spill gravado em disco", AWAIT, () -> {
            NodeSpill spill = dispatcher.nodeSpill(A);
            return spill != null && spill.liveSamples() >= 250 && spill.blocksWritten() > 0;
        });
        assertTrue(metrics(A).spillActive());
        try (Stream<Path> files = Files.walk(spillRoot())) {
            assertTrue(files.anyMatch(Files::isRegularFile), "o spill grava em <dataDir>/spill/<nó>/");
        }

        cluster.down.remove(A);
        Await.untilTrue("todas as amostras entregues", AWAIT, () -> cluster.deliveredCount() == 300);
        for (String key : List.of("s1", "s2", "s3")) {
            assertInOrder(cluster.delivered(key, "g-" + key), 0, 99);
        }
        Await.untilTrue("nó de volta a MEMORY", AWAIT, () -> !metrics(A).spillActive());
        dispatcher.flushAllSync();
        NodeBufferMetrics after = metrics(A);
        assertEquals(0L, after.spillSamples());
        assertEquals(0L, dispatcher.samplesFailed());
        assertTrue(after.spillBytesPerSample() > 0.0 && after.spillBytesPerSample() < 120.0,
                "bytes/amostra medidos nos blocos: " + after.spillBytesPerSample());
        // M6: o disco do spill só é tocado pela thread de plataforma do spill.
        NodeSpill spill = dispatcher.nodeSpill(A);
        assertEquals(0L, spill.threadViolations());
        assertFalse(spill.thread().isVirtual());
        assertEquals("ngrrd-spill-" + A, spill.thread().getName());
        assertTrue(disk.callers.stream().allMatch(name -> name.startsWith("ngrrd-spill-")),
                "disco do spill acessado fora da thread dele: " + disk.callers);
    }

    @Test
    void diretorioResidualEApagadoAntesDeAbrirENaoEReexposto() throws IOException {
        Path residual = spillRoot().resolve(WriteDispatcher.spillDirName(A));
        SpillChunkStore store = new SpillChunkStore(residual, SpillSizing.REAL_DISK);
        store.reset();
        store.append(store.create(MIB), SpillBlockCodec.encode(List.of(
                new Sample(new SeriesWrite("ghost", "in", 1L, 1.0, "g-ghost"), 0L, 1L, 1L))));
        store.close();
        Files.writeString(spillRoot().resolve("junk.txt"), "resto de outra execução");

        newDispatcher(10, 5);
        assertFalse(Files.exists(spillRoot()), "a raiz do spill é apagada na subida");

        cluster.down.add(A);
        open("s1", "g1", A);
        for (long ts = 0; ts < 50; ts++) {
            write("s1", ts);
        }
        awaitSpilledOnDisk(A, 50);
        cluster.down.remove(A);
        Await.untilTrue("entregues", AWAIT, () -> cluster.deliveredCount() == 50);
        assertInOrder(cluster.delivered("s1", "g1"), 0, 49);
        assertTrue(cluster.delivered("ghost", "g-ghost").isEmpty(), "spill residual reexposto");
    }

    /** Sobra no formato anterior do spill (uma NQueue por segmento): é apagada na subida e nada dela é entregue. */
    @Test
    @Timeout(30)
    void sobraDoSpillEmNQueueEApagadaNaSubidaENaoEReexposta() throws Exception {
        Path residual = spillRoot().resolve(WriteDispatcher.spillDirName(A));
        Files.createDirectories(residual);
        try (NQueue<byte[]> queue = NQueue.open(residual, "seg-0", NQueue.Options.defaults().withFsync(false))) {
            queue.offer(SpillBlockCodec.encode(List.of(
                    new Sample(new SeriesWrite("ghost", "in", 1L, 1.0, "g-ghost"), 0L, 1L, 1L))));
        }
        assertTrue(Files.exists(residual.resolve("seg-0")), "a sobra existe antes da subida");

        newDispatcher(10, 5);
        assertFalse(Files.exists(spillRoot()), "a raiz do spill é apagada na subida");

        cluster.down.add(A);
        open("s1", "g1", A);
        for (long ts = 0; ts < 50; ts++) {
            write("s1", ts);
        }
        awaitSpilledOnDisk(A, 50);
        cluster.down.remove(A);
        Await.untilTrue("entregues", AWAIT, () -> cluster.deliveredCount() == 50);
        assertInOrder(cluster.delivered("s1", "g1"), 0, 49);
        assertTrue(cluster.delivered("ghost", "g-ghost").isEmpty(), "sobra do spill reexposta");
    }

    @Test
    void spillCheioPassaABloquearComWarnPorEpisodioEUsoFisicoNaoPassaDoTeto() throws Exception {
        long ceiling = 32 * 1024L;
        RecordingDisk probe = new RecordingDisk();
        probe.measuring = true;
        newDispatcher(10, 5, ceiling, probe, key -> true);
        CapturedLog log = CapturedLog.on(NodeSpill.class);
        try {
            cluster.down.add(A);
            open("s1", "g1", A);
            AtomicLong written = new AtomicLong();
            Thread writer = Thread.ofPlatform().start(() -> {
                for (long ts = 0; ts < 2_000; ts++) {
                    write("s1", ts);
                    written.incrementAndGet();
                }
            });
            Await.untilTrue("spill cheio", AWAIT, () -> metrics(A) != null && metrics(A).spillFullEpisodes() >= 1);
            long stalled = written.get();
            Thread.sleep(300);
            assertEquals(stalled, written.get(), "com o spill cheio, a admissão bloqueia (BLOCK)");
            assertTrue(writer.isAlive());
            assertEquals(metrics(A).spillFullEpisodes(), log.count("NGRRD_CLIENT_SPILL_FULL"));

            cluster.down.remove(A);
            writer.join(AWAIT.toMillis());
            assertFalse(writer.isAlive());
            Await.untilTrue("entregues", AWAIT, () -> cluster.deliveredCount() == 2_000);
            assertInOrder(cluster.delivered("s1", "g1"), 0, 1_999);
            assertTrue(probe.maxObserved.get() > ceiling / 4 && probe.maxObserved.get() <= ceiling,
                    "maior uso real do disco: " + probe.maxObserved.get() + ", teto: " + ceiling);
        } finally {
            log.close();
        }
    }

    @Test
    void falhaDeIoNoSpillLevaABlockComSevereSemPerderOQueEstaEmMemoria() throws Exception {
        newDispatcher(10, 5);
        // Um arquivo no lugar da raiz do spill: a thread do spill não consegue criar o diretório.
        Files.writeString(spillRoot(), "não é diretório");
        CapturedLog log = CapturedLog.on(NodeSpill.class);
        try {
            cluster.down.add(A);
            open("s1", "g1", A);
            AtomicLong written = new AtomicLong();
            Thread writer = Thread.ofPlatform().start(() -> {
                for (long ts = 0; ts < 100; ts++) {
                    write("s1", ts);
                    written.incrementAndGet();
                }
            });
            Await.untilTrue("spill com falha", AWAIT,
                    () -> dispatcher.nodeSpill(A) != null && dispatcher.nodeSpill(A).isFailed());
            Thread.sleep(300);
            long stalled = written.get();
            Thread.sleep(300);
            assertEquals(stalled, written.get(), "com falha de I/O no spill, a admissão bloqueia (BLOCK)");
            assertTrue(stalled < 100);
            assertTrue(log.count("NGRRD_CLIENT_SPILL_FAILURE") >= 1);

            cluster.down.remove(A);
            writer.join(AWAIT.toMillis());
            assertFalse(writer.isAlive());
            Await.untilTrue("entregues", AWAIT, () -> cluster.deliveredCount() == 100);
            assertInOrder(cluster.delivered("s1", "g1"), 0, 99);
            assertEquals(0L, dispatcher.samplesFailed());
        } finally {
            log.close();
        }
    }

    @Test
    void rotacaoEntregaSeriesRedirecionadasComONoDoSpillParado() {
        // Lote de 2: com y ocupando a memória, nem o lote em voo deixa a memória de A abaixo da metade.
        newDispatcher(10, 2);
        cluster.down.add(A);
        open("x", "gx", A);
        open("y", "gy", A);
        write("x", 0);
        for (long ts = 0; ts < 9; ts++) {
            write("y", ts);
        }
        for (long ts = 1; ts < 30; ts++) {
            write("x", ts);
            write("y", ts + 8);
        }
        write("y", 38);
        write("y", 39);
        awaitSpilledOnDisk(A, 70);

        // A volta, mas não drena: y fica em MIGRATING com metade da memória; x passa a ser de B.
        cluster.owner.put("x", B);
        cluster.forced.put(A + "/y", SeriesStatus.MIGRATING);
        cluster.down.remove(A);

        Await.untilTrue("x entregue em B sem esperar A drenar", AWAIT, () -> cluster.delivered("x", "gx").size() == 30);
        assertInOrder(cluster.delivered("x", "gx"), 0, 29);
        assertTrue(cluster.delivered("y", "gy").isEmpty());
        // x sai no meio da varredura (a pausa cai quando a última amostra dela é entregue); a varredura conta no
        // fim dela, depois de regravar o resto de y.
        Await.untilTrue("varredura do spill parado", AWAIT, () -> metrics(A).spillSweeps() >= 1);
        assertEquals(0L, metrics(A).spillPausedSeries());

        cluster.forced.remove(A + "/y");
        Await.untilTrue("y entregue", AWAIT, () -> cluster.delivered("y", "gy").size() == 40);
        assertInOrder(cluster.delivered("y", "gy"), 0, 39);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void admissoesNovasDuranteAPausaVaoParaOSpillEODonoNovoTambemTransborda() {
        newDispatcher(10, 5);
        dispatcher.holdSpillDrain(true);
        cluster.down.add(A);
        open("x", "gx", A);
        for (long ts = 0; ts < 30; ts++) {
            write("x", ts);
        }
        awaitSpilledOnDisk(A, 30);

        cluster.owner.put("x", B);
        cluster.down.remove(A);
        Await.untilTrue("x pausada no dono novo", AWAIT, () -> metrics(A).spillPausedSeries() == 1L);
        long pending = dispatcher.spilledPending("x");
        long movedBacklog = metrics(B).bufferSamples();
        assertEquals(30L, pending + movedBacklog, "o backlog em memória vai para B, pausado");
        assertTrue(pending > 0 && movedBacklog > 0);

        for (long ts = 30; ts < 40; ts++) {
            write("x", ts);
        }
        assertEquals(pending + 10, dispatcher.spilledPending("x"), "admissões novas da série vão para o spill dela");
        assertEquals(movedBacklog, metrics(B).bufferSamples());

        // B, com a memória cheia da série pausada, também transborda para as séries dele.
        cluster.owner.put("w", B);
        open("w", "gw", B);
        for (long ts = 0; ts < 20; ts++) {
            write("w", ts);
        }
        assertTrue(metrics(B).spillActive());
        assertTrue(cluster.delivered("x", "gx").isEmpty(), "x não sai de B enquanto há amostras dela no spill");

        dispatcher.holdSpillDrain(false);
        Await.untilTrue("x e w entregues", AWAIT,
                () -> cluster.delivered("x", "gx").size() == 40 && cluster.delivered("w", "gw").size() == 20);
        assertInOrder(cluster.delivered("x", "gx"), 0, 39);
        assertInOrder(cluster.delivered("w", "gw"), 0, 19);
        Await.untilTrue("spills vazios", AWAIT, () -> !metrics(A).spillActive() && !metrics(B).spillActive());
        assertEquals(0L, dispatcher.spilledPending("x"));
    }

    @Test
    void geracaoNovaNaoFicaPausadaPelaGeracaoMortaEODesfechoEContadoUmaVez() {
        newDispatcher(10, 5);
        cluster.down.add(A);
        // f ocupa a memória de A (fora do ar): a geração morta de s0 fica toda no spill, sem reabastecimento.
        open("f", "gf", A);
        for (long ts = 0; ts < 10; ts++) {
            write("f", ts);
        }
        open("s0", "g1", A);
        for (long ts = 0; ts < 30; ts++) {
            write("s0", ts);
        }
        awaitSpilledOnDisk(A, 40);

        cluster.owner.put("s0", B);
        open("s0", "g2", B);
        assertEquals(30L, dispatcher.samplesFailed(), "a troca conta o desfecho da geração antiga");
        assertEquals(0L, dispatcher.spilledPending("s0"), "a rota nova não herda o contador");
        for (long ts = 100; ts < 120; ts++) {
            write("s0", ts);
        }
        Await.untilTrue("geração nova entregue com a antiga ainda no spill", AWAIT,
                () -> cluster.delivered("s0", "g2").size() == 20);
        assertInOrder(cluster.delivered("s0", "g2"), 100, 119);
        assertTrue(dispatcher.nodeSpill(A).liveSamples() > 0, "a geração morta continua no spill de A");

        cluster.down.remove(A);
        Await.untilTrue("amostras da geração morta descartadas", AWAIT,
                () -> dispatcher.nodeSpill(A).liveSamples() == 0L);
        dispatcher.flushAllSync();
        assertInOrder(cluster.delivered("f", "gf"), 0, 9);
        assertEquals(30L, dispatcher.samplesFailed(), "o descarte no reabastecimento não conta falha de novo");
        assertTrue(cluster.delivered("s0", "g1").isEmpty());
    }

    @Test
    void liberacaoDoSpillDaGeracaoDestacadaNaoDesfazAPausaDeReaberturaDaGeracaoNova() throws Exception {
        CountDownLatch reopenEntered = new CountDownLatch(1);
        CountDownLatch reopenRelease = new CountDownLatch(1);
        newDispatcher(10, 5, 64 * MIB, new RecordingDisk(), key -> {
            reopenEntered.countDown();
            try {
                return reopenRelease.await(AWAIT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        });
        dispatcher.holdSpillDrain(true);
        cluster.down.add(A);
        open("s0", "g1", A);
        for (long ts = 0; ts < 30; ts++) {
            write("s0", ts);
        }
        awaitSpilledOnDisk(A, 30);

        // g1 é redirecionada para B com amostras no spill de A: fica pausada em B pela pausa do spill.
        cluster.owner.put("s0", B);
        cluster.down.remove(A);
        Await.untilTrue("g1 pausada em B", AWAIT, () -> metrics(A).spillPausedSeries() == 1L);

        // g2 em B recebe NOT_OPEN e fica pausada pela reabertura, que não termina.
        cluster.forced.put(B + "/s0", SeriesStatus.NOT_OPEN);
        open("s0", "g2", B);
        for (long ts = 100; ts < 105; ts++) {
            write("s0", ts);
        }
        assertTrue(reopenEntered.await(AWAIT.toMillis(), TimeUnit.MILLISECONDS));
        int receiptsBefore = cluster.receipts(B, "s0");

        // A libera o spill de g1 (destacada): as amostras são descartadas e a pausa de g1 é desfeita.
        dispatcher.holdSpillDrain(false);
        Await.untilTrue("spill de g1 descartado", AWAIT, () -> dispatcher.nodeSpill(A).liveSamples() == 0L);
        Thread.sleep(300);
        assertEquals(receiptsBefore, cluster.receipts(B, "s0"), "a pausa de reabertura de g2 foi desfeita");

        cluster.forced.remove(B + "/s0");
        reopenRelease.countDown();
        Await.untilTrue("g2 entregue depois da reabertura", AWAIT, () -> cluster.delivered("s0", "g2").size() == 5);
        assertInOrder(cluster.delivered("s0", "g2"), 100, 104);
        assertEquals(30L, dispatcher.samplesFailed());
    }

    @Test
    void rotaComAmostrasNoSpillNaoEOciosaENaoSaiDoMapa() {
        newDispatcher(10, 5);
        Object holder = new Object();
        cluster.down.add(A);
        generations.put("s1", "g1");
        dispatcher.beginGeneration("s1", "g1", A, holder);
        for (long ts = 0; ts < 30; ts++) {
            write("s1", ts);
        }
        awaitSpilledOnDisk(A, 30);

        dispatcher.endGeneration("s1", "g1", holder);
        assertTrue(dispatcher.hasRoute("s1"), "rota com amostras no spill não é removida");

        cluster.down.remove(A);
        Await.untilTrue("entregues", AWAIT, () -> cluster.delivered("s1", "g1").size() == 30);
        Await.untilTrue("rota removida depois do dreno", AWAIT, () -> !dispatcher.hasRoute("s1"));
        assertInOrder(cluster.delivered("s1", "g1"), 0, 29);
    }

    @Test
    void closeContaOQueSobrouNoSpillEApagaODiretorio() {
        newDispatcher(10, 5);
        cluster.down.add(A);
        open("s1", "g1", A);
        for (long ts = 0; ts < 50; ts++) {
            write("s1", ts);
        }
        awaitSpilledOnDisk(A, 50);
        NodeSpill spill = dispatcher.nodeSpill(A);

        dispatcher.close(Duration.ofMillis(200));

        assertEquals(50L, dispatcher.samplesFailed(), "o que estava em memória e no spill");
        assertFalse(spill.thread().isAlive());
        assertFalse(Files.exists(spillRoot()), "o close() apaga o spill");
        assertEquals(0L, spill.threadViolations());
        dispatcher = null;
    }

    /**
     * Propriedade (A4): com nós intermitentes, redirecionamentos por {@code WRONG_OWNER} e troca de geração com spill
     * ativo, cada série chega ao dono na ordem de admissão, sem perda nem duplicata, e o desfecho da geração
     * substituída é contado uma única vez.
     */
    @Test
    void propriedadeOrdemPorSerieComNoIntermitenteRedirecionamentoETrocaDeGeracao() throws Exception {
        newDispatcher(15, 4);
        List<String> nodes = List.of(A, B, C);
        List<String> keys = List.of("s0", "s1", "s2", "s3", "s4", "s5");
        for (String key : keys) {
            open(key, "g1-" + key, A);
        }
        Random random = new Random(20261126L);
        Map<String, Long> written = new HashMap<>();
        int rounds = 400;
        for (int round = 0; round < rounds; round++) {
            if (round > 0 && round % 25 == 0) {
                String node = nodes.get(random.nextInt(nodes.size()));
                if (!cluster.down.remove(node)) {
                    cluster.down.add(node);
                }
                cluster.owner.put(keys.get(random.nextInt(keys.size())), nodes.get(random.nextInt(nodes.size())));
            }
            if (round == rounds / 2) {
                // Sem OK possível para s0/g1 (dono fora do ar), a conta da troca é exata.
                cluster.owner.put("s0", "storage-z");
                cluster.down.add("storage-z");
                Thread.sleep(200);
                cluster.owner.put("s0", A);
                open("s0", "g2-s0", A);
            }
            for (String key : keys) {
                write(key, round);
                written.merge(key + "/" + generations.get(key), 1L, Long::sum);
            }
        }
        cluster.down.removeAll(nodes);
        for (String key : keys) {
            String generation = generations.get(key);
            long expected = written.get(key + "/" + generation);
            Await.untilTrue(key + " entregue", Duration.ofSeconds(60),
                    () -> cluster.delivered(key, generation).size() == expected);
        }
        for (String key : keys) {
            long from = key.equals("s0") ? rounds / 2 : 0;
            assertInOrder(cluster.delivered(key, generations.get(key)), from, rounds - 1);
        }
        List<Long> oldGeneration = cluster.delivered("s0", "g1-s0");
        assertInOrder(oldGeneration, 0, oldGeneration.size() - 1);
        assertEquals(written.get("s0/g1-s0") - oldGeneration.size(), dispatcher.samplesFailed(),
                "desfecho da geração substituída contado uma vez");
    }

    /**
     * K2: A cai com a memória só com s0/g1 e o resto no disco; a troca de geração esvazia a memória de A, que fica
     * em backoff sem nada para enviar. Ao voltar, o spill drena pela ocupação, sem depender de um envio bem-sucedido.
     */
    @Test
    void spillDrenaComANoVoltandoComAMemoriaVaziaEmBackoff() {
        newDispatcher(10, 5);
        cluster.down.add(A);
        open("s0", "g1", A);
        for (long ts = 0; ts < 30; ts++) {
            write("s0", ts);
        }
        Await.untilTrue("A em SPILLING", AWAIT, () -> metrics(A).spillActive());
        open("y", "gy", A);
        for (long ts = 0; ts < 30; ts++) {
            write("y", ts);
        }
        awaitSpilledOnDisk(A, 60);
        Await.untilTrue("A em backoff", AWAIT, () -> dispatcher.isInTransportBackoff(A));

        cluster.owner.put("s0", B);
        open("s0", "g2", B);
        // A memória de A perdeu s0/g1; o nó segue em backoff, sem envio que o tire de lá.
        assertTrue(dispatcher.isInTransportBackoff(A));

        cluster.down.remove(A);
        Await.untilTrue("y entregue a partir do spill", AWAIT, () -> cluster.delivered("y", "gy").size() == 30);
        assertInOrder(cluster.delivered("y", "gy"), 0, 29);
        Await.untilTrue("spill vazio", AWAIT, () -> dispatcher.nodeSpill(A).liveSamples() == 0L);
    }

    /**
     * K3: uma pausa finita (como a de MIGRATING ou do fim de uma reabertura) por cima da pausa de spill solta o
     * backlog da série no dono novo antes da hora; com MIGRATING e NOT_OPEN alternados, a ordem continua.
     */
    @Test
    void deferPorCimaDaPausaDoSpillNaoInverteAOrdem() {
        newDispatcher(10, 5);
        dispatcher.holdSpillDrain(true);
        cluster.down.add(A);
        open("x", "gx", A);
        for (long ts = 0; ts < 30; ts++) {
            write("x", ts);
        }
        awaitSpilledOnDisk(A, 30);
        cluster.owner.put("x", B);
        cluster.down.remove(A);
        Await.untilTrue("x pausada em B", AWAIT, () -> metrics(A).spillPausedSeries() == 1L);

        cluster.scripted.put(B + "/x", new ArrayDeque<>(List.of(SeriesStatus.MIGRATING, SeriesStatus.NOT_OPEN,
                SeriesStatus.MIGRATING, SeriesStatus.NOT_OPEN, SeriesStatus.MIGRATING, SeriesStatus.NOT_OPEN)));
        dispatcher.deferSeriesForTest(B, "x", 20L);
        long pending = dispatcher.spilledPending("x");
        for (long ts = 30; ts < 40; ts++) {
            write("x", ts);
        }
        assertEquals(pending + 10, dispatcher.spilledPending("x"));
        dispatcher.holdSpillDrain(false);

        Await.untilTrue("x entregue", AWAIT, () -> cluster.delivered("x", "gx").size() == 40);
        assertInOrder(cluster.delivered("x", "gx"), 0, 39);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** K3, variante: a série passa de B para C e volta ao nó do spill (A) com o spill dela ainda cheio. */
    @Test
    void redirecionamentoBParaCEDepoisDeVoltaAoNoDoSpillMantemAOrdem() {
        newDispatcher(10, 5);
        dispatcher.holdSpillDrain(true);
        cluster.down.add(A);
        open("x", "gx", A);
        for (long ts = 0; ts < 30; ts++) {
            write("x", ts);
        }
        awaitSpilledOnDisk(A, 30);
        cluster.owner.put("x", B);
        cluster.down.remove(A);
        Await.untilTrue("x pausada em B", AWAIT, () -> metrics(A).spillPausedSeries() == 1L);

        cluster.owner.put("x", C);
        dispatcher.deferSeriesForTest(B, "x", 10L);
        Await.untilTrue("x em C", AWAIT, () -> metrics(C) != null && metrics(C).bufferSamples() > 0L
                && metrics(B).bufferSamples() == 0L);

        cluster.owner.put("x", A);
        dispatcher.deferSeriesForTest(C, "x", 10L);
        Await.untilTrue("x de volta a A, sem pausa", AWAIT, () -> metrics(C).bufferSamples() == 0L
                && metrics(A).spillPausedSeries() == 0L);
        cluster.scripted.put(A + "/x", new ArrayDeque<>(List.of(SeriesStatus.MIGRATING, SeriesStatus.NOT_OPEN,
                SeriesStatus.MIGRATING, SeriesStatus.NOT_OPEN)));
        for (long ts = 30; ts < 40; ts++) {
            write("x", ts);
        }
        dispatcher.holdSpillDrain(false);

        Await.untilTrue("x entregue", AWAIT, () -> cluster.delivered("x", "gx").size() == 40);
        assertInOrder(cluster.delivered("x", "gx"), 0, 39);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /**
     * K1 (i): várias séries pausadas no dono novo com a memória dele cheia. O spill libera os prefixos pausados em
     * vez de passar da capacidade, e drena até zero em ordem; a ocupação é conferida durante a drenagem. A tolerância
     * {@code max(capacidade, ocupação inicial)} cobre só o redirecionamento: {@code rerouteLocked} leva o backlog da
     * série para a frente do buffer do dono novo sem olhar a capacidade (comportamento da 8.15). Depois disso, a
     * ocupação nunca sobe pelo spill: o reabastecimento não põe amostra acima da capacidade.
     */
    @Test
    void seriesPausadasComAMemoriaDoDonoNovoCheiaDrenamSemPassarDaCapacidade() throws Exception {
        drainPausedSeriesIntoFullMemory(false);
    }

    /** K1 (ii): o mesmo, com uma das séries redirecionada de novo (B → C) no meio da drenagem. */
    @Test
    void seriesPausadasComRedirecionamentoNoMeioDaDrenagemSeguemEmOrdem() throws Exception {
        drainPausedSeriesIntoFullMemory(true);
    }

    private void drainPausedSeriesIntoFullMemory(boolean redirectMidway) throws Exception {
        newDispatcher(10, 5);
        dispatcher.holdSpillDrain(true);
        cluster.down.add(A);
        List<String> keys = List.of("x1", "x2", "x3", "x4", "x5");
        for (String key : keys) {
            open(key, "g-" + key, A);
        }
        for (long ts = 0; ts < 20; ts++) {
            for (String key : keys) {
                write(key, ts);
            }
        }
        awaitSpilledOnDisk(A, 100);
        for (String key : keys) {
            cluster.owner.put(key, B);
        }
        cluster.down.remove(A);
        Await.untilTrue("séries pausadas em B", AWAIT, () -> metrics(A).spillPausedSeries() == keys.size());
        long initial = metrics(B).bufferSamples();
        dispatcher.resetQueueHighWater(B);
        AtomicLong sampledMax = new AtomicLong();
        AtomicLong sampledMaxC = new AtomicLong();
        AtomicInteger stop = new AtomicInteger();
        Thread sampler = Thread.ofPlatform().start(() -> {
            while (stop.get() == 0) {
                NodeBufferMetrics b = metrics(B);
                NodeBufferMetrics c = metrics(C);
                sampledMax.accumulateAndGet(b.bufferSamples(), Math::max);
                if (c != null) {
                    sampledMaxC.accumulateAndGet(c.bufferSamples(), Math::max);
                }
                Thread.onSpinWait();
            }
        });
        try {
            dispatcher.holdSpillDrain(false);
            if (redirectMidway) {
                Await.untilTrue("drenagem em curso", AWAIT, () -> cluster.delivered("x3", "g-x3").size() >= 3);
                cluster.owner.put("x3", C);
            }
            for (String key : keys) {
                Await.untilTrue(key + " entregue", AWAIT, () -> cluster.delivered(key, "g-" + key).size() == 20);
            }
        } finally {
            stop.set(1);
            sampler.join();
        }
        for (String key : keys) {
            assertInOrder(cluster.delivered(key, "g-" + key), 0, 19);
        }
        long limit = Math.max(10L, initial);
        assertTrue(dispatcher.queueHighWater(B) <= limit, "memória de B passou da capacidade: "
                + dispatcher.queueHighWater(B) + " > " + limit);
        assertTrue(sampledMax.get() <= limit, "ocupação amostrada de B: " + sampledMax.get());
        if (redirectMidway) {
            assertTrue(dispatcher.queueHighWater(C) <= 10L, "memória de C: " + dispatcher.queueHighWater(C));
            assertTrue(sampledMaxC.get() <= 10L);
        }
        assertTrue(dispatcher.spillPausesReleased() >= 1, "a memória cheia liberou os prefixos pausados");
        assertEquals(0L, dispatcher.nodeSpill(A).liveSamples());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /**
     * K1 (iii) e §12.1: a liberação do spill da geração destacada não desfaz a pausa de spill da geração nova da
     * mesma série no mesmo dono.
     */
    @Test
    void liberacaoDoSpillDaGeracaoDestacadaNaoDesfazAPausaDeSpillDaGeracaoNova() throws Exception {
        newDispatcher(10, 5);
        dispatcher.holdSpillDrain(true);
        cluster.down.add(A);
        cluster.down.add(C);
        open("s0", "g1", A);
        for (long ts = 0; ts < 30; ts++) {
            write("s0", ts);
        }
        awaitSpilledOnDisk(A, 30);
        cluster.owner.put("s0", B);
        cluster.down.remove(A);
        Await.untilTrue("g1 pausada em B", AWAIT, () -> metrics(A).spillPausedSeries() == 1L);

        // g2 em C: algumas amostras em memória, a memória de C cheia de f, e o resto de g2 no spill de C.
        open("s0", "g2", C);
        for (long ts = 100; ts < 103; ts++) {
            write("s0", ts);
        }
        cluster.owner.put("f", C);
        open("f", "gf", C);
        for (long ts = 0; ts < 30; ts++) {
            write("f", ts);
        }
        for (long ts = 103; ts < 110; ts++) {
            write("s0", ts);
        }
        awaitSpilledOnDisk(C, 40);
        // C volta com f em MIGRATING (não drena) e g2 passa a ser de B: fica pausada em B pelo spill de C.
        cluster.forced.put(C + "/f", SeriesStatus.MIGRATING);
        cluster.down.remove(C);
        Await.untilTrue("g2 pausada em B", AWAIT, () -> metrics(C).spillPausedSeries() == 1L);

        dispatcher.holdSpillDrain(C, true);
        dispatcher.holdSpillDrain(false);
        Await.untilTrue("spill de g1 descartado", AWAIT, () -> dispatcher.nodeSpill(A).liveSamples() == 0L);
        sleepQuietly(300);
        assertEquals(0, cluster.receipts(B, "s0"), "a liberação de g1 desfez a pausa de spill de g2 em B");

        dispatcher.holdSpillDrain(C, false);
        Await.untilTrue("g2 entregue", AWAIT, () -> cluster.delivered("s0", "g2").size() == 10);
        assertInOrder(cluster.delivered("s0", "g2"), 100, 109);
        cluster.forced.remove(C + "/f");
        Await.untilTrue("f entregue", AWAIT, () -> cluster.delivered("f", "gf").size() == 30);
        assertInOrder(cluster.delivered("f", "gf"), 0, 29);
        assertEquals(30L, dispatcher.samplesFailed());
    }

    /** Uma rota nova com a mesma série e geração de uma rota destacada não herda as amostras dela no spill. */
    @Test
    void rotaNovaComAMesmaSerieEGeracaoNaoHerdaOSpillDaRotaDestacada() {
        newDispatcher(10, 5);
        cluster.down.add(A);
        open("f", "gf", A);
        for (long ts = 0; ts < 15; ts++) {
            write("f", ts);
        }
        open("s0", "g1", A);
        for (long ts = 0; ts < 10; ts++) {
            write("s0", ts);
        }
        awaitSpilledOnDisk(A, 25);
        open("s0", "g2", B);
        open("s0", "g1", A);
        for (long ts = 100; ts < 105; ts++) {
            write("s0", ts);
        }
        assertEquals(5L, dispatcher.spilledPending("s0"));

        cluster.down.remove(A);
        Await.untilTrue("entregues", AWAIT, () -> cluster.delivered("s0", "g1").size() >= 5
                && cluster.delivered("f", "gf").size() == 15 && dispatcher.nodeSpill(A).liveSamples() == 0L);
        assertInOrder(cluster.delivered("s0", "g1"), 100, 104);
        assertEquals(10L, dispatcher.samplesFailed(), "só a rota destacada de g1 conta falha, uma vez");
    }

    /**
     * 3(a): com a thread do spill presa além da espera do {@code close()}, o reabastecimento que ela retoma depois
     * do descarte final não põe nada na memória; o que sobrou é contado no spill.
     */
    @Test
    void closeComAThreadDoSpillPresaNaoReabasteceDepoisDoDescarte() throws Exception {
        RecordingDisk probe = new RecordingDisk();
        newDispatcher(10, 5, 64 * MIB, probe, key -> true);
        cluster.down.add(A);
        open("s1", "g1", A);
        for (long ts = 0; ts < 50; ts++) {
            write("s1", ts);
        }
        awaitSpilledOnDisk(A, 50);
        NodeSpill spill = dispatcher.nodeSpill(A);
        CountDownLatch release = new CountDownLatch(1);
        probe.gate = release;
        dispatcher.spillStopTimeoutForTest(100L);
        cluster.down.remove(A);
        assertTrue(probe.gateEntered.await(AWAIT.toMillis(), TimeUnit.MILLISECONDS), "thread do spill presa");

        dispatcher.close(Duration.ofMillis(300));
        long failedAtClose = dispatcher.samplesFailed();
        long delivered = cluster.deliveredCount();
        release.countDown();
        spill.thread().join(AWAIT.toMillis());

        assertFalse(spill.thread().isAlive());
        assertEquals(0L, metrics(A).bufferSamples(), "reabasteceu a memória depois do descarte final");
        assertEquals(failedAtClose, dispatcher.samplesFailed());
        assertEquals(50L, delivered + failedAtClose);
        assertEquals(0L, dispatcher.spillOrderViolations());
        dispatcher = null;
    }

    /**
     * Fechamento com x numa faixa presa em B, fora do ar: um lote na cabeça, o resto em disco e uma cauda menor que um
     * lote em memória. O {@code close} não espera a cauda se completar, e cada amostra não entregue é contada.
     */
    @Test
    @Timeout(60)
    void fechamentoContaAsAmostrasDaCaudaDeUmaFaixa() throws Exception {
        newDispatcher(10, 5);
        cluster.down.add(A);
        cluster.down.add(B);
        open("x", "gx", A);
        long total = 0L;
        while (total < 60L) {
            write("x", total++);
        }
        awaitSpilledOnDisk(A, 60);
        cluster.owner.put("x", B);
        cluster.down.remove(A);
        NodeSpill spill = dispatcher.nodeSpill(A);
        Await.untilTrue("x na faixa de B", AWAIT, () -> spill.laneCount() == 1 && metrics(B).bufferSamples() >= 10L);
        // Admitidas uma a uma: com o lote de 5, uma cauda parcial aparece em até duas.
        while (total < 65L && settledInMemory(spill) == 0L) {
            write("x", total++);
        }
        assertTrue(settledInMemory(spill) > 0L, "amostras na cauda");
        assertTrue(spill.liveSamples() > spill.samplesInMemory(), "e mais à frente delas");
        long expected = total;

        long violations = dispatcher.spillOrderViolations();
        dispatcher.close(Duration.ofSeconds(1));
        assertEquals(expected, cluster.deliveredCount() + dispatcher.samplesFailed(), "cada amostra tem desfecho");
        assertEquals(0, cluster.deliveredCount());
        assertEquals(0L, violations);
    }

    /**
     * Disco cheio de verdade: o spill num sistema de arquivos menor que o teto dele, até a gravação falhar. O que
     * estava em disco é dado como perdido, com um SEVERE, e contado; o que estava em memória é entregue. Precisa de um
     * {@code tmpfs} pequeno em {@code /dev/shm}, como o de um contêiner; sem ele, não roda.
     */
    @Test
    @Timeout(120)
    void discoCheioContaAPerdaEEntregaOQueEstavaEmMemoria() throws Exception {
        Path shm = Path.of("/dev/shm");
        assumeTrue(Files.isDirectory(shm) && Files.isWritable(shm), "sem /dev/shm");
        long usable = Files.getFileStore(shm).getUsableSpace();
        assumeTrue(usable <= 128 * MIB, "/dev/shm grande demais para encher: " + usable);
        Path root = Files.createTempDirectory(shm, "ngrrd-spill-");
        CapturedLog log = CapturedLog.on(WriteDispatcher.class);
        try {
            smallDiskRoot = root;
            newDispatcher(20, 5, 1L << 30, new RecordingDisk(), key -> true);
            cluster.down.add(A);
            // A chave vai uma vez em cada bloco de 5 amostras: 20 KiB por bloco enchem o disco com poucas amostras.
            String key = "k".repeat(20 << 10);
            open(key, "g1", A);
            long blocks = usable / key.length() + 100L;
            AtomicLong written = new AtomicLong();
            Thread writer = Thread.ofPlatform().start(() -> {
                for (long ts = 0; ts < 5L * blocks && log.count("NGRRD_CLIENT_SPILL_LOST") == 0L; ts++) {
                    write(key, ts);
                    written.incrementAndGet();
                }
            });
            Await.untilTrue("SEVERE da perda", Duration.ofSeconds(60),
                    () -> log.count("NGRRD_CLIENT_SPILL_LOST") >= 1L);
            assertTrue(dispatcher.nodeSpill(A).isFailed(), "o disco deixa de ser usado");
            long lost = dispatcher.samplesFailed();
            assertTrue(lost > 5L * (blocks - 100L) / 2L, "perdidas as que enchiam o disco: " + lost);

            cluster.down.remove(A);
            writer.join(AWAIT.toMillis());
            assertFalse(writer.isAlive(), "a escrita volta a andar");
            Await.untilTrue("desfecho de todas", AWAIT,
                    () -> cluster.deliveredCount() + dispatcher.samplesFailed() == written.get());
            assertEquals(lost, dispatcher.samplesFailed(), "só o que estava em disco se perde");
            List<Long> delivered = cluster.delivered(key, "g1");
            assertEquals(delivered.stream().sorted().distinct().toList(), delivered, "em ordem e sem repetição");
            assertEquals(1L, log.count("NGRRD_CLIENT_SPILL_LOST"));
        } finally {
            log.close();
            dispatcher.close(Duration.ofSeconds(2));
            NodeSpill.deleteRecursively(root);
        }
    }

    /** 3(b): um erro inesperado na thread do spill passa por fail(): disco perdido e contado, um SEVERE só. */
    @Test
    void erroInesperadoNaThreadDoSpillContaOPerdidoEBloqueia() throws Exception {
        RecordingDisk probe = new RecordingDisk();
        probe.failAtCall = 3L;
        newDispatcher(10, 5, 64 * MIB, probe, key -> true);
        CapturedLog log = CapturedLog.on(NodeSpill.class);
        CapturedLog dispatcherLog = CapturedLog.on(WriteDispatcher.class);
        try {
            cluster.down.add(A);
            open("s1", "g1", A);
            Thread writer = Thread.ofPlatform().start(() -> {
                for (long ts = 0; ts < 50; ts++) {
                    write("s1", ts);
                }
            });
            Await.untilTrue("spill com falha", AWAIT,
                    () -> dispatcher.nodeSpill(A) != null && dispatcher.nodeSpill(A).isFailed());
            cluster.down.remove(A);
            writer.join(AWAIT.toMillis());
            assertFalse(writer.isAlive());
            Await.untilTrue("tudo com desfecho", AWAIT,
                    () -> cluster.deliveredCount() + dispatcher.samplesFailed() == 50);
            List<Long> delivered = cluster.delivered("s1", "g1");
            for (int i = 1; i < delivered.size(); i++) {
                assertTrue(delivered.get(i) > delivered.get(i - 1), "fora de ordem ou duplicada: " + delivered);
            }
            assertTrue(dispatcher.samplesFailed() > 0);
            Await.untilTrue("SEVERE da perda", AWAIT, () -> dispatcherLog.count("NGRRD_CLIENT_SPILL_LOST") >= 1L);
            assertEquals(1L, log.count("NGRRD_CLIENT_SPILL_FAILURE"));
            assertEquals(1L, dispatcherLog.count("NGRRD_CLIENT_SPILL_LOST"));
            assertEquals(0L, dispatcher.nodeSpill(A).threadViolations());
        } finally {
            log.close();
            dispatcherLog.close();
        }
    }

    /**
     * K4: s1..s10 em memória (marca M1) e s11..s20 no disco que falha na leitura (marca M2). A falha vai só para as
     * sequências perdidas: M1 conclui sem falha e M2 com elas.
     */
    @Test
    void perdaNaLeituraDoDiscoFalhaSoAsSequenciasPerdidasNasMarcas() throws Exception {
        newDispatcher(10, 5, 64 * MIB, new RecordingDisk(), key -> true,
                NgrrdClusterConfig.WriteFailureReporting.MARKS);
        CapturedLog log = CapturedLog.on(WriteDispatcher.class);
        try {
            cluster.down.add(A);
            open("s1", "g1", A);
            for (long ts = 1; ts <= 10; ts++) {
                write("s1", ts);
            }
            WriteMark m1 = dispatcher.mark();
            for (long ts = 11; ts <= 20; ts++) {
                write("s1", ts);
            }
            WriteMark m2 = dispatcher.mark();
            awaitSpilledOnDisk(A, 20);
            corruptSpillLog();

            cluster.down.remove(A);
            WriteMarkResult first = m1.completion().get(AWAIT.toSeconds(), TimeUnit.SECONDS);
            WriteMarkResult second = m2.completion().get(AWAIT.toSeconds(), TimeUnit.SECONDS);

            assertEquals(0L, first.samplesFailed(), "M1 não cobre amostras do disco");
            assertTrue(second.samplesFailed() > 0L);
            assertEquals(dispatcher.samplesFailed(), second.samplesFailed());
            assertEquals(List.of("s1"), second.failedSeriesSample());
            assertEquals(20L, cluster.deliveredCount() + second.samplesFailed());
            assertInOrder(cluster.delivered("s1", "g1"), 1, cluster.delivered("s1", "g1").size());
            // A marca pode concluir pela resposta do lote em memória, em outra thread, antes do SEVERE da perda.
            Await.untilTrue("SEVERE da perda", AWAIT, () -> log.count("NGRRD_CLIENT_SPILL_LOST") >= 1L);
            assertEquals(1L, log.count("NGRRD_CLIENT_SPILL_LOST"));
        } finally {
            log.close();
        }
    }

    /** Corrompe o início do pedaço em disco do spill: a próxima leitura falha. */
    private void corruptSpillLog() throws IOException {
        try (Stream<Path> files = Files.walk(spillRoot())) {
            List<Path> chunks = files.filter(Files::isRegularFile).toList();
            assertEquals(1, chunks.size(), "um pedaço: " + chunks);
            try (FileChannel channel = FileChannel.open(chunks.get(0), StandardOpenOption.WRITE)) {
                channel.write(ByteBuffer.wrap(new byte[] {0, 0, 0, 0}), 0L);
            }
        }
    }

    /**
     * Regressão do K4 (MARKS): um lote em memória atravessa a faixa perdida no disco. s1..s6 seguram em voo, s7..s16
     * ficam na memória e s17..s28 no spill, cujo disco é corrompido. Com o segundo lote (s7..s12) em voo, a memória
     * cai abaixo da metade, o reabastecimento perde s17..s28 e o nó volta a MEMORY; s29 e s30 entram atrás de
     * s13..s16, e o terceiro lote (s13..s16, s29, s30) pula a faixa perdida. As marcas concluem com as faixas exatas.
     */
    @Test
    void loteQueAtravessaAFaixaPerdidaConcluiAMarcaSeguinte() throws Exception {
        crossLostRange(false);
    }

    /** Variante: o lote que atravessa a faixa perdida volta com ERROR; a falha vai só para as sequências dele. */
    @Test
    void loteComErroQueAtravessaAFaixaPerdidaFalhaSoAsSequenciasDele() throws Exception {
        crossLostRange(true);
    }

    private void crossLostRange(boolean thirdBatchFails) throws Exception {
        // Sem tick (batchMaxDelay de 30 s): os lotes saem só cheios (6), e a composição de cada um é determinística.
        newDispatcher(10, 6, 64 * MIB, new RecordingDisk(), key -> true,
                NgrrdClusterConfig.WriteFailureReporting.MARKS, Duration.ofSeconds(30));
        CountDownLatch first = cluster.hold(A, 1);
        CountDownLatch second = cluster.hold(A, 2);
        if (thirdBatchFails) {
            cluster.scriptedAtCall.put(A + "#3/s1", SeriesStatus.ERROR);
        }
        open("s1", "g1", A);
        for (long ts = 1; ts <= 6; ts++) {
            write("s1", ts);
        }
        cluster.awaitHeld(A, 1);
        for (long ts = 7; ts <= 16; ts++) {
            write("s1", ts);
        }
        WriteMark m1 = dispatcher.mark();
        for (long ts = 17; ts <= 28; ts++) {
            write("s1", ts);
        }
        WriteMark m2 = dispatcher.mark();
        Await.untilTrue("s17..s28 gravadas no disco", AWAIT, () -> {
            NodeSpill spill = dispatcher.nodeSpill(A);
            return spill != null && spill.liveSamples() == 12 && spill.samplesInMemory() == 0
                    && spill.blocksWritten() == 2;
        });
        assertEquals(10L, metrics(A).bufferSamples());
        corruptSpillLog();

        first.countDown();
        cluster.awaitHeld(A, 2);
        Await.untilTrue("disco perdido e nó de volta a MEMORY", AWAIT,
                () -> dispatcher.nodeSpill(A).isFailed() && !metrics(A).spillActive());
        assertEquals(12L, dispatcher.samplesFailed(), "s17..s28 perdidas");
        write("s1", 29);
        write("s1", 30);
        WriteMark m3 = dispatcher.mark();
        second.countDown();

        WriteMarkResult r1 = m1.completion().get(AWAIT.toSeconds(), TimeUnit.SECONDS);
        WriteMarkResult r2 = m2.completion().get(AWAIT.toSeconds(), TimeUnit.SECONDS);
        WriteMarkResult r3 = m3.completion().get(AWAIT.toSeconds(), TimeUnit.SECONDS);
        if (thirdBatchFails) {
            assertEquals(4L, r1.samplesFailed(), "s13..s16 do lote com erro");
            assertEquals(12L, r2.samplesFailed(), "só s17..s28");
            assertEquals(2L, r3.samplesFailed(), "s29 e s30 do lote com erro");
            assertEquals(18L, dispatcher.samplesFailed());
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L), cluster.delivered("s1", "g1"));
        } else {
            assertEquals(0L, r1.samplesFailed());
            assertEquals(12L, r2.samplesFailed(), "só s17..s28");
            assertEquals(0L, r3.samplesFailed());
            List<Long> expected = new ArrayList<>();
            for (long ts = 1; ts <= 16; ts++) {
                expected.add(ts);
            }
            expected.add(29L);
            expected.add(30L);
            assertEquals(expected, cluster.delivered("s1", "g1"));
        }
        Await.untilTrue("rota ociosa", AWAIT, () -> !dispatcher.hasPendingWrites("s1"));
    }

    /**
     * Depois de uma falha de I/O, o spill fica desligado até o restart: a métrica {@code spillFailed} fica em 1, e
     * uma nova saturação da memória bloqueia como BLOCK, sem pôr nada no spill.
     */
    @Test
    void depoisDaFalhaDeIoNovaSaturacaoBloqueiaSemSpill() throws Exception {
        RecordingDisk probe = new RecordingDisk();
        probe.failAtCall = 3L;
        newDispatcher(10, 5, 64 * MIB, probe, key -> true);
        cluster.down.add(A);
        open("s1", "g1", A);
        Thread writer = Thread.ofPlatform().start(() -> {
            for (long ts = 0; ts < 50; ts++) {
                write("s1", ts);
            }
        });
        Await.untilTrue("spill com falha", AWAIT,
                () -> dispatcher.nodeSpill(A) != null && dispatcher.nodeSpill(A).isFailed());
        cluster.down.remove(A);
        writer.join(AWAIT.toMillis());
        Await.untilTrue("primeira rodada com desfecho", AWAIT,
                () -> cluster.deliveredCount() + dispatcher.samplesFailed() == 50);
        Await.untilTrue("nó em MEMORY", AWAIT, () -> !metrics(A).spillActive());
        assertTrue(metrics(A).spillFailed());
        long failedBefore = dispatcher.samplesFailed();
        long blocksBefore = dispatcher.nodeSpill(A).blocksWritten();

        // Nova saturação: A cai de novo, a memória enche e o escritor bloqueia, sem spill.
        cluster.down.add(A);
        AtomicLong written = new AtomicLong();
        Thread second = Thread.ofPlatform().start(() -> {
            for (long ts = 100; ts < 130; ts++) {
                write("s1", ts);
                written.incrementAndGet();
            }
        });
        Await.untilTrue("memória cheia", AWAIT, () -> metrics(A).bufferSamples() >= 10);
        // Como no BLOCK da 8.15, uma admissão ainda entra enquanto um lote está em voo (e volta ao buffer na
        // falha); a escrita para quando a memória fica cheia mesmo com o lote fora.
        long[] last = {-1L};
        Await.untilTrue("escritor bloqueado", AWAIT, () -> {
            long now = written.get();
            boolean stable = now == last[0];
            last[0] = now;
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return stable && now == written.get();
        });
        assertTrue(written.get() < 30, "BLOCK: o escritor não terminou com o nó fora");
        assertTrue(second.isAlive());
        assertEquals(0L, dispatcher.nodeSpill(A).liveSamples(), "nada entra no spill depois da falha");
        assertFalse(metrics(A).spillActive());
        assertTrue(metrics(A).spillFailed());

        cluster.down.remove(A);
        second.join(AWAIT.toMillis());
        assertFalse(second.isAlive());
        Await.untilTrue("segunda rodada entregue", AWAIT, () -> cluster.delivered("s1", "g1").stream()
                .filter(ts -> ts >= 100).count() == 30);
        assertEquals(failedBefore, dispatcher.samplesFailed());
        assertEquals(blocksBefore, dispatcher.nodeSpill(A).blocksWritten());
        List<Long> delivered = cluster.delivered("s1", "g1");
        for (int i = 1; i < delivered.size(); i++) {
            assertTrue(delivered.get(i) > delivered.get(i - 1), "fora de ordem ou duplicada: " + delivered);
        }
    }

    /**
     * s1..s6 confirmadas (lote 1 segurado e solto), s7..s12 em voo segurados (lote 2), s13..s16 em memória e
     * s17..s28 perdidas na leitura do disco corrompido. Devolve o latch que solta o lote 2.
     */
    private CountDownLatch prepareLostRangeWithPendingPrefix(NgrrdClusterConfig.WriteFailureReporting reporting,
            Runnable beforeSpill) throws Exception {
        newDispatcher(10, 6, 64 * MIB, new RecordingDisk(), key -> true, reporting, Duration.ofSeconds(30));
        CountDownLatch first = cluster.hold(A, 1);
        CountDownLatch second = cluster.hold(A, 2);
        open("s1", "g1", A);
        for (long ts = 1; ts <= 6; ts++) {
            write("s1", ts);
        }
        cluster.awaitHeld(A, 1);
        for (long ts = 7; ts <= 16; ts++) {
            write("s1", ts);
        }
        beforeSpill.run();
        for (long ts = 17; ts <= 28; ts++) {
            write("s1", ts);
        }
        Await.untilTrue("s17..s28 gravadas no disco", AWAIT, () -> {
            NodeSpill spill = dispatcher.nodeSpill(A);
            return spill != null && spill.liveSamples() == 12 && spill.samplesInMemory() == 0
                    && spill.blocksWritten() == 2;
        });
        corruptSpillLog();
        first.countDown();
        cluster.awaitHeld(A, 2);
        Await.untilTrue("disco perdido", AWAIT,
                () -> dispatcher.nodeSpill(A).isFailed() && dispatcher.samplesFailed() == 12L);
        return second;
    }

    /** F3: a troca de geração conta só as pendentes sem desfecho; a faixa perdida já foi contada em lost(). */
    @Test
    void trocaDeGeracaoDepoisDaPerdaNaoContaAsPerdidasDuasVezes() throws Exception {
        CountDownLatch second = prepareLostRangeWithPendingPrefix(NgrrdClusterConfig.WriteFailureReporting.MARKS,
                () -> { });
        WriteMark mark = dispatcher.mark();
        // Sem desfecho bom: s7..s28 = 22 amostras (12 perdidas já contadas e 10 contadas pela troca).
        open("s1", "g2", A);
        second.countDown();
        WriteMarkResult result = mark.completion().get(AWAIT.toSeconds(), TimeUnit.SECONDS);
        assertEquals(22L, dispatcher.samplesFailed(), "samplesFailed conta a faixa perdida duas vezes");
        assertEquals(22L, result.samplesFailed(), "a marca conta a faixa perdida duas vezes");
        assertEquals(Map.of(SeriesStatus.ERROR, 12L, SeriesStatus.SERIES_DELETED, 10L), result.failuresByStatus());
    }

    /**
     * F2 (BARRIER): a perda do spill registra a sequência 17 como primeira falha; um ERROR posterior em s7..s12 baixa
     * a primeira falha para 7, e a barreira na fronteira 16 lança.
     */
    @Test
    void barreiraAnteriorAFaixaPerdidaLancaComAFalhaDoLoteEmMemoria() throws Exception {
        AtomicBoolean passed = new AtomicBoolean();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread[] barrier = new Thread[1];
        CountDownLatch second = prepareLostRangeWithPendingPrefix(NgrrdClusterConfig.WriteFailureReporting.BARRIER,
                () -> {
                    cluster.scriptedAtCall.put(A + "#2/s1", SeriesStatus.ERROR);
                    barrier[0] = Thread.ofPlatform().start(() -> {
                        try {
                            dispatcher.flushSeriesSync("s1", A, Duration.ofSeconds(30));
                            passed.set(true);
                        } catch (Throwable e) {
                            thrown.set(e);
                        }
                    });
                    Await.untilTrue("barreira em s16 esperando", AWAIT,
                            () -> barrier[0].getState() == Thread.State.TIMED_WAITING
                                    || barrier[0].getState() == Thread.State.WAITING);
                });
        second.countDown();
        barrier[0].join(AWAIT.toMillis());
        assertFalse(barrier[0].isAlive());
        assertFalse(passed.get(), "barreira em s16 passou com s7..s12 em ERROR");
        assertTrue(thrown.get() instanceof NgrrdClusterException, "esperava falha de escrita: " + thrown.get());
    }

    /**
     * F4: um erro inesperado ao ler um bloco do disco não faz o bloco sumir: ele e o resto do disco são contados como
     * perdidos, e o que estava em memória segue para o reabastecimento.
     */
    @Test
    @Timeout(90)
    void erroInesperadoNaLeituraNaoSomeComOBloco() throws Exception {
        RecordingDisk probe = new RecordingDisk();
        newDispatcher(10, 5, 64 * MIB, probe, key -> true);
        cluster.down.add(A);
        open("s1", "g1", A);
        for (long ts = 0; ts < 50; ts++) {
            write("s1", ts);
        }
        awaitSpilledOnDisk(A, 50);
        probe.failAtCall = probe.calls.get() + 1;
        cluster.down.remove(A);
        Await.untilTrue("spill com falha", AWAIT, () -> dispatcher.nodeSpill(A).isFailed());
        Await.untilTrue("todas com desfecho e o spill vazio", AWAIT,
                () -> cluster.deliveredCount() + dispatcher.samplesFailed() == 50
                        && dispatcher.nodeSpill(A).liveSamples() == 0L && !dispatcher.hasPendingWrites("s1"));
        List<Long> delivered = cluster.delivered("s1", "g1");
        for (int i = 1; i < delivered.size(); i++) {
            assertTrue(delivered.get(i) > delivered.get(i - 1), "fora de ordem ou duplicada: " + delivered);
        }
    }

    /**
     * Thread do spill presa além da espera do close(): depois do descarte final, ela falha a leitura e reporta a
     * perda; as amostras já contadas no descarte não são contadas de novo.
     */
    @Test
    void perdaReportadaDepoisDoDescarteDoCloseNaoContaDuasVezes() throws Exception {
        RecordingDisk probe = new RecordingDisk();
        newDispatcher(10, 5, 64 * MIB, probe, key -> true);
        cluster.down.add(A);
        open("s1", "g1", A);
        for (long ts = 0; ts < 50; ts++) {
            write("s1", ts);
        }
        awaitSpilledOnDisk(A, 50);
        NodeSpill spill = dispatcher.nodeSpill(A);
        CountDownLatch release = new CountDownLatch(1);
        // A próxima leitura para no gate e, ao seguir, falha: fail() reporta o disco perdido.
        probe.gate = release;
        probe.failAtCall = probe.calls.get() + 1;
        dispatcher.spillStopTimeoutForTest(100L);
        cluster.down.remove(A);
        assertTrue(probe.gateEntered.await(AWAIT.toMillis(), TimeUnit.MILLISECONDS), "thread do spill presa");

        dispatcher.close(Duration.ofMillis(300));
        long failedAtClose = dispatcher.samplesFailed();
        long delivered = cluster.deliveredCount();
        release.countDown();
        spill.thread().join(AWAIT.toMillis());

        assertFalse(spill.thread().isAlive());
        assertTrue(spill.isFailed());
        assertEquals(failedAtClose, dispatcher.samplesFailed(), "perda contada de novo depois do descarte");
        assertEquals(50L, delivered + failedAtClose);
        dispatcher = null;
    }

    /**
     * F1: com o spill cheio, x vai para B pela varredura e y, presa em MIGRATING, segura a memória de A. Quando y volta a drenar, a memória de A esvazia, o spill reabastece até zero e o
     * escritor, bloqueado pelo spill cheio, termina.
     */
    @Test
    void spillCheioNaoPrendeOReabastecimentoQuandoONoVolta() throws Exception {
        newDispatcher(10, 2, 32 * 1024L, new RecordingDisk(), key -> true);
        cluster.down.add(A);
        open("x", "gx", A);
        open("y", "gy", A);
        write("x", 0);
        for (long ts = 0; ts < 9; ts++) {
            write("y", ts);
        }
        AtomicLong written = new AtomicLong();
        Thread writer = Thread.ofPlatform().start(() -> {
            long y = 9;
            for (long x = 1; x < 300; x++) {
                write("x", x);
                for (int i = 0; i < 9; i++) {
                    write("y", y++);
                }
                written.incrementAndGet();
            }
        });
        Await.untilTrue("spill cheio", AWAIT, () -> metrics(A) != null && metrics(A).spillFullEpisodes() >= 1);
        cluster.owner.put("x", B);
        cluster.forced.put(A + "/y", SeriesStatus.MIGRATING);
        cluster.down.remove(A);
        Await.untilTrue("x entregue em B com o spill de A cheio", AWAIT, () -> !cluster.delivered("x", "gx").isEmpty());
        sleepQuietly(1_000);
        cluster.forced.remove(A + "/y");

        writer.join(60_000L);
        assertFalse(writer.isAlive(), "escritor preso: o spill de A não drenou com A de volta");
        Await.untilTrue("spill de A vazio", AWAIT, () -> dispatcher.nodeSpill(A).liveSamples() == 0L);
        Await.untilTrue("tudo entregue", AWAIT, () -> cluster.delivered("x", "gx").size() == 300
                && cluster.delivered("y", "gy").size() == 2_700);
        assertInOrder(cluster.delivered("x", "gx"), 0, 299);
        assertInOrder(cluster.delivered("y", "gy"), 0, 2_699);
    }

    /** F1: a varredura começa com espaço e termina com admissões contínuas de x e y durante ela. */
    @Test
    void rotacaoTerminaComAdmissoesContinuasDuranteEla() throws Exception {
        newDispatcher(10, 2, 8L << 20, new RecordingDisk(), key -> true);
        cluster.down.add(A);
        open("x", "gx", A);
        open("y", "gy", A);
        write("x", 0);
        for (long ts = 0; ts < 9; ts++) {
            write("y", ts);
        }
        AtomicLong round = new AtomicLong(1);
        AtomicLong yNext = new AtomicLong(9);
        // Antes da varredura: x e y no disco de A (~5 mil blocos de 2 amostras).
        for (; round.get() < 2_000; round.incrementAndGet()) {
            write("x", round.get());
            for (int i = 0; i < 4; i++) {
                write("y", yNext.getAndIncrement());
            }
        }
        Await.untilTrue("spill gravado", AWAIT, () -> dispatcher.nodeSpill(A).samplesInMemory() == 0
                && dispatcher.nodeSpill(A).liveBytes() > 0);
        cluster.owner.put("x", B);
        cluster.forced.put(A + "/y", SeriesStatus.MIGRATING);
        AtomicInteger stop = new AtomicInteger();
        // Escritor com taxa limitada (~5 mil amostras/s), como uma carga real, durante toda a varredura.
        Thread writer = Thread.ofPlatform().start(() -> {
            while (stop.get() == 0 && round.get() < 40_000) {
                write("x", round.get());
                for (int i = 0; i < 4; i++) {
                    write("y", yNext.getAndIncrement());
                }
                round.incrementAndGet();
                try {
                    Thread.sleep(1L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        });
        cluster.down.remove(A);
        Await.untilTrue("varredura em curso", Duration.ofSeconds(60), () -> dispatcher.nodeSpill(A).isSweeping()
                || metrics(A).spillSweeps() >= 1);
        long roundAtStart = round.get();
        Await.untilTrue("varredura concluída com admissões contínuas", Duration.ofSeconds(60),
                () -> metrics(A).spillSweeps() >= 1);
        assertTrue(round.get() > roundAtStart, "houve admissões durante a varredura");
        stop.set(1);
        // y volta a drenar antes de esperar o escritor: com o spill cheio, ele pode estar bloqueado.
        cluster.forced.remove(A + "/y");
        writer.join(AWAIT.toMillis());
        assertFalse(writer.isAlive());
        long xTotal = round.get();
        long yTotal = yNext.get();
        Await.untilTrue("tudo entregue", Duration.ofSeconds(60), () -> cluster.delivered("x", "gx").size() == xTotal
                && cluster.delivered("y", "gy").size() == yTotal);
        assertInOrder(cluster.delivered("x", "gx"), 0, xTotal - 1);
        assertInOrder(cluster.delivered("y", "gy"), 0, yTotal - 1);
        Await.untilTrue("spill de A vazio", AWAIT, () -> dispatcher.nodeSpill(A).liveSamples() == 0L);
        assertEquals(0L, dispatcher.spillCeilingViolations());
    }

    /**
     * F1, WAIT: B (dono novo de x) fica fora do ar com a memória cheia durante a varredura. As amostras de x que não
     * cabem em B vão para a faixa dele em vez de prender a varredura, que termina; com x fora da principal, não há
     * outra, nem depois da pausa entre duas. Quando B volta, x volta ao fluxo normal e chega toda, em ordem.
     */
    @Test
    void destinoForaDoArDuranteARotacaoNaoAPrendeEASerieVoltaQuandoEleLibera() throws Exception {
        LeapingClock clock = new LeapingClock();
        newDispatcher(10, 2, 64 * MIB, 1L << 30, new RecordingDisk(), key -> true,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, Duration.ofMillis(10), clock);
        cluster.down.add(A);
        cluster.down.add(B);
        open("x", "gx", A);
        open("y", "gy", A);
        write("x", 0);
        for (long ts = 0; ts < 9; ts++) {
            write("y", ts);
        }
        for (long ts = 1; ts < 40; ts++) {
            write("x", ts);
            write("y", ts + 8);
        }
        awaitSpilledOnDisk(A, 88);
        cluster.owner.put("x", B);
        cluster.forced.put(A + "/y", SeriesStatus.MIGRATING);
        cluster.down.remove(A);

        Await.untilTrue("varredura concluída com B parado", AWAIT, () -> metrics(A).spillSweeps() >= 1);
        Await.untilTrue("B cheio", AWAIT, () -> metrics(B).bufferSamples() >= 10);
        long sweeps = metrics(A).spillSweeps();
        // Cada rodada salta 1 s além da pausa entre duas varreduras, e a gravação da amostra nova de y mostra que a
        // thread do spill fez uma passada depois do salto da rodada anterior. Fora a pausa, o salto só vence o que já
        // venceria sozinho: a janela de "parado" de A e B, que não têm desfecho, e os backoffs de até 40 ms, com A
        // respondendo MIGRATING e B fora do ar de novo. Nenhum prazo que desista de uma amostra usa este relógio.
        NodeSpill spill = dispatcher.nodeSpill(A);
        Duration leap = Duration.ofMillis(Math.max(1_000L, 4L * spill.lastSweepMillis()) + 1_000L);
        for (long ts = 48; ts < 56; ts += 2) {
            long written = spill.blocksWritten();
            clock.leap(leap);
            write("y", ts);
            write("y", ts + 1);
            Await.untilTrue("y nova gravada", AWAIT, () -> spill.blocksWritten() > written);
        }
        // Só a falta do que soltar impede outra varredura. O critério de parado é reavaliado no tick.
        Await.untilTrue("A segue parado", AWAIT, () -> dispatcher.nodeStalled(A));
        assertEquals(sweeps, metrics(A).spillSweeps(), "varredura repetida com o destino cheio");
        assertEquals(0L, dispatcher.samplesFailed(), "o salto não faz nenhuma amostra ser abandonada");
        assertTrue(dispatcher.spilledPending("x") > 0L, "o resto de x ficou no spill de A");
        assertTrue(cluster.delivered("x", "gx").isEmpty());

        cluster.down.remove(B);
        Await.untilTrue("x entregue depois que B libera", AWAIT, () -> cluster.delivered("x", "gx").size() == 40);
        assertInOrder(cluster.delivered("x", "gx"), 0, 39);
        assertEquals(0L, dispatcher.spilledPending("x"));
        cluster.forced.remove(A + "/y");
        Await.untilTrue("y entregue", AWAIT, () -> cluster.delivered("y", "gy").size() == 56);
        assertInOrder(cluster.delivered("y", "gy"), 0, 55);
    }

    /**
     * Caso inverso: A drena, mas a cabeça do spill dele é de x, que passou para B, fora do ar e com a memória cheia. y,
     * de A, está atrás de x no disco e não espera B.
     */
    @Test
    @Timeout(90)
    void donoNovoForaDoArNaoPrendeASerieDoNoDoSpillSaudavel() {
        blockSpillHeadOn(B, 64 * MIB, false);
        awaitOwnSeriesDelivered(200);
    }

    /** O mesmo, com B no ar e x presa em {@code MIGRATING}: o transporte funciona, mas nada de x sai da memória. */
    @Test
    @Timeout(90)
    void donoNovoComSerieEmMigracaoNaoPrendeASerieDoNoDoSpillSaudavel() {
        blockSpillHeadOn(B, 64 * MIB, true);
        awaitOwnSeriesDelivered(200);
    }

    /** O mesmo, com o spill de A pequeno: as admissões novas de y não bloqueiam no teto enquanto B está fora do ar. */
    @Test
    @Timeout(90)
    void donoNovoForaDoArNaoBloqueiaAsAdmissoesDoNoDoSpillSaudavel() throws Exception {
        blockSpillHeadOn(B, 64 * 1024L, false);
        AtomicLong admitted = new AtomicLong(200);
        Thread writer = Thread.ofPlatform().daemon(true).start(() -> {
            try {
                for (long ts = 200; ts < 3_000; ts++) {
                    write("y", ts);
                    admitted.incrementAndGet();
                }
            } catch (NgrrdClusterException closed) {
                // Dispatcher fechado com o escritor bloqueado: a asserção abaixo já falhou.
            }
        });
        writer.join(HEALTHY_WAIT.toMillis());
        assertFalse(writer.isAlive(), "admissões de y bloqueadas com A no ar, admitidas=" + admitted.get() + " "
                + spillState());
        awaitOwnSeriesDelivered(3_000);
    }

    /** O mesmo, com B de volta: x e y chegam inteiras, em ordem, e o spill esvazia. */
    @Test
    @Timeout(90)
    void donoNovoQueVoltaRecebeTudoEmOrdemEOSpillEsvazia() throws Exception {
        blockSpillHeadOn(B, 64 * MIB, false);
        Await.untilTrue("B cheio", AWAIT, () -> metrics(B) != null && metrics(B).bufferSamples() >= 10);
        for (long ts = 200; ts < 400; ts++) {
            write("y", ts);
            write("x", ts - 170);
        }
        sleepQuietly(500);
        cluster.down.remove(B);
        Await.untilTrue("x entregue", AWAIT, () -> cluster.delivered("x", "gx").size() == 230);
        Await.untilTrue("y entregue", AWAIT, () -> cluster.delivered("y", "gy").size() == 400);
        assertInOrder(cluster.delivered("x", "gx"), 0, 229);
        assertInOrder(cluster.delivered("y", "gy"), 0, 399);
        Await.untilTrue("spill de A vazio", AWAIT, () -> dispatcher.nodeSpill(A).liveSamples() == 0L
                && !metrics(A).spillActive());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Folga para A entregar o que é dele: com o nó no ar são milissegundos. */
    private static final Duration HEALTHY_WAIT = Duration.ofSeconds(10);

    /** x0..x29 e depois y0..y199 no spill de A, parado; x passa para {@code newOwner}, preso, e A volta ao ar. */
    private void blockSpillHeadOn(String newOwner, long maxBytesPerNode, boolean migrating) {
        newDispatcher(10, 2, maxBytesPerNode, new RecordingDisk(), key -> true);
        cluster.down.add(A);
        open("x", "gx", A);
        open("y", "gy", A);
        for (long ts = 0; ts < 30; ts++) {
            write("x", ts);
        }
        for (long ts = 0; ts < 200; ts++) {
            write("y", ts);
        }
        awaitSpilledOnDisk(A, 230);
        if (migrating) {
            cluster.forced.put(newOwner + "/x", SeriesStatus.MIGRATING);
        } else {
            cluster.down.add(newOwner);
        }
        cluster.owner.put("x", newOwner);
        cluster.down.remove(A);
    }

    private void awaitOwnSeriesDelivered(int expected) {
        long deadline = System.nanoTime() + HEALTHY_WAIT.toNanos();
        while (cluster.delivered("y", "gy").size() < expected && System.nanoTime() < deadline) {
            sleepQuietlyUnchecked(10L);
        }
        assertEquals(expected, cluster.delivered("y", "gy").size(), "y, de A no ar, presa atrás de x: "
                + spillState());
        assertInOrder(cluster.delivered("y", "gy"), 0, expected - 1);
    }

    private String spillState() {
        NodeSpill spill = dispatcher.nodeSpill(A);
        return "[A: mem=" + metrics(A).bufferSamples() + " noSpill=" + spill.liveSamples() + " cheio="
                + spill.isFull() + " episodios=" + spill.fullEpisodes() + " varreduras=" + spill.sweeps()
                + " fisico=" + spill.physicalBytes() + " vivo=" + spill.recordedLiveBytes() + " teto="
                + metrics(A).spillEffectiveMaxBytes() + "; B: mem=" + metrics(B).bufferSamples() + " chamadas="
                + cluster.calls.getOrDefault(B, new AtomicInteger()).get() + " prefixosPausados="
                + metrics(B).spillPausedPrefixes() + " liberacoes=" + dispatcher.spillPausesReleased()
                + "; entregues x=" + cluster.delivered("x", "gx").size() + " y="
                + cluster.delivered("y", "gy").size() + "]";
    }

    /**
     * Medição (não roda na suíte): duração de uma varredura com disco real, em que quase tudo é regravado (y presa em
     * MIGRATING) e só x é entregue. Ativa com {@code -Dngrrd.spill.benchmark=true} e o volume em
     * {@code -Dngrrd.spill.benchmark.mib} (padrão 128). Como a saída dos testes não chega ao log do Maven, o resultado
     * sai na mensagem de uma falha proposital.
     */
    @Test
    @Timeout(420)
    @EnabledIfSystemProperty(named = "ngrrd.spill.benchmark", matches = "true")
    void medicaoDaDuracaoDaRotacaoComDiscoReal() throws Exception {
        long targetBytes = Long.getLong("ngrrd.spill.benchmark.mib", 128L) << 20;
        newDispatcher(1_000, 500, 2L << 30, 4L << 30, new RecordingDisk(), key -> true,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, Duration.ofMillis(10));
        cluster.down.add(A);
        open("x", "gx", A);
        List<String> ys = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            String key = "y-" + String.format("%061d", i);
            ys.add(key);
            open(key, "g-" + key, A);
        }
        long ts = 0;
        write("x", ts);
        long start = System.nanoTime();
        while (dispatcher.nodeSpill(A) == null || dispatcher.nodeSpill(A).liveBytes() < targetBytes) {
            ts++;
            if (ts % 100 == 0) {
                write("x", ts);
            }
            for (String key : ys) {
                for (int d = 0; d < 4; d++) {
                    dispatcher.enqueue(A, new SeriesWrite(key, "ds" + d, ts, d, generations.get(key)));
                }
            }
        }
        long fillMillis = (System.nanoTime() - start) / 1_000_000L;
        long deadline = System.currentTimeMillis() + 300_000L;
        while (dispatcher.nodeSpill(A).samplesInMemory() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        NodeSpill spill = dispatcher.nodeSpill(A);
        long live = spill.liveBytes();
        long physical = spill.physicalBytes();
        cluster.owner.put("x", B);
        for (String key : ys) {
            cluster.forced.put(A + "/" + key, SeriesStatus.MIGRATING);
        }
        cluster.down.remove(A);
        while (metrics(A).spillSweeps() < 1 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        long sweepMillis = spill.lastSweepMillis();
        double mib = live / (double) (1L << 20);
        double secondsPerGib = sweepMillis / 1000.0 * 1024.0 / mib;
        String report = String.format(Locale.ROOT,
                "SPILL_SWEEP_BENCHMARK vivo=%.1fMiB fisico=%.1fMiB varreduraMs=%d sPorGiB=%.1f MiBps=%.1f "
                        + "enchimentoMs=%d varreduras=%d",
                mib, physical / (double) (1L << 20), sweepMillis, secondsPerGib,
                sweepMillis > 0 ? mib * 1000.0 / sweepMillis : Double.NaN, fillMillis,
                metrics(A).spillSweeps());
        assertTrue(sweepMillis > 0 && metrics(A).spillSweeps() >= 1, "varredura não concluiu: " + report);
        fail(report);
    }

    /** Prepara x0..x2 em A, C e D (parados, com y em MIGRATING segurando a memória) redirecionadas para B. */
    private List<String> pauseThreeSeriesOnB(long maxBytesPerNode) {
        String d = "storage-d";
        newDispatcher(10, 1, maxBytesPerNode, new RecordingDisk(), key -> true);
        List<String> nodes = List.of(A, C, d);
        for (String node : nodes) {
            cluster.down.add(node);
        }
        for (int i = 0; i < 3; i++) {
            open("x" + i, "g" + i, nodes.get(i));
            open("y" + i, "h" + i, nodes.get(i));
        }
        for (long ts = 0; ts < 4; ts++) {
            for (int i = 0; i < 3; i++) {
                write("x" + i, ts);
            }
        }
        for (long ts = 0; ts < 6; ts++) {
            for (int i = 0; i < 3; i++) {
                write("y" + i, ts);
            }
        }
        for (long ts = 4; ts < 30; ts++) {
            for (int i = 0; i < 3; i++) {
                write("x" + i, ts);
            }
        }
        for (long ts = 6; ts < 30; ts++) {
            for (int i = 0; i < 3; i++) {
                write("y" + i, ts);
            }
        }
        for (String node : nodes) {
            awaitSpilledOnDisk(node, 60);
        }
        dispatcher.holdSpillDrain(true);
        for (int i = 0; i < 3; i++) {
            cluster.owner.put("x" + i, B);
            cluster.forced.put(nodes.get(i) + "/y" + i, SeriesStatus.MIGRATING);
        }
        for (String node : nodes) {
            cluster.down.remove(node);
        }
        Await.untilTrue("x0..x2 pausadas em B", AWAIT, () -> metrics(A).spillPausedSeries() == 1L
                && metrics(C).spillPausedSeries() == 1L && metrics(d).spillPausedSeries() == 1L);
        assertEquals(3L, metrics(B).spillPausedPrefixes(), "B tem os prefixos de x0..x2 pausados");
        return nodes;
    }

    /**
     * A1: B, saudável, fica cheio só com o backlog pausado de x0..x2, vindo de spills parados (A, C e D com y em
     * MIGRATING e lote de 1, então nenhum fica abaixo da metade). Nenhuma entrega encontra B cheio; a liberação
     * periódica dos prefixos (tick) solta B, que drena, e a varredura entrega o resto.
     */
    @Test
    void destinoCheioSoDeBacklogPausadoDeTresSpillsNaoPrendeAsSeries() {
        List<String> nodes = pauseThreeSeriesOnB(64 * MIB);
        long releasedBefore = dispatcher.spillPausesReleased();
        dispatcher.holdSpillDrain(false);
        Await.untilTrue("x0..x2 entregues com B saudável", AWAIT, () -> cluster.delivered("x0", "g0").size() == 30
                && cluster.delivered("x1", "g1").size() == 30 && cluster.delivered("x2", "g2").size() == 30);
        assertTrue(dispatcher.spillPausesReleased() > releasedBefore, "os prefixos pausados foram soltos");
        assertEquals(0L, metrics(B).spillPausedPrefixes());
        for (String node : nodes) {
        }
        for (int i = 0; i < 3; i++) {
            assertInOrder(cluster.delivered("x" + i, "g" + i), 0, 29);
            cluster.forced.remove(nodes.get(i) + "/y" + i);
        }
        Await.untilTrue("y entregues", AWAIT, () -> cluster.delivered("y0", "h0").size() == 30
                && cluster.delivered("y1", "h1").size() == 30 && cluster.delivered("y2", "h2").size() == 30);
    }

    /**
     * A1, spills pequenos: os de A, C e D ficam perto do teto. B, cheio só do backlog pausado e transbordando as séries
     * dele (w), não fica preso: os prefixos são soltos, B drena, w chega, e x0..x2 chegam inteiras com A, C e D ainda
     * parados, porque a varredura não depende de espaço livre no teto.
     */
    @Test
    @Timeout(90)
    void spillPertoDoTetoNaoPrendeODestinoCheioDeBacklogPausado() {
        List<String> nodes = pauseThreeSeriesOnB(16 * 1024L);
        cluster.owner.put("w", B);
        open("w", "gw", B);
        for (long ts = 0; ts < 20; ts++) {
            write("w", ts);
        }
        assertTrue(metrics(B).spillActive(), "B transborda w");
        dispatcher.holdSpillDrain(false);

        Await.untilTrue("w entregue com os spills de x parados", AWAIT, () -> cluster.delivered("w", "gw").size() == 20);
        assertInOrder(cluster.delivered("w", "gw"), 0, 19);
        Await.untilTrue("x0..x2 entregues com os nós do spill parados", AWAIT,
                () -> cluster.delivered("x0", "g0").size() == 30 && cluster.delivered("x1", "g1").size() == 30
                        && cluster.delivered("x2", "g2").size() == 30);
        for (int i = 0; i < 3; i++) {
            assertInOrder(cluster.delivered("x" + i, "g" + i), 0, 29);
            assertTrue(cluster.delivered("y" + i, "h" + i).isEmpty(), "y" + i + " presa em MIGRATING");
        }
        assertEquals(0L, metrics(B).spillPausedPrefixes());
        for (int i = 0; i < 3; i++) {
            cluster.forced.remove(nodes.get(i) + "/y" + i);
        }
        Await.untilTrue("y entregues", AWAIT, () -> cluster.delivered("y0", "h0").size() == 30
                && cluster.delivered("y1", "h1").size() == 30 && cluster.delivered("y2", "h2").size() == 30);
    }

    /**
     * x tem prefixo na memória de A e o resto no spill de A; A fica parado (y em MIGRATING segura a memória acima da
     * metade). Com {@code failSpill}, o spill de A falha (defeito na gravação) com x31..x38 ainda nos blocos em
     * memória. x é redirecionada para B, saudável. Devolve a thread que admite x39.
     */
    private Thread redirectAfterSpillFailure(boolean failSpill) throws Exception {
        RecordingDisk probe = new RecordingDisk();
        newDispatcher(10, 1, 64 * MIB, probe, key -> true);
        cluster.down.add(A);
        open("x", "gx", A);
        open("y", "gy", A);
        for (long ts = 0; ts < 4; ts++) {
            write("x", ts);
        }
        for (long ts = 0; ts < 6; ts++) {
            write("y", ts);
        }
        for (long ts = 4; ts < 30; ts++) {
            write("x", ts);
        }
        awaitSpilledOnDisk(A, 36);
        // Segura a próxima gravação e, com failSpill, faz ela lançar.
        CountDownLatch gate = new CountDownLatch(1);
        probe.gate = gate;
        if (failSpill) {
            probe.failAtCall = probe.calls.get() + 1;
        }
        Thread writer = Thread.ofPlatform().daemon(true).start(() -> {
            for (long ts = 30; ts < 39; ts++) {
                write("x", ts);
            }
        });
        assertTrue(probe.gateEntered.await(30, TimeUnit.SECONDS), "gravação segurada");
        writer.join(AWAIT.toMillis());
        assertFalse(writer.isAlive(), "x31..x38 nos blocos em memória do spill");
        gate.countDown();
        if (failSpill) {
            Await.untilTrue("spill de A em falha", AWAIT, () -> dispatcher.nodeSpill(A).isFailed());
        }
        cluster.owner.put("x", B);
        cluster.forced.put(A + "/y", SeriesStatus.MIGRATING);
        cluster.down.remove(A);
        return Thread.ofPlatform().daemon(true).start(() -> write("x", 39));
    }

    /**
     * R1: com o spill de A em falha e A parado, x (redirecionada para B, saudável) segue para B com o que está em
     * memória, como no BLOCK puro: os blocos de x em memória são entregues, a pausa em B cai e a admissão de x39
     * conclui. O que estava no disco de A foi perdido e contado; o resto chega em ordem.
     */
    @Test
    void spillEmFalhaNaoPrendeSerieRedirecionadaParaDonoSaudavel() throws Exception {
        Thread admission = redirectAfterSpillFailure(true);
        admission.join(10_000);
        assertFalse(admission.isAlive(), "admissão de x39 presa; x entregues=" + cluster.delivered("x", "gx"));
        Await.untilTrue("x com desfecho", AWAIT,
                () -> cluster.delivered("x", "gx").size() + dispatcher.samplesFailed() == 40);
        List<Long> delivered = cluster.delivered("x", "gx");
        for (int i = 1; i < delivered.size(); i++) {
            assertTrue(delivered.get(i) > delivered.get(i - 1), "fora de ordem ou duplicada: " + delivered);
        }
        assertTrue(delivered.containsAll(List.of(0L, 1L, 2L, 3L, 31L, 38L, 39L)), "x entregues: " + delivered);
        assertTrue(dispatcher.samplesFailed() > 0, "o disco de A foi perdido e contado");
    }

    /** Controle do R1: sem a falha, a varredura entrega x a B e a admissão de x39 conclui. */
    @Test
    void semFalhaARotacaoSoltaASerieRedirecionada() throws Exception {
        Thread admission = redirectAfterSpillFailure(false);
        admission.join(10_000);
        assertFalse(admission.isAlive(), "admissão de x39 presa; x entregues=" + cluster.delivered("x", "gx"));
        Await.untilTrue("x entregue", AWAIT, () -> cluster.delivered("x", "gx").size() == 40);
        assertInOrder(cluster.delivered("x", "gx"), 0, 39);
    }

    /**
     * R2: o estado do A1 com spills pequenos e w transbordando em B, mas o spill só é solto depois que o close()
     * começou (o tick já parou). A liberação K1 do laço de dreno do close() solta B, e w é entregue no orçamento.
     */
    @Test
    void closeSoltaPrefixosPausadosSemOTick() throws Exception {
        pauseThreeSeriesOnB(16 * 1024L);
        cluster.owner.put("w", B);
        open("w", "gw", B);
        for (long ts = 0; ts < 20; ts++) {
            write("w", ts);
        }
        assertTrue(metrics(B).spillActive(), "B transborda w");
        Thread closer = Thread.ofPlatform().start(() -> dispatcher.close(Duration.ofSeconds(3)));
        Thread.sleep(200);
        dispatcher.holdSpillDrain(false);
        closer.join();
        assertEquals(20, cluster.delivered("w", "gw").size(),
                "w entregue no close; falhas=" + dispatcher.samplesFailed());
        assertInOrder(cluster.delivered("w", "gw"), 0, 19);
    }

    private static void sleepQuietlyUnchecked(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ------------------------------------------------------------------ apoio

    /** Cluster simulado: dono por série, nós fora do ar e status forçados por {@code nó/série}. */
    private static final class FakeCluster {
        final Set<String> down = ConcurrentHashMap.newKeySet();
        final Map<String, String> owner = new ConcurrentHashMap<>();
        final Map<String, SeriesStatus> forced = new ConcurrentHashMap<>();
        /** Chamadas recebidas por nó (a primeira é a 1). */
        final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();
        /** Chamadas seguradas em voo, por {@code nó#chamada}, até o latch abrir. */
        final Map<String, CountDownLatch> gates = new ConcurrentHashMap<>();
        final Map<String, CountDownLatch> gateEntered = new ConcurrentHashMap<>();
        /** Status de uma série numa chamada específica, por {@code nó#chamada/série}. */
        final Map<String, SeriesStatus> scriptedAtCall = new ConcurrentHashMap<>();

        /** Segura a chamada {@code call} a {@code node}; devolve o latch que a solta. */
        CountDownLatch hold(String node, int call) {
            CountDownLatch gate = new CountDownLatch(1);
            gateEntered.put(node + "#" + call, new CountDownLatch(1));
            gates.put(node + "#" + call, gate);
            return gate;
        }

        void awaitHeld(String node, int call) throws InterruptedException {
            assertTrue(gateEntered.get(node + "#" + call).await(30, TimeUnit.SECONDS), "chamada " + call + " a " + node);
        }

        /** Status de uso único por {@code nó/série}, consumidos um por recebimento antes da regra normal. */
        final Map<String, Deque<SeriesStatus>> scripted = new ConcurrentHashMap<>();
        private final Map<String, List<Long>> delivered = new HashMap<>();
        private final Map<String, AtomicInteger> receipts = new ConcurrentHashMap<>();
        private int deliveredCount;

        Object respond(NodeId target, String command, Object body) {
            String node = target.value();
            int call = calls.computeIfAbsent(node, ignored -> new AtomicInteger()).incrementAndGet();
            CountDownLatch gate = gates.remove(node + "#" + call);
            if (gate != null) {
                gateEntered.computeIfAbsent(node + "#" + call, ignored -> new CountDownLatch(1)).countDown();
                try {
                    gate.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (down.contains(node)) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "nó fora do ar: " + node);
            }
            WriteBatchRequest request = (WriteBatchRequest) body;
            Map<String, List<SeriesWrite>> bySeries = new LinkedHashMap<>();
            for (SeriesWrite write : request.writes()) {
                bySeries.computeIfAbsent(write.seriesKey(), ignored -> new ArrayList<>()).add(write);
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            Map<String, String> owners = new LinkedHashMap<>();
            synchronized (this) {
                for (Map.Entry<String, List<SeriesWrite>> entry : bySeries.entrySet()) {
                    String key = entry.getKey();
                    receipts.computeIfAbsent(node + "/" + key, ignored -> new AtomicInteger()).incrementAndGet();
                    Deque<SeriesStatus> script = scripted.get(node + "/" + key);
                    SeriesStatus scriptedStatus = script == null ? null : script.pollFirst();
                    SeriesStatus atCall = scriptedAtCall.get(node + "#" + call + "/" + key);
                    if (atCall != null) {
                        scriptedStatus = atCall;
                    }
                    SeriesStatus override = scriptedStatus != null ? scriptedStatus : forced.get(node + "/" + key);
                    String trueOwner = owner.getOrDefault(key, A);
                    if (override != null) {
                        status.put(key, override);
                    } else if (!trueOwner.equals(node)) {
                        status.put(key, SeriesStatus.WRONG_OWNER);
                        owners.put(key, trueOwner);
                    } else {
                        status.put(key, SeriesStatus.OK);
                        for (SeriesWrite write : entry.getValue()) {
                            delivered.computeIfAbsent(key + "/" + write.generationId(), ignored -> new ArrayList<>())
                                    .add(write.tsEpochMs());
                            deliveredCount++;
                        }
                    }
                }
            }
            return new WriteBatchResponse(status, owners, Map.of());
        }

        synchronized List<Long> delivered(String key, String generation) {
            return List.copyOf(delivered.getOrDefault(key + "/" + generation, List.of()));
        }

        synchronized int deliveredCount() {
            return deliveredCount;
        }

        int receipts(String node, String key) {
            AtomicInteger count = receipts.get(node + "/" + key);
            return count == null ? 0 : count.get();
        }
    }

    /**
     * Disco real com as threads que o acessaram e um gancho em cada leitura ou gravação de um bloco: pode parar num
     * gate ou lançar um erro inesperado. Com {@code measuring}, guarda o maior uso do diretório depois das gravações.
     */
    private static final class RecordingDisk implements SpillSizing.Disk {
        final AtomicLong maxObserved = new AtomicLong();
        final Set<String> callers = ConcurrentHashMap.newKeySet();
        volatile boolean measuring;
        /** Com valor, o acesso número {@code failAtCall} lança um erro inesperado (defeito, não I/O). */
        volatile long failAtCall = -1L;
        final AtomicLong calls = new AtomicLong();
        /** Com valor, o próximo acesso para até o gate abrir. */
        volatile CountDownLatch gate;
        final CountDownLatch gateEntered = new CountDownLatch(1);

        @Override
        public long directoryBytes(Path dir) throws IOException {
            callers.add(Thread.currentThread().getName());
            return SpillSizing.REAL_DISK.directoryBytes(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return 100L << 30;
        }

        @Override
        public RandomAccessFile openFile(Path file) throws IOException {
            return new RandomAccessFile(file.toFile(), "rw") {
                @Override
                public void write(byte[] bytes) throws IOException {
                    beforeBlock();
                    super.write(bytes);
                    if (measuring) {
                        maxObserved.accumulateAndGet(SpillSizing.REAL_DISK.directoryBytes(file.getParent()),
                                Math::max);
                    }
                }

                @Override
                public int read(byte[] bytes, int offset, int length) throws IOException {
                    // Cada bloco é lido em duas partes; o gancho fica na do cabeçalho.
                    if (length == SpillChunkStore.RECORD_BYTES) {
                        beforeBlock();
                    }
                    return super.read(bytes, offset, length);
                }
            };
        }

        private void beforeBlock() {
            callers.add(Thread.currentThread().getName());
            long call = calls.incrementAndGet();
            CountDownLatch blocking = gate;
            if (blocking != null) {
                gate = null;
                gateEntered.countDown();
                try {
                    blocking.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (call == failAtCall) {
                throw new IllegalStateException("defeito simulado no disco do spill");
            }
        }
    }

    /** Relógio real que também salta. */
    private static final class LeapingClock extends Clock {
        private final AtomicLong leapMs = new AtomicLong();

        void leap(Duration duration) {
            leapMs.addAndGet(duration.toMillis());
        }

        @Override
        public long millis() {
            return System.currentTimeMillis() + leapMs.get();
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis());
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }

    /** Handler de log capturado. */
    static final class CapturedLog extends Handler {
        private final Logger logger;
        private final List<String> messages = Collections.synchronizedList(new ArrayList<>());

        private CapturedLog(Logger logger) {
            this.logger = logger;
        }

        static CapturedLog on(Class<?> type) {
            Logger logger = Logger.getLogger(type.getName());
            CapturedLog captured = new CapturedLog(logger);
            logger.addHandler(captured);
            return captured;
        }

        long count(String marker) {
            synchronized (messages) {
                return messages.stream().filter(message -> message.contains(marker)).count();
            }
        }

        /** Cópia das mensagens capturadas até agora. */
        List<String> messages() {
            synchronized (messages) {
                return List.copyOf(messages);
            }
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getMessage() != null) {
                messages.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    private static final class UnusedPlacementLookup implements PlacementLookup {
        @Override
        public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String seriesKey) {
            return Optional.empty();
        }

        @Override
        public void invalidate(String seriesKey) {
        }

        @Override
        public void noteOwner(String seriesKey, String ownerNodeId) {
        }
    }

}
