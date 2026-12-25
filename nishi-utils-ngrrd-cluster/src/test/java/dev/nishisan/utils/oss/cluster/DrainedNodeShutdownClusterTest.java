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

package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.DataPoint;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.BufferFullPolicy;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.SeriesInfo;
import dev.nishisan.utils.oss.cluster.api.WriteMark;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Drenagem de um storage node seguida do desligamento dele, vista por um cliente com handles abertos que não falaram
 * com o nó antigo entre a migração e o desligamento. As asserções descrevem o comportamento esperado: a escrita e a
 * leitura chegam ao dono novo com o nó antigo desligado.
 *
 * <p>A migração e o desligamento usam só a API de administração e o ciclo de vida do nó; nenhum teste troca o dono no
 * catálogo à mão. As medições saem na saída padrão em linhas {@code DRAIN_SHUTDOWN}.</p>
 *
 * <p>A definição usa {@code GAUGE} com uma amostra por passo e o valor codifica a série e o índice da amostra: perda e
 * inversão de ordem (a amostra atrasada é descartada pelo nó) aparecem como índice ausente. Uma entrega repetida não
 * muda a média do passo; ela só aparece na contagem de amostras gravadas pelos nós.</p>
 */
@Timeout(value = 600, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class DrainedNodeShutdownClusterTest {

    private static final int STORAGE_NODE_COUNT = 3;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration RETRY_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(4);
    /** Prazo de observação: quatro vezes o {@code retryTimeout}. */
    private static final Duration OBSERVATION = Duration.ofSeconds(20);
    /** Teto de uma operação que pode nunca voltar. */
    private static final Duration OPERATION_CEILING = Duration.ofSeconds(30);
    /** Cobre o intervalo da varredura de rotas ociosas do cliente, mais o prazo de {@link #evictIdleRoutes}. */
    private static final Duration ROUTE_EVICTION_WAIT = Duration.ofSeconds(12);
    private static final Duration SETUP_TIMEOUT = Duration.ofSeconds(90);
    private static final long STEP_MS = 300_000L;
    private static final long BASE_TS = 1_700_000_100_000L;
    private static final int WINDOW_STEPS = 400;
    private static final int SERIES_FACTOR = 10_000;
    /** Índices gravados na preparação, antes da drenagem: 0 e 1 pelo cliente de administração, 2 pelo do caso. */
    private static final int SETTLE_INDEX = 2;
    private static final int PROOF_INDEX = 3;
    private static final int FIRST_INDEX = 10;

    private final ClientLogs logs = new ClientLogs();
    private final List<NgrrdClusterClient> directClients = new CopyOnWriteArrayList<>();
    private final Map<Integer, NgrrdHandle> readerHandles = new ConcurrentHashMap<>();
    /** Índices no dono novo depois de cada contorno, por "contorno/situação" ({@link #measureSeries}). */
    private final Map<String, TreeSet<Integer>> indexesByWorkaround = new ConcurrentHashMap<>();
    private NgrrdClusterTestHarness harness;
    private Path base;
    private String yaml;
    private NgrrdClusterClient admin;
    private NgrrdClusterClient reader;
    private int seriesCount;
    private int targetIndex = -1;
    private String targetId;
    private Deque<Integer> onTarget;
    private Deque<Integer> elsewhere;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws IOException {
        base = tempDir;
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"))
                .replace("type: COUNTER", "type: GAUGE");
        logs.attach();
    }

    @AfterEach
    void tearDown() {
        logs.detach();
        directClients.forEach(NgrrdClusterClient::close);
        if (harness != null) {
            harness.close();
        }
    }

    /** Caso a: sem escrita nem leitura entre a migração e o desligamento, e depois escreve. */
    @Test
    void escritaChegaAoDonoNovoComONoDrenadoDesligado() throws Exception {
        startCluster(12, false);
        NgrrdClusterClient client = connectCase("write", builder -> { });
        int series = onTarget.pop();
        int healthySeries = elsewhere.pop();
        NgrrdHandle handle = openAndSettle(client, series);
        NgrrdHandle healthy = openAndSettle(client, healthySeries);
        NgrrdClusterClient evictingClient = connectCase("write-evicted",
                DrainedNodeShutdownClusterTest::evictIdleRoutes);
        int evictedSeries = onTarget.pop();
        NgrrdHandle evicted = openAndSettle(evictingClient, evictedSeries);

        drainAndStop();
        proveNewOwnerServes(series);
        Thread.sleep(ROUTE_EVICTION_WAIT.toMillis());
        report("a", "rota ociosa despejada: rotas=" + evictingClient.metrics().routes());
        write(evicted, evictedSeries, FIRST_INDEX);
        report("a", "rota ociosa despejada: escrita chegou em ms="
                + awaitValue(evictedSeries, FIRST_INDEX, OBSERVATION));
        report("a", "antes da escrita rotas=" + client.metrics().routes());

        long startedAt = System.nanoTime();
        report("a", "write " + bounded(() -> write(handle, series, FIRST_INDEX)));
        write(healthy, healthySeries, FIRST_INDEX);
        report("a", "série sã do mesmo cliente chegou em ms=" + awaitValue(healthySeries, FIRST_INDEX, OBSERVATION));
        long arrivedMs = awaitValue(series, FIRST_INDEX, OBSERVATION);
        report("a", "amostra no dono novo em ms=" + arrivedMs + " (-1 = não chegou em " + OBSERVATION + ")");
        report("a", "flush " + bounded(handle::flush));
        report("a", "checkpoint " + bounded(handle::checkpoint));
        report("a", "flush da série sã " + bounded(healthy::flush));
        report("a", "flushAll " + bounded(client::flushAll));
        report("a", "métricas " + client.metrics());
        report("a", "forgetNode " + bounded(() -> report("a", "resposta " + admin.forgetNode(targetId))));
        report("a", "depois do forgetNode chegou em ms=" + awaitValue(series, FIRST_INDEX, Duration.ofSeconds(10)));
        report("a", "tempo total com o nó desligado ms=" + elapsedMs(startedAt));
        report("a", "close do handle " + bounded(handle::close));
        report("a", "métricas depois do close do handle " + client.metrics());
        report("a", "close do cliente " + bounded(client::close));
        report("a", "métricas depois do close do cliente " + client.metrics());
        report("a", "índices no dono novo " + readIndexes(series));
        logs.print("a");

        assertTrue(arrivedMs >= 0, "a amostra escrita depois do desligamento do nó drenado deveria chegar ao dono novo"
                + " em " + OBSERVATION);
    }

    /** Caso b: sem escrita nem leitura entre a migração e o desligamento, e depois lê. */
    @Test
    void leituraFuncionaComONoDrenadoDesligado() throws Exception {
        startCluster(12, false);
        NgrrdClusterClient client = connectCase("read", builder -> { });
        int series = onTarget.pop();
        int readOnlySeries = onTarget.pop();
        NgrrdHandle handle = openAndSettle(client, series);
        NgrrdHandle readOnly = client.open(yaml, tags(readOnlySeries),
                Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));

        drainAndStop();
        proveNewOwnerServes(series);

        AtomicReference<TreeSet<Integer>> values = new AtomicReference<>();
        Outcome first = bounded(() -> values.set(readIndexes(handle, series)));
        report("b", "read " + first + " índices=" + values.get());
        report("b", "segundo read " + bounded(() -> readIndexes(handle, series)));
        Outcome readOnlyRead = bounded(() -> readIndexes(readOnly, readOnlySeries));
        report("b", "read de handle somente leitura " + readOnlyRead);
        report("b", "métricas " + client.metrics());
        report("b", "close do handle sem amostra presa " + bounded(handle::close));
        report("b", "close do cliente sem amostra presa " + bounded(client::close));
        logs.print("b");

        assertAll(
                () -> assertTrue(first.succeeded(), "a leitura deveria ir ao dono novo: " + first),
                () -> assertTrue(readOnlyRead.succeeded(),
                        "a leitura pelo handle somente leitura deveria ir ao dono novo: " + readOnlyRead));
    }

    /**
     * Caso c (controle): o handle escreveu depois da migração e antes do desligamento, e aprendeu o dono novo. A
     * segunda série mede o handle que só leu nesse intervalo; ela não entra nas asserções.
     */
    @Test
    void handleQueEscreveuAntesDoDesligamentoContinuaEscrevendo() throws Exception {
        startCluster(12, false);
        NgrrdClusterClient client = connectCase("control", builder -> { });
        NgrrdClusterClient readingClient = connectCase("read-before", builder -> { });
        int series = onTarget.pop();
        int readBeforeSeries = onTarget.pop();
        NgrrdHandle handle = openAndSettle(client, series);
        NgrrdHandle readBefore = openAndSettle(readingClient, readBeforeSeries);
        NgrrdClusterClient evictingClient = connectCase("read-evicted",
                DrainedNodeShutdownClusterTest::evictIdleRoutes);
        int evictedSeries = onTarget.pop();
        NgrrdHandle evicted = openAndSettle(evictingClient, evictedSeries);

        drain();
        write(handle, series, FIRST_INDEX);
        handle.flush();
        report("c", "retentativas depois da migração " + client.metrics().retriesByStatus());
        assertTrue(client.metrics().retriesByStatus().toString().contains("WRONG_OWNER"),
                "o handle deveria ter aprendido o dono novo por WRONG_OWNER do nó antigo");
        readIndexes(readBefore, readBeforeSeries);
        readIndexes(evicted, evictedSeries);
        stopTarget();
        connectReader();

        write(handle, series, FIRST_INDEX + 1);
        long arrivedMs = awaitValue(series, FIRST_INDEX + 1, OBSERVATION);
        report("c", "amostra no dono novo em ms=" + arrivedMs);
        Outcome flush = bounded(handle::flush);
        report("c", "flush " + flush);
        report("c", "read " + bounded(() -> readIndexes(handle, series)));
        report("c2", "handle que só leu antes do desligamento: rotas=" + readingClient.metrics().routes());
        write(readBefore, readBeforeSeries, FIRST_INDEX);
        report("c2", "escrita chegou em ms=" + awaitValue(readBeforeSeries, FIRST_INDEX, OBSERVATION));
        report("c2", "read " + bounded(() -> readIndexes(readBefore, readBeforeSeries)));
        report("c2", "métricas " + readingClient.metrics());
        report("c2", "rota ociosa despejada: rotas=" + evictingClient.metrics().routes());
        write(evicted, evictedSeries, FIRST_INDEX);
        report("c2", "rota ociosa despejada: escrita chegou em ms="
                + awaitValue(evictedSeries, FIRST_INDEX, OBSERVATION));

        assertAll(
                () -> assertTrue(arrivedMs >= 0, "o handle que conhece o dono novo deveria continuar escrevendo"),
                () -> assertTrue(flush.succeeded(), "flush do handle que conhece o dono novo: " + flush),
                () -> assertTrue(readIndexes(series).containsAll(List.of(0, 1, 2, FIRST_INDEX, FIRST_INDEX + 1)),
                        "índices no dono novo"));
    }

    /** Caso d: o nó antigo volta; as amostras presas têm de sair para o dono novo, sem perda nem repetição. */
    @Test
    void amostrasPresasSaemParaODonoNovoQuandoONoAntigoVolta() throws Exception {
        startCluster(24, false);
        NgrrdClusterClient plain = connectCase("return-plain", builder -> { });
        NgrrdClusterClient blocking = connectCase("return-block",
                builder -> builder.maxBufferedSamplesPerNode(10L).bufferFullPolicy(BufferFullPolicy.BLOCK));
        Optional<BufferFullPolicy> spillPolicy = spillPolicy();
        List<Writer> writers = new ArrayList<>();
        writers.add(new Writer(plain, onTarget.pop(), 20));
        writers.add(new Writer(plain, onTarget.pop(), 20));
        writers.add(new Writer(blocking, onTarget.pop(), 30));
        if (spillPolicy.isPresent()) {
            NgrrdClusterClient spilling = connectCase("return-spill",
                    builder -> builder.maxBufferedSamplesPerNode(10L).bufferFullPolicy(spillPolicy.get()));
            writers.add(new Writer(spilling, onTarget.pop(), 200));
        }
        for (Writer writer : writers) {
            writer.handle = openAndSettle(writer.client, writer.series);
        }

        drainAndStop();
        proveNewOwnerServes(onTarget.pop());
        Map<String, Long> writtenBefore = samplesWrittenByNode();
        writers.forEach(Writer::start);
        Thread.sleep(OBSERVATION.toMillis());
        for (Writer writer : writers) {
            report("d", "nó desligado há " + OBSERVATION + ": série " + writer.series + " aceitas=" + writer.accepted
                    + "/" + writer.count + " índices=" + readIndexes(writer.series));
        }
        Map<String, Long> writtenWhileDown = samplesWrittenByNode();
        report("d", "amostras gravadas pelos nós vivos com o nó desligado " + delta(writtenBefore, writtenWhileDown));

        long returnedAt = System.nanoTime();
        NgrrdStorageNode returned = restartTarget();
        report("d", "nó antigo de volta em ms=" + elapsedMs(returnedAt) + " estado=" + aliveNodes().get(0).catalog()
                .nodeStatusLocal(targetId).map(status -> status.state().toString()).orElse("ausente"));
        for (Writer writer : writers) {
            long lastMs = awaitValue(writer.series, FIRST_INDEX + writer.count - 1, Duration.ofSeconds(60));
            report("d", "série " + writer.series + " última amostra no dono novo em ms=" + lastMs);
            writer.join();
            report("d", "flush da série " + writer.series + " " + bounded(writer.handle::flush));
        }

        long expected = 0L;
        long lost = 0L;
        for (Writer writer : writers) {
            TreeSet<Integer> found = readIndexes(writer.series);
            TreeSet<Integer> missing = expectedIndexes(writer.count);
            missing.removeAll(found);
            expected += writer.count;
            lost += missing.size();
            report("d", "série " + writer.series + " escritas=" + writer.count + " aceitas=" + writer.accepted
                    + " lidas=" + (writer.count - missing.size()) + " ausentes=" + missing + " falha=" + writer.failure);
            report("d", "métricas " + writer.client.metrics());
        }
        Map<String, Long> writtenAfter = samplesWrittenByNode();
        Map<String, Long> delivered = delta(writtenBefore, writtenAfter);
        long deliveredTotal = delivered.values().stream().mapToLong(Long::longValue).sum();
        long writtenByReturned = returned.metricsSnapshot().samplesWritten();
        List<String> objectsOnReturned = writers.stream().map(writer -> objectKey(writer.series))
                .filter(key -> returned.volume().storage().get(key).isPresent()).toList();
        report("d", "total escritas=" + expected + " gravadas nos donos novos=" + delivered + " perdidas=" + lost
                + " repetidas=" + (deliveredTotal - (expected - lost)) + " gravadas pelo nó antigo=" + writtenByReturned
                + " objetos no nó antigo=" + objectsOnReturned + " recusas do nó antigo="
                + returned.metricsSnapshot().errorsByStatus());
        logs.print("d");

        long lostTotal = lost;
        long expectedTotal = expected;
        assertAll(
                () -> assertEquals(0L, lostTotal, "amostras perdidas"),
                () -> assertEquals(expectedTotal, deliveredTotal, "amostras gravadas nos donos novos"),
                () -> assertEquals(0L, writtenByReturned, "o nó antigo não deveria gravar amostra alguma ao voltar"),
                () -> assertTrue(objectsOnReturned.isEmpty(), "objetos recriados no nó antigo: " + objectsOnReturned));
    }

    /** Contornos com o nó antigo desligado, um cliente por contorno: nenhum perde amostra nem atrapalha a chegada. */
    @Test
    void medeContornosComONoAntigoDesligado() throws Exception {
        startCluster(66, false);
        List<Workaround> workarounds = List.of(
                new Workaround("fechar-e-reabrir-handle", (subject, series, handle) -> {
                    report(subject.name, "close " + bounded(handle::close));
                    return subject.client.open(yaml, tags(series));
                }),
                new Workaround("reiniciar-cliente", (subject, series, handle) -> {
                    report(subject.name, "close do cliente " + bounded(subject.client::close));
                    report(subject.name, "amostras com falha depois do close=" + subject.client.metrics().samplesFailed()
                            + " no buffer=" + subject.client.metrics().bufferedSamples());
                    subject.client = connectDirect(subject.dataDir, builder -> { });
                    return subject.client.open(yaml, tags(series));
                }),
                new Workaround("exists", (subject, series, handle) -> {
                    report(subject.name, "resposta=" + subject.client.exists(key(series)));
                    return handle;
                }),
                new Workaround("find", (subject, series, handle) -> {
                    report(subject.name, "resposta=" + subject.client.find(key(series)));
                    return handle;
                }),
                new Workaround("flush", (subject, series, handle) -> {
                    report(subject.name, "flush " + bounded(handle::flush));
                    return handle;
                }),
                new Workaround("release", (subject, series, handle) -> {
                    report(subject.name, "release " + bounded(() -> report(subject.name, "resposta="
                            + subject.client.release(List.of(key(series))).join())));
                    return subject.client.open(yaml, tags(series));
                }),
                new Workaround("segundo-handle", (subject, series, handle) -> {
                    NgrrdHandle second = subject.client.open(yaml, tags(series));
                    report(subject.name, "mesma instância=" + (second == handle));
                    return second;
                }));
        List<Subject> subjects = new ArrayList<>();
        for (Workaround workaround : workarounds) {
            Path dataDir = base.resolve("workaround-" + workaround.name());
            NgrrdClusterClient client = connectCase(workaround.name(), builder -> builder.dataDir(dataDir));
            Subject subject = new Subject(workaround.name(), dataDir, client, onTarget.pop(), onTarget.pop());
            subject.idleHandle = openAndSettle(client, subject.idleSeries);
            subject.stuckHandle = openAndSettle(client, subject.stuckSeries);
            subjects.add(subject);
        }

        drainAndStop();
        proveNewOwnerServes(onTarget.pop());
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < subjects.size(); i++) {
            Subject subject = subjects.get(i);
            Workaround workaround = workarounds.get(i);
            threads.add(Thread.ofVirtual().start(() -> measure(workaround, subject)));
        }
        for (Thread thread : threads) {
            thread.join();
        }
        logs.print("contornos");

        assertAll(workarounds.stream().flatMap(workaround -> Stream.<Executable>of(
                () -> assertIndexesArrived(workaround.name() + "/sem presas", Set.of(FIRST_INDEX + 5)),
                () -> assertIndexesArrived(workaround.name() + "/com presas",
                        Set.of(FIRST_INDEX, FIRST_INDEX + 1, FIRST_INDEX + 5)))));
    }

    private void assertIndexesArrived(String situation, Set<Integer> expected) {
        TreeSet<Integer> found = indexesByWorkaround.getOrDefault(situation, new TreeSet<>());
        assertTrue(found.containsAll(expected), situation + ": no dono novo " + found + ", esperado " + expected);
    }

    /**
     * Buffer do nó antigo cheio em {@code BLOCK} e {@code FAIL}, e as marcas do modo {@code MARKS}: as amostras aceitas
     * chegam ao dono novo e o buffer volta a aceitar.
     */
    @Test
    void medeBufferCheioComONoAntigoDesligado() throws Exception {
        startCluster(30, false);
        NgrrdClusterClient blocking = connectCase("block",
                builder -> builder.maxBufferedSamplesPerNode(10L).bufferFullPolicy(BufferFullPolicy.BLOCK));
        NgrrdClusterClient failing = connectCase("fail",
                builder -> builder.maxBufferedSamplesPerNode(10L).bufferFullPolicy(BufferFullPolicy.FAIL));
        NgrrdClusterClient marking = connectCase("marks",
                builder -> builder.writeFailureReporting(NgrrdClusterConfig.WriteFailureReporting.MARKS));
        BufferCase block = new BufferCase(blocking);
        BufferCase fail = new BufferCase(failing);
        BufferCase marks = new BufferCase(marking);

        drainAndStop();
        proveNewOwnerServes(onTarget.pop());

        // Muito além da capacidade: cada retentativa tira o lote do buffer por um instante, e escritas bloqueadas entram.
        Writer blockedWriter = new Writer(blocking, block.stuckSeries, 5_000);
        blockedWriter.handle = block.stuck;
        blockedWriter.start();
        Thread.sleep(2_000L);
        measureNeighbours("BLOCK", block);
        Thread.sleep(OBSERVATION.toMillis());
        report("BLOCK", "aceitas=" + blockedWriter.accepted + "/" + blockedWriter.count + " com capacidade 10, bloqueado="
                + blockedWriter.isRunning() + " maior espera de uma escrita aceita ms=" + blockedWriter.longestWriteMs
                + " métricas " + blocking.metrics());
        long blockedArrivedMs = awaitValue(block.stuckSeries, FIRST_INDEX, OBSERVATION);
        report("BLOCK", "close do cliente com escritor bloqueado " + bounded(blocking::close));
        blockedWriter.join();
        report("BLOCK", "escritor bloqueado terminou com " + blockedWriter.failure + " métricas " + blocking.metrics());

        Writer failingWriter = new Writer(failing, fail.stuckSeries, 60);
        failingWriter.handle = fail.stuck;
        failingWriter.start();
        failingWriter.join();
        report("FAIL", "aceitas=" + failingWriter.accepted + "/60 falha=" + failingWriter.failure);
        measureNeighbours("FAIL", fail);
        Thread.sleep(OBSERVATION.toMillis());
        Outcome writeAfterFull = bounded(() -> write(fail.stuck, fail.stuckSeries, FIRST_INDEX + 100));
        report("FAIL", "nova escrita depois de " + OBSERVATION + " " + writeAfterFull + " métricas "
                + failing.metrics());
        report("FAIL", "close do cliente " + bounded(failing::close) + " métricas " + failing.metrics());
        TreeSet<Integer> expectedInFail = expectedIndexes(failingWriter.accepted.get());
        expectedInFail.add(FIRST_INDEX + 100);
        TreeSet<Integer> foundInFail = readIndexes(fail.stuckSeries);

        write(marks.stuck, marks.stuckSeries, FIRST_INDEX);
        WriteMark stuckMark = marking.mark();
        write(marks.healthy, marks.healthySeries, FIRST_INDEX);
        WriteMark healthyMark = marking.mark();
        report("MARKS", "série sã chegou em ms=" + awaitValue(marks.healthySeries, FIRST_INDEX, OBSERVATION));
        Thread.sleep(OBSERVATION.toMillis());
        report("MARKS", "depois de " + OBSERVATION + " marca com amostra presa=" + stuckMark.result()
                + " marca seguinte, com a série sã=" + healthyMark.result());
        boolean markedBeforeClose = stuckMark.isDone() && healthyMark.isDone();
        report("MARKS", "close do cliente " + bounded(marking::close) + " métricas " + marking.metrics());
        report("MARKS", "marca com amostra presa depois do close " + bounded(() -> stuckMark.completion().join()));
        logs.print("buffer");

        // Em BLOCK só a chegada da amostra é asserção: o número de aceitas não distingue nada, porque cada retentativa
        // ao nó desligado também libera vagas por um instante e o escritor anda mesmo sem nenhuma entrega.
        assertAll(
                () -> assertTrue(blockedArrivedMs >= 0, "BLOCK: a primeira amostra deveria chegar ao dono novo"),
                () -> assertTrue(writeAfterFull.succeeded(), "FAIL: o buffer deveria esvaziar: " + writeAfterFull),
                () -> assertTrue(foundInFail.containsAll(expectedInFail),
                        "FAIL: aceitas " + expectedInFail + ", no dono novo " + foundInFail),
                () -> assertEquals(0L, failing.metrics().samplesFailed(), "FAIL: amostras aceitas e perdidas"),
                () -> assertTrue(markedBeforeClose, "MARKS: as marcas deveriam concluir sem o nó antigo"),
                () -> assertEquals(0L, stuckMark.result().orElseThrow().samplesFailed(), "MARKS: falhas na marca"));
    }

    /**
     * Política de transbordo em disco, com reinício limpo e com sobra de spill de uma queda simulada: tudo o que foi
     * aceito chega ao dono novo.
     */
    @Test
    void medeSpillComONoAntigoDesligado() throws Exception {
        Optional<BufferFullPolicy> spillPolicy = spillPolicy();
        assumeTrue(spillPolicy.isPresent(), "versão sem BufferFullPolicy.SPILL");
        startCluster(15, false);
        Path dataDir = base.resolve("spill-client");
        Consumer<NgrrdClusterConfig.Builder> settings = builder -> builder.dataDir(dataDir)
                .maxBufferedSamplesPerNode(10L).bufferFullPolicy(spillPolicy.get());
        NgrrdClusterClient client = connectCase("spill", settings);
        BufferCase spill = new BufferCase(client);

        drainAndStop();
        proveNewOwnerServes(onTarget.pop());
        Writer writer = new Writer(client, spill.stuckSeries, 200);
        writer.handle = spill.stuck;
        writer.start();
        writer.join();
        report("SPILL", "aceitas=" + writer.accepted + "/200 falha=" + writer.failure);
        measureNeighbours("SPILL", spill);
        report("SPILL", "primeira amostra presa chegou em ms=" + awaitValue(spill.stuckSeries, FIRST_INDEX, OBSERVATION));
        report("SPILL", "métricas " + client.metrics());
        Path spillRoot = dataDir.resolve("spill");
        Path leftover = base.resolve("spill-leftover");
        copyTree(spillRoot, leftover);
        report("SPILL", "arquivos de spill antes do close=" + countFiles(spillRoot));
        report("SPILL", "close do cliente " + bounded(client::close) + " métricas " + client.metrics());
        report("SPILL", "arquivos de spill depois do close=" + countFiles(spillRoot));
        long failedInSpill = client.metrics().samplesFailed();

        copyTree(leftover, spillRoot);
        report("SPILL", "arquivos de spill recolocados (queda simulada)=" + countFiles(spillRoot));
        NgrrdClusterClient restarted = connectDirect(dataDir, settings);
        report("SPILL", "arquivos de spill depois do reinício=" + countFiles(spillRoot));
        NgrrdHandle reopened = restarted.open(yaml, tags(spill.stuckSeries));
        write(reopened, spill.stuckSeries, FIRST_INDEX + 300);
        report("SPILL", "escrita nova depois do reinício chegou em ms="
                + awaitValue(spill.stuckSeries, FIRST_INDEX + 300, OBSERVATION));
        TreeSet<Integer> found = readIndexes(spill.stuckSeries);
        report("SPILL", "índices no dono novo " + found + " métricas " + restarted.metrics());
        logs.print("spill");

        TreeSet<Integer> expected = expectedIndexes(writer.count);
        expected.add(FIRST_INDEX + 300);
        assertAll(
                () -> assertEquals(writer.count, writer.accepted.get(), "aceitas; falha=" + writer.failure),
                () -> assertTrue(found.containsAll(expected), "no dono novo " + found),
                () -> assertEquals(0L, failedInSpill, "amostras perdidas no close"));
    }

    /** Como os casos a e b, com o nó drenado sendo o líder. */
    @Test
    void escritaELeituraFuncionamComOLiderDrenadoDesligado() throws Exception {
        startCluster(12, true);
        NgrrdClusterClient client = connectCase("leader", builder -> { });
        int writeSeries = onTarget.pop();
        int readSeries = onTarget.pop();
        NgrrdHandle writing = openAndSettle(client, writeSeries);
        NgrrdHandle reading = openAndSettle(client, readSeries);

        drainAndStop();
        proveNewOwnerServes(writeSeries);

        write(writing, writeSeries, FIRST_INDEX);
        long arrivedMs = awaitValue(writeSeries, FIRST_INDEX, OBSERVATION);
        Outcome read = bounded(() -> readIndexes(reading, readSeries));
        report("lider", "amostra no dono novo em ms=" + arrivedMs + " read " + read);

        assertAll(
                () -> assertTrue(arrivedMs >= 0, "a amostra deveria chegar ao dono novo em " + OBSERVATION),
                () -> assertTrue(read.succeeded(), "a leitura deveria ir ao dono novo: " + read));
    }

    // ------------------------------------------------------------------ medições

    private void measure(Workaround workaround, Subject subject) {
        try {
            measureSeries(workaround, subject, "sem presas", subject.idleSeries, subject.idleHandle, 0);
            // O reinício vale para o cliente inteiro: a passagem acima já mediu as duas séries.
            NgrrdHandle stuckHandle = subject.stuckHandle;
            if (workaround.name().equals("reiniciar-cliente")) {
                return;
            }
            write(stuckHandle, subject.stuckSeries, FIRST_INDEX);
            write(stuckHandle, subject.stuckSeries, FIRST_INDEX + 1);
            measureSeries(workaround, subject, "com presas", subject.stuckSeries, stuckHandle, 2);
        } catch (Exception e) {
            report(subject.name, "medição interrompida por " + e);
        }
    }

    private void measureSeries(Workaround workaround, Subject subject, String situation, int series, NgrrdHandle handle,
            int stuckSamples) throws Exception {
        if (workaround.name().equals("reiniciar-cliente")) {
            // As amostras presas da outra série entram antes do reinício.
            write(subject.stuckHandle, subject.stuckSeries, FIRST_INDEX);
            write(subject.stuckHandle, subject.stuckSeries, FIRST_INDEX + 1);
            Thread.sleep(1_000L);
        }
        AtomicReference<NgrrdHandle> current = new AtomicReference<>(handle);
        Outcome applied = bounded(() -> current.set(workaround.action().apply(subject, series, handle)));
        Outcome read = bounded(() -> readIndexes(current.get(), series));
        Outcome write = bounded(() -> write(current.get(), series, FIRST_INDEX + 5));
        long arrivedMs = awaitValue(series, FIRST_INDEX + 5, OBSERVATION);
        TreeSet<Integer> found = readIndexes(series);
        indexesByWorkaround.put(subject.name + "/" + situation, found);
        report(subject.name, situation + " (" + stuckSamples + "): contorno " + applied + "; read " + read + "; write "
                + write + "; escrita nova chegou em ms=" + arrivedMs + "; índices no dono novo " + found
                + "; métricas " + subject.client.metrics());
        if (workaround.name().equals("reiniciar-cliente")) {
            NgrrdHandle reopened = subject.client.open(yaml, tags(subject.stuckSeries));
            write(reopened, subject.stuckSeries, FIRST_INDEX + 5);
            long stuckArrivedMs = awaitValue(subject.stuckSeries, FIRST_INDEX + 5, OBSERVATION);
            TreeSet<Integer> stuckFound = readIndexes(subject.stuckSeries);
            indexesByWorkaround.put(subject.name + "/com presas", stuckFound);
            report(subject.name, "com presas (2): escrita nova chegou em ms=" + stuckArrivedMs + "; read "
                    + bounded(() -> readIndexes(reopened, subject.stuckSeries)) + "; índices no dono novo " + stuckFound);
        }
    }

    /** Escrita em outra série do nó antigo e numa série sã, do mesmo cliente, e as barreiras de cada uma. */
    private void measureNeighbours(String label, BufferCase buffer) throws Exception {
        report(label, "série sã: write " + bounded(() -> write(buffer.healthy, buffer.healthySeries, FIRST_INDEX))
                + " chegou em ms=" + awaitValue(buffer.healthySeries, FIRST_INDEX, OBSERVATION) + " flush "
                + bounded(buffer.healthy::flush));
        report(label, "outra série do nó antigo: write "
                + bounded(() -> write(buffer.neighbour, buffer.neighbourSeries, FIRST_INDEX)) + " chegou em ms="
                + awaitValue(buffer.neighbourSeries, FIRST_INDEX, Duration.ofSeconds(5)));
        report(label, "flushAll " + bounded(buffer.client::flushAll));
    }

    private static void report(String label, String message) {
        System.out.println("DRAIN_SHUTDOWN [" + label + "] " + message);
    }

    /** Executa {@code action} noutra thread, até {@link #OPERATION_CEILING}. Quem não termina segue em segundo plano. */
    private static Outcome bounded(ThrowingAction action) throws InterruptedException {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        long startedAt = System.nanoTime();
        Thread thread = Thread.ofVirtual().start(() -> {
            try {
                action.run();
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        boolean finished = thread.join(OPERATION_CEILING);
        return new Outcome(finished, elapsedMs(startedAt), failure.get());
    }

    private static long elapsedMs(long startedAtNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAtNanos);
    }

    // ------------------------------------------------------------------ cluster

    /** Sobe a malha, cria as séries com duas amostras cada e escolhe o nó a drenar (o líder ou um que não o é). */
    private void startCluster(int seriesToCreate, boolean drainLeader) throws Exception {
        seriesCount = seriesToCreate;
        harness = NgrrdClusterTestHarness.start(base, STORAGE_NODE_COUNT,
                builder -> builder.rebalanceEnabled(false).rebalanceMinDelta(1L));
        harness.awaitLeader();
        harness.awaitNodeStatuses(STORAGE_NODE_COUNT);
        admin = connectCase("admin", builder -> builder.retryTimeout(Duration.ofSeconds(30)));
        for (int series = 0; series < seriesCount; series++) {
            NgrrdHandle handle = admin.open(yaml, tags(series));
            write(handle, series, 0);
            write(handle, series, 1);
            handle.checkpoint();
            handle.close();
        }
        harness.awaitPlacements(seriesCount);
        String leaderId = harness.leaderNode().nodeId();
        List<NgrrdStorageNode> nodes = harness.nodes();
        targetIndex = IntStream.range(0, nodes.size())
                .filter(i -> nodes.get(i).nodeId().equals(leaderId) == drainLeader).findFirst().orElseThrow();
        targetId = nodes.get(targetIndex).nodeId();
        CatalogService catalog = harness.leaderNode().catalog();
        Map<Boolean, List<Integer>> byOwner = IntStream.range(0, seriesCount).boxed().collect(Collectors.partitioningBy(
                series -> catalog.placementStrong(key(series)).orElseThrow().ownerNodeId().equals(targetId)));
        onTarget = new ArrayDeque<>(byOwner.get(true));
        elsewhere = new ArrayDeque<>(byOwner.get(false));
        report("setup", "líder=" + leaderId + " nó drenado=" + targetId + " séries nele=" + onTarget.size() + "/"
                + seriesCount + " requestTimeout=" + REQUEST_TIMEOUT + " retryTimeout=" + RETRY_TIMEOUT
                + " closeTimeout=" + CLOSE_TIMEOUT + " T=" + OBSERVATION);
    }

    private NgrrdClusterClient connectCase(String name, Consumer<NgrrdClusterConfig.Builder> customize) {
        return harness.connectClient(builder -> customize.accept(shortTimeouts(builder).clientId("client-" + name)));
    }

    /** Prazo curto para o cliente despejar rotas de escrita ociosas, em vez dos 30 s do padrão. */
    private static void evictIdleRoutes(NgrrdClusterConfig.Builder builder) {
        builder.routesActiveIdleTtl(Duration.ofSeconds(1));
    }

    private static NgrrdClusterConfig.Builder shortTimeouts(NgrrdClusterConfig.Builder builder) {
        return builder.requestTimeout(REQUEST_TIMEOUT).retryTimeout(RETRY_TIMEOUT).closeTimeout(CLOSE_TIMEOUT);
    }

    /** Conecta um cliente novo só aos nós vivos, sem as esperas do harness (que contam com o nó desligado). */
    private NgrrdClusterClient connectDirect(Path dataDir, Consumer<NgrrdClusterConfig.Builder> customize) {
        List<String> peers = aliveNodes().stream()
                .map(node -> node.config().host() + ":" + node.config().port()).toList();
        NgrrdClusterConfig.Builder builder = shortTimeouts(NgrrdClusterConfig.builder()).peers(peers).dataDir(dataDir);
        customize.accept(builder);
        NgrrdClusterClient client = NgrrdCluster.connect(builder.build());
        directClients.add(client);
        return client;
    }

    private void connectReader() {
        reader = connectDirect(base.resolve("reader"), builder -> { });
    }

    private List<NgrrdStorageNode> aliveNodes() {
        List<NgrrdStorageNode> nodes = new ArrayList<>(harness.nodes());
        nodes.remove(targetIndex);
        return nodes;
    }

    private NgrrdStorageNode leader() {
        return aliveNodes().stream().filter(NgrrdStorageNode::isLeader).findFirst()
                .orElseThrow(() -> new IllegalStateException("nenhum nó vivo é líder agora"));
    }

    /** Abre a série no nó ainda dono dela e confirma uma amostra. */
    private NgrrdHandle openAndSettle(NgrrdClusterClient client, int series) {
        NgrrdHandle handle = client.open(yaml, tags(series));
        write(handle, series, SETTLE_INDEX);
        handle.flush();
        return handle;
    }

    private void drainAndStop() throws Exception {
        drain();
        stopTarget();
        connectReader();
    }

    /** Drena pela API de administração e espera {@code DRAINED}, sem série nem imagem no nó. */
    private void drain() throws Exception {
        long startedAt = System.nanoTime();
        long nextTriggerAt = 0L;
        NgrrdStorageNode target = harness.nodes().get(targetIndex);
        while (!drained()) {
            assertTrue(elapsedMs(startedAt) < SETUP_TIMEOUT.toMillis(), "drenagem não terminou em " + SETUP_TIMEOUT);
            if (elapsedMs(startedAt) >= nextTriggerAt) {
                try {
                    admin.drainNode(targetId);
                } catch (NgrrdClusterException e) {
                    report("setup", "drain será repetido: " + e);
                }
                nextTriggerAt = elapsedMs(startedAt) + 5_000L;
            }
            Thread.sleep(100L);
        }
        await("imagens apagadas no nó drenado", () -> IntStream.range(0, seriesCount)
                .noneMatch(series -> target.volume().storage().get(objectKey(series)).isPresent()));
        report("setup", "drenagem concluída em ms=" + elapsedMs(startedAt));
    }

    private boolean drained() {
        CatalogService catalog = harness.leaderNode().catalog();
        return catalog.nodeStatusStrong(targetId).map(status -> status.state() == NodeState.DRAINED).orElse(false)
                && catalog.placementsLocal().values().stream().allMatch(placement ->
                        placement.state() == PlacementState.ACTIVE && !placement.ownerNodeId().equals(targetId));
    }

    private void stopTarget() throws Exception {
        long startedAt = System.nanoTime();
        harness.stopStorageNode(targetIndex);
        await("líder entre os nós vivos", () -> aliveNodes().stream().anyMatch(NgrrdStorageNode::isLeader));
        report("setup", "nó " + targetId + " desligado em ms=" + elapsedMs(startedAt) + " líder=" + leader().nodeId());
    }

    private NgrrdStorageNode restartTarget() throws IOException {
        return harness.startStorageNode(targetIndex);
    }

    /**
     * Separa o defeito de um problema do harness: o líder e um cliente novo já veem o dono novo, e ele aceita escrita e
     * leitura da mesma série por esse outro cliente. A amostra é anterior às do caso, então não as torna atrasadas.
     */
    private void proveNewOwnerServes(int series) throws InterruptedException {
        String ownerAtLeader = leader().catalog().placementStrong(key(series)).orElseThrow().ownerNodeId();
        assertNotEquals(targetId, ownerAtLeader, "dono no líder");
        // Nas versões em que o cliente replica o catálogo, find() pode responder por uma réplica ainda atrasada.
        long startedAt = System.nanoTime();
        String firstSeen = reader.find(key(series)).map(SeriesInfo::ownerNodeId).orElse("ausente");
        await("cliente novo vê o dono do líder", () -> reader.find(key(series)).map(SeriesInfo::ownerNodeId)
                .filter(ownerAtLeader::equals).isPresent());
        report("setup", "find do cliente novo: primeira resposta=" + firstSeen + ", dono do líder em ms="
                + elapsedMs(startedAt));
        write(readerHandle(series), series, PROOF_INDEX);
        assertTrue(readIndexes(series).contains(PROOF_INDEX), "o dono novo deveria atender outro cliente");
        report("setup", "série " + series + ": líder e cliente novo veem " + ownerAtLeader
                + ", que atende escrita e leitura de outro cliente");
    }

    private Map<String, Long> samplesWrittenByNode() {
        return new TreeMap<>(aliveNodes().stream().collect(Collectors.toMap(NgrrdStorageNode::nodeId,
                node -> node.metricsSnapshot().samplesWritten())));
    }

    private static Map<String, Long> delta(Map<String, Long> before, Map<String, Long> after) {
        Map<String, Long> delta = new TreeMap<>();
        after.forEach((node, count) -> delta.put(node, count - before.getOrDefault(node, 0L)));
        return delta;
    }

    private static void await(String description, BooleanSupplier condition) throws InterruptedException {
        long startedAt = System.nanoTime();
        while (!condition.getAsBoolean()) {
            assertTrue(elapsedMs(startedAt) < SETUP_TIMEOUT.toMillis(), "não aconteceu a tempo: " + description);
            Thread.sleep(100L);
        }
    }

    // ------------------------------------------------------------------ séries

    private static Map<String, String> tags(int series) {
        return Map.of("deviceId", "ds" + series, "interfaceId", "eth0", "region", "br-sp", "vendor", "x",
                "role", "core");
    }

    private static String key(int series) {
        return "device:ds" + series + "/iface:eth0";
    }

    private static String objectKey(int series) {
        return "series/" + key(series) + ".ngrr";
    }

    private static void write(NgrrdHandle handle, int series, int index) {
        handle.write("in_octets", new Sample(BASE_TS + index * STEP_MS, (double) series * SERIES_FACTOR + index));
    }

    private static TreeSet<Integer> expectedIndexes(int count) {
        return IntStream.range(FIRST_INDEX, FIRST_INDEX + count).boxed().collect(Collectors.toCollection(TreeSet::new));
    }

    private NgrrdHandle readerHandle(int series) {
        return readerHandles.computeIfAbsent(series, ignored -> reader.open(yaml, tags(series)));
    }

    /** Índices gravados no dono atual da série, lidos por um cliente que nunca falou com o nó antigo. */
    private TreeSet<Integer> readIndexes(int series) {
        NgrrdHandle handle = readerHandle(series);
        handle.checkpoint();
        return readIndexes(handle, series);
    }

    private static TreeSet<Integer> readIndexes(NgrrdHandle handle, int series) {
        SeriesResult result = handle.read("in_bps", new ViewQuery(Duration.ofMillis(WINDOW_STEPS * STEP_MS),
                (int) (STEP_MS / 1_000L), ConsolidationFunction.AVERAGE, 1_000), BASE_TS + WINDOW_STEPS * STEP_MS);
        TreeSet<Integer> indexes = new TreeSet<>();
        for (DataPoint point : result.points()) {
            if (Double.isNaN(point.value())) {
                continue;
            }
            double index = point.value() - (double) series * SERIES_FACTOR;
            assertTrue(index >= 0 && index < SERIES_FACTOR && index == Math.rint(index),
                    "valor que nenhuma amostra da série " + series + " tem: " + point);
            assertTrue(indexes.add((int) index), "índice em dois passos da série " + series + ": " + point);
        }
        return indexes;
    }

    /** Milissegundos até a amostra {@code index} ser lida no dono novo, ou {@code -1} se não aparecer em {@code limit}. */
    private long awaitValue(int series, int index, Duration limit) throws InterruptedException {
        long startedAt = System.nanoTime();
        do {
            if (readIndexes(series).contains(index)) {
                return elapsedMs(startedAt);
            }
            Thread.sleep(100L);
        } while (elapsedMs(startedAt) < limit.toMillis());
        return -1L;
    }

    /** {@code SPILL}, nas versões que a têm. */
    private static Optional<BufferFullPolicy> spillPolicy() {
        return Arrays.stream(BufferFullPolicy.values()).filter(policy -> policy.name().equals("SPILL")).findFirst();
    }

    // ------------------------------------------------------------------ arquivos

    private static void copyTree(Path source, Path destination) throws IOException {
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : paths.toList()) {
                Path copy = destination.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(copy);
                } else {
                    Files.copy(path, copy, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    private static long countFiles(Path root) {
        if (!Files.exists(root)) {
            return 0L;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).count();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ------------------------------------------------------------------ tipos de apoio

    @FunctionalInterface
    private interface ThrowingAction {
        void run() throws Exception;
    }

    /** Aplica o contorno à série e devolve o handle a usar dali em diante. */
    @FunctionalInterface
    private interface WorkaroundAction {
        NgrrdHandle apply(Subject subject, int series, NgrrdHandle handle) throws Exception;
    }

    private record Workaround(String name, WorkaroundAction action) { }

    private record Outcome(boolean finished, long elapsedMs, Throwable failure) {

        boolean succeeded() {
            return finished && failure == null;
        }

        @Override
        public String toString() {
            String result = !finished ? "NÃO TERMINOU" : failure == null ? "ok" : "lançou " + describe(failure);
            return result + " em " + elapsedMs + " ms";
        }
    }

    private static String describe(Throwable failure) {
        return failure instanceof NgrrdClusterException e
                ? "NgrrdClusterException[" + e.code() + "] " + e.getMessage() : String.valueOf(failure);
    }

    /** Cliente de um contorno, com uma série sem amostra presa e outra com. */
    private static final class Subject {
        private final String name;
        private final Path dataDir;
        private final int idleSeries;
        private final int stuckSeries;
        private volatile NgrrdClusterClient client;
        private NgrrdHandle idleHandle;
        private NgrrdHandle stuckHandle;

        private Subject(String name, Path dataDir, NgrrdClusterClient client, int idleSeries, int stuckSeries) {
            this.name = name;
            this.dataDir = dataDir;
            this.client = client;
            this.idleSeries = idleSeries;
            this.stuckSeries = stuckSeries;
        }
    }

    /** Duas séries no nó a drenar e uma sã, todas do mesmo cliente. */
    private final class BufferCase {
        private final NgrrdClusterClient client;
        private final int stuckSeries = onTarget.pop();
        private final int neighbourSeries = onTarget.pop();
        private final int healthySeries = elsewhere.pop();
        private final NgrrdHandle stuck;
        private final NgrrdHandle neighbour;
        private final NgrrdHandle healthy;

        private BufferCase(NgrrdClusterClient client) {
            this.client = client;
            this.stuck = openAndSettle(client, stuckSeries);
            this.neighbour = openAndSettle(client, neighbourSeries);
            this.healthy = openAndSettle(client, healthySeries);
        }
    }

    /** Escreve {@code count} amostras em sequência a partir de {@link #FIRST_INDEX}, até a primeira falha. */
    private static final class Writer {
        private final NgrrdClusterClient client;
        private final int series;
        private final int count;
        private final AtomicInteger accepted = new AtomicInteger();
        private volatile String failure;
        /** Maior espera de uma escrita aceita; só a thread do escritor grava. */
        private volatile long longestWriteMs;
        private NgrrdHandle handle;
        private Thread thread;

        private Writer(NgrrdClusterClient client, int series, int count) {
            this.client = client;
            this.series = series;
            this.count = count;
        }

        private void start() {
            thread = Thread.ofVirtual().start(() -> {
                try {
                    for (int i = 0; i < count; i++) {
                        long startedAt = System.nanoTime();
                        write(handle, series, FIRST_INDEX + i);
                        longestWriteMs = Math.max(longestWriteMs, elapsedMs(startedAt));
                        accepted.incrementAndGet();
                    }
                } catch (RuntimeException e) {
                    failure = describe(e);
                }
            });
        }

        private boolean isRunning() {
            return thread.isAlive();
        }

        private void join() throws InterruptedException {
            assertTrue(thread.join(OPERATION_CEILING), "escritor da série " + series + " não terminou");
        }
    }

    /** Conta os registros de log do cliente por nível e mensagem (sem os números). */
    private static final class ClientLogs extends Handler {
        private final Logger logger = Logger.getLogger("dev.nishisan.utils.oss.cluster.client");
        private final Map<String, LongAdder> counts = new ConcurrentHashMap<>();

        private void attach() {
            logger.addHandler(this);
        }

        private void detach() {
            logger.removeHandler(this);
        }

        private void print(String label) {
            new TreeMap<>(counts).forEach((message, count) -> report(label, "log x" + count + " " + message));
        }

        @Override
        public void publish(LogRecord record) {
            String message = String.valueOf(record.getMessage()).replaceAll("\\d+", "#");
            String cause = record.getThrown() == null ? ""
                    : " | causa: " + describe(record.getThrown()).replaceAll("\\d+", "#");
            counts.computeIfAbsent(record.getLevel() + " " + message + cause, ignored -> new LongAdder()).increment();
        }

        @Override
        public void flush() {
            // Nada em buffer.
        }

        @Override
        public void close() {
            detach();
        }
    }
}
