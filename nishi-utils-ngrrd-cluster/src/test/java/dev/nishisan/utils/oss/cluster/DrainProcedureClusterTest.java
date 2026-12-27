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
import dev.nishisan.utils.oss.cluster.admin.NgrrdClusterAdminCli;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.ReleaseResult;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Procedimento de drenar e desligar um storage com a coleta em andamento, só com o que o operador e a aplicação têm:
 * a CLI administrativa e a API pública do cliente. O catálogo interno dos nós não decide nenhum passo.
 *
 * <p>Dois clientes gravam sem parar, um confirmando por {@code flushAll()} e o outro por {@code mark()}, em séries
 * frequentes, esparsas (período maior que a drenagem inteira) e ociosas (abertas para escrita, sem amostra até o nó
 * sair). Dois clientes só leem. Cada amostra codifica a série e o próprio índice: a leitura final, feita por um cliente
 * novo no dono novo, diz exatamente quais índices faltam. As medições saem em linhas {@code DRAIN_PROC}.</p>
 */
@Timeout(value = 600, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class DrainProcedureClusterTest {

    private static final int STORAGE_NODE_COUNT = 3;
    private static final Duration STATUS_REPORT_INTERVAL = Duration.ofSeconds(2);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration RETRY_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration STEP_LIMIT = Duration.ofSeconds(120);
    private static final Duration FREQUENT_PERIOD = Duration.ofMillis(200);
    private static final Duration SPARSE_PERIOD = Duration.ofSeconds(35);
    /** Cobre pelo menos uma escrita de cada série esparsa. */
    private static final Duration AFTER_STOP = SPARSE_PERIOD.plusSeconds(5);
    private static final Duration CONFIRM_INTERVAL = Duration.ofMillis(500);
    private static final int FREQUENT_PER_CLIENT = 9;
    private static final int SPARSE_PER_CLIENT = 12;
    private static final int IDLE_PER_CLIENT = 6;
    private static final long STEP_MS = 300_000L;
    private static final long BASE_TS = 1_700_000_100_000L;
    private static final int WINDOW_STEPS = 4_000;
    private static final int SERIES_FACTOR = 10_000;
    /** Atraso normal de uma série frequente entre {@code write()} e a leitura, em amostras. */
    private static final int FREQUENT_BACKLOG_TOLERANCE = 20;

    private final List<NgrrdClusterClient> directClients = new CopyOnWriteArrayList<>();
    private final List<Collector> collectors = new ArrayList<>();
    private final Map<Integer, NgrrdHandle> verifierHandles = new ConcurrentHashMap<>();
    private NgrrdClusterTestHarness harness;
    private Path base;
    private String yaml;
    private String label;
    private int nextSeries;
    private int targetIndex;
    private String targetId;
    private NgrrdClusterClient verifier;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws IOException {
        base = tempDir;
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"))
                .replace("type: COUNTER", "type: GAUGE");
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        for (Collector collector : collectors) {
            collector.stop();
        }
        directClients.forEach(NgrrdClusterClient::close);
        if (harness != null) {
            harness.close();
        }
    }

    /** Cenários a e c: espera a coleta passar por todas as séries, reabre as ociosas, trata os leitores e desliga. */
    @Test
    void procedimentoCompletoNaoPerdeAmostraNemParaAColeta() throws Exception {
        runFullProcedure("a", false, false);
    }

    /** Cenário d: o mesmo procedimento com o líder como nó drenado. */
    @Test
    void procedimentoCompletoComOLiderDrenado() throws Exception {
        runFullProcedure("d", true, false);
    }

    /** Variante: as séries esparsas são liberadas e reabertas, em vez de esperar a próxima coleta delas. */
    @Test
    void reabrirAsSeriesEsparsasDispensaEsperarAColetaDelas() throws Exception {
        runFullProcedure("a2", false, true);
    }

    /** Cenários b e e: desliga assim que o nó fica vazio; depois religa, conclui o procedimento e desliga de novo. */
    @Test
    void desligarCedoPrendeAmostrasEReligarONoAsEntrega() throws Exception {
        startCluster("b", false);
        Map<Stream, String> before = owners();
        drainAndAwaitEmpty();
        int[] acceptedAtStop = acceptedCounts();
        stopTarget();
        connectVerifier();
        activateIdleStreams();
        Thread.sleep(AFTER_STOP.toMillis());

        int stuckSeries = 0;
        int stuckSamples = 0;
        int healthyOnTargetSeries = 0;
        List<Stream> streams = streams();
        for (int i = 0; i < streams.size(); i++) {
            Stream stream = streams.get(i);
            int accepted = stream.accepted();
            int found = readIndexes(stream.series).size();
            if (accepted - found > FREQUENT_BACKLOG_TOLERANCE || (stream.cadence != Cadence.FREQUENT
                    && accepted > found)) {
                stuckSeries++;
                stuckSamples += accepted - found;
                report("presa " + stream + " aceitas=" + accepted + " no desligamento=" + acceptedAtStop[i] + " lidas="
                        + found + " confirmadas=" + stream.confirmed());
            } else if (before.get(stream).equals(targetId)) {
                healthyOnTargetSeries++;
            }
        }
        report("nó desligado cedo há " + AFTER_STOP + ": séries com amostra presa=" + stuckSeries + " amostras presas="
                + stuckSamples + " séries que saíram do nó e seguiram gravando=" + healthyOnTargetSeries);
        for (Collector collector : collectors) {
            report("cliente " + collector.name + " com o nó desligado cedo: " + collector.describe());
        }

        long returnedAt = System.nanoTime();
        harness.restartStorageNode(targetIndex);
        report("nó religado em ms=" + elapsedMs(returnedAt));
        Map<Stream, Integer> pending = streams.stream()
                .collect(Collectors.toMap(stream -> stream, Stream::accepted));
        await("amostras aceitas até a volta do nó confirmadas", () -> pending.entrySet().stream()
                .allMatch(entry -> entry.getKey().confirmed() >= entry.getValue()));
        report("todas as amostras aceitas até a volta confirmadas em ms=" + elapsedMs(returnedAt));
        report("status depois da volta\n" + cli("status").out());

        // O nó volta DRAINED: conclui o que faltou do procedimento e desliga de novo.
        awaitEmpty();
        awaitEveryStreamConfirmedFromNow(streams);
        awaitQuietTarget();
        stopTarget();
        Thread.sleep(AFTER_STOP.toMillis());
        long lost = finishAndCount(before);

        int stuck = stuckSamples;
        assertAll(
                () -> assertTrue(stuck > 0, "desligar cedo deveria prender amostras; sem isso o cenário não mede nada"),
                () -> assertEquals(0L, lost, "amostras perdidas depois de religar o nó"),
                () -> assertEquals(0L, writeErrors(), "erros de write()"));
    }

    /**
     * Mede quais chamadas do cliente, feitas com o nó antigo ainda ligado e sem amostra nova, fazem a próxima escrita
     * ir ao dono novo depois que o nó sai. Um handle por chamada, todos em séries que estavam no nó drenado.
     */
    @Test
    void medeQuaisChamadasEnsinamODonoNovoSemAmostraNova() throws Exception {
        label = "f";
        startNodes();
        NgrrdClusterClient client = connect("calls", builder -> { });
        NgrrdClusterClient restarting = connect("restarting", builder -> { });
        List<Integer> all = IntStream.range(0, 45).boxed().toList();
        Map<Integer, NgrrdHandle> handles = new LinkedHashMap<>();
        for (int series : all) {
            NgrrdHandle handle = client.open(yaml, tags(series));
            write(handle, series, 0);
            handle.flush();
            handles.put(series, handle);
        }
        chooseTarget(false);
        Map<Integer, String> ownerBySeries = ownersOf(client, all);
        List<Integer> onTarget = new ArrayList<>(all.stream()
                .filter(series -> targetId.equals(ownerBySeries.get(series))).toList());
        report("nó drenado=" + targetId + " séries nele=" + onTarget);

        Map<String, CallProbe> probes = new LinkedHashMap<>();
        probes.put("nada", (series, handle) -> handle);
        probes.put("escrita+flush (controle)", (series, handle) -> {
            write(handle, series, 1);
            handle.flush();
            return handle;
        });
        probes.put("checkpoint", (series, handle) -> {
            handle.checkpoint();
            return handle;
        });
        probes.put("flush", (series, handle) -> {
            handle.flush();
            return handle;
        });
        probes.put("flushAll", (series, handle) -> {
            client.flushAll();
            return handle;
        });
        probes.put("read", (series, handle) -> {
            readIndexes(handle, series);
            return handle;
        });
        probes.put("exists+find", (series, handle) -> {
            client.exists(key(series));
            client.find(key(series));
            return handle;
        });
        probes.put("open sem fechar", (series, handle) -> client.open(yaml, tags(series)));
        probes.put("release+open", (series, handle) -> {
            ReleaseResult result = client.release(List.of(key(series))).join();
            assertTrue(result.allReleased(), "release: " + result);
            return client.open(yaml, tags(series));
        });
        probes.put("close+open", (series, handle) -> {
            handle.close();
            return client.open(yaml, tags(series));
        });
        assertTrue(onTarget.size() > probes.size(), "séries demais fora do nó drenado: " + onTarget);

        int restartSeries = onTarget.removeFirst();
        NgrrdHandle restartHandle = restarting.open(yaml, tags(restartSeries));
        write(restartHandle, restartSeries, 1);
        restartHandle.flush();

        drainAndAwaitEmpty();
        Map<String, Integer> seriesByProbe = new LinkedHashMap<>();
        Map<String, NgrrdHandle> resulting = new LinkedHashMap<>();
        for (Map.Entry<String, CallProbe> probe : probes.entrySet()) {
            int series = onTarget.removeFirst();
            Map<SeriesStatus, Long> refusedBefore = targetNode().metricsSnapshot().errorsByStatus();
            AtomicReference<NgrrdHandle> result = new AtomicReference<>();
            Outcome outcome = bounded(() -> result.set(probe.getValue().apply(series, handles.get(series))));
            report("chamada [" + probe.getKey() + "] série=" + series + " " + outcome + " recusas do nó antigo="
                    + delta(refusedBefore, targetNode().metricsSnapshot().errorsByStatus()));
            seriesByProbe.put(probe.getKey(), series);
            resulting.put(probe.getKey(), result.get());
        }
        long restartedAt = System.nanoTime();
        restarting.close();
        ClientMetricsSnapshot closedMetrics = restarting.metrics();
        NgrrdClusterClient restarted = connectDirect("restarted", harness.nodes());
        resulting.put("reiniciar o cliente", restarted.open(yaml, tags(restartSeries)));
        seriesByProbe.put("reiniciar o cliente", restartSeries);
        report("chamada [reiniciar o cliente] ms=" + elapsedMs(restartedAt) + " samplesFailed no close="
                + closedMetrics.samplesFailed());

        stopTarget();
        connectVerifier();
        report("checkpoint() sem amostra pendente, com o nó desligado, no handle que fez checkpoint() antes: "
                + bounded(resulting.get("checkpoint")::checkpoint));
        report("checkpoint() sem amostra pendente, com o nó desligado, no handle que não fez nada: "
                + bounded(resulting.get("nada")::checkpoint));
        resulting.forEach((name, handle) -> write(handle, seriesByProbe.get(name), 5));
        Map<String, Long> arrivedMs = new LinkedHashMap<>();
        long writtenAt = System.nanoTime();
        while (elapsedMs(writtenAt) < 10_000L) {
            seriesByProbe.forEach((name, series) -> {
                if (!arrivedMs.containsKey(name) && readIndexes(series).contains(5)) {
                    arrivedMs.put(name, elapsedMs(writtenAt));
                }
            });
            Thread.sleep(200L);
        }
        seriesByProbe.keySet().forEach(name -> report("escrita com o nó desligado depois de [" + name + "]: "
                + (arrivedMs.containsKey(name) ? "chegou em ms=" + arrivedMs.get(name) : "PRESA")));
        report("métricas do cliente com o nó desligado " + client.metrics());

        harness.restartStorageNode(targetIndex);
        await("amostras presas entregues com o nó de volta", () -> seriesByProbe.values().stream()
                .allMatch(series -> readIndexes(series).contains(5)));
        report("nó religado: todas as amostras presas chegaram");

        assertAll(List.of("escrita+flush (controle)", "release+open", "close+open", "reiniciar o cliente").stream()
                .<Executable>map(name -> () -> assertTrue(arrivedMs.containsKey(name), name + " deveria ensinar o dono novo")));
    }

    // ------------------------------------------------------------------ procedimento

    private void runFullProcedure(String scenario, boolean drainLeader, boolean reopenSparse) throws Exception {
        startCluster(scenario, drainLeader);
        Map<Stream, String> before = owners();
        List<Integer> written = streams().stream().filter(stream -> stream.cadence != Cadence.IDLE)
                .map(stream -> stream.series).toList();
        List<Integer> frequent = streams().stream().filter(stream -> stream.cadence == Cadence.FREQUENT)
                .map(stream -> stream.series).toList();
        NgrrdClusterClient readerClient = connect("reader", builder -> { });
        ContinuousReader continuousReader = new ContinuousReader(readerClient, frequent);
        continuousReader.start();
        NgrrdClusterClient rareClient = connect("rare-reader", builder -> { });
        Map<Integer, NgrrdHandle> rareHandles = new LinkedHashMap<>();
        for (int series : written) {
            rareHandles.put(series, openReadOnly(rareClient, series));
            readIndexes(rareHandles.get(series), series);
        }

        long procedureAt = System.nanoTime();
        drainAndAwaitEmpty();
        report("passo drenar: ms=" + elapsedMs(procedureAt));

        long confirmAt = System.nanoTime();
        List<Stream> waiting = new ArrayList<>();
        List<Stream> reopening = new ArrayList<>();
        for (Stream stream : streams()) {
            boolean reopen = stream.cadence == Cadence.IDLE || (reopenSparse && stream.cadence == Cadence.SPARSE);
            (reopen ? reopening : waiting).add(stream);
        }
        long slowestReopenMs = 0L;
        for (int i = 0; i < reopening.size(); i++) {
            slowestReopenMs = Math.max(slowestReopenMs, reopening.get(i).reopen(i % 2 == 0));
        }
        report("passo reabrir: séries=" + reopening.size() + " mais lenta ms=" + slowestReopenMs + " total ms="
                + elapsedMs(confirmAt));
        awaitEveryStreamConfirmedFromNow(waiting);
        report("passo confirmar: séries=" + waiting.size() + " ms=" + elapsedMs(confirmAt));

        // Leitores: uma leitura por handle, ou fechar e abrir; um terço fica sem tratamento, para medir o desvio.
        List<Integer> movedReads = written.stream().filter(series -> targetId.equals(ownerBefore(before, series)))
                .toList();
        Map<Integer, String> treatment = new LinkedHashMap<>();
        for (int i = 0; i < movedReads.size(); i++) {
            int series = movedReads.get(i);
            switch (i % 3) {
                case 0 -> {
                    readIndexes(rareHandles.get(series), series);
                    treatment.put(series, "uma leitura antes");
                }
                case 1 -> {
                    rareHandles.get(series).close();
                    rareHandles.put(series, openReadOnly(rareClient, series));
                    treatment.put(series, "close+open antes");
                }
                default -> treatment.put(series, "sem tratamento");
            }
        }
        awaitQuietTarget();
        report("metrics do nó drenado antes de desligar\n" + firstLines(cli("metrics", targetId).out(), 21));
        report("procedimento até o desligamento ms=" + elapsedMs(procedureAt));
        stopTarget();

        AtomicInteger treatedFailures = new AtomicInteger();
        AtomicInteger recoveryFailures = new AtomicInteger();
        List<Thread> rareReads = new ArrayList<>();
        treatment.forEach((series, how) -> rareReads.add(Thread.ofVirtual().start(() -> {
            Outcome read = bounded(() -> readIndexes(rareHandles.get(series), series));
            report("leitor de handle ocioso [" + how + "] série=" + series + " com o nó desligado: " + read);
            if (how.equals("sem tratamento")) {
                NgrrdHandle stale = rareHandles.get(series);
                Outcome recovered = bounded(() -> {
                    stale.close();
                    readIndexes(openReadOnly(rareClient, series), series);
                });
                report("leitor de handle ocioso [" + how + "] série=" + series + " depois de close+open: " + recovered);
                if (!recovered.succeeded()) {
                    recoveryFailures.incrementAndGet();
                }
            } else if (!read.succeeded()) {
                treatedFailures.incrementAndGet();
            }
        })));
        activateIdleStreams();
        Thread.sleep(AFTER_STOP.toMillis());
        for (Thread thread : rareReads) {
            thread.join();
        }
        report("status com o nó desligado\n" + cli("status").out());
        for (Collector collector : collectors) {
            report("cliente " + collector.name + " com o nó desligado: " + collector.describe());
        }
        connectVerifier();
        report("criar série nova com o nó desligado: " + bounded(() -> verifier.open(yaml, tags(9_000))));
        if (drainLeader) {
            long returnedAt = System.nanoTime();
            harness.restartStorageNode(targetIndex);
            await("nó de volta alcançável no status", () -> {
                CliRun status = cli("status");
                return status.exitCode() == 0 && status.nodeColumns(targetId).size() > 2
                        && status.nodeColumns(targetId).get(2).equals("true");
            });
            report("nó religado e alcançável em ms=" + elapsedMs(returnedAt) + "\n" + cli("status").out());
            report("criar série nova com o nó de volta: " + bounded(() -> verifier.open(yaml, tags(9_001))));
            CliRun activate = cli("activate", targetId);
            report("activate rc=" + activate.exitCode() + "\n" + activate.out() + activate.err());
            Thread.sleep(5_000L);
        } else {
            CliRun forget = cli("forget-node", targetId);
            report("forget-node rc=" + forget.exitCode() + "\n" + forget.out() + forget.err());
            report("criar série nova depois do forget-node: " + bounded(() -> verifier.open(yaml, tags(9_001))));
            report("status depois do forget-node\n" + cli("status").out());
        }
        continuousReader.stop();
        long lost = finishAndCount(before);

        assertAll(
                () -> assertEquals(0L, lost, "amostras perdidas"),
                () -> assertEquals(0L, writeErrors(), "erros de write()"),
                () -> assertEquals(0, continuousReader.errors.size(), "erros do leitor contínuo: "
                        + continuousReader.errors),
                () -> assertEquals(0, treatedFailures.get(), "leituras com handle tratado antes do desligamento"),
                () -> assertEquals(0, recoveryFailures.get(), "leituras depois de fechar e reabrir o handle"));
    }

    /** {@code drain} pela CLI e espera do nó vazio; repete {@code rebalance} se o ciclo terminar com o nó em DRAINING. */
    private void drainAndAwaitEmpty() throws InterruptedException {
        report("status antes\n" + cli("status").out());
        CliRun drain = cli("drain", targetId);
        report("drain rc=" + drain.exitCode() + "\n" + drain.out() + drain.err());
        assertEquals(0, drain.exitCode(), drain.err());
        awaitEmpty();
    }

    /**
     * Critério do operador, em duas consultas seguidas separadas por mais que o intervalo de relatório de status: nó
     * {@code DRAINED} com {@code SERIES} 0, nenhuma migração em curso, e os demais alcançáveis com a réplica do catálogo
     * em dia. Depois, {@code metrics} do próprio nó com {@code SERIES: 0}.
     */
    private void awaitEmpty() throws InterruptedException {
        long startedAt = System.nanoTime();
        long lastTriggerAt = System.nanoTime();
        int consecutive = 0;
        CliRun status = null;
        while (consecutive < 2) {
            assertTrue(elapsedMs(startedAt) < STEP_LIMIT.toMillis(), "nó não esvaziou em " + STEP_LIMIT + ": " + status);
            status = cli("status");
            consecutive = showsEmptyTarget(status) ? consecutive + 1 : 0;
            if (consecutive == 0 && elapsedMs(lastTriggerAt) > 15_000L) {
                report("rebalance\n" + cli("rebalance").out());
                lastTriggerAt = System.nanoTime();
            }
            Thread.sleep(STATUS_REPORT_INTERVAL.toMillis() + 500L);
        }
        report("nó vazio em ms=" + elapsedMs(startedAt) + "\n" + status.out());
        CliRun metrics = cli("metrics", targetId);
        assertTrue(metrics.out().contains("SERIES: 0" + System.lineSeparator()), metrics.out());
        List<Integer> stillThere = streams().stream().map(stream -> stream.series)
                .filter(series -> targetNode().volume().storage().get("series/" + key(series) + ".ngrr").isPresent())
                .toList();
        assertTrue(stillThere.isEmpty(), "a saída da CLI disse vazio, mas há imagens no nó: " + stillThere);
    }

    private boolean showsEmptyTarget(CliRun status) {
        if (status.exitCode() != 0 || !status.out().contains("MIGRACOES EM CURSO: 0")) {
            return false;
        }
        for (NgrrdStorageNode node : harness.nodes()) {
            List<String> columns = status.nodeColumns(node.nodeId());
            if (columns.size() < 12) {
                return false;
            }
            boolean ready = node.nodeId().equals(targetId)
                    ? columns.get(1).equals("DRAINED") && columns.get(3).equals("0")
                    : columns.get(2).equals("true") && List.of("lider", "0").contains(columns.get(11));
            if (!ready) {
                return false;
            }
        }
        return true;
    }

    /** Cada série precisa de uma amostra aceita depois deste instante e confirmada pelo cliente dela. */
    private void awaitEveryStreamConfirmedFromNow(List<Stream> streams) throws InterruptedException {
        Map<Stream, Integer> acceptedBefore = streams.stream()
                .collect(Collectors.toMap(stream -> stream, Stream::accepted));
        await("uma amostra nova confirmada por série", () -> acceptedBefore.entrySet().stream()
                .allMatch(entry -> entry.getKey().confirmed() > entry.getValue()));
    }

    /** Conferência extra: o nó drenado não recusa nem recebe mais nada enquanto a coleta segue. */
    private void awaitQuietTarget() throws InterruptedException {
        var first = targetNode().metricsSnapshot();
        Thread.sleep(3_000L);
        var second = targetNode().metricsSnapshot();
        report("nó drenado em 3 s de coleta: lotes=" + (second.writeBatches() - first.writeBatches()) + " leituras="
                + (second.reads() - first.reads()) + " recusas=" + delta(first.errorsByStatus(), second.errorsByStatus()));
    }

    private void stopTarget() throws InterruptedException {
        long startedAt = System.nanoTime();
        targetNode().close();
        long closedMs = elapsedMs(startedAt);
        await("líder entre os nós vivos", () -> aliveNodes().stream().anyMatch(NgrrdStorageNode::isLeader));
        report("nó " + targetId + " desligado em ms=" + closedMs + " líder em ms=" + elapsedMs(startedAt));
    }

    private void activateIdleStreams() {
        streams().stream().filter(stream -> stream.cadence == Cadence.IDLE).forEach(Stream::activate);
    }

    /** Para a coleta, espera a última confirmação e lê tudo por um cliente novo. Devolve as amostras perdidas. */
    private long finishAndCount(Map<Stream, String> before) throws InterruptedException {
        for (Collector collector : collectors) {
            collector.stop();
            report("cliente " + collector.name + " no fim: " + collector.describe());
        }
        Map<Integer, String> after = ownersOf(verifier, streams().stream().map(stream -> stream.series).toList());
        long lost = 0L;
        Map<String, GroupTotals> groups = new TreeMap<>();
        for (Stream stream : streams()) {
            TreeSet<Integer> found = readIndexes(stream.series);
            TreeSet<Integer> missing = IntStream.range(0, stream.accepted()).boxed()
                    .collect(Collectors.toCollection(TreeSet::new));
            missing.removeAll(found);
            lost += missing.size();
            boolean moved = before.get(stream).equals(targetId);
            report("série " + stream + " dono antes=" + before.get(stream) + " dono depois=" + after.get(stream.series)
                    + " aceitas=" + stream.accepted() + " confirmadas=" + stream.confirmed() + " lidas=" + found.size()
                    + " ausentes=" + missing + " maior espera até confirmar ms=" + stream.longestConfirmationMs()
                    + " maior intervalo entre confirmações ms=" + stream.longestGapMs());
            groups.computeIfAbsent(stream.cadence + (moved ? " do nó drenado" : " dos outros nós"),
                    ignored -> new GroupTotals()).add(stream, found.size(), missing.size());
        }
        groups.forEach((name, totals) -> report("RESUMO " + name + ": " + totals));
        report("RESUMO erros de write()=" + writeErrors() + " perdidas=" + lost);
        return lost;
    }

    private long writeErrors() {
        return collectors.stream().mapToLong(collector -> collector.writeErrors.values().stream()
                .mapToLong(LongAdder::sum).sum()).sum();
    }

    // ------------------------------------------------------------------ cluster

    private void startNodes() throws IOException {
        harness = NgrrdClusterTestHarness.start(base, STORAGE_NODE_COUNT, builder -> builder
                .statusReportInterval(STATUS_REPORT_INTERVAL)
                .rebalanceInterval(Duration.ofSeconds(5))
                .maxConcurrentMigrations(1)
                .migrationBytesPerSecond(600_000L));
        harness.awaitLeader();
        harness.awaitNodeStatuses(STORAGE_NODE_COUNT);
    }

    private void startCluster(String scenario, boolean drainLeader) throws Exception {
        label = scenario;
        startNodes();
        collectors.add(new Collector("barrier", connect("barrier", builder -> { }), false));
        collectors.add(new Collector("marks",
                connect("marks", builder -> builder.writeFailureReporting(WriteFailureReporting.MARKS)), true));
        for (Collector collector : collectors) {
            collector.openStreams();
        }
        chooseTarget(drainLeader);
        for (Collector collector : collectors) {
            collector.start();
        }
        Map<Stream, String> owners = owners();
        Map<String, Long> onTarget = new TreeMap<>(owners.entrySet().stream()
                .filter(entry -> entry.getValue().equals(targetId))
                .collect(Collectors.groupingBy(entry -> entry.getKey().collector.name + "/" + entry.getKey().cadence,
                        Collectors.counting())));
        report("nó drenado=" + targetId + " líder=" + harness.leaderNode().nodeId() + " séries nele=" + onTarget
                + " de " + owners.size());
        for (Collector collector : collectors) {
            for (Cadence cadence : Cadence.values()) {
                assertTrue(onTarget.containsKey(collector.name + "/" + cadence), "nó drenado sem série " + cadence
                        + " do cliente " + collector.name);
            }
        }
        Thread.sleep(3_000L);
    }

    private void chooseTarget(boolean leader) {
        String leaderId = harness.leaderNode().nodeId();
        targetIndex = IntStream.range(0, STORAGE_NODE_COUNT)
                .filter(i -> harness.nodes().get(i).nodeId().equals(leaderId) == leader).findFirst().orElseThrow();
        targetId = targetNode().nodeId();
    }

    private NgrrdStorageNode targetNode() {
        return harness.nodes().get(targetIndex);
    }

    private List<NgrrdStorageNode> aliveNodes() {
        List<NgrrdStorageNode> nodes = new ArrayList<>(harness.nodes());
        nodes.remove(targetIndex);
        return nodes;
    }

    private NgrrdClusterClient connect(String name, Consumer<NgrrdClusterConfig.Builder> customize) {
        return harness.connectClient(builder -> customize.accept(shortTimeouts(builder).clientId("client-" + name)));
    }

    private static NgrrdClusterConfig.Builder shortTimeouts(NgrrdClusterConfig.Builder builder) {
        return builder.requestTimeout(REQUEST_TIMEOUT).retryTimeout(RETRY_TIMEOUT).closeTimeout(CLOSE_TIMEOUT);
    }

    /** Conecta sem as esperas do harness, que contam com todos os nós ligados. */
    private NgrrdClusterClient connectDirect(String name, List<NgrrdStorageNode> nodes) {
        NgrrdClusterClient client = NgrrdCluster.connect(shortTimeouts(NgrrdClusterConfig.builder())
                .clientId("client-" + name).peers(nodes.stream().map(DrainProcedureClusterTest::address).toList())
                .dataDir(base.resolve("direct-" + name)).build());
        directClients.add(client);
        return client;
    }

    private void connectVerifier() {
        verifier = connectDirect("verifier", aliveNodes());
    }

    private static String address(NgrrdStorageNode node) {
        return node.config().host() + ":" + node.config().port();
    }

    private Map<Stream, String> owners() {
        Map<Stream, String> owners = new LinkedHashMap<>();
        for (Stream stream : streams()) {
            owners.put(stream, stream.collector.client.find(key(stream.series)).orElseThrow().ownerNodeId());
        }
        return owners;
    }

    private static String ownerBefore(Map<Stream, String> owners, int series) {
        return owners.entrySet().stream().filter(entry -> entry.getKey().series == series).findFirst().orElseThrow()
                .getValue();
    }

    private static Map<Integer, String> ownersOf(NgrrdClusterClient client, List<Integer> seriesList) {
        return seriesList.stream().collect(Collectors.toMap(series -> series,
                series -> client.find(key(series)).orElseThrow().ownerNodeId()));
    }

    private List<Stream> streams() {
        return collectors.stream().flatMap(collector -> collector.streams.stream()).toList();
    }

    private int[] acceptedCounts() {
        return streams().stream().mapToInt(Stream::accepted).toArray();
    }

    /** Um comando da CLI real, entrando no cluster por um nó que não é o drenado. */
    private CliRun cli(String... command) {
        List<String> args = new ArrayList<>(List.of("--seed", address(aliveNodes().get(0))));
        args.addAll(Arrays.asList(command));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode = new NgrrdClusterAdminCli().run(args.toArray(String[]::new),
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8));
        CliRun run = new CliRun(exitCode, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
        if (exitCode != 0) {
            report("CLI " + String.join(" ", command) + " rc=" + exitCode + " " + run.err());
        }
        return run;
    }

    // ------------------------------------------------------------------ séries

    private static Map<String, String> tags(int series) {
        return Map.of("deviceId", "ds" + series, "interfaceId", "eth0", "region", "br-sp", "vendor", "x",
                "role", "core");
    }

    private static String key(int series) {
        return "device:ds" + series + "/iface:eth0";
    }

    private NgrrdHandle openReadOnly(NgrrdClusterClient client, int series) {
        return client.open(yaml, tags(series), Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));
    }

    private static void write(NgrrdHandle handle, int series, int index) {
        handle.write("in_octets", new Sample(BASE_TS + index * STEP_MS, (double) series * SERIES_FACTOR + index));
    }

    /** Índices no dono atual, por um cliente que nunca falou com o nó antigo. */
    private TreeSet<Integer> readIndexes(int series) {
        NgrrdHandle handle = verifierHandles.computeIfAbsent(series, ignored -> verifier.open(yaml, tags(series)));
        handle.checkpoint();
        return readIndexes(handle, series);
    }

    private static TreeSet<Integer> readIndexes(NgrrdHandle handle, int series) {
        SeriesResult result = handle.read("in_bps", new ViewQuery(Duration.ofMillis(WINDOW_STEPS * STEP_MS),
                (int) (STEP_MS / 1_000L), ConsolidationFunction.AVERAGE, 2 * WINDOW_STEPS), BASE_TS + WINDOW_STEPS * STEP_MS);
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

    // ------------------------------------------------------------------ apoio

    private void report(String message) {
        message.lines().forEach(line -> System.out.println("DRAIN_PROC [" + label + "] " + line));
    }

    private static String firstLines(String text, int count) {
        return text.lines().limit(count).collect(Collectors.joining("\n"));
    }

    private static long elapsedMs(long startedAtNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAtNanos);
    }

    private static void await(String description, BooleanSupplier condition) throws InterruptedException {
        long startedAt = System.nanoTime();
        while (!condition.getAsBoolean()) {
            assertTrue(elapsedMs(startedAt) < STEP_LIMIT.toMillis(), "não aconteceu a tempo: " + description);
            Thread.sleep(100L);
        }
    }

    private static Map<SeriesStatus, Long> delta(Map<SeriesStatus, Long> before, Map<SeriesStatus, Long> after) {
        Map<SeriesStatus, Long> delta = new TreeMap<>();
        after.forEach((status, count) -> {
            long change = count - before.getOrDefault(status, 0L);
            if (change != 0L) {
                delta.put(status, change);
            }
        });
        return delta;
    }

    /** Executa {@code action} e devolve o desfecho e a duração; os prazos do cliente limitam a espera. */
    private static Outcome bounded(ThrowingAction action) {
        long startedAt = System.nanoTime();
        try {
            action.run();
            return new Outcome(elapsedMs(startedAt), null);
        } catch (Throwable e) {
            return new Outcome(elapsedMs(startedAt), e);
        }
    }

    private static String describe(Throwable failure) {
        return failure instanceof NgrrdClusterException e
                ? "NgrrdClusterException[" + e.code() + "] " + e.getMessage() : String.valueOf(failure);
    }

    private enum Cadence { FREQUENT, SPARSE, IDLE }

    @FunctionalInterface
    private interface ThrowingAction {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface CallProbe {
        NgrrdHandle apply(int series, NgrrdHandle handle) throws Exception;
    }

    private record Outcome(long elapsedMs, Throwable failure) {

        boolean succeeded() {
            return failure == null;
        }

        @Override
        public String toString() {
            return (failure == null ? "ok" : "lançou " + describe(failure)) + " em " + elapsedMs + " ms";
        }
    }

    private record CliRun(int exitCode, String out, String err) {

        List<String> nodeColumns(String nodeId) {
            return out.lines().map(line -> List.of(line.trim().split("\\s+")))
                    .filter(columns -> columns.get(0).equals(nodeId)).findFirst().orElse(List.of());
        }
    }

    private static final class GroupTotals {
        private int series;
        private long accepted;
        private long confirmed;
        private long found;
        private long missing;
        private long longestConfirmationMs;
        private long longestGapMs;

        private void add(Stream stream, int foundSamples, int missingSamples) {
            series++;
            accepted += stream.accepted();
            confirmed += stream.confirmed();
            found += foundSamples;
            missing += missingSamples;
            longestConfirmationMs = Math.max(longestConfirmationMs, stream.longestConfirmationMs());
            longestGapMs = Math.max(longestGapMs, stream.longestGapMs());
        }

        @Override
        public String toString() {
            return "séries=" + series + " aceitas=" + accepted + " confirmadas=" + confirmed + " lidas=" + found
                    + " perdidas=" + missing + " maior espera até confirmar ms=" + longestConfirmationMs
                    + " maior intervalo entre confirmações ms=" + longestGapMs;
        }
    }

    /** Uma série gravada por um cliente: índices aceitos e confirmados, sempre um prefixo. */
    private final class Stream {
        private final Collector collector;
        private final int series;
        private final Cadence cadence;
        private final ReentrantLock lock = new ReentrantLock();
        private final List<Long> acceptedAt = new ArrayList<>();
        private NgrrdHandle handle;
        private int confirmed;
        private long nextDueAt;
        private long lastConfirmedAt;
        private long longestConfirmationMs;
        private long longestGapMs;

        private Stream(Collector collector, int series, Cadence cadence) {
            this.collector = collector;
            this.series = series;
            this.cadence = cadence;
        }

        private void openAndSettle() {
            handle = collector.client.open(yaml, tags(series));
            writeNext();
            handle.flush();
            confirm(1);
        }

        private void writeNext() {
            int index = acceptedAt.size();
            write(handle, series, index);
            acceptedAt.add(System.nanoTime());
        }

        private void schedule(Duration delay) {
            lock.lock();
            try {
                nextDueAt = System.nanoTime() + delay.toNanos();
            } finally {
                lock.unlock();
            }
        }

        private void activate() {
            schedule(Duration.ofMillis(50L * (series % 10)));
        }

        /** Grava se estiver na hora. Uma série em reabertura espera a próxima volta: a amostra atrasa, não se perde. */
        private void writeIfDue() {
            if (!lock.tryLock()) {
                return;
            }
            try {
                long now = System.nanoTime();
                if (nextDueAt == 0L || now - nextDueAt < 0L) {
                    return;
                }
                writeNext();
                nextDueAt = now + (cadence == Cadence.FREQUENT ? FREQUENT_PERIOD : SPARSE_PERIOD).toNanos();
            } finally {
                lock.unlock();
            }
        }

        /** Solta a rota da série no cliente e abre de novo, com a escrita dela parada. Devolve a duração. */
        private long reopen(boolean byRelease) {
            lock.lock();
            try {
                long startedAt = System.nanoTime();
                if (byRelease) {
                    ReleaseResult result = collector.client.release(List.of(key(series))).join();
                    assertTrue(result.allReleased(), "release de " + this + ": " + result);
                } else {
                    handle.close();
                }
                handle = collector.client.open(yaml, tags(series));
                return elapsedMs(startedAt);
            } finally {
                lock.unlock();
            }
        }

        private void confirm(int count) {
            lock.lock();
            try {
                if (count <= confirmed) {
                    return;
                }
                long now = System.nanoTime();
                longestConfirmationMs = Math.max(longestConfirmationMs,
                        TimeUnit.NANOSECONDS.toMillis(now - acceptedAt.get(confirmed)));
                if (confirmed > 1) {
                    longestGapMs = Math.max(longestGapMs, TimeUnit.NANOSECONDS.toMillis(now - lastConfirmedAt));
                }
                lastConfirmedAt = now;
                confirmed = count;
            } finally {
                lock.unlock();
            }
        }

        private int accepted() {
            lock.lock();
            try {
                return acceptedAt.size();
            } finally {
                lock.unlock();
            }
        }

        private int confirmed() {
            lock.lock();
            try {
                return confirmed;
            } finally {
                lock.unlock();
            }
        }

        private long longestConfirmationMs() {
            return longestConfirmationMs;
        }

        private long longestGapMs() {
            return longestGapMs;
        }

        @Override
        public String toString() {
            return series + "/" + collector.name + "/" + cadence;
        }
    }

    /** Um cliente de coleta: uma thread grava as séries na hora de cada uma e outra confirma o que foi aceito. */
    private final class Collector {
        private final String name;
        private final NgrrdClusterClient client;
        private final boolean marks;
        private final List<Stream> streams = new ArrayList<>();
        private final Map<String, LongAdder> writeErrors = new ConcurrentHashMap<>();
        private final Map<String, LongAdder> confirmationErrors = new ConcurrentHashMap<>();
        private volatile long longestWriteMs;
        private volatile boolean writing;
        private volatile boolean confirming;
        private Thread writer;
        private Thread confirmer;

        private Collector(String name, NgrrdClusterClient client, boolean marks) {
            this.name = name;
            this.client = client;
            this.marks = marks;
        }

        private void openStreams() {
            addStreams(Cadence.FREQUENT, FREQUENT_PER_CLIENT);
            addStreams(Cadence.SPARSE, SPARSE_PER_CLIENT);
            addStreams(Cadence.IDLE, IDLE_PER_CLIENT);
        }

        private void addStreams(Cadence cadence, int count) {
            for (int i = 0; i < count; i++) {
                Stream stream = new Stream(this, nextSeries++, cadence);
                stream.openAndSettle();
                streams.add(stream);
                if (cadence == Cadence.FREQUENT) {
                    stream.schedule(Duration.ZERO);
                } else if (cadence == Cadence.SPARSE) {
                    stream.schedule(SPARSE_PERIOD.multipliedBy(i).dividedBy(count));
                }
            }
        }

        private void start() {
            writing = true;
            confirming = true;
            writer = Thread.ofPlatform().name("collector-" + name).start(this::writeLoop);
            confirmer = Thread.ofPlatform().name("confirmer-" + name).start(this::confirmLoop);
        }

        private void writeLoop() {
            while (writing) {
                for (Stream stream : streams) {
                    long startedAt = System.nanoTime();
                    try {
                        stream.writeIfDue();
                    } catch (RuntimeException e) {
                        writeErrors.computeIfAbsent(describe(e), ignored -> new LongAdder()).increment();
                    }
                    longestWriteMs = Math.max(longestWriteMs, elapsedMs(startedAt));
                }
                pause(20L);
            }
        }

        private void confirmLoop() {
            while (confirming) {
                confirmOnce();
                pause(CONFIRM_INTERVAL.toMillis());
            }
        }

        private void confirmOnce() {
            Map<Stream, Integer> admitted = new LinkedHashMap<>();
            streams.forEach(stream -> admitted.put(stream, stream.accepted()));
            try {
                if (marks) {
                    client.mark().completion().whenComplete((result, failure) -> {
                        if (failure != null) {
                            confirmationFailed(describe(failure));
                        } else if (result.samplesFailed() != 0L) {
                            confirmationFailed("marca com amostras recusadas " + result.failuresByStatus());
                        } else {
                            admitted.forEach(Stream::confirm);
                        }
                    });
                } else {
                    client.flushAll();
                    admitted.forEach(Stream::confirm);
                }
            } catch (RuntimeException e) {
                confirmationFailed(describe(e));
            }
        }

        private void confirmationFailed(String reason) {
            confirmationErrors.computeIfAbsent(reason, ignored -> new LongAdder()).increment();
        }

        private String describe() {
            ClientMetricsSnapshot metrics = client.metrics();
            return "aceitas=" + streams.stream().mapToInt(Stream::accepted).sum() + " confirmadas="
                    + streams.stream().mapToInt(Stream::confirmed).sum() + " maior write() ms=" + longestWriteMs
                    + " erros de write()=" + writeErrors + " erros de confirmação=" + confirmationErrors
                    + " samplesEnqueued=" + metrics.samplesEnqueued() + " samplesSent=" + metrics.samplesSent()
                    + " samplesFailed=" + metrics.samplesFailed() + " bufferedSamples=" + metrics.bufferedSamples()
                    + " retriesByStatus=" + metrics.retriesByStatus() + " routes=" + metrics.routes() + " openHandles="
                    + metrics.openHandles();
        }

        private String describe(Throwable failure) {
            return DrainProcedureClusterTest.describe(failure);
        }

        /** Para de gravar e espera a confirmação de tudo o que foi aceito. */
        private void stop() throws InterruptedException {
            if (!confirming) {
                return;
            }
            writing = false;
            writer.join();
            long startedAt = System.nanoTime();
            while (elapsedMs(startedAt) < 20_000L
                    && streams.stream().anyMatch(stream -> stream.confirmed() < stream.accepted())) {
                Thread.sleep(100L);
            }
            confirming = false;
            confirmer.join();
        }
    }

    /** Lê sem parar, com handles somente leitura abertos antes da drenagem. */
    private final class ContinuousReader {
        private final Map<Integer, NgrrdHandle> handles = new LinkedHashMap<>();
        private final Map<String, LongAdder> errors = new ConcurrentHashMap<>();
        private long reads;
        private long longestReadMs;
        private volatile boolean reading = true;
        private Thread thread;

        private ContinuousReader(NgrrdClusterClient client, List<Integer> seriesList) {
            seriesList.forEach(series -> handles.put(series, openReadOnly(client, series)));
        }

        private void start() {
            thread = Thread.ofPlatform().name("continuous-reader").start(() -> {
                while (reading) {
                    handles.forEach((series, handle) -> {
                        Outcome read = bounded(() -> readIndexes(handle, series));
                        reads++;
                        longestReadMs = Math.max(longestReadMs, read.elapsedMs());
                        if (!read.succeeded()) {
                            errors.computeIfAbsent(describe(read.failure()), ignored -> new LongAdder()).increment();
                        }
                    });
                    pause(200L);
                }
            });
        }

        private void stop() throws InterruptedException {
            reading = false;
            thread.join();
            report("leitor contínuo: leituras=" + reads + " erros=" + errors + " maior leitura ms=" + longestReadMs);
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
