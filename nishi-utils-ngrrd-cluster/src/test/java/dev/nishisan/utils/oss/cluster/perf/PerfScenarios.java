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

package dev.nishisan.utils.oss.cluster.perf;

import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.protocol.Commands;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static dev.nishisan.utils.oss.cluster.perf.PerfSupport.integer;
import static dev.nishisan.utils.oss.cluster.perf.PerfSupport.max;
import static dev.nishisan.utils.oss.cluster.perf.PerfSupport.micros;
import static dev.nishisan.utils.oss.cluster.perf.PerfSupport.percentile;

/**
 * Os cenários do gate de desempenho da 8.16.0 (T12). Cada um sobe um cluster in-process novo, mede e emite uma
 * linha {@code NGRRD_PERF_RESULT}. Durações em milissegundos, com três casas.
 */
final class PerfScenarios {

    private static final int NODES = 3;

    private final Path base;
    private final boolean fenced;
    private final int writers = integer("writers", 4);
    private final boolean rebalance = Boolean.parseBoolean(PerfSupport.str("rebalance", "false"));
    /** Séries sondadas por nó dono pela {@link PerfCheckpointProbe}, e o intervalo entre as chamadas de cada uma. */
    private final int probesPerNode = integer("checkpointProbesPerNode", 2);
    private final long probeIntervalMs = integer("checkpointIntervalMs", 100);

    PerfScenarios(Path base, boolean fenced) {
        this.base = base;
        this.fenced = fenced;
    }

    /** Item 1: escrita contínua em regime (throughput e p99 de WRITE_BATCH). */
    void sustainedWrite() throws Exception {
        int series = integer("series", 3000);
        int warmupSec = integer("warmupSec", 10);
        int durationSec = integer("durationSec", 60);
        String yaml = PerfWorkload.loadYaml();
        try (PerfCluster cluster = PerfCluster.start(base.resolve("write"), NODES, rebalance)) {
            cluster.awaitStable();
            NgrrdClusterClient client = cluster.connectClient(fenced);
            List<NgrrdHandle> handles = PerfWorkload.openAll(client, yaml, "w", series,
                    integer("openParallelism", 16), fenced, null);
            try (PerfWorkload workload = new PerfWorkload(client, handles, writers)) {
                workload.iterate();
                client.flushAll();
                cluster.awaitPlacements(series);
                runFor(workload, warmupSec);

                PerfCheckpointProbe probe = new PerfCheckpointProbe(probes(cluster, handles), probeIntervalMs);
                ClientMetricsSnapshot before = client.metrics();
                long start = System.nanoTime();
                List<PerfWorkload.Iteration> iterations = runFor(workload, durationSec);
                long end = System.nanoTime();
                double elapsedSec = (end - start) / 1e9;
                ClientMetricsSnapshot after = client.metrics();
                probe.close();

                long[] durations = durations(iterations);
                Map<String, Object> result = PerfSupport.result("sustained-write", params(series));
                result.put("durationSec", Math.round(elapsedSec * 10) / 10.0);
                result.put("iterations", iterations.size());
                result.put("samples", iterations.size() * workload.samplesPerIteration());
                result.put("samplesPerSec", Math.round(iterations.size() * workload.samplesPerIteration() / elapsedSec));
                result.put("iterationP50Ms", micros(percentile(durations, 50)));
                result.put("iterationP99Ms", micros(percentile(durations, 99)));
                result.put("iterationMaxMs", micros(max(durations)));
                result.put("failedIterations", iterations.stream().filter(PerfWorkload.Iteration::failed).count());
                result.put("samplesFailed", after.samplesFailed() - before.samplesFailed());
                result.put("batchesSent", after.batchesSent() - before.batchesSent());
                // O histograma de RPC do cliente é cumulativo desde a conexão: o p99 inclui o aquecimento.
                putLatency(result, "writeBatch", after.rpcLatencyByCommand().get(Commands.WRITE_BATCH));
                probe.putStats(result, "checkpoint", PerfCheckpointProbe.overlapping(start, end));
                PerfSupport.emit(result);
            }
        }
    }

    /**
     * Item 2: rajada de OPEN de séries já existentes, por um cliente novo (sem rotas nem cache), logo depois de uma
     * troca de época. A troca de época é o ponto de extensão {@link PerfVersionAdapter#advanceEpoch}.
     */
    void openBurst() throws Exception {
        int openCount = integer("openCount", 10_000);
        int parallelism = integer("burstParallelism", 32);
        String yaml = PerfWorkload.loadYaml();
        try (PerfCluster cluster = PerfCluster.start(base.resolve("burst"), NODES, rebalance)) {
            cluster.awaitStable();
            NgrrdClusterClient creator = cluster.connectClient(fenced);
            List<NgrrdHandle> handles = PerfWorkload.openAll(creator, yaml, "b", openCount,
                    integer("openParallelism", 16), fenced, null);
            try (PerfWorkload workload = new PerfWorkload(creator, handles, writers)) {
                workload.iterate();
                cluster.awaitPlacements(openCount);
            }
            boolean epochAdvanced = PerfVersionAdapter.advanceEpoch(fenced);

            NgrrdClusterClient burstClient = cluster.connectClient(fenced);
            long[] latencies = new long[openCount];
            long start = System.nanoTime();
            PerfWorkload.openAll(burstClient, yaml, "b", openCount, parallelism, fenced, latencies);
            long totalNanos = System.nanoTime() - start;

            Map<String, Object> result = PerfSupport.result("open-burst", params(openCount));
            result.put("openCount", openCount);
            result.put("parallelism", parallelism);
            result.put("epochAdvanced", epochAdvanced);
            result.put("totalMs", micros(totalNanos));
            result.put("opensPerSec", Math.round(openCount / (totalNanos / 1e9)));
            result.put("openP50Ms", micros(percentile(latencies, 50)));
            result.put("openP99Ms", micros(percentile(latencies, 99)));
            result.put("openMaxMs", micros(max(latencies)));
            PerfSupport.emit(result);
        }
    }

    /**
     * Item 3: tempo até a escrita voltar ao regime depois do restart de um nó dono de séries. Na 8.15.0 o cliente
     * reabre as séries por OPEN depois de NOT_OPEN; na 8.16 o nó as reabre pelo journal.
     */
    void restartRecovery() throws Exception {
        restart(new RestartSpec("restart-recovery", "restart", integer("series", 2000), PerfWorkload.loadYaml(),
                PerfCluster.Options.DEFAULT, -1, integer("baselineSec", 15), integer("afterSec", 30),
                integer("recoveryTimeoutSec", 180), integer("openParallelism", 16)));
    }

    /**
     * Item 3 em escala: o mesmo restart com um nó dono de dezenas de milhares de séries, para comparar com a
     * referência de campo (reabertura de ~860 mil séries pelo cliente na 8.15). O limite é a criação das séries no
     * cluster in-process (dezenas por segundo, com fsync), e não a memória: o padrão de 40 mil séries (32 mil no nó
     * reiniciado) cria em ~8 min por execução, e o resultado é extrapolado por série. O nó 1 (não líder) recebe peso
     * {@code scaleWeight} na distribuição {@code WEIGHT} e fica com a maior parte das séries; o teto de handles
     * abertos de cada nó sobe acima do total, para que o LRU de handles não interfira; o prazo da inspeção da
     * criação sobe para a criação em massa concorrente (só afeta a preparação); a geometria é a variante
     * reduzida de {@link PerfWorkload#scaledYaml} (o disco de ~346 KB por série não caberia no host).
     */
    void restartScale() throws Exception {
        int series = integer("scaleSeries", 40_000);
        int weight = integer("scaleWeight", 8);
        String yaml = PerfWorkload.scaledYaml(PerfWorkload.loadYaml(), integer("scaleRows5m", 288),
                integer("scaleRows1h", 168));
        PerfCluster.Options options = new PerfCluster.Options(1, weight, series + series / 5,
                Duration.ofSeconds(integer("scaleInspectTimeoutSec", 8)));
        restart(new RestartSpec("restart-scale", "restart-scale", series, yaml, options, 1,
                integer("scaleBaselineSec", 30), integer("scaleAfterSec", 30),
                integer("scaleRecoveryTimeoutSec", 1800), integer("scaleOpenParallelism", 32)));
    }

    /**
     * Um restart medido: {@code victim} é o índice do nó derrubado (-1 = o primeiro não líder dono de séries);
     * {@code options} são as do cluster (peso e teto de handles no restart em escala).
     */
    private record RestartSpec(String scenario, String dir, int series, String yaml, PerfCluster.Options options,
            int victim, int baselineSec, int afterSec, int recoveryTimeoutSec, int openParallelism) {
    }

    private void restart(RestartSpec spec) throws Exception {
        int series = spec.series();
        try (PerfCluster cluster = PerfCluster.start(base.resolve(spec.dir()), NODES, rebalance, spec.options())) {
            cluster.awaitStable();
            if (spec.options().weightedNode() >= 0) {
                // Sem o status com o peso no líder, as primeiras séries seriam distribuídas por contagem.
                cluster.awaitDistribution(DistributionMode.WEIGHT);
            }
            NgrrdClusterClient client = cluster.connectClient(fenced);
            long createStart = System.nanoTime();
            List<NgrrdHandle> handles = PerfWorkload.openAll(client, spec.yaml(), "r", series,
                    spec.openParallelism(), fenced, null);
            long createNanos = System.nanoTime() - createStart;
            try (PerfWorkload workload = new PerfWorkload(client, handles, writers)) {
                workload.iterate();
                cluster.awaitPlacements(series);
                runFor(workload, integer("warmupSec", 5));

                int victim = spec.victim() >= 0 ? spec.victim() : pickNonLeaderOwner(cluster, series);
                if (victim == cluster.leaderIndex()) {
                    throw new IllegalStateException("o nó a reiniciar (storage-" + victim + ") é o líder");
                }
                String victimId = cluster.node(victim).nodeId();
                long victimSeries = cluster.node(cluster.leaderIndex()).catalog().placementsLocal().values().stream()
                        .filter(p -> p.isOwnedBy(victimId)).count();
                long heapUsedMb = heapUsedMb();
                PerfCheckpointProbe probe = new PerfCheckpointProbe(probes(cluster, handles), probeIntervalMs);
                PerfWorkload.Runner runner = workload.startRunner();
                Thread.sleep(spec.baselineSec() * 1000L);
                long opensBefore = openCount(client);
                long closeAt = System.nanoTime();
                cluster.stopNode(victim);
                long stoppedAt = System.nanoTime();
                NgrrdStorageNode restarted = cluster.startNode(victim);
                long startedAt = System.nanoTime();
                cluster.awaitStable();
                cluster.awaitLocalCatalog(victim, series);
                long readyAt = System.nanoTime();
                // Espera a recuperação (ou o teto) em vez de um tempo fixo: o resultado é justamente esse tempo.
                long deadline = System.nanoTime() + spec.recoveryTimeoutSec() * 1_000_000_000L;
                long baselineMedian = percentile(durations(runner.snapshot().stream()
                        .filter(it -> it.endNanos() < closeAt).toList()), 50);
                // Limiar de "regime": 3x a mediana de antes (mínimo 200 ms) e sem NOT_OPEN do cliente na iteração.
                long threshold = Math.max(3 * baselineMedian, 200_000_000L);
                long recoveredAt = recoveryInstant(runner.snapshot(), startedAt, threshold);
                while (recoveredAt < 0 && System.nanoTime() < deadline) {
                    Thread.sleep(500L);
                    recoveredAt = recoveryInstant(runner.snapshot(), startedAt, threshold);
                }
                Thread.sleep(spec.afterSec() * 1000L);
                List<PerfWorkload.Iteration> iterations = runner.stop();
                probe.close();
                long opensAfter = openCount(client);

                Map<String, Object> result = PerfSupport.result(spec.scenario(), params(series));
                result.put("victimSeries", victimSeries);
                result.put("createMs", micros(createNanos));
                result.put("createOpensPerSec", Math.round(series / (createNanos / 1e9)));
                result.put("heapUsedMbAfterCreate", heapUsedMb);
                result.put("baselineIterationP50Ms", micros(baselineMedian));
                result.put("regimeThresholdMs", micros(threshold));
                result.put("stopMs", micros(stoppedAt - closeAt));
                result.put("startMs", micros(startedAt - stoppedAt));
                result.put("restartMs", micros(startedAt - closeAt));
                result.put("meshAndCatalogReadyMs", micros(readyAt - startedAt));
                result.put("recoveryAfterStartMs", recoveredAt < 0 ? -1.0 : micros(recoveredAt - startedAt));
                result.put("recoveryAfterCloseMs", recoveredAt < 0 ? -1.0 : micros(recoveredAt - closeAt));
                result.put("recovered", recoveredAt >= 0);
                result.put("failedIterations", iterations.stream().filter(PerfWorkload.Iteration::failed).count());
                result.put("clientNotOpenRetries",
                        iterations.stream().mapToLong(PerfWorkload.Iteration::notOpenRetries).sum());
                // OPENs enviados pelo cliente da queda até o fim: a tempestade de reabertura na 8.15.0.
                result.put("clientOpensDuringRecovery", opensAfter - opensBefore);
                result.put("samplesFailed", client.metrics().samplesFailed());
                // Ack de CHECKPOINT: antes da queda; de todas as séries sondadas da queda em diante; das séries dos
                // outros nós no mesmo período; e das séries do nó reiniciado só depois do start (a reabertura delas).
                probe.putStats(result, "baselineCheckpoint", PerfCheckpointProbe.endedBefore(closeAt));
                probe.putStats(result, "checkpoint", PerfCheckpointProbe.overlapping(closeAt, Long.MAX_VALUE));
                probe.putStats(result, "checkpointHealthy", PerfCheckpointProbe.overlapping(closeAt, Long.MAX_VALUE)
                        .and(call -> !victimId.equals(call.ownerNodeId())));
                probe.putStats(result, "checkpointVictim",
                        call -> victimId.equals(call.ownerNodeId()) && call.startNanos() >= startedAt);
                // Contadores de reabertura do nó reiniciado: reopen.* só existem na 8.16 (journal).
                Map<String, Long> lifecycle = restarted.metricsSnapshot().lifecycleMetrics();
                if (lifecycle != null) {
                    lifecycle.forEach((key, value) -> {
                        if (key.startsWith("reopen.") || key.startsWith("notOpen.")) {
                            result.put("node." + key, value);
                        }
                    });
                    if (lifecycle.containsKey("reopen.fromJournal")) {
                        result.put("reopenFromJournal", lifecycle.get("reopen.fromJournal"));
                    }
                }
                PerfSupport.emit(result);
            }
        }
    }

    /** OPENs enviados por este cliente desde a conexão (contagem do histograma de RPC). */
    private static long openCount(NgrrdClusterClient client) {
        LatencySnapshot open = client.metrics().rpcLatencyByCommand().get(Commands.OPEN);
        return open == null ? 0L : open.count();
    }

    /** Heap ocupado depois de um GC, em MiB (diagnóstico da escala; o processo tem cluster e cliente juntos). */
    private static long heapUsedMb() {
        System.gc();
        Runtime runtime = Runtime.getRuntime();
        return (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024);
    }

    /**
     * Item 4: latência de escrita e tempo sem escrita numa troca de líder forçada (queda do líder) e no handback
     * (retorno do nó de maior prioridade). Duas linhas de resultado: {@code leader-switch} e {@code handback}.
     */
    void leaderSwitchAndHandback() throws Exception {
        int series = integer("series", 2000);
        int baselineSec = integer("baselineSec", 15);
        int degradedSec = integer("degradedSec", 10);
        int tailSec = integer("afterSec", 15);
        String yaml = PerfWorkload.loadYaml();
        try (PerfCluster cluster = PerfCluster.start(base.resolve("leader"), NODES, rebalance)) {
            cluster.awaitStable();
            NgrrdClusterClient client = cluster.connectClient(fenced);
            List<NgrrdHandle> handles = PerfWorkload.openAll(client, yaml, "l", series,
                    integer("openParallelism", 16), fenced, null);
            try (PerfWorkload creation = new PerfWorkload(client, handles, writers)) {
                creation.iterate();
                cluster.awaitPlacements(series);
                int oldLeader = cluster.leaderIndex();
                if (oldLeader < 0) {
                    throw new IllegalStateException("sem líder depois do assentamento");
                }
                // Só escreve nas séries que o líder NÃO possui: derrubar o líder também derruba os donos das séries
                // dele (sem rebalance elas ficam indisponíveis até o nó voltar, por desenho), e isso esconderia o
                // custo da troca de liderança em si.
                Map<String, SeriesPlacement> placements = cluster.node(oldLeader).catalog().placementsLocal();
                String leaderId = cluster.node(oldLeader).nodeId();
                List<NgrrdHandle> notOwnedByLeader = handles.stream()
                        .filter(h -> {
                            SeriesPlacement placement = placements.get(h.seriesKey());
                            return placement != null && !placement.isOwnedBy(leaderId);
                        })
                        .toList();
                try (PerfWorkload workload = new PerfWorkload(client, notOwnedByLeader, writers)) {
                    runFor(workload, integer("warmupSec", 5));

                    PerfCheckpointProbe probe = new PerfCheckpointProbe(probes(cluster, notOwnedByLeader),
                            probeIntervalMs);
                    PerfWorkload.Runner runner = workload.startRunner();
                    Thread.sleep(baselineSec * 1000L);

                    long switchAt = System.nanoTime();
                    cluster.stopNode(oldLeader);
                    cluster.await("novo líder entre os nós restantes", () -> {
                        int leader = cluster.leaderIndex();
                        return leader >= 0 && leader != oldLeader;
                    });
                    long newLeaderAt = System.nanoTime();
                    int newLeader = cluster.leaderIndex();
                    Thread.sleep(degradedSec * 1000L);

                    long returnAt = System.nanoTime();
                    cluster.startNode(oldLeader);
                    cluster.awaitStable();
                    long stableAt = System.nanoTime();
                    boolean leaderReturned = false;
                    long handbackAt = stableAt;
                    long handbackDeadline = System.nanoTime() + 90_000_000_000L;
                    while (System.nanoTime() < handbackDeadline) {
                        if (cluster.leaderIndex() == oldLeader) {
                            leaderReturned = true;
                            handbackAt = System.nanoTime();
                            break;
                        }
                        Thread.sleep(100L);
                    }
                    cluster.awaitStable();
                    long settledAt = System.nanoTime();
                    Thread.sleep(tailSec * 1000L);
                    List<PerfWorkload.Iteration> iterations = runner.stop();
                    probe.close();

                    long[] baseline = durations(iterations.stream().filter(it -> it.endNanos() < switchAt).toList());
                    Map<String, Object> common = params(series);
                    common.put("seriesWritten", notOwnedByLeader.size());
                    common.put("oldLeader", oldLeader);
                    common.put("newLeader", newLeader);
                    common.put("baselineIterationP50Ms", micros(percentile(baseline, 50)));
                    common.put("baselineIterationP99Ms", micros(percentile(baseline, 99)));
                    probe.putStats(common, "baselineCheckpoint", PerfCheckpointProbe.endedBefore(switchAt));

                    Map<String, Object> sw = PerfSupport.result("leader-switch", common);
                    sw.put("newLeaderElectedMs", micros(newLeaderAt - switchAt));
                    windowStats(sw, iterations, switchAt, newLeaderAt + 5_000_000_000L);
                    probe.putStats(sw, "checkpoint",
                            PerfCheckpointProbe.overlapping(switchAt, newLeaderAt + 5_000_000_000L));
                    PerfSupport.emit(sw);

                    Map<String, Object> hb = PerfSupport.result("handback", common);
                    hb.put("meshStableMs", micros(stableAt - returnAt));
                    hb.put("leaderReturned", leaderReturned);
                    hb.put("handbackMs", leaderReturned ? micros(handbackAt - returnAt) : -1.0);
                    windowStats(hb, iterations, returnAt, settledAt + 5_000_000_000L);
                    probe.putStats(hb, "checkpoint",
                            PerfCheckpointProbe.overlapping(returnAt, settledAt + 5_000_000_000L));
                    PerfSupport.emit(hb);
                }
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------

    /** Fim da primeira iteração limpa depois de {@code startedAt} seguida de três limpas; -1 se ainda não houve. */
    private static long recoveryInstant(List<PerfWorkload.Iteration> iterations, long startedAt, long threshold) {
        for (int i = 0; i + 3 < iterations.size(); i++) {
            PerfWorkload.Iteration it = iterations.get(i);
            if (it.startNanos() < startedAt || !clean(it, threshold)) {
                continue;
            }
            boolean sustained = true;
            for (int j = i + 1; j <= i + 3; j++) {
                sustained &= clean(iterations.get(j), threshold);
            }
            if (sustained) {
                return it.endNanos();
            }
        }
        return -1L;
    }

    private static boolean clean(PerfWorkload.Iteration it, long thresholdNanos) {
        return !it.failed() && it.notOpenRetries() == 0 && it.durationNanos() <= thresholdNanos;
    }

    /**
     * Estatística das iterações que se sobrepõem a {@code [fromNanos, toNanos]} (uma iteração presa durante a troca
     * termina depois da janela e precisa contar); {@code stallMs} = a mais lenta.
     */
    private static void windowStats(Map<String, Object> result, List<PerfWorkload.Iteration> iterations,
            long fromNanos, long toNanos) {
        List<PerfWorkload.Iteration> window = iterations.stream()
                .filter(it -> it.endNanos() >= fromNanos && it.startNanos() <= toNanos).toList();
        long[] durations = durations(window);
        result.put("windowIterations", window.size());
        result.put("windowP50Ms", micros(percentile(durations, 50)));
        result.put("windowP99Ms", micros(percentile(durations, 99)));
        result.put("stallMs", micros(max(durations)));
        result.put("failedIterations", window.stream().filter(PerfWorkload.Iteration::failed).count());
    }

    /**
     * Séries da sonda de checkpoint: até {@link #probesPerNode} de cada nó dono, tiradas de {@code handles} (as que
     * a carga escreve), com o dono lido do catálogo do líder.
     */
    private Map<NgrrdHandle, String> probes(PerfCluster cluster, List<NgrrdHandle> handles) {
        Map<String, SeriesPlacement> placements = cluster.node(cluster.leaderIndex()).catalog().placementsLocal();
        Map<String, Integer> perOwner = new HashMap<>();
        Map<NgrrdHandle, String> probes = new LinkedHashMap<>();
        for (NgrrdHandle handle : handles) {
            SeriesPlacement placement = placements.get(handle.seriesKey());
            if (placement == null) {
                continue;
            }
            String owner = placement.ownerNodeId();
            if (perOwner.merge(owner, 1, Integer::sum) <= probesPerNode) {
                probes.put(handle, owner);
            }
        }
        return probes;
    }

    private static int pickNonLeaderOwner(PerfCluster cluster, int series) {
        int leader = cluster.leaderIndex();
        Map<String, SeriesPlacement> placements = cluster.node(leader).catalog().placementsLocal();
        for (int i = 0; i < cluster.size(); i++) {
            if (i == leader) {
                continue;
            }
            String nodeId = cluster.node(i).nodeId();
            if (placements.values().stream().anyMatch(p -> p.isOwnedBy(nodeId))) {
                return i;
            }
        }
        throw new IllegalStateException("nenhum nó não-líder é dono de séries (" + series + " séries)");
    }

    private static List<PerfWorkload.Iteration> runFor(PerfWorkload workload, int seconds) {
        List<PerfWorkload.Iteration> iterations = new ArrayList<>();
        long deadline = System.nanoTime() + seconds * 1_000_000_000L;
        while (System.nanoTime() < deadline) {
            iterations.add(workload.iterate());
        }
        return iterations;
    }

    private static long[] durations(List<PerfWorkload.Iteration> iterations) {
        return iterations.stream().mapToLong(PerfWorkload.Iteration::durationNanos).toArray();
    }

    private static void putLatency(Map<String, Object> result, String name, LatencySnapshot latency) {
        LatencySnapshot snapshot = latency == null ? LatencySnapshot.EMPTY : latency;
        result.put(name + "Count", snapshot.count());
        result.put(name + "P50Ms", snapshot.p50Micros() / 1000.0);
        result.put(name + "P99Ms", snapshot.p99Micros() / 1000.0);
        result.put(name + "MaxMs", snapshot.maxMicros() / 1000.0);
    }

    private Map<String, Object> params(int series) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("series", series);
        params.put("nodes", NODES);
        params.put("writers", writers);
        params.put("rebalance", rebalance);
        return params;
    }
}
