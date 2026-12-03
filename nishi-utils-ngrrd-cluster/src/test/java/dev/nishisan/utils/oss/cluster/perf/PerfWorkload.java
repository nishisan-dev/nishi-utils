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
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Carga de escrita do harness: abre N séries do formato {@code iface-traffic-blob} e escreve um passo (duas
 * amostras COUNTER por série) por iteração, seguido de {@code flushAll}. A latência da iteração é o tempo até a
 * última amostra ser confirmada pelo storage, que é o que o "tempo sem escrita" dos cenários de troca de líder
 * observa.
 */
final class PerfWorkload implements AutoCloseable {

    /** Uma iteração concluída (ou falha): instantes em {@code System.nanoTime()}. */
    record Iteration(long startNanos, long endNanos, boolean failed, long notOpenRetries) {
        long durationNanos() {
            return endNanos - startNanos;
        }
    }

    private static final long BASE_STEP_MS = 300_000L;
    /** Tentativas de cada OPEN da preparação (criação das séries) antes de desistir. */
    private static final int SETUP_OPEN_ATTEMPTS = 5;
    private static final long T0 = 1_700_000_000_000L - (1_700_000_000_000L % BASE_STEP_MS);

    private final NgrrdClusterClient client;
    private final List<NgrrdHandle> handles;
    private final ExecutorService pool;
    private final int writers;
    private int step;

    PerfWorkload(NgrrdClusterClient client, List<NgrrdHandle> handles, int writers) {
        this.client = client;
        this.handles = handles;
        this.writers = writers;
        this.pool = Executors.newFixedThreadPool(writers, runnable -> {
            Thread thread = new Thread(runnable, "perf-writer");
            thread.setDaemon(true);
            return thread;
        });
    }

    static String loadYaml() throws IOException {
        try (InputStream in = PerfWorkload.class.getResourceAsStream("/iface-traffic-blob.yaml")) {
            if (in == null) {
                throw new IOException("iface-traffic-blob.yaml não está no classpath de teste");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /**
     * Variante do {@code iface-traffic-blob} para o restart em escala: mesma estrutura (2 DS COUNTER, 2 RRAs, 3
     * séries de arquivo), com menos linhas ({@code 8640 → rows5m}, {@code 4320 → rows1h}) e outro nome. Reduz a
     * imagem da série em disco (de ~346 KB para ~12 KB com 288/168) para caber centenas de milhares de séries num
     * host só. O efeito do tamanho da imagem na reabertura fica fora desta variante (ver o README).
     */
    static String scaledYaml(String yaml, int rows5m, int rows1h) {
        String scaled = yaml.replace("name: iface-traffic-blob", "name: iface-traffic-perf-scale")
                .replace("rows: 8640", "rows: " + rows5m)
                .replace("rows: 4320", "rows: " + rows1h);
        if (scaled.equals(yaml) || !scaled.contains("rows: " + rows5m) || !scaled.contains("rows: " + rows1h)) {
            throw new IllegalStateException("iface-traffic-blob.yaml mudou: a variante de escala não se aplica");
        }
        return scaled;
    }

    static Map<String, String> tags(String prefix, int index) {
        return Map.of("deviceId", prefix + index, "interfaceId", "eth0", "region", "br-sp", "vendor", "x",
                "role", "core");
    }

    /**
     * Abre {@code count} séries com {@code parallelism} threads. {@code latenciesNanos}, se não for nulo, recebe a
     * latência de cada OPEN (índice = série) e a falha é final. Sem ele (preparação do cenário), uma falha de
     * cluster é repetida até {@link #SETUP_OPEN_ATTEMPTS} vezes: a criação em massa pode encontrar a criação de série
     * nova suspensa por um participante atrasado, e isso não é o que o cenário mede.
     */
    static List<NgrrdHandle> openAll(NgrrdClusterClient client, String yaml, String prefix, int count,
            int parallelism, boolean fenced, long[] latenciesNanos) throws Exception {
        ExecutorService openers = Executors.newFixedThreadPool(parallelism, runnable -> {
            Thread thread = new Thread(runnable, "perf-opener");
            thread.setDaemon(true);
            return thread;
        });
        try {
            List<Future<NgrrdHandle>> futures = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                final int index = i;
                futures.add(openers.submit(() -> {
                    if (latenciesNanos == null) {
                        return openForSetup(client, yaml, tags(prefix, index), fenced);
                    }
                    long start = System.nanoTime();
                    NgrrdHandle handle = PerfVersionAdapter.open(client, yaml, tags(prefix, index), fenced);
                    latenciesNanos[index] = System.nanoTime() - start;
                    return handle;
                }));
            }
            List<NgrrdHandle> handles = new ArrayList<>(count);
            for (Future<NgrrdHandle> future : futures) {
                handles.add(future.get());
            }
            return handles;
        } finally {
            openers.shutdownNow();
        }
    }

    private static NgrrdHandle openForSetup(NgrrdClusterClient client, String yaml, Map<String, String> tags,
            boolean fenced) throws InterruptedException {
        for (int attempt = 1; ; attempt++) {
            try {
                return PerfVersionAdapter.open(client, yaml, tags, fenced);
            } catch (NgrrdClusterException e) {
                if (attempt >= SETUP_OPEN_ATTEMPTS) {
                    throw e;
                }
                Thread.sleep(1000L * attempt);
            }
        }
    }

    int seriesCount() {
        return handles.size();
    }

    /** Amostras enviadas por iteração (2 por série). */
    long samplesPerIteration() {
        return 2L * handles.size();
    }

    /** Executa uma iteração; uma falha de escrita (exceção) é registrada, não propagada. */
    Iteration iterate() {
        long notOpenBefore = notOpenRetries();
        long start = System.nanoTime();
        boolean failed = false;
        try {
            int currentStep = step++;
            long ts = T0 + currentStep * BASE_STEP_MS;
            double value = 1_000d * (currentStep + 1);
            List<Callable<Void>> tasks = new ArrayList<>(writers);
            for (int w = 0; w < writers; w++) {
                final int offset = w;
                tasks.add(() -> {
                    for (int i = offset; i < handles.size(); i += writers) {
                        handles.get(i).write("in_octets", new Sample(ts, value));
                        handles.get(i).write("out_octets", new Sample(ts, value / 2));
                    }
                    return null;
                });
            }
            for (Future<Void> future : pool.invokeAll(tasks)) {
                future.get();
            }
            client.flushAll();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failed = true;
        } catch (ExecutionException | RuntimeException e) {
            failed = true;
        }
        long end = System.nanoTime();
        return new Iteration(start, end, failed, notOpenRetries() - notOpenBefore);
    }

    private long notOpenRetries() {
        return client.metrics().retriesByStatus().getOrDefault(SeriesStatus.NOT_OPEN, 0L);
    }

    /** Escreve em laço numa thread própria até {@link Runner#stop()}, guardando cada iteração. */
    Runner startRunner() {
        Runner runner = new Runner();
        runner.thread.start();
        return runner;
    }

    final class Runner {
        private final List<Iteration> iterations = new ArrayList<>();
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final Thread thread = new Thread(() -> {
            while (running.get()) {
                Iteration iteration = iterate();
                synchronized (iterations) {
                    iterations.add(iteration);
                }
            }
        }, "perf-runner");

        private Runner() {
            thread.setDaemon(true);
        }

        List<Iteration> stop() throws InterruptedException {
            running.set(false);
            thread.join();
            return snapshot();
        }

        List<Iteration> snapshot() {
            synchronized (iterations) {
                return List.copyOf(iterations);
            }
        }
    }

    @Override
    public void close() {
        pool.shutdownNow();
    }
}
