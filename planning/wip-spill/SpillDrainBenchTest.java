package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.NodeBufferMetrics;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Medição, não teste de regressão: drenagem do spill de um nó A que voltou, com parte das séries já em outro dono B.
 * A métrica principal é o atraso das séries que continuam em A (as não redirecionadas), contra o ponto de 0%.
 *
 * <p>Pontos a adaptar se o spill mudar: {@link #newDispatcher} (montagem do dispatcher) e {@link Internals}
 * (métricas internas, por reflexão: o que não existir sai como {@code -}).</p>
 */
class SpillDrainBenchTest {

    private static final String A = "storage-a";
    private static final String B = "storage-b";
    private static final int SERIES = 100;
    private static final int CAPACITY = 10_000;
    private static final int BATCH = 500;
    private static final long TOTAL = 300_000L;
    /** Tempo de atendimento de um lote em cada nó (um lote em voo por nó). */
    private static final long SERVICE_MS = 10L;
    private static final Duration DRAIN_LIMIT = Duration.ofSeconds(300);
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40));

    /**
     * @param redirected percentual das séries de A que já é de B
     * @param downB      tempo de B fora do ar a partir da volta de A, em ms
     */
    private record Point(String name, int redirected, long downB) {
    }

    private static final Point[] POINTS = {
            new Point("referência", 0, 0),
            new Point("a: dois nós vivos", 5, 0),
            new Point("b: dois nós vivos", 50, 0),
            new Point("c: B fora do ar", 5, 35_000),
    };

    @TempDir
    Path tempDir;

    private int failures;

    @Test
    void measure() throws Exception {
        int repetitions = Integer.getInteger("spill.bench.repetitions", 3);
        // Descartada: carrega classes e compila.
        run(new Point("aquecimento", 5, 0), 0);
        log("| cenário | redir. | rep. | total ms | A: maior intervalo sem entrega ms | série de A: maior intervalo ms"
                + " | A: atraso p50 ms | p99 ms | máx ms | A entregue com B fora | maior espera por entrega de A com B"
                + " fora ms | fim após a volta de B ms | bytes escritos/dado | rotações | blocos gravados/300 mil | carga"
                + " | desfecho |");
        log("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|");
        for (int repetition = 1; repetition <= repetitions; repetition++) {
            for (Point point : POINTS) {
                run(point, repetition);
            }
        }
        log("fim");
        assertEquals(0, failures, "execuções com amostra perdida, fora de ordem ou sem entregar tudo");
    }

    /** Único ponto que conhece a montagem do dispatcher. */
    private WriteDispatcher newDispatcher(ClusterRpc rpc) {
        return new WriteDispatcher(rpc, new NoLookup(), RETRY, BATCH, Duration.ofMillis(10),
                new BufferLimit.Samples(CAPACITY), NgrrdClusterConfig.BufferFullPolicy.SPILL, Duration.ofSeconds(5),
                key -> true, (key, owner) -> { }, Clock.systemUTC(), null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, 2,
                new WriteDispatcher.SpillSettings(tempDir.resolve("spill"), 1L << 30, 4L << 30, Duration.ofMinutes(15),
                        SpillSizing.REAL_DISK));
    }

    private void run(Point point, int repetition) throws Exception {
        FakeCluster cluster = new FakeCluster(point);
        WriteDispatcher dispatcher = newDispatcher(cluster);
        try {
            for (String key : cluster.keys) {
                dispatcher.beginGeneration(key, "g", A);
            }
            long writtenBeforeFill = processWrittenBytes();
            for (long i = 0; i < TOTAL; i++) {
                dispatcher.enqueue(A, new SeriesWrite(cluster.keys[(int) (i % SERIES)], "in", i / SERIES, i / SERIES,
                        "g"));
            }
            Await.untilTrue("amostras retidas em A", Duration.ofSeconds(60), () -> {
                NodeBufferMetrics a = dispatcher.bufferMetrics().get(A);
                return a.bufferSamples() + a.spillSamples() == TOTAL;
            });
            Thread.sleep(500L);
            // O enchimento grava o dado uma vez: serve de base para a amplificação na drenagem.
            long dataBytes = processWrittenBytes() - writtenBeforeFill;
            long writtenBefore = processWrittenBytes();
            Internals internals = new Internals(dispatcher, cluster);
            long blocksBefore = internals.number("blocksWritten");

            long start = System.nanoTime();
            cluster.start(start);
            long nextSnapshotMs = point.downB() > 0 ? 1_000L : Long.MAX_VALUE;
            String whileDown = "- | -";
            boolean measuredDown = false;
            while (cluster.delivered() < TOTAL && System.nanoTime() - start < DRAIN_LIMIT.toNanos()) {
                long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
                if (point.downB() > 0 && !measuredDown && elapsedMs >= point.downB() - 100L) {
                    measuredDown = true;
                    whileDown = cluster.healthyDelivered() + "/" + cluster.healthyTotal() + " | "
                            + ms(Math.max(cluster.nodeGap(), System.nanoTime() - cluster.lastHealthy()));
                }
                if (elapsedMs >= nextSnapshotMs && elapsedMs < point.downB()) {
                    NodeBufferMetrics a = dispatcher.bufferMetrics().get(A);
                    NodeBufferMetrics b = dispatcher.bufferMetrics().get(B);
                    log("foto rep=" + repetition + " t=" + elapsedMs + "ms A entregue=" + cluster.healthyDelivered() + "/"
                            + cluster.healthyTotal() + " última entrega de A há "
                            + ms(System.nanoTime() - cluster.lastHealthy()) + "ms memA=" + a.bufferSamples() + " memB="
                            + (b == null ? "-" : b.bufferSamples() + "/" + b.bufferCapacitySamples()) + " spillA="
                            + a.spillSamples() + " " + internals.head());
                    nextSnapshotMs = nextSnapshotMs == 1_000L ? 5_000L : nextSnapshotMs + 5_000L;
                }
                LockSupport.parkNanos(2_000_000L);
            }
            long end = System.nanoTime();
            boolean complete = cluster.delivered() == TOTAL;
            long bad = dispatcher.samplesFailed() + cluster.outOfOrder() + (complete ? 0 : 1);
            long blocks = internals.number("blocksWritten");
            log("| " + String.join(" | ", point.name(), point.redirected() + "%", "" + repetition, ms(end - start),
                    ms(cluster.nodeGap()), ms(cluster.seriesGap()), cluster.latencies(), whileDown,
                    point.downB() > 0 ? ms(end - start - point.downB() * 1_000_000L) : "-",
                    String.format(Locale.ROOT, "%.1f", (double) (processWrittenBytes() - writtenBefore) / dataBytes),
                    text(internals.number("sweeps")), blocks < 0 ? "-" : "" + (blocks - blocksBefore),
                    String.format(Locale.ROOT, "%.1f",
                            ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage()),
                    (complete ? "tudo entregue" : "PAROU em " + cluster.delivered() + "/" + TOTAL) + ", falhas="
                            + dispatcher.samplesFailed() + ", fora de ordem=" + cluster.outOfOrder()) + " |");
            if (bad > 0) {
                failures++;
            }
        } finally {
            dispatcher.close(Duration.ofSeconds(5));
        }
    }

    /** Bytes passados a chamadas de escrita pelo processo: spill, metadados da fila e, desprezível, log. */
    private static long processWrittenBytes() throws IOException {
        for (String line : Files.readAllLines(Path.of("/proc/self/io"))) {
            if (line.startsWith("wchar: ")) {
                return Long.parseLong(line.substring(7).trim());
            }
        }
        throw new IOException("wchar ausente em /proc/self/io");
    }

    private static String ms(long nanos) {
        return Long.toString(nanos / 1_000_000L);
    }

    private static String text(long value) {
        return value < 0 ? "-" : Long.toString(value);
    }

    /** Direto na saída do contêiner, porque o surefire redireciona a saída dos testes para arquivo. */
    private static void log(String line) {
        byte[] bytes = ("[bench] " + line + "\n").getBytes(StandardCharsets.UTF_8);
        try {
            Files.write(Path.of("/proc/1/fd/1"), bytes, StandardOpenOption.WRITE);
        } catch (IOException e) {
            System.out.print(new String(bytes, StandardCharsets.UTF_8));
        }
    }

    /** Tudo o que depende do interior de {@code NodeSpill}, por reflexão: sem o membro, a métrica some da tabela. */
    private static final class Internals {
        private final Object spill;
        private final FakeCluster cluster;

        Internals(WriteDispatcher dispatcher, FakeCluster cluster) {
            this.cluster = cluster;
            Object found = null;
            try {
                Method nodeSpill = WriteDispatcher.class.getDeclaredMethod("nodeSpill", String.class);
                nodeSpill.setAccessible(true);
                found = nodeSpill.invoke(dispatcher, A);
            } catch (ReflectiveOperationException | RuntimeException e) {
                log("métricas internas indisponíveis: " + e);
            }
            this.spill = found;
        }

        /** Contador {@code name()} do spill, ou -1. */
        long number(String name) {
            try {
                Method method = spill.getClass().getDeclaredMethod(name);
                method.setAccessible(true);
                return ((Number) method.invoke(spill)).longValue();
            } catch (ReflectiveOperationException | RuntimeException e) {
                return -1L;
            }
        }

        /** Foto, sem sincronização, da amostra na cabeça do reabastecimento. */
        String head() {
            try {
                Field main = spill.getClass().getDeclaredField("main");
                main.setAccessible(true);
                Object lane = main.get(spill);
                Method head = lane.getClass().getDeclaredMethod("head");
                head.setAccessible(true);
                Object sample = head.invoke(lane);
                if (sample == null) {
                    return "cabeça=nenhuma";
                }
                Method write = sample.getClass().getDeclaredMethod("write");
                write.setAccessible(true);
                String key = ((SeriesWrite) write.invoke(sample)).seriesKey();
                return "cabeça=" + key + (cluster.redirected(key) ? " (redirecionada)" : " (de A)");
            } catch (ReflectiveOperationException | RuntimeException e) {
                return "cabeça=-";
            }
        }
    }

    /** A e B simulados. A fica fora do ar até {@link #start}; as primeiras séries são de B. */
    private static final class FakeCluster implements ClusterRpc {
        final String[] keys = new String[SERIES];
        private final Map<String, Integer> index = new HashMap<>();
        private final Point point;
        private final int redirectedSeries;
        private volatile long startedAt;
        private volatile boolean started;
        private final long[] nextTs = new long[SERIES];
        private final long[] lastPerSeries = new long[SERIES];
        private final long[] gapPerSeries = new long[SERIES];
        private final long[] latency = new long[(int) TOTAL];
        private int healthyCount;
        private long delivered;
        private long outOfOrder;
        private long nodeGap;
        private long lastHealthy;

        FakeCluster(Point point) {
            this.point = point;
            this.redirectedSeries = SERIES * point.redirected() / 100;
            for (int s = 0; s < SERIES; s++) {
                keys[s] = "serie-" + s;
                index.put(keys[s], s);
            }
        }

        synchronized void start(long nanos) {
            startedAt = nanos;
            lastHealthy = nanos;
            Arrays.fill(lastPerSeries, nanos);
            started = true;
        }

        boolean redirected(String key) {
            return index.get(key) < redirectedSeries;
        }

        long healthyTotal() {
            return (SERIES - redirectedSeries) * (TOTAL / SERIES);
        }

        synchronized long healthyDelivered() {
            return healthyCount;
        }

        synchronized long delivered() {
            return delivered;
        }

        synchronized long outOfOrder() {
            return outOfOrder;
        }

        synchronized long lastHealthy() {
            return lastHealthy;
        }

        synchronized long nodeGap() {
            return nodeGap;
        }

        synchronized long seriesGap() {
            return Arrays.stream(gapPerSeries, redirectedSeries, SERIES).max().orElse(0L);
        }

        /** p50 | p99 | máximo do atraso das séries de A, em ms, contado da volta de A. */
        synchronized String latencies() {
            if (healthyCount == 0) {
                return "- | - | -";
            }
            long[] sorted = Arrays.copyOf(latency, healthyCount);
            Arrays.sort(sorted);
            return ms(sorted[healthyCount / 2]) + " | " + ms(sorted[(int) (healthyCount * 0.99)]) + " | "
                    + ms(sorted[healthyCount - 1]);
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> type) {
            return call(target, command, body, type, Duration.ofSeconds(1));
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> type, Duration timeout) {
            boolean toA = target.value().equals(A);
            if (!started || (!toA && System.nanoTime() - startedAt < point.downB() * 1_000_000L)) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "nó fora do ar: " + target.value());
            }
            long until = System.nanoTime() + SERVICE_MS * 1_000_000L;
            for (long left = until - System.nanoTime(); left > 0; left = until - System.nanoTime()) {
                LockSupport.parkNanos(left);
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            Map<String, String> owners = new LinkedHashMap<>();
            synchronized (this) {
                deliver(((WriteBatchRequest) body).writes(), toA, status, owners);
            }
            return type.cast(new WriteBatchResponse(status, owners, Map.of()));
        }

        private void deliver(Iterable<SeriesWrite> writes, boolean toA, Map<String, SeriesStatus> status,
                Map<String, String> owners) {
            long now = System.nanoTime();
            boolean healthyDelivered = false;
            for (SeriesWrite write : writes) {
                int s = index.get(write.seriesKey());
                boolean ownedByA = s >= redirectedSeries;
                if (ownedByA != toA) {
                    status.put(write.seriesKey(), SeriesStatus.WRONG_OWNER);
                    owners.put(write.seriesKey(), ownedByA ? A : B);
                    continue;
                }
                status.put(write.seriesKey(), SeriesStatus.OK);
                if (write.tsEpochMs() != nextTs[s]) {
                    outOfOrder++;
                }
                nextTs[s] = write.tsEpochMs() + 1;
                delivered++;
                if (ownedByA && healthyCount < latency.length) {
                    healthyDelivered = true;
                    gapPerSeries[s] = Math.max(gapPerSeries[s], now - lastPerSeries[s]);
                    lastPerSeries[s] = now;
                    latency[healthyCount++] = now - startedAt;
                }
            }
            if (healthyDelivered) {
                nodeGap = Math.max(nodeGap, now - lastHealthy);
                lastHealthy = now;
            }
        }

        @Override
        public NodeId localId() {
            return NodeId.of("client");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.empty();
        }
    }

    private static final class NoLookup implements PlacementLookup {
        @Override
        public SeriesPlacement resolve(String key, String hash) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExisting(String key, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String key, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String key) {
            return Optional.empty();
        }

        @Override
        public void invalidate(String key) {
        }

        @Override
        public void noteOwner(String key, String owner) {
        }
    }
}
