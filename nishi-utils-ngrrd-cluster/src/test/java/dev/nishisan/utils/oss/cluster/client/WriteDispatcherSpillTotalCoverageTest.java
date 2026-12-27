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
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobertura do spill contra o teto total ({@code client.spill.maxBytesTotal}) com dois nós em spill real ao mesmo
 * tempo no mesmo cliente: a cobertura de cada nó vale contra {@code min(teto do nó, max(0, total − uso dos outros))},
 * o {@code NGRRD_CLIENT_SPILL_UNDERSIZED motivo=total} não oscila com a carga parada e, com os nós em backoff ou em
 * manutenção, o teto do nó, a taxa e os bytes por amostra ficam congelados, mas o teto da cobertura, o uso, a
 * cobertura e o WARN continuam recalculados. O corte dinâmico (pelo uso dos outros spills) só gera WARN em nó com spill
 * ativo; um nó saudável segue com os motivos da configuração.
 */
class WriteDispatcherSpillTotalCoverageTest {

    private static final String A = "storage-a";
    private static final String B = "storage-b";
    private static final long GIB = 1L << 30;
    private static final long TOTAL = 1L << 20;
    private static final int BATCH = 50;
    private static final int SERIES_PER_NODE = 10;
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(10), Duration.ofMillis(200));
    private static final MaintenanceInfo MAINTENANCE = new MaintenanceInfo(7_000L, "storage-leader", "upgrade");

    @TempDir
    Path tempDir;

    private final MutableClock clock = new MutableClock();
    private final FakeDisk disk = new FakeDisk();
    private final CountDownLatch release = new CountDownLatch(1);
    /** Nós em manutenção vistos pela view de teste. */
    private final Set<String> inMaintenance = ConcurrentHashMap.newKeySet();
    private volatile boolean holdCalls;
    private volatile boolean nodesDown;
    private WriteDispatcher dispatcher;
    private WriteDispatcherSpillTest.CapturedLog log;
    private final List<Thread> writers = new ArrayList<>();
    private final StringBuilder diag = new StringBuilder();

    @AfterEach
    void tearDown() throws InterruptedException {
        clock.resume();
        release.countDown();
        nodesDown = false;
        inMaintenance.clear();
        if (log != null) {
            log.close();
        }
        if (dispatcher != null) {
            long violations = dispatcher.spillOrderViolations();
            long ceilingViolations = dispatcher.spillCeilingViolations();
            dispatcher.close(Duration.ofSeconds(2));
            assertEquals(0L, violations, "invariante de ordem do spill violado");
            assertEquals(0L, ceilingViolations, "uso do spill acima do teto");
        }
        for (Thread writer : writers) {
            writer.join(5_000L);
        }
    }

    private void newDispatcher(long capacity) {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondDefault((command, body) -> {
            if (holdCalls) {
                try {
                    release.await(120, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (nodesDown) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "nó fora do ar");
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            ((WriteBatchRequest) body).writes().forEach(w -> status.put(w.seriesKey(), SeriesStatus.OK));
            return new WriteBatchResponse(status, Map.of(), Map.of());
        });
        WriteDispatcher.SpillSettings settings = new WriteDispatcher.SpillSettings(tempDir.resolve("spill"),
                SpillSizing.AUTO, TOTAL, Duration.ofMinutes(15), disk);
        dispatcher = new WriteDispatcher(rpc, new UnusedPlacementLookup(), RETRY, BATCH, Duration.ofHours(1),
                new BufferLimit.Samples(capacity), NgrrdClusterConfig.BufferFullPolicy.SPILL, Duration.ofSeconds(30),
                key -> true, (key, owner) -> { }, clock, null, null, NgrrdClusterConfig.WriteFailureReporting.BARRIER,
                2, settings);
        dispatcher.maintenanceView(nodeId -> inMaintenance.contains(nodeId)
                ? Optional.of(MAINTENANCE) : Optional.empty());
        for (String node : List.of(A, B)) {
            for (int i = 0; i < SERIES_PER_NODE; i++) {
                dispatcher.beginGeneration(key(node, i), "g1", node);
            }
        }
        log = WriteDispatcherSpillTest.CapturedLog.on(WriteDispatcher.class);
    }

    private static String key(String node, int i) {
        return node + "-series-" + i;
    }

    /** Escreve {@code count} amostras em rodízio pelas séries do nó, a partir do timestamp {@code from}. */
    private void write(String node, long from, long count) {
        for (long n = 0; n < count; n++) {
            long ts = from + n / SERIES_PER_NODE;
            dispatcher.enqueue(node, new SeriesWrite(key(node, (int) (n % SERIES_PER_NODE)), "in", ts, ts * 1.5,
                    "g1"));
        }
    }

    /** Escritor em thread própria (a admissão bloqueia com o spill cheio); conta as amostras admitidas. */
    private Thread writer(String node, long from, long count, AtomicLong admitted) {
        Thread thread = Thread.ofPlatform().daemon(true).name("writer-" + node).start(() -> {
            try {
                for (long n = 0; n < count; n++) {
                    long ts = from + n / SERIES_PER_NODE;
                    dispatcher.enqueue(node, new SeriesWrite(key(node, (int) (n % SERIES_PER_NODE)), "in", ts,
                            ts * 1.5, "g1"));
                    admitted.incrementAndGet();
                }
            } catch (NgrrdClusterException e) {
                // CLOSED no tearDown.
            }
        });
        writers.add(thread);
        return thread;
    }

    private NodeBufferMetrics metrics(String node) {
        return dispatcher.bufferMetrics().get(node);
    }

    /** Uso pela regra do teto: físico + vivo com os cabeçalhos dos registros. */
    private static long used(NodeSpill spill) {
        return spill == null ? 0L : spill.physicalBytes() + spill.recordedLiveBytes();
    }

    /** Semente da taxa: o buffer do nó precisa existir antes da primeira janela. */
    private void seedRates(int samplesPerNode) {
        write(A, 0, samplesPerNode);
        write(B, 0, samplesPerNode);
        dispatcher.refreshOfferedRates();
    }

    private void diag(String format, Object... args) {
        diag.append(String.format(Locale.ROOT, format, args)).append('\n');
    }

    /** Espera os dois spills pararem de mudar (blocos gravados ou spill cheio), por 500 ms seguidos. */
    private void awaitQuiescent() throws InterruptedException {
        long[] last = new long[] {-1L, -1L};
        long stableSince = System.currentTimeMillis();
        long deadline = System.currentTimeMillis() + 60_000L;
        while (System.currentTimeMillis() < deadline) {
            long a = state(A);
            long b = state(B);
            if (a != last[0] || b != last[1]) {
                last[0] = a;
                last[1] = b;
                stableSince = System.currentTimeMillis();
            } else if (System.currentTimeMillis() - stableSince >= 500L) {
                return;
            }
            Thread.sleep(20L);
        }
        throw new AssertionError("spills não estabilizaram");
    }

    private long state(String node) {
        NodeSpill spill = dispatcher.nodeSpill(node);
        return spill == null ? -1L : spill.blocksWritten() * 1_000_003L + spill.physicalBytes() + spill.liveSamples();
    }

    /** Cobertura e motivo esperados pela fórmula do teto total, recalculados aqui de forma independente. */
    private record Expected(long nodeCeiling, long coverageCeiling, double coverage, String reason) { }

    private Expected expected(String node) {
        NodeBufferMetrics m = metrics(node);
        long ownUsed = used(dispatcher.nodeSpill(node));
        long others = used(dispatcher.nodeSpill(A)) + used(dispatcher.nodeSpill(B)) - ownUsed;
        long nodeCeiling = m.spillEffectiveMaxBytes();
        long coverageCeiling = Math.min(nodeCeiling, Math.max(0L, TOTAL - others));
        double perSecond = m.bufferOfferedRate() * 2.0 * dispatcher.spillCoverageBytesPerSample(node);
        double coverage = perSecond <= 0.0 ? Double.POSITIVE_INFINITY
                : Math.max(0L, coverageCeiling - ownUsed) / perSecond;
        String reason = coverage >= 900.0 ? null : coverageCeiling < nodeCeiling ? "total" : null;
        return new Expected(nodeCeiling, coverageCeiling, coverage, reason);
    }

    private long undersized(String node) {
        return log.count("NGRRD_CLIENT_SPILL_UNDERSIZED nó=" + node + " ");
    }

    private long undersizedTotal(String node) {
        return log.messages().stream()
                .filter(message -> message.contains("NGRRD_CLIENT_SPILL_UNDERSIZED nó=" + node + " ")
                        && message.endsWith("motivo=total"))
                .count();
    }

    /** Valores congelados de um nó: taxa, teto do nó e custo por amostra da cobertura. */
    private record Frozen(double rate, long nodeCeiling, double costPerSample) { }

    private Frozen frozen(String node) {
        NodeBufferMetrics m = metrics(node);
        return new Frozen(m.bufferOfferedRate(), m.spillEffectiveMaxBytes(),
                dispatcher.spillCoverageBytesPerSample(node));
    }

    /**
     * Confere, depois de 11 recálculos com os dois nós congelados, que a taxa, o teto do nó e o custo por amostra
     * ficaram nos valores de antes, que a cobertura segue a fórmula com o uso atual dos dois spills (e caiu) e que
     * saiu um WARN novo com {@code motivo=total} (t = 10 min).
     */
    private void assertFrozenNodesKeepCoverageAndWarn(String tag, Map<String, Frozen> frozenBefore,
            Map<String, Double> coverageBefore, Map<String, Long> warnsBefore) {
        for (int minute = 1; minute <= 11; minute++) {
            clock.advance(60_000L);
            dispatcher.refreshSpillSizing();
        }
        for (String node : List.of(A, B)) {
            Expected exp = expected(node);
            double shown = metrics(node).spillProjectedCoverageSeconds();
            diag("%s nó=%s cobAntes=%.4f cobMétrica=%.4f cobEsperada=%.4f usoA=%d usoB=%d warnsAntes=%d "
                            + "warnsDepois=%d motivoEsperado=%s bpsMétrica=%.3f custoCongelado=%.3f",
                    tag, node, coverageBefore.get(node), shown, exp.coverage(), used(dispatcher.nodeSpill(A)),
                    used(dispatcher.nodeSpill(B)), warnsBefore.get(node), undersized(node), exp.reason(),
                    metrics(node).spillBytesPerSample(), dispatcher.spillCoverageBytesPerSample(node));
            assertEquals(frozenBefore.get(node), frozen(node), "taxa, teto do nó e custo por amostra congelados");
            assertEquals(exp.coverage(), shown, Math.max(1e-9, exp.coverage() * 1e-9),
                    "cobertura de " + node + " congelada no valor de antes (" + coverageBefore.get(node) + ")");
            assertTrue(shown < coverageBefore.get(node), "a cobertura de " + node + " desconta o uso dos spills");
            assertEquals("total", exp.reason(), "motivo esperado de " + node);
            assertEquals(warnsBefore.get(node) + 1, undersized(node), "WARN novo em " + node + ": " + log.messages());
            assertEquals(warnsBefore.get(node) + 1, undersizedTotal(node), "WARNs de " + node + " com motivo=total");
        }
    }

    /**
     * Nós lentos (chamadas presas em voo, sem backoff): os dois spills crescem e a cobertura de cada um desconta o
     * uso do outro. Com a carga parada, 30 recálculos (30 min) dão sempre o mesmo motivo e 4 WARNs por nó (t = 0, 10,
     * 20 e 30 min), todos com {@code motivo=total}.
     */
    @Test
    void doisNosLentosEmSpillCoberturaDescontaOOutroEMotivoTotalNaoOscila() throws Exception {
        try {
            holdCalls = true;
            newDispatcher(100);
            seedRates(BATCH);
            AtomicLong admittedA = new AtomicLong();
            AtomicLong admittedB = new AtomicLong();
            writer(A, 100, 4_000, admittedA).join(30_000L);
            writer(B, 100, 6_000, admittedB).join(30_000L);
            assertEquals(4_000L, admittedA.get());
            assertEquals(6_000L, admittedB.get());
            awaitQuiescent();
            assertTrue(dispatcher.nodeSpill(A).liveSamples() > 0 && dispatcher.nodeSpill(B).liveSamples() > 0,
                    "os dois nós em spill");
            assertTrue(!dispatcher.isInTransportBackoff(A) && !dispatcher.isInTransportBackoff(B), "nós sem backoff");
            clock.advance(1_000L);
            dispatcher.refreshOfferedRates();

            String[] lastReason = new String[2];
            for (int minute = 0; minute <= 30; minute++) {
                clock.advance(60_000L);
                dispatcher.refreshSpillSizing();
                int idx = 0;
                for (String node : List.of(A, B)) {
                    Expected exp = expected(node);
                    NodeBufferMetrics m = metrics(node);
                    diag("SLOW min=%d nó=%s taxa=%.1f custo=%.4f tetoNó=%d tetoCob=%d uso=%d cobMétrica=%.4f "
                                    + "cobEsperada=%.4f motivo=%s",
                            minute, node, m.bufferOfferedRate(), dispatcher.spillCoverageBytesPerSample(node),
                            exp.nodeCeiling(), exp.coverageCeiling(), used(dispatcher.nodeSpill(node)),
                            m.spillProjectedCoverageSeconds(), exp.coverage(), exp.reason());
                    assertEquals(exp.coverage(), m.spillProjectedCoverageSeconds(),
                            Math.max(1e-9, exp.coverage() * 1e-9), "cobertura de " + node + " no minuto " + minute);
                    assertEquals("total", exp.reason(), "motivo esperado de " + node);
                    if (lastReason[idx] != null) {
                        assertEquals(lastReason[idx], exp.reason(), "motivo oscilou em " + node);
                    }
                    lastReason[idx++] = exp.reason();
                }
            }
            for (String node : List.of(A, B)) {
                assertEquals(4L, undersized(node), "WARNs de " + node + ": " + log.messages());
                assertEquals(4L, undersizedTotal(node), "todos com motivo=total em " + node);
            }
            // A cobertura de A desconta o uso de B: sem B, seria maior.
            NodeBufferMetrics ma = metrics(A);
            double withoutOthers = (Math.min(ma.spillEffectiveMaxBytes(), TOTAL) - used(dispatcher.nodeSpill(A)))
                    / (ma.bufferOfferedRate() * 2.0 * dispatcher.spillCoverageBytesPerSample(A));
            assertTrue(ma.spillProjectedCoverageSeconds() < withoutOthers,
                    "cobertura de A não desconta B: " + ma.spillProjectedCoverageSeconds() + " vs " + withoutOthers);
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "\nDIAG\n" + diag, e);
        }
    }

    /**
     * Os dois nós caem juntos (backoff de transporte) depois de um primeiro cálculo com o total vazio. Durante a
     * queda, os dois spills ocupam o total: a taxa, o teto do nó e o custo por amostra ficam congelados, mas a
     * cobertura de cada nó passa a descontar o uso dos dois spills e sai um WARN novo com {@code motivo=total}.
     */
    @Test
    void doisNosCaidosEmSpillCoberturaDescontaOUsoDosDoisEAvisaComMotivoTotal() throws Exception {
        try {
            newDispatcher(4_000);
            seedRates(BATCH);
            write(A, 100, 4_000);
            write(B, 100, 4_000);
            // Com o tique de 1 h, uma sobra menor que o lote só sai com um pedido de envio.
            dispatcher.flushAllSync();
            Await.untilTrue("entregue com os nós no ar", Duration.ofSeconds(30),
                    () -> metrics(A).bufferSamples() == 0 && metrics(B).bufferSamples() == 0);
            clock.advance(1_000L);
            dispatcher.refreshOfferedRates();
            clock.advance(60_000L);
            dispatcher.refreshSpillSizing();
            Map<String, Frozen> frozenBefore = new LinkedHashMap<>();
            Map<String, Double> coverageBefore = new LinkedHashMap<>();
            Map<String, Long> warnsBefore = new LinkedHashMap<>();
            for (String node : List.of(A, B)) {
                frozenBefore.put(node, frozen(node));
                coverageBefore.put(node, metrics(node).spillProjectedCoverageSeconds());
                warnsBefore.put(node, undersized(node));
            }

            nodesDown = true;
            AtomicLong admittedA = new AtomicLong();
            AtomicLong admittedB = new AtomicLong();
            writer(A, 10_000, 4_000 + 8_000, admittedA).join(30_000L);
            writer(B, 10_000, 4_000 + 8_000, admittedB).join(30_000L);
            Await.untilTrue("nós em backoff", Duration.ofSeconds(30),
                    () -> dispatcher.isInTransportBackoff(A) && dispatcher.isInTransportBackoff(B));
            awaitQuiescent();
            assertTrue(dispatcher.nodeSpill(A).liveSamples() > 0 && dispatcher.nodeSpill(B).liveSamples() > 0,
                    "os dois nós em spill");

            assertFrozenNodesKeepCoverageAndWarn("DOWN", frozenBefore, coverageBefore, warnsBefore);
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "\nDIAG\n" + diag, e);
        }
    }

    /**
     * Como o caso da queda, mas com os dois nós em manutenção e sem backoff (chamadas presas em voo): o congelamento
     * vem só da manutenção, e a cobertura e o WARN seguem o uso dos dois spills do mesmo jeito.
     */
    @Test
    void doisNosEmManutencaoComSpillCoberturaDescontaOUsoDosDoisEAvisaComMotivoTotal() throws Exception {
        try {
            holdCalls = true;
            newDispatcher(100);
            seedRates(BATCH);
            AtomicLong admittedA = new AtomicLong();
            AtomicLong admittedB = new AtomicLong();
            writer(A, 100, 4_000, admittedA).join(30_000L);
            writer(B, 100, 4_000, admittedB).join(30_000L);
            awaitQuiescent();
            clock.advance(1_000L);
            dispatcher.refreshOfferedRates();
            clock.advance(60_000L);
            dispatcher.refreshSpillSizing();
            Map<String, Frozen> frozenBefore = new LinkedHashMap<>();
            Map<String, Double> coverageBefore = new LinkedHashMap<>();
            Map<String, Long> warnsBefore = new LinkedHashMap<>();
            for (String node : List.of(A, B)) {
                frozenBefore.put(node, frozen(node));
                coverageBefore.put(node, metrics(node).spillProjectedCoverageSeconds());
                warnsBefore.put(node, undersized(node));
            }

            inMaintenance.addAll(List.of(A, B));
            dispatcher.refreshOfferedRates();
            writer(A, 10_000, 8_000, admittedA).join(30_000L);
            writer(B, 10_000, 8_000, admittedB).join(30_000L);
            assertEquals(12_000L, admittedA.get());
            assertEquals(12_000L, admittedB.get());
            awaitQuiescent();
            clock.advance(1_000L);
            dispatcher.refreshOfferedRates();
            for (String node : List.of(A, B)) {
                assertFalse(dispatcher.isInTransportBackoff(node), "congelamento só pela manutenção em " + node);
                assertTrue(metrics(node).bufferRateFrozenWindows() > 0, "janela da taxa descartada em " + node);
            }

            assertFrozenNodesKeepCoverageAndWarn("MAINT", frozenBefore, coverageBefore, warnsBefore);
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "\nDIAG\n" + diag, e);
        }
    }

    /**
     * Cliente com o teto por nó fixo em {@code maxBytesPerNode}, o total fixo em {@link #TOTAL} e só o nó A fora do
     * ar quando {@link #nodesDown}; B segue no ar, saudável e sem spill.
     */
    private void newDispatcherWithOnlyADown(long maxBytesPerNode) {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget((target, command, body) -> {
            if (nodesDown && target.value().equals(A)) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "nó fora do ar");
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            ((WriteBatchRequest) body).writes().forEach(w -> status.put(w.seriesKey(), SeriesStatus.OK));
            return new WriteBatchResponse(status, Map.of(), Map.of());
        });
        WriteDispatcher.SpillSettings settings = new WriteDispatcher.SpillSettings(tempDir.resolve("spill"),
                maxBytesPerNode, TOTAL, Duration.ofMinutes(15), disk);
        dispatcher = new WriteDispatcher(rpc, new UnusedPlacementLookup(), RETRY, BATCH, Duration.ofHours(1),
                new BufferLimit.Samples(100), NgrrdClusterConfig.BufferFullPolicy.SPILL, Duration.ofSeconds(5),
                key -> true, (key, owner) -> { }, clock, null, null, NgrrdClusterConfig.WriteFailureReporting.BARRIER,
                2, settings);
        for (String node : List.of(A, B)) {
            for (int i = 0; i < SERIES_PER_NODE; i++) {
                dispatcher.beginGeneration(key(node, i), "g1", node);
            }
        }
        log = WriteDispatcherSpillTest.CapturedLog.on(WriteDispatcher.class);
    }

    /**
     * Taxa baixa nos dois nós (3 amostras/s), primeiro cálculo com os dois no ar, e depois A cai e enche o spill com
     * 12 mil amostras, ocupando parte do total. Devolve a cobertura de B antes da queda.
     */
    private double dropAAndFillItsSpill() throws InterruptedException {
        seedRates(3);
        write(A, 10, 3);
        write(B, 10, 3);
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        clock.advance(60_000L);
        dispatcher.refreshSpillSizing();
        double before = metrics(B).spillProjectedCoverageSeconds();

        nodesDown = true;
        AtomicLong admittedA = new AtomicLong();
        writer(A, 1_000, 12_000, admittedA).join(30_000L);
        assertEquals(12_000L, admittedA.get());
        Await.untilTrue("A em backoff", Duration.ofSeconds(30), () -> dispatcher.isInTransportBackoff(A));
        awaitQuiescent();
        assertTrue(dispatcher.nodeSpill(A).liveSamples() > 0, "A em spill");
        return before;
    }

    /** Linhas do WARN de cobertura de {@code node} com o {@code motivo} informado. */
    private long undersizedWithReason(String node, String reason) {
        return log.messages().stream()
                .filter(message -> message.contains("NGRRD_CLIENT_SPILL_UNDERSIZED nó=" + node + " ")
                        && message.endsWith("motivo=" + reason))
                .count();
    }

    /**
     * Teto do nó igual ao total (1 MiB), a configuração que o guia recomenda para um nó em spill por vez. Só A cai e
     * faz spill; B, saudável e sem spill, não recebe {@code motivo=total} pelo uso de A (corte dinâmico), mas a
     * cobertura dele, exposta na métrica, continua descontando o uso de A.
     */
    @Test
    void noSaudavelSemSpillNaoRecebeMotivoTotalPeloUsoDoOutroNoEmSpill() throws Exception {
        try {
            newDispatcherWithOnlyADown(TOTAL);
            double before = dropAAndFillItsSpill();
            assertEquals(0L, undersized(B), "sem WARN em B antes da queda: " + log.messages());

            clock.advance(60_000L);
            dispatcher.refreshSpillSizing();
            Expected exp = expected(B);
            NodeBufferMetrics mb = metrics(B);
            diag("HEALTHY usoA=%d tetoB=%d tetoCobB=%d cobBAntes=%.1f cobB=%.1f cobBEsperada=%.1f spillB=%s msgs=%s",
                    used(dispatcher.nodeSpill(A)), mb.spillEffectiveMaxBytes(), exp.coverageCeiling(), before,
                    mb.spillProjectedCoverageSeconds(), exp.coverage(), mb.spillActive(), log.messages());
            assertFalse(mb.spillActive(), "B sem spill");
            assertEquals("total", exp.reason(), "o corte dinâmico, sozinho, daria motivo=total em B");
            assertEquals(exp.coverage(), mb.spillProjectedCoverageSeconds(), Math.max(1e-9, exp.coverage() * 1e-9),
                    "a métrica de B segue o corte dinâmico");
            assertTrue(mb.spillProjectedCoverageSeconds() < before, "a métrica de B desconta o uso de A");
            assertEquals(0L, undersized(B), "B, saudável e sem spill, recebeu WARN pela queda de A");
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "\nDIAG\n" + diag, e);
        }
    }

    /**
     * Teto fixo do nó (640 KB) que, sozinho, não cobre o prazo na taxa de B: o {@code motivo=teto}, que vem da
     * configuração, continua valendo para B saudável e sem spill, também quando o spill de A ocupa o total a ponto
     * de o corte dinâmico cortar o teto de B. O WARN de B segue com {@code motivo=teto}, nunca {@code motivo=total}.
     */
    @Test
    void noSaudavelSemSpillSegueRecebendoMotivoTetoComOutroNoOcupandoOTotal() throws Exception {
        try {
            long nodeCeiling = 640_000L;
            newDispatcherWithOnlyADown(nodeCeiling);
            dropAAndFillItsSpill();
            assertEquals(1L, undersizedWithReason(B, "teto"), "WARN de B antes da queda: " + log.messages());

            clock.advance(10 * 60_000L);
            dispatcher.refreshSpillSizing();
            Expected exp = expected(B);
            NodeBufferMetrics mb = metrics(B);
            diag("TETO usoA=%d tetoB=%d tetoCobB=%d cobB=%.1f spillB=%s msgs=%s", used(dispatcher.nodeSpill(A)),
                    mb.spillEffectiveMaxBytes(), exp.coverageCeiling(), mb.spillProjectedCoverageSeconds(),
                    mb.spillActive(), log.messages());
            assertFalse(mb.spillActive(), "B sem spill");
            assertEquals(nodeCeiling, mb.spillEffectiveMaxBytes());
            assertTrue(exp.coverageCeiling() < nodeCeiling, "o uso de A corta o teto de B (corte dinâmico)");
            assertEquals(2L, undersizedWithReason(B, "teto"), "WARNs de B: " + log.messages());
            assertEquals(0L, undersizedWithReason(B, "total"), "B sem spill recebeu motivo=total");
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + "\nDIAG\n" + diag, e);
        }
    }

    /** Disco simulado: espaço utilizável grande; o tamanho do diretório é o real. */
    private static final class FakeDisk implements SpillSizing.Disk {
        @Override
        public long directoryBytes(Path dir) throws IOException {
            return SpillSizing.REAL_DISK.directoryBytes(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return 1_000 * GIB;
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

    /** Relógio parado, que só anda com {@link #advance}, até {@link #resume()} devolvê-lo ao tempo real. */
    private static final class MutableClock extends Clock {
        private volatile long now = 1_000_000L;
        private volatile long resumedAtNanos = -1L;

        void advance(long millis) {
            now += millis;
        }

        void resume() {
            resumedAtNanos = System.nanoTime();
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis());
        }

        @Override
        public long millis() {
            long resumed = resumedAtNanos;
            return resumed < 0 ? now : now + (System.nanoTime() - resumed) / 1_000_000L;
        }
    }
}
