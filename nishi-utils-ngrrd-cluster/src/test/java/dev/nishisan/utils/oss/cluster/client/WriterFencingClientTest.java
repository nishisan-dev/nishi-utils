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
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.WriteMarkResult;
import dev.nishisan.utils.oss.cluster.api.WriterOptions;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cerca por escritor no cliente (T7, spec 8.16.0 §3.3.4, §12.1 "Fencing (cliente)" e D40), com o
 * {@link WriteDispatcher}, o {@link RemoteSeriesHandle} e o {@link SeriesHandleCache} reais diante de storage nodes
 * falsos que seguem a tabela de §3.3.1 ({@link FencingNodes}): epoch gravado na admissão e lote sem mistura (D31),
 * {@code FENCED} terminal e a limpeza explícita, drenagem antes de subir o epoch, spill com o epoch da admissão, vai e
 * vem de posse {@code A(5) → B(6) → A(7)}, eco ausente (WARN, gauge e {@code requireFencing}), capacidade na abertura,
 * na reabertura e no redirecionamento, e a matriz do cache.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class WriterFencingClientTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final String A = "storage-a";
    private static final String B = "storage-b";
    private static final String K = "device:r1/iface:eth0";
    private static final String GEN = "g1";
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5),
            Duration.ofMillis(40));
    private static final Set<String> WITHOUT_FENCING = withoutFencing();

    @TempDir
    Path tempDir;

    private final FencingNodes nodes = new FencingNodes();
    private final FakeWriterContext holder = new FakeWriterContext();
    /** Escritor das séries abertas com outra época no mesmo teste. */
    private final FakeWriterContext other = new FakeWriterContext();
    private final List<NgrrdClusterException> terminals = new CopyOnWriteArrayList<>();
    private WriteDispatcher dispatcher;
    private FixedPlacementLookup placements;
    private NodeCapabilities capabilities = CapabilityFixtures.advertisingAll();

    @AfterEach
    void tearDown() {
        nodes.releaseAll();
        if (dispatcher != null) {
            dispatcher.close(Duration.ofSeconds(2));
        }
    }

    // ------------------------------------------------------------------ epoch na admissão e lote sem mistura (D31)

    @Test
    void amostraSaiComOEpochDaAdmissaoEOLoteNuncaMisturaEpochsDaSerie() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2, 3);
        // open(7) concorrente: as amostras admitidas sob 5 continuam com 5.
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(7L), 7L);
        write(4, 5);

        dispatcher.flushSeriesSync(K, A, AWAIT);

        List<FencingNodes.Batch> batches = nodes.batchesTo(A);
        assertEquals(2, batches.size(), "um lote por epoch da série: " + batches);
        assertEquals(List.of(1L, 2L, 3L), batches.get(0).timestamps());
        assertEquals(Map.of(K, 5L), batches.get(0).request().writerEpochs());
        assertEquals(List.of(4L, 5L), batches.get(1).timestamps());
        assertEquals(Map.of(K, 7L), batches.get(1).request().writerEpochs());
        assertEquals(Map.of(1L, 5L, 2L, 5L, 3L, 5L, 4L, 7L, 5L, 7L), nodes.acceptedEpochs(K));
        assertEquals(7L, dispatcher.routeWriterEpoch(K));
    }

    @Test
    void loteSemEpochLevaOMapaVazioEOutrasSeriesNaoSeguramALeitura() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.beginGeneration(K, GEN, A, holder);
        dispatcher.beginGeneration("k2", GEN, A, other.epoch(3L), 3L);
        write(1);
        dispatcher.enqueue(A, new SeriesWrite("k2", "in", 1L, 1d, GEN), other);

        dispatcher.flushNodeSync(A, AWAIT);

        List<FencingNodes.Batch> batches = nodes.batchesTo(A);
        assertEquals(1, batches.size());
        assertEquals(Map.of("k2", 3L), batches.get(0).request().writerEpochs(),
                "mapa esparso, presente em todo lote do cliente 8.16");
        assertEquals(Boolean.TRUE, batches.get(0).response().writerEpochsHonored());
    }

    // ------------------------------------------------------------------ FENCED terminal e limpeza explícita

    @Test
    void fencedNoLoteETerminalNaAdmissaoENaBarreiraEOpenComEpochMaiorLimpaARota() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        nodes.stored.put(K, 6L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2);

        NgrrdClusterException barrier = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT));
        assertEquals(ErrorCode.FENCED, barrier.code());
        assertTrue(barrier.getMessage().contains("atual=6"), barrier.getMessage());
        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class, () -> write(3)).code());
        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class,
                () -> dispatcher.checkGeneration(K, GEN)).code());
        assertEquals(2L, dispatcher.fenced());
        assertEquals(2L, dispatcher.samplesFailed());
        Await.untilTrue("aviso de série terminal", AWAIT, () -> !terminals.isEmpty());
        assertEquals(ErrorCode.FENCED, terminals.get(0).code());

        // open com epoch >= o do dono, aceito: a rota é limpa e as admissões seguintes saem com 7.
        nodes.stored.put(K, 7L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(7L), 7L);
        write(4);
        dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
        assertEquals(7L, nodes.acceptedEpochs(K).get(4L));
        assertEquals(1, nodes.acceptedEpochs(K).size(), "as amostras do epoch cercado nunca foram aceitas");
    }

    @Test
    void fencedNasMarcasNaBarreiraPorSerieENoRelease() throws Exception {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.MARKS);
        nodes.stored.put(K, 6L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2);
        Await.untilTrue("lote cercado", AWAIT, () -> dispatcher.fenced() == 2L);

        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT)).code(), "MARKS: a barreira por série lança");
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(1L), 1L);
        // Sem limpeza (epoch 1 < 5): a rota continua cercada.
        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class, () -> write(3)).code());

        WriteDispatcher.ReleaseTicket ticket = dispatcher.beginRelease(K, GEN, holder);
        WriteDispatcher.ReleaseDrain drain = dispatcher.drainForRelease(List.of(ticket), AWAIT).get(K);
        assertEquals(WriteDispatcher.ReleaseDrain.Outcome.WRITE_FAILURES, drain.outcome(),
                "a série cercada não foi apagada");
        assertEquals(ErrorCode.FENCED, drain.errorCode());
        assertEquals(Map.of(SeriesStatus.FENCED, 2L), drain.failedSamplesByStatus());
        dispatcher.finishRelease(ticket, true);
    }

    @Test
    void marcaRecebeAsAmostrasCercadas() throws Exception {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.MARKS);
        nodes.stored.put(K, 9L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2, 3);
        WriteMarkResult result = dispatcher.mark().completion().get(20, TimeUnit.SECONDS);
        assertEquals(3L, result.samplesFailed());
        assertEquals(Map.of(SeriesStatus.FENCED, 3L), result.failuresByStatus());
    }

    @Test
    void fencedDeEpochAnteriorDepoisDaLimpezaNaoTornaARotaTerminal() throws Exception {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.MARKS);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2);
        CountDownLatch gate = nodes.holdNextBatch();
        CompletableFuture<Void> flush = CompletableFuture.runAsync(() -> dispatcher.flushSeriesSync(K, A, AWAIT));
        nodes.awaitHeld();
        // O lote sob 5 está em voo; o escritor sobe para 7 (o OPEN chega primeiro ao dono).
        nodes.stored.put(K, 7L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(7L), 7L);
        gate.countDown();
        flush.get(20, TimeUnit.SECONDS);

        assertEquals(2L, dispatcher.fenced(), "as amostras do epoch anterior falham com FENCED");
        write(3);
        dispatcher.checkGeneration(K, GEN);
        dispatcher.flushSeriesSync(K, A, AWAIT);
        assertEquals(Map.of(3L, 7L), nodes.acceptedEpochs(K), "a rota segue com 7 e nunca promove as de 5");
        assertTrue(terminals.isEmpty(), "FENCED de epoch anterior não torna a rota terminal");
    }

    // ------------------------------------------------------------------ eco ausente (D40)

    @Test
    void loteSemEcoMarcaASerieNaoCercadaComUmWarnPorNoEAConfirmacaoLimpa() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        nodes.legacy.add(A);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        dispatcher.beginGeneration("k2", GEN, A, holder.epoch(5L), 5L);
        WriteDispatcherSpillTest.CapturedLog log = WriteDispatcherSpillTest.CapturedLog.on(WriteDispatcher.class);
        try {
            write(1);
            dispatcher.enqueue(A, new SeriesWrite("k2", "in", 1L, 1d, GEN), holder);
            dispatcher.flushNodeSync(A, AWAIT);
            write(2);
            dispatcher.flushNodeSync(A, AWAIT);

            assertEquals(2, dispatcher.unfencedSeries());
            assertEquals(1L, log.count("NGRRD_WRITER_UNFENCED"), "no máximo um WARN por nó no intervalo");
            assertTrue(log.count("via=WRITE_BATCH") >= 1L);
            assertEquals(3, nodes.acceptedEpochs(K).size() + nodes.acceptedEpochs("k2").size(),
                    "sem requireFencing, a escrita continua");
        } finally {
            log.close();
        }
        nodes.legacy.remove(A);
        write(3);
        dispatcher.flushSeriesSync(K, A, AWAIT);
        assertEquals(1, dispatcher.unfencedSeries(), "a confirmação limpa só a série confirmada");
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void loteSemEcoComRequireFencingTornaARotaTerminalEFalhaAsPendentesSemEnvio() {
        newDispatcher(1, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.fencingPolicy(true, WriteDispatcher.FencingSupport.ANY);
        nodes.legacy.add(A);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        CountDownLatch gate = nodes.holdNextBatch();
        write(1);
        nodes.awaitHeld();
        write(2, 3);
        gate.countDown();

        Await.untilTrue("pendentes falhadas no cliente", AWAIT, () -> dispatcher.samplesFailed() == 2L);
        assertEquals(1, nodes.batchesTo(A).size(), "nenhum lote depois da falta de eco");
        assertEquals(1L, dispatcher.samplesSent(), "a amostra do lote OK está gravada no dono");
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, assertThrows(NgrrdClusterException.class, () -> write(4)).code());
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT)).code());
        Await.untilTrue("aviso de série terminal", AWAIT, () -> !terminals.isEmpty());
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, terminals.get(0).code());
        assertEquals(1, dispatcher.unfencedSeries());
    }

    // ------------------------------------------------------------------ capacidade no redirecionamento (D9)

    @Test
    void redirecionamentoDeRotaComEpochParaDonoSemCapacidadeTornaARotaTerminal() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.fencingPolicy(false, node -> B.equals(node)
                ? NodeCapabilities.Support.REFUSED : NodeCapabilities.Support.ADVERTISED);
        nodes.wrongOwner.put(A, B);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        dispatcher.beginGeneration("k3", GEN, A, holder.epoch(5L), 5L);
        dispatcher.beginGeneration("k2", GEN, A, other);
        WriteDispatcherSpillTest.CapturedLog log = WriteDispatcherSpillTest.CapturedLog.on(WriteDispatcher.class);
        try {
            write(1, 2);
            dispatcher.enqueue(A, new SeriesWrite("k3", "in", 1L, 1d, GEN), holder);
            dispatcher.enqueue(A, new SeriesWrite("k2", "in", 1L, 1d, GEN), other);
            Await.untilTrue("amostras das rotas com epoch falhadas", AWAIT, () -> dispatcher.samplesFailed() == 3L);
            // F7: um WARN por nó no intervalo, no formato fixado, pelo mesmo limitador.
            assertEquals(1L, log.count("NGRRD_WRITER_UNFENCED"), "duas séries recusadas, um WARN por nó");
            assertEquals(1L, log.count("NGRRD_WRITER_UNFENCED nó=" + B + " série="));
            assertTrue(log.count("via=REDIRECT requireFencing=false suprimidos=0") == 1L);
        } finally {
            log.close();
        }
        Await.untilTrue("rota sem epoch seguiu o redirecionamento", AWAIT,
                () -> nodes.acceptedEpochs("k2").size() == 1);
        assertTrue(nodes.batchesTo(B).stream().noneMatch(batch -> batch.request().writes().stream()
                .anyMatch(w -> w.seriesKey().equals(K))), "nada da rota com epoch chega ao dono sem cerca");
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, assertThrows(NgrrdClusterException.class, () -> write(3)).code());
        Await.untilTrue("aviso de série terminal", AWAIT, () -> !terminals.isEmpty());
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, terminals.get(0).code());
    }

    @Test
    void redirecionamentoParaDonoComCapacidadeSegueComOEpoch() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.fencingPolicy(false, node -> NodeCapabilities.Support.ADVERTISED);
        nodes.wrongOwner.put(A, B);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2);
        dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
        assertEquals(Map.of(1L, 5L, 2L, 5L), nodes.acceptedEpochs(K));
        assertTrue(nodes.batchesTo(B).stream().allMatch(batch -> Map.of(K, 5L).equals(batch.request().writerEpochs())));
    }

    // ------------------------------------------------------------------ drenagem antes de subir (D31)

    @Test
    void drenagemEsperaAsAmostrasDoEpochAnteriorDentroDoPrazoSemLancar() throws Exception {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2, 3);
        CountDownLatch gate = nodes.holdNextBatch();
        CompletableFuture<Long> drain = CompletableFuture.supplyAsync(
                () -> dispatcher.drainBeforeEpochRaise(K, GEN, 7L, deadline(AWAIT)));
        nodes.awaitHeld();
        assertFalse(drain.isDone(), "a drenagem espera o lote do epoch anterior");
        gate.countDown();
        assertEquals(3L, drain.get(20, TimeUnit.SECONDS));
        assertEquals(3L, dispatcher.fencingDrainedOnReopen());
        assertEquals(Map.of(1L, 5L, 2L, 5L, 3L, 5L), nodes.acceptedEpochs(K));

        // Sem nada pendente, ou com a rota já no epoch novo: nada a esperar.
        assertEquals(0L, dispatcher.drainBeforeEpochRaise(K, GEN, 7L, deadline(AWAIT)));
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(7L), 7L);
        write(4);
        assertEquals(0L, dispatcher.drainBeforeEpochRaise(K, GEN, 7L, deadline(AWAIT)));

        // Prazo esgotado: devolve sem lançar, e o resto segue com o próprio epoch.
        CountDownLatch stuck = nodes.holdNextBatch();
        long started = System.nanoTime();
        assertEquals(0L, dispatcher.drainBeforeEpochRaise(K, GEN, 9L, deadline(Duration.ofMillis(300))));
        assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(10));
        stuck.countDown();
        dispatcher.flushSeriesSync(K, A, AWAIT);
        assertEquals(7L, nodes.acceptedEpochs(K).get(4L));
    }

    // ------------------------------------------------------------------ spill e vai e vem de posse

    @Test
    void spillPreservaOEpochDaAdmissaoENoVaiEVemDePosseNenhumaAmostraDoEpochCercadoEAceita() {
        newSpillDispatcher(4, 2);
        nodes.down.add(A);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        for (long ts = 1; ts <= 20; ts++) {
            write(ts);
        }
        Await.untilTrue("amostras sob 5 no spill", AWAIT, () -> {
            NodeSpill spill = dispatcher.nodeSpill(A);
            return spill != null && spill.liveSamples() > 0 && spill.samplesInMemory() == 0;
        });
        // B assume com 6; A readquire e reabre com 7 (o dono já viu 7).
        nodes.stored.put(K, 6L);
        nodes.stored.put(K, 7L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(7L), 7L);
        for (long ts = 21; ts <= 25; ts++) {
            write(ts);
        }
        nodes.down.remove(A);

        Await.untilTrue("todas as amostras com desfecho", AWAIT,
                () -> dispatcher.samplesSent() + dispatcher.samplesFailed() == 25L);
        Map<Long, Long> accepted = nodes.acceptedEpochs(K);
        assertEquals(Set.of(21L, 22L, 23L, 24L, 25L), accepted.keySet(), "nenhuma amostra sob 5 foi aceita");
        assertTrue(accepted.values().stream().allMatch(epoch -> epoch == 7L));
        assertEquals(20L, dispatcher.fenced());
        for (FencingNodes.Batch batch : nodes.batchesTo(A)) {
            Set<Long> epochs = new HashSet<>();
            for (long ts : batch.timestamps()) {
                epochs.add(ts <= 20 ? 5L : 7L);
            }
            assertEquals(1, epochs.size(), "lote misturou epochs da série: " + batch.timestamps());
            assertEquals(epochs.iterator().next(), batch.request().writerEpochs().get(K),
                    "o lote leva o epoch da admissão: " + batch.timestamps());
        }
        assertEquals(0L, dispatcher.spillOrderViolations());
    }

    // ------------------------------------------------------------------ handle: abertura e reabertura

    @Test
    void openComEpochExigeCapacidadeEEcoEFencedTrazOEpochAtual() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        capabilities = CapabilityFixtures.advertising(WITHOUT_FENCING);
        RemoteSeriesHandle noCapability = newHandle(K, true, 5L);
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, assertThrows(NgrrdClusterException.class,
                noCapability::open).code());
        assertTrue(nodes.opens.isEmpty(), "sem write.fencing, nenhum OPEN");

        capabilities = CapabilityFixtures.advertisingAll();
        nodes.legacy.add(A);
        RemoteSeriesHandle noEcho = newHandle(K, true, 5L);
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, assertThrows(NgrrdClusterException.class, noEcho::open).code());
        assertFalse(noEcho.isOpen());
        assertFalse(dispatcher.hasRoute(K), "sem eco, a abertura do chamador não cria rota");

        nodes.legacy.remove(A);
        nodes.stored.put(K, 9L);
        RemoteSeriesHandle fenced = newHandle(K, true, 5L);
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, fenced::open);
        assertEquals(ErrorCode.FENCED, failure.code());
        assertTrue(failure.getMessage().contains("9"), failure.getMessage());

        RemoteSeriesHandle accepted = newHandle(K, true, 9L);
        accepted.open();
        assertEquals(9L, nodes.opens.getLast().writerEpoch());
        assertEquals(9L, dispatcher.routeWriterEpoch(K));
    }

    @Test
    void reaberturaSemEcoSegueNaoCercadaPorPadraoEComRequireFencingFicaTerminal() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        RemoteSeriesHandle handle = newHandle(K, true, 5L);
        handle.open();
        nodes.legacy.add(A);
        WriteDispatcherSpillTest.CapturedLog log = WriteDispatcherSpillTest.CapturedLog.on(WriteDispatcher.class);
        try {
            assertTrue(handle.reopen(), "sem requireFencing, a reabertura segue");
            assertEquals(1L, log.count("via=OPEN"));
        } finally {
            log.close();
        }
        assertEquals(1, dispatcher.unfencedSeries());
        assertTrue(handle.isOpen());

        dispatcher.fencingPolicy(true, WriteDispatcher.FencingSupport.ANY);
        assertFalse(handle.reopen());
        assertFalse(handle.isOpen());
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, assertThrows(NgrrdClusterException.class,
                () -> handle.write("in", new Sample(1L, 1d))).code());
    }

    @Test
    void reaberturaCercadaTornaRotaEHandleTerminaisComFenced() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        RemoteSeriesHandle handle = newHandle(K, true, 5L);
        handle.open();
        nodes.stored.put(K, 8L);
        assertFalse(handle.reopen());
        assertFalse(handle.isOpen());
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> handle.write("in", new Sample(1L, 1d)));
        assertEquals(ErrorCode.FENCED, failure.code());
    }

    @Test
    void reaberturaEmDonoNovoSemCapacidadeTornaOHandleTerminal() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        capabilities = CapabilityFixtures.advertisingByNode(Map.of(A, StorageCapabilities.ALL, B, WITHOUT_FENCING));
        RemoteSeriesHandle handle = newHandle(K, true, 5L);
        handle.open();
        placements.owner = B;
        int opensBefore = nodes.opens.size();
        assertFalse(handle.reopen());
        assertEquals(opensBefore, nodes.opens.size(), "nenhum OPEN no dono sem a capacidade");
        assertFalse(handle.isOpen());
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, assertThrows(NgrrdClusterException.class,
                () -> handle.write("in", new Sample(1L, 1d))).code());
    }

    @Test
    void reaberturaEmDonoNovoComStatusIndisponivelNaoERecusaConfirmada() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        // B sem status publicado (nem local nem no líder): a conferência é desconhecida, não uma recusa (§3.3.4 item 7).
        // A espera da releitura corre num relógio próprio que avança a cada pausa, para não gastar o prazo real da
        // reabertura (o custo de esperar pelo status, aceito, não é o que este teste mede).
        AtomicLong probeMillis = new AtomicLong();
        Clock probeClock = new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { return Instant.ofEpochMilli(probeMillis.get()); }
        };
        capabilities = new NodeCapabilities(
                node -> A.equals(node) ? Optional.of(CapabilityFixtures.status(A, StorageCapabilities.ALL))
                        : Optional.empty(),
                node -> A.equals(node) ? Optional.of(CapabilityFixtures.status(A, StorageCapabilities.ALL))
                        : Optional.empty(),
                probeClock, pause -> probeMillis.addAndGet(Math.max(1L, pause.toMillis())));
        assertEquals(NodeCapabilities.Support.UNKNOWN,
                capabilities.probe(B, StorageCapabilities.WRITE_FENCING, Duration.ofSeconds(1)));
        assertEquals(NodeCapabilities.Support.ADVERTISED,
                capabilities.probe(A, StorageCapabilities.WRITE_FENCING, Duration.ofSeconds(1)));
        RemoteSeriesHandle handle = newHandle(K, true, 5L);
        handle.open();
        placements.owner = B;

        assertTrue(handle.reopen(), "status desconhecido segue a reabertura; o eco do OPEN confirma a cerca");
        assertTrue(handle.isOpen());
        assertEquals(B, handle.owner());
        assertEquals(5L, nodes.opensOf(K).getLast().writerEpoch());
        assertEquals(0, dispatcher.unfencedSeries(), "B ecoou a cerca");
        handle.write("in", new Sample(1L, 1d));
        dispatcher.flushGenerationSync(K, GEN, B, AWAIT);
        assertEquals(Map.of(1L, 5L), nodes.acceptedEpochs(K));
    }

    @Test
    void leitorComWriterOptionsERecusadoSemOpenEOEscritorSegueGravandoSemCerca() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        SeriesHandleCache cache = new SeriesHandleCache();
        NgrrdHandle writer = cache.open(K, true, 5L, opener(cache, K, true, 5L));
        writer.write("in", new Sample(1L, 1d));
        int opensBefore = nodes.opens.size();
        int rpcBefore = nodes.calls();

        // Pela API do cliente, antes do cache; pelo cache (a vista somente leitura); e no próprio handle.
        IllegalArgumentException api = assertThrows(IllegalArgumentException.class,
                () -> DefaultNgrrdClusterClient.requireWritableForWriter(
                        Ngrrd.OpenOptions.defaults().withCreateIfMissing(false), WriterOptions.epoch(9L)));
        assertTrue(api.getMessage().contains("WriterOptions exige handle gravável"), api.getMessage());
        DefaultNgrrdClusterClient.requireWritableForWriter(Ngrrd.OpenOptions.defaults().withCreateIfMissing(false),
                null);
        assertThrows(IllegalArgumentException.class, () -> cache.open(K, false, 9L, opener(cache, K, false, 9L)));
        assertThrows(IllegalArgumentException.class, () -> newHandle("k2", false, 4L));

        assertEquals(opensBefore, nodes.opens.size(), "nenhum OPEN do leitor");
        assertEquals(rpcBefore, nodes.calls(), "nenhum RPC do leitor");
        assertEquals(5L, nodes.stored.get(K), "nada foi cercado");
        assertEquals(5L, ((RemoteSeriesHandle) writer).writerEpoch(), "o epoch do escritor fica intacto");
        assertEquals(5L, dispatcher.routeWriterEpoch(K));
        assertInstanceOf(ReadOnlyHandleView.class, cache.open(K, false, 0L, opener(cache, K, false, 0L)),
                "sem WriterOptions, o leitor recebe a vista de sempre");
        writer.write("in", new Sample(2L, 2d));
        writer.flush();
        assertEquals(Map.of(1L, 5L, 2L, 5L), nodes.acceptedEpochs(K), "o escritor legítimo segue gravando com 5");
        assertTrue(terminals.isEmpty());
    }

    // ------------------------------------------------------------------ matriz do cache (§3.3.4 item 2)

    @Test
    void matrizDoCacheIgualMaiorMenorSemWriterOptionsELeitorRecusado() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        SeriesHandleCache cache = new SeriesHandleCache();

        NgrrdHandle first = cache.open(K, true, 5L, opener(cache, K, true, 5L));
        assertSame(first, cache.open(K, true, 5L, opener(cache, K, true, 5L)), "igual: reaproveita");
        assertEquals(1, nodes.opensOf(K).size());

        first.write("in", new Sample(1L, 1d));
        assertSame(first, cache.open(K, true, 7L, opener(cache, K, true, 7L)), "maior: o mesmo handle sobe");
        assertEquals(List.of(5L, 7L), nodes.opensOf(K).stream().map(OpenRequest::writerEpoch).toList());
        assertEquals(7L, ((RemoteSeriesHandle) first).writerEpoch());
        assertEquals(7L, dispatcher.routeWriterEpoch(K));
        assertEquals(Map.of(1L, 5L), nodes.acceptedEpochs(K), "drenou a amostra de 5 antes do OPEN com 7");
        assertEquals(1L, dispatcher.fencingDrainedOnReopen());

        int rpcBefore = nodes.calls();
        NgrrdClusterException lower = assertThrows(NgrrdClusterException.class,
                () -> cache.open(K, true, 5L, opener(cache, K, true, 5L)));
        assertEquals(ErrorCode.FENCED, lower.code());
        assertEquals(rpcBefore, nodes.calls(), "menor: FENCED local, sem RPC");

        assertSame(first, cache.open(K, true, 0L, opener(cache, K, true, 0L)),
                "sem WriterOptions: reaproveita e mantém o epoch");
        assertEquals(7L, dispatcher.routeWriterEpoch(K));
        assertEquals(2, nodes.opensOf(K).size());

        assertThrows(IllegalArgumentException.class, () -> cache.open(K, false, 9L, opener(cache, K, false, 9L)),
                "createIfMissing=false com WriterOptions é recusado");
        assertEquals(7L, ((RemoteSeriesHandle) first).writerEpoch(), "a vista nunca sobe o epoch do gravável");
        assertEquals(7L, dispatcher.routeWriterEpoch(K));
        assertEquals(2, nodes.opensOf(K).size());

        // Handle aberto sem epoch diante de WriterOptions: tratado como "maior".
        NgrrdHandle plain = cache.open("k2", true, 0L, opener(cache, "k2", true, 0L));
        assertSame(plain, cache.open("k2", true, 3L, opener(cache, "k2", true, 3L)));
        assertEquals(Arrays.asList(null, 3L), nodes.opensOf("k2").stream().map(OpenRequest::writerEpoch).toList());
        assertEquals(3L, dispatcher.routeWriterEpoch("k2"));
    }

    @Test
    void vaiEVemDePosseComOAvisoTerminalAntesDoOpenFechaOHandleCercadoEAbreUmNovo() throws Exception {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.MARKS);
        SeriesHandleCache cache = new SeriesHandleCache();
        NgrrdHandle a5 = cache.open(K, true, 5L, opener(cache, K, true, 5L));
        a5.write("in", new Sample(1L, 1d));
        a5.write("in", new Sample(2L, 2d));
        // B assume a série com 6, sem A saber.
        nodes.stored.put(K, 6L);
        // O OPEN com 7 só chega ao dono depois que o aviso terminal do lote cercado fechou o handle.
        CountDownLatch openGate = new CountDownLatch(1);
        nodes.openHold = openGate;
        CompletableFuture<NgrrdHandle> raised = CompletableFuture.supplyAsync(
                () -> cache.open(K, true, 7L, opener(cache, K, true, 7L)));
        Await.untilTrue("aviso terminal fechou o handle sob 5", AWAIT, () -> !((RemoteSeriesHandle) a5).isOpen());
        assertTrue(nodes.openHeld.await(20, TimeUnit.SECONDS));
        openGate.countDown();
        NgrrdHandle a7 = raised.get(20, TimeUnit.SECONDS);

        assertTrue(a7 != a5 && ((RemoteSeriesHandle) a7).isOpen(), "o cache abriu um handle novo com 7");
        assertEquals(7L, ((RemoteSeriesHandle) a7).writerEpoch());
        a7.write("in", new Sample(3L, 3d));
        dispatcher.flushSeriesSync(K, A, AWAIT);
        assertEquals(Map.of(3L, 7L), nodes.acceptedEpochs(K), "nenhuma amostra de A sob 5 aceita");
        assertEquals(2L, dispatcher.fenced());
    }

    @Test
    void vaiEVemDePosseComOAvisoTerminalDepoisDoOpenMantemOHandleQueSubiu() throws Exception {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.MARKS);
        SeriesHandleCache cache = new SeriesHandleCache();
        CountDownLatch listenerGate = new CountDownLatch(1);
        dispatcher.routeProbe(new WriteDispatcher.RouteProbe() {
            @Override
            public void beforeTerminal(String seriesKey, NgrrdClusterException failure) {
                try {
                    // O aviso do lote cercado sob 5 só segue depois que o open(7) terminou.
                    assertTrue(listenerGate.await(20, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        NgrrdHandle a5 = cache.open(K, true, 5L, opener(cache, K, true, 5L));
        a5.write("in", new Sample(1L, 1d));
        a5.write("in", new Sample(2L, 2d));
        nodes.stored.put(K, 6L);

        NgrrdHandle a7 = cache.open(K, true, 7L, opener(cache, K, true, 7L));
        listenerGate.countDown();
        assertSame(a5, a7, "a drenagem terminou e o mesmo handle subiu para 7");
        assertEquals(7L, ((RemoteSeriesHandle) a7).writerEpoch());
        Await.untilTrue("aviso terminal entregue", AWAIT, () -> dispatcher.fenced() == 2L);
        a7.write("in", new Sample(3L, 3d));
        dispatcher.flushSeriesSync(K, A, AWAIT);
        assertTrue(((RemoteSeriesHandle) a7).isOpen(), "o aviso atrasado do epoch 5 não fecha o handle já em 7");
        assertEquals(Map.of(3L, 7L), nodes.acceptedEpochs(K), "nenhuma amostra de A sob 5 aceita, a de 7 sim");
    }

    @Test
    void terminalDaCercaSoFechaOHandleNoEpochEmQueFoiDecidido() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        RemoteSeriesHandle handle = newHandle(K, true, 7L);
        handle.open();
        NgrrdClusterException fenced = new NgrrdClusterException(ErrorCode.FENCED, "FENCED série=" + K);
        handle.failGeneration(GEN, fenced, 5L);
        handle.failGeneration("outra", fenced, 9L);
        assertTrue(handle.isOpen(), "aviso de epoch anterior, ou de outra geração, não fecha");
        handle.failGeneration(GEN, fenced, 7L);
        assertFalse(handle.isOpen(), "aviso no epoch do handle fecha");
    }

    @Test
    void statusIndisponivelNaoERecusaConfirmadaNoRedirecionamento() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        NodeCapabilities unknown = new NodeCapabilities(node -> Optional.empty(), node -> Optional.empty());
        assertEquals(NodeCapabilities.Support.UNKNOWN,
                unknown.probe(B, StorageCapabilities.WRITE_FENCING, Duration.ofMillis(50)));
        assertEquals(NodeCapabilities.Support.REFUSED, CapabilityFixtures.advertising(WITHOUT_FENCING)
                .probe(B, StorageCapabilities.WRITE_FENCING, Duration.ofMillis(50)));
        dispatcher.fencingPolicy(false, DefaultNgrrdClusterClient.fencingSupport(unknown, Duration.ofMillis(200)));
        nodes.wrongOwner.put(A, B);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2);

        dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
        assertEquals(Map.of(1L, 5L, 2L, 5L), nodes.acceptedEpochs(K), "status desconhecido segue o redirecionamento");
        assertTrue(terminals.isEmpty(), "a rota não vira terminal sem recusa confirmada");
        write(3);
        dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
    }

    // ------------------------------------------------------------------ contador de rotas cercadas (fast path)

    @Test
    void contadorDeRotasCercadasEZeroNoModoPadraoEAcompanhaACercaELimpeza() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1);
        dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
        assertEquals(0, dispatcher.fencedRoutesCount());

        // recusa FENCED do dono: a rota passa a contar uma vez, e o lote seguinte da série falha localmente.
        nodes.stored.put(K, 6L);
        write(2);
        assertThrows(NgrrdClusterException.class, () -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT));
        assertEquals(1, dispatcher.fencedRoutesCount());
        assertEquals(1, dispatcher.liveFencedRoutes());
        assertTrue(dispatcher.fenceRouteForTest(K, 5L));
        assertEquals(1, dispatcher.fencedRoutesCount(), "recercar a mesma rota não conta duas vezes");

        // open com epoch maior limpa a cerca.
        nodes.stored.put(K, 7L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(7L), 7L);
        assertEquals(0, dispatcher.fencedRoutesCount());
        assertFalse(dispatcher.fencedRoutesCounterBroken());
    }

    @Test
    void loteComSerieCercadaFalhaLocalmenteSemEnvioQuandoOContadorEMaiorQueZero() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        write(1, 2);
        // a cerca chega com as amostras ainda no buffer (epoch 5 <= cerca): o envio as falha no cliente.
        assertTrue(dispatcher.fenceRouteForTest(K, 5L));
        assertEquals(1, dispatcher.fencedRoutesCount());

        NgrrdClusterException barrier = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT));
        assertEquals(ErrorCode.FENCED, barrier.code());
        assertEquals(2L, dispatcher.fenced());
        assertTrue(nodes.batchesTo(A).isEmpty(), "nenhum lote chegou ao dono: " + nodes.batchesTo(A));
    }

    @Test
    void contadorSaiDeUmQuandoAGeracaoTerminaSemPendentesComARotaCercada() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        assertTrue(dispatcher.fenceRouteForTest(K, 5L));
        assertEquals(1, dispatcher.fencedRoutesCount());

        // último holder sai sem escritas pendentes: a rota ociosa sai do mapa (endGeneration -> tryRemove).
        dispatcher.endGeneration(K, GEN, holder);

        assertEquals(0, dispatcher.fencedRoutesCount(), "a rota removida não pode ficar contada");
        assertEquals(0, dispatcher.liveFencedRoutes());
        assertFalse(dispatcher.fencedRoutesCounterBroken());
        // cercar a referência velha (rota já destacada) não volta a contar.
        assertFalse(dispatcher.fenceRouteForTest(K, 5L));
        assertEquals(0, dispatcher.fencedRoutesCount());
    }

    @Test
    void contadorVoltaAContarSoAsRotasVivasQuandoUmaRotaCercadaEDestacada() {
        newDispatcher(100, Duration.ofMinutes(10), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        String k2 = "device:r2/iface:eth0";
        String k3 = "device:r3/iface:eth0";
        for (String key : List.of(K, k2, k3)) {
            dispatcher.beginGeneration(key, GEN, A, holder.epoch(5L), 5L);
            assertTrue(dispatcher.fenceRouteForTest(key, 5L));
        }
        assertEquals(3, dispatcher.fencedRoutesCount());

        // geração substituída: a rota cercada antiga sai do mapa e a nova nasce sem cerca.
        dispatcher.beginGeneration(K, "g2", A, holder.epoch(5L), 5L);
        assertEquals(2, dispatcher.fencedRoutesCount());
        // geração removida sem holder (abertura somente leitura): a rota cercada some do mapa.
        dispatcher.beginGeneration(k2, "g2", A, null, 0L);
        assertEquals(1, dispatcher.fencedRoutesCount());
        assertEquals(dispatcher.liveFencedRoutes(), dispatcher.fencedRoutesCount());
        // cercar uma rota destacada (referência velha) não conta.
        assertFalse(dispatcher.fenceRouteForTest(k2, 5L));
        assertEquals(1, dispatcher.fencedRoutesCount());
        assertFalse(dispatcher.fencedRoutesCounterBroken());
    }

    @Test
    void contadorNuncaFicaNegativoNemZeroComRotaCercadaVivaSobConcorrencia() throws Exception {
        newDispatcher(50, Duration.ofMillis(5), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        int keys = 8;
        List<String> names = new ArrayList<>();
        for (int i = 0; i < keys; i++) {
            names.add("device:c" + i + "/iface:eth0");
        }
        java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicInteger violations = new java.util.concurrent.atomic.AtomicInteger();
        AtomicLong epochs = new AtomicLong(10);
        List<Thread> threads = new ArrayList<>();
        // cercadores/limpadores: cercam, limpam (epoch maior) e substituem a geração, em rodízio.
        for (int t = 0; t < 4; t++) {
            int seed = t;
            threads.add(new Thread(() -> {
                int n = seed;
                while (!stop.get()) {
                    String key = names.get(n++ % keys);
                    long epoch = epochs.incrementAndGet();
                    dispatcher.beginGeneration(key, GEN, A, holder, epoch);
                    dispatcher.fenceRouteForTest(key, epoch);
                    switch (n % 3) {
                        case 0 -> dispatcher.beginGeneration(key, GEN, A, holder, epochs.incrementAndGet());
                        case 1 -> dispatcher.beginGeneration(key, "g" + n, A, holder, 0L);
                        default -> dispatcher.beginGeneration(key, "g" + n, A, null, 0L);
                    }
                }
            }, "fencer-" + t));
        }
        // escritores: passam pelo caminho de envio enquanto as rotas mudam de estado.
        for (int t = 0; t < 2; t++) {
            int seed = t;
            threads.add(new Thread(() -> {
                long ts = 1;
                int n = seed;
                while (!stop.get()) {
                    String key = names.get(n++ % keys);
                    try {
                        dispatcher.enqueue(A, new SeriesWrite(key, "in", ts, ts, GEN), holder);
                        ts++;
                    } catch (NgrrdClusterException | IllegalStateException expected) {
                        // rota cercada, fechada ou de outra geração: esperado neste cenário
                    }
                }
            }, "writer-" + t));
        }
        threads.add(new Thread(() -> {
            while (!stop.get()) {
                if (dispatcher.fencedRoutesCounterBroken()) {
                    violations.incrementAndGet();
                }
            }
        }, "checker"));
        threads.forEach(Thread::start);
        Thread.sleep(2_000);
        stop.set(true);
        for (Thread thread : threads) {
            thread.join(10_000);
        }
        assertEquals(0, violations.get(), "rota cercada viva com contador zero, ou contador negativo");
        assertEquals(dispatcher.liveFencedRoutes(), dispatcher.fencedRoutesCount(),
                "em repouso o contador é exatamente o número de rotas cercadas vivas");
    }

    // ------------------------------------------------------------------ apoio

    private void newDispatcher(int batch, Duration batchMaxDelay, NgrrdClusterConfig.WriteFailureReporting reporting) {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget(nodes::respond);
        nodes.rpc = rpc;
        placements = new FixedPlacementLookup(A, GEN);
        dispatcher = new WriteDispatcher(rpc, placements, RETRY, batch, batchMaxDelay, 10_000,
                NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                Clock.systemUTC(), null, null, reporting);
        holder.reopener(key -> false);
        dispatcher.routeProbe(FakeWriterContext.recordingTerminals(terminals));
    }

    private void newSpillDispatcher(long capacity, int batch) {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget(nodes::respond);
        nodes.rpc = rpc;
        placements = new FixedPlacementLookup(A, GEN);
        WriteDispatcher.SpillSettings settings = new WriteDispatcher.SpillSettings(tempDir.resolve("spill"),
                64L << 20, 1L << 30, Duration.ofMinutes(15), new LargeDisk());
        dispatcher = new WriteDispatcher(rpc, placements, RETRY, batch, Duration.ofMillis(10),
                new BufferLimit.Samples(capacity), NgrrdClusterConfig.BufferFullPolicy.SPILL, Duration.ofSeconds(5),
                Clock.systemUTC(), null, null, NgrrdClusterConfig.WriteFailureReporting.BARRIER, 2, settings);
        dispatcher.routeProbe(FakeWriterContext.recordingTerminals(terminals));
    }

    private RemoteSeriesHandle newHandle(String key, boolean createIfMissing, long epoch) {
        return newHandle(key, createIfMissing, epoch, (k, h) -> { });
    }

    private RemoteSeriesHandle newHandle(String key, boolean createIfMissing, long epoch,
            java.util.function.BiConsumer<String, RemoteSeriesHandle> onClose) {
        Ngrrd.OpenOptions options = createIfMissing ? Ngrrd.OpenOptions.defaults()
                : Ngrrd.OpenOptions.defaults().withCreateIfMissing(false);
        RemoteSeriesHandle handle = new RemoteSeriesHandle(key, "yaml: fake", "hash-1", Map.of(), options, placements,
                nodes.rpc, dispatcher, RETRY, Duration.ofSeconds(2), Duration.ofSeconds(2), Clock.systemUTC(), onClose,
                capabilities, () -> false);
        handle.initialWriterEpoch(epoch);
        return handle;
    }

    private Supplier<RemoteSeriesHandle> opener(SeriesHandleCache cache, String key, boolean createIfMissing,
            long epoch) {
        return () -> {
            RemoteSeriesHandle handle = newHandle(key, createIfMissing, epoch, cache::remove);
            handle.open();
            return handle;
        };
    }

    private void write(long... timestamps) {
        for (long ts : timestamps) {
            dispatcher.enqueue(A, new SeriesWrite(K, "in", ts, ts, GEN), holder);
        }
    }

    private static WriteBuffer.BarrierDeadline deadline(Duration budget) {
        long until = System.nanoTime() + budget.toNanos();
        return new WriteBuffer.BarrierDeadline() {
            @Override
            public long remainingNanos(String owner) {
                return until - System.nanoTime();
            }

            @Override
            public NgrrdClusterException expired() {
                return new NgrrdClusterException(ErrorCode.TIMEOUT, "prazo do teste");
            }
        };
    }

    private static Set<String> withoutFencing() {
        Set<String> capabilities = new HashSet<>(StorageCapabilities.ALL);
        capabilities.remove(StorageCapabilities.WRITE_FENCING);
        return Set.copyOf(capabilities);
    }

    /** Disco com espaço de sobra, medido de verdade. */
    private static final class LargeDisk implements SpillSizing.Disk {
        @Override
        public SpillSizing.Usage directoryUsage(Path dir) throws IOException {
            return SpillSizing.REAL_DISK.directoryUsage(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return 100L << 30;
        }
    }
}
