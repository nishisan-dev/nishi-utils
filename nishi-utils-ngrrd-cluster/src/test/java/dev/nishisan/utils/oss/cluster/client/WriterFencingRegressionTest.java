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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.WriteMarkResult;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regressões da cerca por escritor no cliente apontadas na revisão da T7 (spec 8.16.0, §3.3.4), só com a API que já
 * existia no primeiro corte: reabertura velha concorrente a um {@code open} com epoch maior (F1), {@code ERROR}
 * anterior preservado pela limpeza da cerca (F3) e a conferência de {@code write.fencing} feita uma vez por nó, e não
 * por série, numa drenagem com redirecionamento (F5).
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class WriterFencingRegressionTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final String A = "storage-a";
    private static final String B = "storage-b";
    private static final String K = "device:r1/iface:eth0";
    private static final String GEN = "g1";
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5),
            Duration.ofMillis(40));

    private final FencingNodes nodes = new FencingNodes();
    private final FakeWriterContext holder = new FakeWriterContext().reopener(key -> false);
    /** Quem admite as amostras de {@link #write}. */
    private WriterContext writer = holder;
    private WriteDispatcher dispatcher;
    private FixedPlacementLookup placements;

    @AfterEach
    void tearDown() {
        nodes.releaseAll();
        if (dispatcher != null) {
            dispatcher.close(Duration.ofSeconds(2));
        }
    }

    // ------------------------------------------------------------------ F1

    @Test
    void reaberturaVelhaConcorrenteAOpenComEpochMaiorNaoCercaARotaNemOHandle() throws Exception {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        RemoteSeriesHandle handle = newHandle();
        handle.initialWriterEpoch(5L);
        handle.open();
        writer = handle;
        CountDownLatch release = new CountDownLatch(1);
        nodes.openHold = release;
        // Reabertura automática (NOT_OPEN do dispatcher) com o epoch 5, segurada antes de chegar ao dono.
        CompletableFuture<Boolean> reopen = CompletableFuture.supplyAsync(handle::reopen);
        assertTrue(nodes.openHeld.await(20, TimeUnit.SECONDS));
        // O chamador sobe para 7 (open(7) no cache), aceito pelo dono.
        handle.raiseWriterEpoch(7L);
        assertEquals(7L, dispatcher.routeWriterEpoch(K));
        assertEquals(7L, nodes.stored.get(K));
        write(1);
        release.countDown();
        assertFalse(reopen.get(20, TimeUnit.SECONDS), "a reabertura velha recebeu FENCED");

        assertTrue(handle.isOpen(), "o FENCED do epoch 5 não fecha o handle já em 7");
        write(2);
        dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
        assertEquals(Map.of(1L, 7L, 2L, 7L), nodes.acceptedEpochs(K), "o escritor legítimo sob 7 segue gravando");
        assertEquals(0L, dispatcher.fenced());
    }

    // ------------------------------------------------------------------ F3

    @Test
    void limpezaDaCercaPreservaUmErrorAnteriorComOCodigoOriginalEmBarrier() {
        newDispatcher(1, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        nodes.errorNext.set(1);
        write(1);
        Await.untilTrue("ERROR da seq 1", AWAIT, () -> dispatcher.samplesFailed() == 1L);
        NgrrdClusterException before = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT));
        nodes.stored.put(K, 6L);
        write(2);
        Await.untilTrue("FENCED da seq 2", AWAIT, () -> dispatcher.fenced() == 1L);
        NgrrdClusterException afterFence = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT));
        assertEquals(before.code(), afterFence.code(), "a barreira segue reportando o ERROR anterior: "
                + afterFence.getMessage());
        assertEquals(before.getMessage(), afterFence.getMessage());

        nodes.stored.put(K, 7L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(7L), 7L);
        write(3);
        NgrrdClusterException afterClear = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT),
                "a limpeza da cerca não apaga o ERROR da seq 1, anterior e sem relação com ela");
        assertEquals(before.code(), afterClear.code());
        assertEquals(before.getMessage(), afterClear.getMessage());
        // A barreira lança pela falha anterior sem esperar a seq 3: ela sai depois, com 7.
        Await.untilTrue("seq 3 aceita", AWAIT, () -> nodes.acceptedEpochs(K).containsKey(3L));
        assertEquals(7L, nodes.acceptedEpochs(K).get(3L), "a escrita sob 7 segue");
    }

    @Test
    void limpezaDaCercaPreservaAsFalhasNasMarcas() throws Exception {
        newDispatcher(1, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.MARKS);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(5L), 5L);
        nodes.errorNext.set(1);
        write(1);
        Await.untilTrue("ERROR da seq 1", AWAIT, () -> dispatcher.samplesFailed() == 1L);
        nodes.stored.put(K, 6L);
        write(2);
        Await.untilTrue("FENCED da seq 2", AWAIT, () -> dispatcher.fenced() == 1L);
        nodes.stored.put(K, 7L);
        dispatcher.beginGeneration(K, GEN, A, holder.epoch(7L), 7L);
        write(3);
        WriteMarkResult result = dispatcher.mark().completion().get(20, TimeUnit.SECONDS);
        assertEquals(Map.of(SeriesStatus.ERROR, 1L, SeriesStatus.FENCED, 1L), result.failuresByStatus());
    }

    // ------------------------------------------------------------------ F5

    @Test
    void conferenciaDaCapacidadeNoRedirecionamentoCustaUmaEsperaPorNoENaoUmaPorSerie() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        AtomicInteger checks = new AtomicInteger();
        CountDownLatch slowLeader = new CountDownLatch(1);
        dispatcher.fencingPolicy(false, node -> {
            checks.incrementAndGet();
            try {
                // Líder lento: segura a resposta da conferência (nunca liberado; cai pelo prazo).
                slowLeader.await(200, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return NodeCapabilities.Support.UNKNOWN;
        });
        nodes.wrongOwner.put(A, B);
        int series = 20;
        for (int i = 0; i < series; i++) {
            dispatcher.beginGeneration("s" + i, GEN, A, holder.epoch(5L), 5L);
        }
        for (int i = 0; i < series; i++) {
            dispatcher.enqueue(A, new SeriesWrite("s" + i, "in", 1L, 1d, GEN), holder);
        }
        Await.untilTrue("todas entregues em B", AWAIT, () -> dispatcher.samplesSent() == series);
        assertEquals(1, checks.get(), "uma conferência para o nó B, e não uma por série redirecionada");
        assertNotNull(nodes.batchesTo(B).getFirst());
    }

    // ------------------------------------------------------------------ F2 (janela da subida)

    @Test
    void falhaDaRotaCercadaNoEpochAnteriorNaJanelaDaSubidaNaoFechaOHandleSubido() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        RemoteSeriesHandle handle = newHandle();
        handle.initialWriterEpoch(5L);
        handle.open();
        CountDownLatch gate = nodes.holdNextBatch();
        holder.epoch(5L);
        write(1);
        nodes.awaitHeld();
        // Subida aceita pelo dono com o lote da época 5 em voo: o handle já está em 7 (passo 1 de
        // RemoteSeriesHandle.open) e a rota é cercada em 5 (o beginGeneration do passo 2 não rodou). O aviso da recusa,
        // flush e checkpoint nessa janela levam a falha da rota, mas não fecham o handle subido.
        nodes.stored.put(K, 7L);
        handle.initialWriterEpoch(7L);
        gate.countDown();
        Await.untilTrue("FENCED da seq 1", AWAIT, () -> dispatcher.fenced() == 1L);
        assertThrows(NgrrdClusterException.class, handle::flush);
        assertThrows(NgrrdClusterException.class, handle::checkpoint);
        assertTrue(handle.isOpen(), "a falha da rota cercada em 5 fechou o handle já em 7");
        // 8.17 (§3.3): a época da amostra é a do contexto que a admite, e a cerca em 5 não recusa a época 7. A
        // escrita dessa janela é aceita e sobe a rota para 7.
        handle.write("in", new dev.nishisan.utils.oss.api.Sample(2L, 2d));
        assertEquals(7L, dispatcher.routeWriterEpoch(K));
        dispatcher.beginGeneration(K, GEN, A, handle, 7L);
        handle.write("in", new dev.nishisan.utils.oss.api.Sample(3L, 3d));
        handle.flush();
        assertEquals(Map.of(2L, 7L, 3L, 7L), nodes.acceptedEpochs(K));
    }

    // ------------------------------------------------------------------ F5 (recusa não memorizada)

    @Test
    void recusaDaCapacidadeNaoEMemorizadaENoQueAcabaDeAnunciarRecebeORedirecionamento() {
        newDispatcher(100, Duration.ofMillis(20), NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        AtomicInteger checks = new AtomicInteger();
        dispatcher.fencingPolicy(false, node -> checks.incrementAndGet() == 1
                ? NodeCapabilities.Support.REFUSED : NodeCapabilities.Support.ADVERTISED);
        nodes.wrongOwner.put(A, B);
        dispatcher.beginGeneration("k1", GEN, A, holder.epoch(5L), 5L);
        dispatcher.enqueue(A, new SeriesWrite("k1", "in", 1L, 1d, GEN), holder);
        Await.untilTrue("k1 recusada (B ainda sem write.fencing)", AWAIT, () -> dispatcher.samplesFailed() == 1L);
        // B passa a anunciar write.fencing logo em seguida (rolling upgrade), dentro da validade da memória.
        dispatcher.beginGeneration("k2", GEN, A, holder.epoch(5L), 5L);
        dispatcher.enqueue(A, new SeriesWrite("k2", "in", 1L, 1d, GEN), holder);
        Await.untilTrue("k2 entregue em B", AWAIT, () -> nodes.acceptedEpochs("k2").size() == 1);
        assertEquals(2, checks.get(), "a recusa de k1 não foi reaproveitada para k2");
        assertEquals(Map.of(1L, 5L), nodes.acceptedEpochs("k2"));
        assertEquals(1L, dispatcher.samplesFailed());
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
    }

    private RemoteSeriesHandle newHandle() {
        return new RemoteSeriesHandle(K, "yaml: fake", "hash-1", Map.of(), Ngrrd.OpenOptions.defaults(), placements,
                nodes.rpc, dispatcher, RETRY, Duration.ofSeconds(2), Duration.ofSeconds(2), Clock.systemUTC(),
                (key, handle) -> { }, CapabilityFixtures.advertisingAll(), () -> false);
    }

    private void write(long... timestamps) {
        for (long ts : timestamps) {
            dispatcher.enqueue(A, new SeriesWrite(K, "in", ts, ts, GEN), writer);
        }
    }
}
