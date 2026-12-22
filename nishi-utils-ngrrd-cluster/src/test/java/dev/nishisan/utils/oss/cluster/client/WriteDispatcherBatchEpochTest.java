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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Montagem do {@code WRITE_BATCH} na forma compacta (8.17, §8.3 e D12): época padrão do lote é a mais frequente entre
 * as séries, o mapa leva só as exceções ({@code 0} = série sem época), e o nó sem {@code write.fencing.batchEpoch} no
 * status local recebe a forma da 8.16.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriteDispatcherBatchEpochTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final String A = "storage-a";
    private static final String GEN = "g1";
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5),
            Duration.ofMillis(40));

    private final BatchEpochNodes nodes = new BatchEpochNodes();
    /** Um escritor por série: cada uma tem a própria época. */
    private final Map<String, FakeWriterContext> writers = new ConcurrentHashMap<>();
    private WriteDispatcher dispatcher;
    private long ts = 1L;

    @AfterEach
    void tearDown() {
        if (dispatcher != null) {
            dispatcher.close(Duration.ofSeconds(2));
        }
    }

    @Test
    void epocaPadraoEAMaisFrequenteEOMapaLevaSoAsExcecoes() {
        newDispatcher();
        nodes.advertisedAt.put(A, 100L);
        open("k1", 5L);
        open("k2", 5L);
        open("k3", 5L);
        open("k4", 7L);
        open("k5", 0L);
        writeAll("k1", "k2", "k3", "k4", "k5");

        dispatcher.flushNodeSync(A, AWAIT);

        WriteBatchRequest request = singleBatch();
        assertEquals(5L, request.batchWriterEpoch());
        assertEquals(Map.of("k4", 7L, "k5", 0L), request.writerEpochs(), "0 marca a série sem época");
        assertEquals(5, nodes.batchesTo(A).get(0).response().statusBySeries().size());
        assertEquals(0L, dispatcher.batchEpochFallbacks());
    }

    @Test
    void mapaVazioQuandoTodasAsSeriesTemAMesmaEpoca() {
        newDispatcher();
        nodes.advertisedAt.put(A, 100L);
        open("k1", 5L);
        open("k2", 5L);
        writeAll("k1", "k2", "k1");

        dispatcher.flushNodeSync(A, AWAIT);

        WriteBatchRequest request = singleBatch();
        assertEquals(5L, request.batchWriterEpoch());
        assertEquals(Map.of(), request.writerEpochs(), "mapa presente e vazio");
        assertEquals(Boolean.TRUE, nodes.batchesTo(A).get(0).response().batchWriterEpochHonored());
        assertEquals(0, dispatcher.unfencedSeries());
    }

    @Test
    void noSemCapacidadeOuSemStatusRecebeOMapaCompleto() {
        newDispatcher();
        // Sem status local: suporte desconhecido conta como ausente (§9.1).
        open("k1", 5L);
        open("k2", 5L);
        open("k3", 0L);
        writeAll("k1", "k2", "k3");
        dispatcher.flushNodeSync(A, AWAIT);

        WriteBatchRequest request = singleBatch();
        assertNull(request.batchWriterEpoch());
        assertEquals(Map.of("k1", 5L, "k2", 5L), request.writerEpochs(), "forma da 8.16: mapa esparso completo");

        // Consulta local que falha também conta como ausência.
        dispatcher.batchEpochSupport(node -> {
            throw new IllegalStateException("status local indisponível");
        });
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        WriteBatchRequest second = nodes.batchesTo(A).get(1).request();
        assertNull(second.batchWriterEpoch());
        assertEquals(Map.of("k1", 5L, "k2", 5L), second.writerEpochs());
    }

    @Test
    void loteSemEpocaPadraoNaoConsultaACapacidadeDoNo() {
        newDispatcher();
        AtomicInteger queries = new AtomicInteger();
        dispatcher.batchEpochSupport(node -> {
            queries.incrementAndGet();
            return 100L;
        });
        open("k1", 0L);
        open("k2", 0L);
        open("k3", 5L);
        writeAll("k1", "k2", "k3");
        dispatcher.flushNodeSync(A, AWAIT);

        assertEquals(0, queries.get(), "a maioria sem época vai na forma antiga: nada a perguntar");
        assertEquals(Map.of("k3", 5L), singleBatch().writerEpochs());

        writeAll("k3");
        dispatcher.flushNodeSync(A, AWAIT);
        assertEquals(1, queries.get());
        assertEquals(5L, nodes.batchesTo(A).get(1).request().batchWriterEpoch());
    }

    @Test
    void empateVaiParaAMaiorEMaioriaSemEpocaMandaAFormaAntiga() {
        assertEquals(7L, WriteDispatcher.mostFrequentEpoch(List.of(series("a", 5L), series("b", 7L))),
                "empate: a maior");
        assertEquals(5L, WriteDispatcher.mostFrequentEpoch(List.of(series("a", 5L), series("b", 7L),
                series("c", 5L))));
        assertEquals(0L, WriteDispatcher.mostFrequentEpoch(List.of(series("a", 0L), series("b", 0L),
                series("c", 9L))), "a contagem é por série, não por amostra");

        newDispatcher();
        nodes.advertisedAt.put(A, 100L);
        open("k1", 0L);
        open("k2", 0L);
        open("k3", 9L);
        writeAll("k1", "k2", "k3", "k3", "k3");
        dispatcher.flushNodeSync(A, AWAIT);

        WriteBatchRequest request = singleBatch();
        assertNull(request.batchWriterEpoch(), "padrão 0: a forma da 8.16 já é a menor");
        assertEquals(Map.of("k3", 9L), request.writerEpochs());
    }

    // ------------------------------------------------------------------ apoio

    private void newDispatcher() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget(nodes::respond);
        dispatcher = new WriteDispatcher(rpc, new FixedPlacementLookup(A, GEN), RETRY, 100, Duration.ofMinutes(10),
                10_000, NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                Clock.systemUTC(), null, null, NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.batchEpochSupport(nodes.support());
    }

    private void open(String key, long epoch) {
        FakeWriterContext writer = writers.computeIfAbsent(key,
                ignored -> new FakeWriterContext().reopener(series -> false)).epoch(epoch);
        if (epoch > 0) {
            dispatcher.beginGeneration(key, GEN, A, writer, epoch);
        } else {
            dispatcher.beginGeneration(key, GEN, A, writer);
        }
    }

    private void writeAll(String... keys) {
        for (String key : keys) {
            dispatcher.enqueue(A, new SeriesWrite(key, "in", ts, ts, GEN), writers.get(key));
            ts++;
        }
    }

    private WriteBatchRequest singleBatch() {
        List<BatchEpochNodes.Batch> batches = nodes.batchesTo(A);
        assertEquals(1, batches.size(), "um lote: " + batches);
        return batches.get(0).request();
    }

    private static List<WriteDispatcher.Pending> series(String key, long epoch) {
        return List.of(new WriteDispatcher.Pending(new SeriesWrite(key, "in", 1L, 1d, GEN), epoch));
    }
}
