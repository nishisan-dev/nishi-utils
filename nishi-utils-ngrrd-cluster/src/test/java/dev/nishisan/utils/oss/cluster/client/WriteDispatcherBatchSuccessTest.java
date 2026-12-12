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
import dev.nishisan.utils.oss.cluster.api.WriteMarkResult;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O que o {@code OK} de um lote com várias séries produz no cliente: contadores, aviso de sucesso por série
 * ({@code seriesSucceededListener}) na ordem do lote, conclusão das escritas e das marcas ({@code advanceInOrder}) e
 * as tentativas de reenvio por série no buffer do nó, zeradas só nas séries com {@code OK}.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriteDispatcherBatchSuccessTest {

    private static final Duration AWAIT = Duration.ofSeconds(10);
    private static final String A = "storage-a";
    private static final String GEN = "g1";
    private static final String DS = "in_octets";

    private final Object holder = new Object();
    private final List<String> succeededKeys = new CopyOnWriteArrayList<>();
    private RecordingClusterRpc rpc;
    private WriteDispatcher dispatcher;

    @AfterEach
    void tearDown() {
        if (dispatcher != null) {
            dispatcher.close(Duration.ofSeconds(2));
        }
    }

    @Test
    void sucessoDeUmLoteComVariasSeriesContaAvisaEConcluiTudoNaOrdemDoLote() throws Exception {
        newDispatcher(6, Duration.ofMinutes(10));
        rpc.respondDefault((command, body) -> okFor((WriteBatchRequest) body));
        for (String key : List.of("s1", "s2", "s3")) {
            dispatcher.beginGeneration(key, GEN, A, holder);
        }
        enqueue("s1", 1);
        enqueue("s2", 1);
        enqueue("s3", 1);
        enqueue("s1", 2);
        enqueue("s2", 2);
        // A sexta amostra fecha o lote por tamanho.
        enqueue("s3", 2);

        WriteMarkResult result = dispatcher.mark().completion().get(10, TimeUnit.SECONDS);

        assertTrue(result.succeeded(), result.toString());
        assertEquals(6L, result.samplesAdmitted());
        List<WriteBatchRequest> batches = writeBatches();
        assertEquals(1, batches.size(), "um lote só");
        assertEquals(List.of("s1", "s2", "s3", "s1", "s2", "s3"),
                batches.get(0).writes().stream().map(SeriesWrite::seriesKey).toList());
        assertEquals(6L, dispatcher.samplesSent());
        assertEquals(0L, dispatcher.samplesFailed());
        assertEquals(List.of("s1", "s2", "s3"), succeededKeys, "um aviso por série, na ordem do lote");
        for (String key : List.of("s1", "s2", "s3")) {
            assertFalse(dispatcher.hasPendingWrites(key), key);
            assertEquals(0, dispatcher.retryAttempts(A, key), key);
        }
    }

    @Test
    void okNoLoteZeraAsTentativasSoDasSeriesComOkEMantemAsDasOutras() throws Exception {
        newDispatcher(100, Duration.ofMillis(5));
        Map<String, AtomicInteger> sends = new ConcurrentHashMap<>();
        // Tentativas no buffer (s1, s2) no momento de cada envio, por "série#envio".
        Map<String, List<Integer>> attemptsAtSend = new ConcurrentHashMap<>();
        rpc.respondDefault((command, body) -> {
            WriteBatchRequest request = (WriteBatchRequest) body;
            Map<String, SeriesStatus> statuses = new LinkedHashMap<>();
            for (String key : new LinkedHashSet<>(request.writes().stream().map(SeriesWrite::seriesKey).toList())) {
                int send = sends.computeIfAbsent(key, ignored -> new AtomicInteger()).incrementAndGet();
                attemptsAtSend.put(key + "#" + send,
                        List.of(dispatcher.retryAttempts(A, "s1"), dispatcher.retryAttempts(A, "s2")));
                // s1: MIGRATING no 1o envio; s2: no 1o e no 2o; s3 sempre OK.
                boolean migrating = ("s1".equals(key) && send == 1) || ("s2".equals(key) && send <= 2);
                statuses.put(key, migrating ? SeriesStatus.MIGRATING : SeriesStatus.OK);
            }
            return new WriteBatchResponse(statuses, Map.of(), Map.of());
        });
        for (String key : List.of("s1", "s2", "s3")) {
            dispatcher.beginGeneration(key, GEN, A, holder);
            enqueue(key, 1);
        }

        WriteMarkResult result = dispatcher.mark().completion().get(10, TimeUnit.SECONDS);

        assertTrue(result.succeeded(), result.toString());
        assertEquals(3L, dispatcher.samplesSent());
        assertEquals(1, sends.get("s3").get());
        assertEquals(2, sends.get("s1").get());
        assertEquals(3, sends.get("s2").get());
        assertEquals(List.of(1, 1), attemptsAtSend.get("s1#2"), "um MIGRATING de cada antes do 2o envio de s1");
        assertEquals(1, attemptsAtSend.get("s2#2").get(1));
        assertEquals(List.of(0, 2), attemptsAtSend.get("s2#3"),
                "o OK de s1 zerou só as dela; o 2o MIGRATING de s2 somou a dela");
        assertEquals(List.of("s3", "s1", "s2"), succeededKeys, "um aviso por série, no OK dela");
        for (String key : List.of("s1", "s2", "s3")) {
            Await.untilTrue("tentativas de " + key + " zeradas pelo OK", AWAIT,
                    () -> dispatcher.retryAttempts(A, key) == 0);
            assertFalse(dispatcher.hasPendingWrites(key), key);
        }
    }

    // ------------------------------------------------------------------ apoio

    private void newDispatcher(int batchMaxSamples, Duration batchMaxDelay) {
        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(20), Duration.ofMillis(200));
        dispatcher = new WriteDispatcher(rpc, new FixedPlacementLookup(A, GEN), retry, batchMaxSamples,
                batchMaxDelay, 10_000, NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                key -> true, (key, owner) -> { }, Clock.systemUTC(), null, null,
                NgrrdClusterConfig.WriteFailureReporting.MARKS);
        dispatcher.seriesSucceededListener(succeededKeys::add);
    }

    private void enqueue(String key, long ts) {
        dispatcher.enqueue(A, new SeriesWrite(key, DS, ts, ts, GEN));
    }

    private List<WriteBatchRequest> writeBatches() {
        return rpc.calls().stream()
                .filter(call -> Commands.WRITE_BATCH.equals(call.command()))
                .map(call -> (WriteBatchRequest) call.body())
                .toList();
    }

    private static WriteBatchResponse okFor(WriteBatchRequest request) {
        Map<String, SeriesStatus> statuses = new LinkedHashMap<>();
        for (SeriesWrite write : request.writes()) {
            statuses.put(write.seriesKey(), SeriesStatus.OK);
        }
        return new WriteBatchResponse(statuses, Map.of(), Map.of());
    }
}
