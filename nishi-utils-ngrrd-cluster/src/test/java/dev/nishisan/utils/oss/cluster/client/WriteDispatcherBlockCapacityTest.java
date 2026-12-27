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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.BufferFullPolicy;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.FakeLeader;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.FakeNodes;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.Gate;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;

import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.A;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Teto da memória de um nó fora do ar: a capacidade mais um lote, e o lote em falha nunca maior que a capacidade. */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class WriteDispatcherBlockCapacityTest {

    private static final Duration AWAIT = Duration.ofSeconds(30);
    private static final String X = "series-x";
    private static final String GENERATION = "g";

    @TempDir
    Path tempDir;

    private final FakeNodes nodes = new FakeNodes();
    private final RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
    private WriteDispatcher dispatcher;

    @AfterEach
    void tearDown() {
        if (dispatcher != null) {
            dispatcher.close(Duration.ofSeconds(1));
        }
    }

    private void start(long capacity, int batch, BufferFullPolicy policy) {
        rpc.respondByTarget(nodes::respond);
        WriteDispatcher.SpillSettings spill = policy != BufferFullPolicy.SPILL ? null
                : new WriteDispatcher.SpillSettings(tempDir.resolve("spill"), 64L << 20, 1L << 30,
                        Duration.ofMinutes(15), SpillSizing.REAL_DISK);
        dispatcher = new WriteDispatcher(rpc, new FakeLeader(),
                new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(1), Duration.ofMillis(3)), batch,
                Duration.ofMillis(5), new BufferLimit.Samples(capacity), policy, Duration.ofSeconds(20), key -> true,
                (key, owner) -> { }, Clock.systemUTC(), null, null, WriteFailureReporting.BARRIER, 2, spill);
        dispatcher.beginGeneration(X, GENERATION, A);
    }

    private void write(long ts) {
        dispatcher.enqueue(A, new SeriesWrite(X, "in", ts, ts, GENERATION));
    }

    private List<Integer> batchSizes() {
        return rpc.calls().stream().map(call -> ((WriteBatchRequest) call.body()).writes().size()).toList();
    }

    @ParameterizedTest
    @CsvSource({
            "BLOCK, 10, 500, 20", "BLOCK, 500, 500, 1000", "BLOCK, 1000, 500, 1500",
            "FAIL, 10, 500, 20", "FAIL, 500, 500, 1000", "FAIL, 1000, 500, 1500"})
    void memoriaDoNoForaDoArFicaNaCapacidadeMaisUmLote(BufferFullPolicy policy, long capacity, int batch, long ceiling)
            throws Exception {
        start(capacity, batch, policy);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        AtomicLong accepted = new AtomicLong();
        AtomicBoolean stop = new AtomicBoolean();
        Thread writer = Thread.ofPlatform().daemon().start(() -> {
            while (!stop.get()) {
                try {
                    write(accepted.get() + 1);
                    accepted.incrementAndGet();
                } catch (NgrrdClusterException full) {
                    // FAIL recusa com a memória cheia: tenta a mesma amostra de novo.
                    Thread.onSpinWait();
                }
            }
        });
        Await.untilTrue("memória cheia", AWAIT, () -> accepted.get() >= capacity);
        int calls = nodes.calls(A);
        Await.untilTrue("cem falhas com a memória cheia", AWAIT, () -> nodes.calls(A) >= calls + 100);
        long highWater = dispatcher.queueHighWater(A);

        assertTrue(highWater >= capacity, "a memória encheu: " + highWater);
        assertTrue(highWater <= ceiling, "memória de " + highWater + " amostras, teto " + ceiling);

        nodes.down.remove(A);
        stop.set(true);
        writer.join(AWAIT.toMillis());
        assertFalse(writer.isAlive());
        dispatcher.flushAllSync();
        assertEquals(LongStream.rangeClosed(1, accepted.get()).boxed().toList(), nodes.delivered(A, X));
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Com o excedente em disco, a memória do nó fora do ar tem o mesmo teto, e tudo sai em ordem na volta dele. */
    @ParameterizedTest
    @CsvSource({"10, 500, 20", "500, 500, 1000", "1000, 500, 1500"})
    void memoriaDoNoForaDoArTemOMesmoTetoComSpill(long capacity, int batch, long ceiling) {
        start(capacity, batch, BufferFullPolicy.SPILL);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        long total = 3 * ceiling;
        for (long ts = 1; ts <= total; ts++) {
            write(ts);
        }
        int calls = nodes.calls(A);
        Await.untilTrue("cem falhas com o excedente em disco", AWAIT, () -> nodes.calls(A) >= calls + 100);
        long highWater = dispatcher.queueHighWater(A);

        assertTrue(highWater >= capacity, "a memória encheu: " + highWater);
        assertTrue(highWater <= ceiling, "memória de " + highWater + " amostras, teto " + ceiling);

        nodes.down.remove(A);
        Await.untilTrue("tudo entregue", AWAIT, () -> nodes.delivered(A, X).size() >= total);
        assertEquals(LongStream.rangeClosed(1, total).boxed().toList(), nodes.delivered(A, X));
        assertEquals(0L, dispatcher.samplesFailed());
        assertEquals(0L, dispatcher.spillOrderViolations());
    }

    @Test
    void capacidadeDeUmaAmostraAindaEnviaComONoEmFalha() {
        start(1, 500, BufferFullPolicy.BLOCK);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        write(1);
        Await.untilTrue("várias falhas", AWAIT, () -> nodes.calls(A) >= 5);
        nodes.down.remove(A);
        dispatcher.flushAllSync();
        assertEquals(List.of(1L), nodes.delivered(A, X));
    }

    @Test
    void comNoSaoOLoteContinuaCheio() throws Exception {
        start(5_000, 500, BufferFullPolicy.BLOCK);
        Gate first = nodes.holdNext(A);
        write(1);
        first.awaitEntered();
        for (long ts = 2; ts <= 2_001; ts++) {
            write(ts);
        }
        first.open();
        dispatcher.flushAllSync();

        assertEquals(List.of(1, 500, 500, 500, 500), batchSizes());
        assertEquals(LongStream.rangeClosed(1, 2_001).boxed().toList(), nodes.delivered(A, X));
    }

    @Test
    void depoisDaVoltaDoNoOEscritorBloqueadoTerminaETudoSaiEmOrdem() {
        start(10, 500, BufferFullPolicy.BLOCK);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        Thread writer = Thread.ofPlatform().daemon().start(() -> LongStream.rangeClosed(1, 200).forEach(this::write));
        Await.untilTrue("memória acima da capacidade", AWAIT, () -> dispatcher.queueHighWater(A) > 10L);
        assertTrue(writer.isAlive());
        nodes.down.remove(A);
        Await.untilTrue("tudo entregue, em ordem", AWAIT, () -> nodes.delivered(A, X).size() == 200);
        assertEquals(LongStream.rangeClosed(1, 200).boxed().toList(), nodes.delivered(A, X));
        assertFalse(dispatcher.isInTransportBackoff(A));
    }
}
