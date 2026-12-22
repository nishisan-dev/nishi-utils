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
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Dois escritores na mesma rota (spec 8.17.0, §3.3 e §3.4): cada amostra leva a época do contexto que a admitiu, o
 * fechamento de um contexto não tira a rota do outro, e a recusa da cerca vale só até a época que o dono recusou.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RouteContextAttachTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final String A = "storage-a";
    private static final String B = "storage-b";
    private static final String K = "s1";
    private static final String GEN = "g1";
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5),
            Duration.ofMillis(40));

    private final FencingNodes nodes = new FencingNodes();
    private final FakeWriterContext first = new FakeWriterContext();
    private final FakeWriterContext second = new FakeWriterContext();
    /** Quantos dos próximos lotes respondem {@code NOT_OPEN}. */
    private final AtomicInteger notOpenNext = new AtomicInteger();
    private WriteDispatcher dispatcher;

    @AfterEach
    void tearDown() {
        nodes.releaseAll();
        if (dispatcher != null) {
            dispatcher.close(Duration.ofSeconds(2));
        }
    }

    private void newDispatcher() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget((target, command, body) -> notOpenNext.getAndUpdate(n -> Math.max(0, n - 1)) > 0
                ? new WriteBatchResponse(Map.of(K, SeriesStatus.NOT_OPEN), Map.of(), Map.of())
                : nodes.respond(target, command, body));
        nodes.rpc = rpc;
        dispatcher = new WriteDispatcher(rpc, new FixedPlacementLookup(A, GEN), RETRY, 100, Duration.ofMillis(10),
                10_000, NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5), Clock.systemUTC(), null, null,
                NgrrdClusterConfig.WriteFailureReporting.MARKS);
    }

    private void write(FakeWriterContext context, long ts) {
        dispatcher.enqueue(A, new SeriesWrite(K, "in", ts, ts, GEN), context);
    }

    @Test
    void fecharUmContextoNaoAposentaARotaDoOutro() {
        newDispatcher();
        dispatcher.beginGeneration(K, GEN, A, first);
        dispatcher.beginGeneration(K, GEN, A, second);
        assertEquals(2, dispatcher.routeHolders(K));
        write(first, 1L);

        first.close();
        dispatcher.endGeneration(K, GEN, first);

        assertEquals(1, dispatcher.routeHolders(K));
        write(second, 2L);
        assertEquals(ErrorCode.CLOSED,
                assertThrows(NgrrdClusterException.class, () -> write(first, 3L)).code());
        dispatcher.flushSeriesSync(K, A, AWAIT);
        assertEquals(List.of(1L, 2L), List.copyOf(nodes.acceptedEpochs(K).keySet()));

        second.close();
        dispatcher.endGeneration(K, GEN, second);
        assertFalse(dispatcher.hasRoute(K), "sem contexto e ociosa, a rota sai");
    }

    @Test
    void contextoQueAdmiteEntraNaRotaDaChaveERecebeATrocaDeDono() {
        newDispatcher();
        dispatcher.beginGeneration(K, GEN, A, first);
        write(second, 1L);
        assertEquals(2, dispatcher.routeHolders(K), "a admissão liga o contexto à rota");
        dispatcher.flushSeriesSync(K, A, AWAIT);

        nodes.wrongOwner.put(A, B);
        write(first, 2L);
        dispatcher.flushSeriesSync(K, A, AWAIT);

        // Sem época, a cerca do dono novo não é conferida.
        List<FakeWriterContext.OwnerChange> expected = List.of(new FakeWriterContext.OwnerChange(K, GEN, B, false));
        Await.untilTrue("os dois contextos avisados", AWAIT, () -> !second.ownerChanges().isEmpty());
        assertEquals(expected, first.ownerChanges());
        assertEquals(expected, second.ownerChanges());
    }

    @Test
    void epocasDiferentesNaoSeBloqueiamEARecusaValeSoParaAMenor() {
        newDispatcher();
        first.epoch(5L);
        second.epoch(7L);
        dispatcher.beginGeneration(K, GEN, A, first, 5L);
        write(first, 1L);
        write(second, 2L);
        dispatcher.flushSeriesSync(K, A, AWAIT);
        assertEquals(Map.of(1L, 5L, 2L, 7L), nodes.acceptedEpochs(K), "cada amostra leva a época de quem a admitiu");
        assertEquals(7L, dispatcher.routeWriterEpoch(K));

        // O dono já está em 7: a escrita sob 5 é admitida, enviada com 5 e recusada por ele.
        write(first, 3L);
        Await.untilTrue("recusa do dono na época 5", AWAIT, () -> dispatcher.fenced() == 1L);
        write(second, 4L);
        assertEquals(ErrorCode.FENCED,
                assertThrows(NgrrdClusterException.class, () -> write(first, 5L)).code());
        dispatcher.flushSeriesSync(K, A, AWAIT);

        assertEquals(Map.of(1L, 5L, 2L, 7L, 4L, 7L), nodes.acceptedEpochs(K));
        Await.untilTrue("aviso ao contexto recusado", AWAIT, () -> !first.terminals().isEmpty());
        assertEquals(5L, first.terminals().get(0).fencedEpoch(), "a época da recusa vai no aviso");
        assertTrue(second.terminals().stream().allMatch(terminal -> terminal.fencedEpoch() == 5L),
                "nenhum aviso cobre a época 7");
    }

    @Test
    void recusaNaMaiorEpocaValeParaOsDoisContextos() {
        newDispatcher();
        nodes.stored.put(K, 9L);
        first.epoch(5L);
        second.epoch(7L);
        dispatcher.beginGeneration(K, GEN, A, first, 5L);
        write(second, 1L);
        Await.untilTrue("recusa do dono na época 7", AWAIT, () -> dispatcher.fenced() == 1L);

        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class, () -> write(first, 2L)).code());
        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class, () -> write(second, 3L)).code());

        second.epoch(9L);
        write(second, 4L);
        dispatcher.flushSeriesSync(K, A, AWAIT);
        assertEquals(Map.of(4L, 9L), nodes.acceptedEpochs(K), "uma época maior que a recusada volta a admitir");
        assertEquals(0, dispatcher.fencedRoutesCount());
    }

    @Test
    void reaberturaTentaOsContextosDaMaiorEpocaParaAMenor() {
        newDispatcher();
        first.epoch(5L);
        second.epoch(7L).reopener(key -> false);
        dispatcher.beginGeneration(K, GEN, A, first, 5L);
        dispatcher.beginGeneration(K, GEN, A, second, 7L);
        notOpenNext.set(1);
        write(second, 1L);

        dispatcher.flushSeriesSync(K, A, AWAIT);

        assertEquals(List.of(K), second.reopens(), "o de maior época é o primeiro");
        assertEquals(List.of(K), first.reopens(), "sem sucesso nele, tenta o seguinte");
        assertEquals(1L, dispatcher.samplesSent());
    }
}
