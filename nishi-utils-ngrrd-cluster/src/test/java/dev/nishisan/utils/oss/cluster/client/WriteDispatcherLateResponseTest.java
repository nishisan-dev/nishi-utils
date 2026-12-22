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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.B;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.GEN;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.ONLY_ON_FLUSH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Resposta atrasada de um lote cuja rota já saiu do mapa e foi recriada, na mesma chave e na mesma geração: ela só vale
 * para a rota que admitiu as amostras, e não muda a nova (spec 8.17.0, §4.1, I2).
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriteDispatcherLateResponseTest {

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    @ParameterizedTest
    @EnumSource(value = SeriesStatus.class, names = {"OK", "WRONG_OWNER", "NOT_OPEN", "MIGRATING", "ERROR", "FENCED",
            "SERIES_DELETED", "QUARANTINED"})
    void respostaAtrasadaNaoAlteraARotaNova(SeriesStatus late) throws Exception {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 1, ONLY_ON_FLUSH);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch answer = new CountDownLatch(1);
        fixture.rpc.respondNext((command, body) -> {
            entered.countDown();
            try {
                assertTrue(answer.await(30, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            // Sem eco da cerca: um OK assim marcaria a rota como não cercada.
            return new WriteBatchResponse(Map.of(K, late), late == SeriesStatus.WRONG_OWNER ? Map.of(K, B) : Map.of(),
                    Map.of());
        });
        FakeWriterContext old = new FakeWriterContext().epoch(5L);
        fixture.write(old, K, 1L);
        assertTrue(entered.await(20, TimeUnit.SECONDS));
        // Uma abertura somente leitura de outra geração tira a rota do mapa com o lote em voo.
        dispatcher.beginGeneration(K, "g2", A, null);
        assertEquals(1L, dispatcher.samplesFailed(), "a amostra em voo já teve o desfecho dela");
        FakeWriterContext current = new FakeWriterContext().epoch(5L);
        fixture.write(current, K, 2L);

        answer.countDown();
        fixture.flush(K);

        assertEquals(Map.of(2L, 5L), fixture.nodes.acceptedEpochs(K), "a amostra nova é entregue ao dono da rota nova");
        assertEquals(1, fixture.nodes.batchesTo(A).size());
        assertEquals(List.of(), fixture.nodes.batchesTo(B), "a dica atrasada não move a rota nova");
        assertEquals(1L, dispatcher.samplesSent());
        assertEquals(1L, dispatcher.samplesFailed());
        assertEquals(0, dispatcher.unfencedSeries());
        assertEquals(0, dispatcher.fencedRoutesCount());
        assertEquals(List.of(), current.terminals());
        assertEquals(List.of(), current.ownerChanges());
        assertEquals(List.of(), current.reopens());
        dispatcher.checkGeneration(K, GEN);
        assertEquals(1L, fixture.markFailures(), "só a falha da rota antiga vai para a marca");
    }
}
