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
import dev.nishisan.utils.oss.cluster.api.WriteMark;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.B;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.GEN;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.ONLY_ON_FLUSH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Varredura das rotas por ociosidade e por teto, e o que segura uma rota no mapa (spec 8.17.0, §4.1). */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RouteSweepTest {

    /** Folgado: o relógio do teste também anda com o tempo real. */
    private static final Duration TTL = Duration.ofHours(1);
    private static final Duration SECOND = Duration.ofSeconds(1);

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();
    private final FakeWriterContext context = new FakeWriterContext();

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    private void writeAndFlush(String key, long ts) {
        fixture.write(context, key, ts);
        fixture.flush(key);
    }

    @Test
    void rotaOciosaSaiNoPrazoMesmoComOEscritorAberto() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        fixture.limits(TTL, 100);
        writeAndFlush(K, 1L);
        assertEquals(0, fixture.evict(), "a varredura que vê a atividade começa a contar a ociosidade");

        fixture.clock.advance(TTL.minusMinutes(10));
        assertEquals(0, fixture.evict());
        writeAndFlush(K, 2L);
        fixture.clock.advance(Duration.ofMinutes(20));
        assertEquals(0, fixture.evict(), "a escrita renovou a ociosidade");

        fixture.clock.advance(TTL);
        assertEquals(1, fixture.evict());
        assertFalse(dispatcher.hasRoute(K));
        assertEquals(1L, dispatcher.routesEvicted());
        assertEquals(1L, dispatcher.routesRemoved());
        assertEquals(List.of(), context.terminals(), "o escritor não é avisado: continua aberto");

        writeAndFlush(K, 3L);
        assertEquals(List.of(1L, 2L, 3L), List.copyOf(fixture.nodes.acceptedEpochs(K).keySet()));
        assertEquals(1, dispatcher.routeHolders(K));
    }

    @Test
    void acimaDoTetoSaemAsQuiescentesMaisAntigas() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 1, ONLY_ON_FLUSH);
        fixture.limits(Duration.ofHours(1), 2);
        for (String key : List.of("s1", "s2", "s3")) {
            assertEquals(0, fixture.evict());
            writeAndFlush(key, 1L);
            fixture.clock.advance(SECOND);
            if (!key.equals("s3")) {
                fixture.evict();
            }
        }
        assertEquals(1, fixture.evict());
        assertFalse(dispatcher.hasRoute("s1"), "sai a de atividade mais antiga");

        // s2 volta a ter algo em andamento: mesmo mais antiga que a s3, ela fica.
        CountDownLatch gate = fixture.nodes.holdNextBatch();
        fixture.write(context, "s2", 2L);
        fixture.nodes.awaitHeld();
        fixture.write(context, B, "s4", 1L);
        dispatcher.flushSeriesSync("s4", B, AWAIT);
        assertEquals(1, fixture.evict());
        assertTrue(dispatcher.hasRoute("s2"));
        assertEquals(2, dispatcher.routes());
        gate.countDown();
        fixture.flush("s2");
    }

    @Test
    void rotaComLoteEmVooEMarcaEsperandoNaoSai() throws Exception {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 1, ONLY_ON_FLUSH);
        CountDownLatch gate = fixture.nodes.holdNextBatch();
        fixture.write(context, K, 1L);
        fixture.nodes.awaitHeld();
        WriteMark mark = dispatcher.mark();

        assertEquals(0, fixture.evict());
        assertFalse(mark.completion().isDone());

        gate.countDown();
        assertEquals(0L, mark.completion().get(20, TimeUnit.SECONDS).samplesFailed());
        fixture.flush(K);
        assertEquals(1, fixture.evict());
    }

    @Test
    void falhaNaoColhidaSeguraARotaAteAMarca() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 1, ONLY_ON_FLUSH);
        fixture.nodes.errorNext.set(1);
        fixture.write(context, K, 1L);
        Await.untilTrue("falha registrada", AWAIT, () -> dispatcher.samplesFailed() == 1L);
        assertEquals(0, fixture.evict(), "a falha ainda não foi para nenhuma marca");

        assertEquals(1L, fixture.markFailures());
        Await.untilTrue("rota sai depois da colheita", AWAIT, () -> fixture.evict() == 1);
    }

    @Test
    void emBarrierARotaComFalhaNaoSai() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.BARRIER, 1, ONLY_ON_FLUSH);
        fixture.nodes.errorNext.set(1);
        fixture.write(context, K, 1L);
        Await.untilTrue("falha registrada", AWAIT, () -> dispatcher.samplesFailed() == 1L);

        assertEquals(0, fixture.evict());
        assertTrue(dispatcher.hasRoute(K), "a primeira falha ainda precisa chegar à barreira");
    }

    @Test
    void serieRedirecionadaParaNoForaDoArNaoSai() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 1, Duration.ofMillis(2));
        fixture.nodes.wrongOwner.put(A, B);
        fixture.nodes.down.add(B);
        fixture.write(context, K, 1L);
        Await.untilTrue("troca de dono", AWAIT, () -> !context.ownerChanges().isEmpty());
        assertEquals(0, fixture.evict());

        fixture.nodes.down.clear();
        fixture.flush(K);
        assertEquals(1L, dispatcher.samplesSent());
        // B pode concluir o lote antes de a thread de A encerrar o aviso da troca, que segura a rota.
        Await.untilTrue("rota sai depois do aviso da troca", AWAIT, () -> fixture.evict() == 1);
    }

    @Test
    void contextoFixoNaoDeixaARotaSair() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 1, ONLY_ON_FLUSH);
        dispatcher.beginGeneration(K, GEN, A);
        writeAndFlush(K, 1L);
        assertEquals(0, fixture.evict());
    }

    @Test
    void despejoLevaOEstadoPorChaveQueFicaForaDaRota() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 1, Duration.ofMillis(2));
        List<String> removed = new CopyOnWriteArrayList<>();
        dispatcher.routeRemovedListener(removed::add);
        fixture.rpc.respondNext((command, body) ->
                new WriteBatchResponse(Map.of(K, SeriesStatus.MIGRATING), Map.of(), Map.of()));
        writeAndFlush(K, 1L);
        assertTrue(dispatcher.hasRetryState(K), "MIGRATING deixa log e tentativas da série");

        assertEquals(1, fixture.evict());

        assertFalse(dispatcher.hasRetryState(K));
        assertEquals(List.of(K), removed);
    }

    @Test
    void varreduraAutomaticaDespejaSemChamadaDoTeste() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        writeAndFlush(K, 1L);
        dispatcher.routeLimits(new WriteDispatcher.RouteLimits(Duration.ZERO, 100, Duration.ofMillis(20)));
        // A varredura conta o despejo depois de tirar a rota do mapa: espera pelo contador, não pela saída.
        Await.untilTrue("rota ociosa despejada", AWAIT, () -> dispatcher.routesEvicted() == 1L);
        assertFalse(dispatcher.hasRoute(K));
    }
}
