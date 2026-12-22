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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.Window;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.GEN;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.ONLY_ON_FLUSH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Ativação da rota contra o fechamento e o release do escritor (spec 8.17.0, §4.1, I3): nenhuma amostra é admitida
 * depois do fechamento, e nenhuma é admitida sem que a barreira de quem fecha a espere.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class RouteActivationCloseRaceTest {

    private static final int ROUNDS = 60;

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();
    private final FakeWriterContext context = new FakeWriterContext();

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    private void closeWriter(FakeWriterContext writer) {
        writer.close();
        fixture.dispatcher.endGeneration(K, GEN, writer);
    }

    private void assertClosedWrite(long ts) {
        assertEquals(ErrorCode.CLOSED,
                assertThrows(NgrrdClusterException.class, () -> fixture.write(context, K, ts)).code());
    }

    @Test
    void fechamentoAntesDaCriacaoNaoDeixaRota() {
        fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        fixture.once(Window.ACTIVATION, () -> closeWriter(context));

        assertClosedWrite(1L);

        assertFalse(fixture.dispatcher.hasRoute(K));
        assertEquals(0L, fixture.dispatcher.samplesEnqueued());
    }

    @Test
    void contextoFechadoEntreACriacaoDaRotaEAAdmissaoNaoAdmite() {
        fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        // Só a marca de fechado: quem fecha ainda não fotografou a fronteira.
        fixture.once(Window.ADMISSION, context::close);

        assertClosedWrite(1L);

        assertEquals(0L, fixture.dispatcher.samplesEnqueued());
        assertFalse(fixture.dispatcher.hasRoute(K), "a rota criada para o contexto fechado não fica no mapa");
    }

    /** Barreiras de quem fecha: cada uma precisa esperar a rota atual, e não a que saiu do mapa. */
    enum Barrier {
        FLUSH_SERIES, FLUSH_GENERATION, RELEASE;

        void await(WriteDispatcher dispatcher, FakeWriterContext writer) {
            switch (this) {
                case FLUSH_SERIES -> dispatcher.flushSeriesSync(K, A, AWAIT);
                case FLUSH_GENERATION -> dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
                case RELEASE -> {
                    WriteDispatcher.ReleaseTicket ticket = dispatcher.beginRelease(K, GEN, writer);
                    assertEquals(WriteDispatcher.ReleaseDrain.Outcome.DRAINED,
                            dispatcher.drainForRelease(List.of(ticket), AWAIT).get(K).outcome());
                    dispatcher.finishRelease(ticket, true);
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Barrier.class)
    void barreiraQueAchouARotaDespejadaEsperaARotaNova(Barrier barrier) {
        fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        fixture.write(context, K, 1L);
        fixture.flush(K);
        AtomicInteger evicted = new AtomicInteger();
        fixture.once(Window.BARRIER_LOCK, () -> {
            evicted.set(fixture.evict());
            fixture.write(context, K, 2L);
        });

        barrier.await(fixture.dispatcher, context);

        assertEquals(1, evicted.get(), "a rota que a barreira achou saiu do mapa");
        assertEquals(List.of(1L, 2L), List.copyOf(fixture.nodes.acceptedEpochs(K).keySet()),
                "a amostra admitida antes da fronteira está entregue quando a barreira volta");
    }

    @Test
    void endGenerationQueAchouARotaDespejadaSoltaOEscritorDaRotaNova() {
        fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        fixture.write(context, K, 1L);
        fixture.flush(K);
        fixture.once(Window.BARRIER_LOCK, () -> {
            fixture.evict();
            fixture.write(context, K, 2L);
        });

        fixture.dispatcher.endGeneration(K, GEN, context);

        assertEquals(0, fixture.dispatcher.routeHolders(K), "o escritor saiu da rota atual");
        fixture.flush(K);
        Await.untilTrue("rota sem escritor removida", AWAIT, () -> !fixture.dispatcher.hasRoute(K));
    }

    @Test
    void barreiraSemRotaVoltaSemEspera() {
        fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        fixture.write(context, K, 1L);
        fixture.flush(K);
        assertEquals(1, fixture.evict());

        fixture.dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
        fixture.dispatcher.endGeneration(K, GEN, context);

        assertFalse(fixture.dispatcher.hasRoute(K));
    }

    @Test
    void fechamentoEReleaseConcorrentesComEscritaDrenamTudoQueFoiAdmitido() throws Exception {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 5, Duration.ofMillis(1));
        AtomicBoolean running = new AtomicBoolean(true);
        CompletableFuture<Void> sweeper = CompletableFuture.runAsync(() -> {
            while (running.get()) {
                fixture.evict();
                Thread.onSpinWait();
            }
        });
        try {
            for (int round = 0; round < ROUNDS; round++) {
                FakeWriterContext writer = new FakeWriterContext();
                long base = round * 1_000_000L;
                AtomicInteger admitted = new AtomicInteger();
                CompletableFuture<Void> writes = CompletableFuture.runAsync(() -> {
                    try {
                        for (long ts = base; ; ts++) {
                            fixture.write(writer, K, ts);
                            admitted.incrementAndGet();
                        }
                    } catch (NgrrdClusterException e) {
                        assertEquals(ErrorCode.CLOSED, e.code());
                    }
                });
                Await.untilTrue("escrita em andamento", AWAIT, () -> admitted.get() > 3);

                writer.close();
                if (round % 2 == 0) {
                    dispatcher.flushSeriesSync(K, A, AWAIT);
                    dispatcher.endGeneration(K, GEN, writer);
                } else {
                    WriteDispatcher.ReleaseTicket ticket = dispatcher.beginRelease(K, GEN, writer);
                    if (ticket != null) {
                        dispatcher.drainForRelease(List.of(ticket), AWAIT);
                        dispatcher.finishRelease(ticket, true);
                    }
                }
                long delivered = fixture.nodes.accepted.size();
                writes.get(20, TimeUnit.SECONDS);

                assertEquals(admitted.get(), delivered, "rodada " + round + ": admitida sem dreno ou depois dele");
                fixture.nodes.accepted.clear();
                fixture.nodes.batches.clear();
            }
        } finally {
            running.set(false);
            sweeper.get(10, TimeUnit.SECONDS);
        }
        assertTrue(dispatcher.routesEvicted() > 0 || dispatcher.routesRemoved() > 0);
        assertEquals(dispatcher.samplesEnqueued(), dispatcher.samplesSent());
        fixture.evict();
        assertEquals(0, dispatcher.routes(), "nenhum escritor fechado ficou preso a uma rota");
    }
}
