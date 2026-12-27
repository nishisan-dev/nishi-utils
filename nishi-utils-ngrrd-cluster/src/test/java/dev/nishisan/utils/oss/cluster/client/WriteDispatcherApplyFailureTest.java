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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.BufferFullPolicy;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.FakeLeader;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.FakeNodes;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.Gate;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.LongStream;

import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.A;
import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.B;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Falha inesperada ao aplicar a resposta de um lote: atinge só a série em que ocorreu, e as amostras dela não se perdem
 * nem se repetem; as outras séries do lote recebem o desfecho que o nó informou.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class WriteDispatcherApplyFailureTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final String FIRST = "series-first";
    private static final String X = "series-x";
    private static final String Y = "series-y";
    private static final String GENERATION = "g";

    private final FakeNodes nodes = new FakeNodes();
    private final FakeLeader leader = new FakeLeader();
    private WriteDispatcher dispatcher;
    /** Thread do envio mais recente. */
    private volatile Thread sender;

    @BeforeEach
    void setUp() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget((target, command, body) -> {
            sender = Thread.currentThread();
            return nodes.respond(target, command, body);
        });
        dispatcher = new WriteDispatcher(rpc, leader,
                new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40)), 100,
                Duration.ofMillis(10), new BufferLimit.Samples(1_000), BufferFullPolicy.BLOCK, Duration.ofSeconds(20),
                key -> true, (key, owner) -> { }, Clock.systemUTC(), null, null, WriteFailureReporting.BARRIER, 2, null);
    }

    @AfterEach
    void tearDown() {
        dispatcher.close(Duration.ofSeconds(1));
    }

    /** X (1 a 3) e Y (1 a 3) saem no mesmo lote, X primeiro: um lote anterior fica preso até as seis entrarem. */
    private void sendTogether() throws InterruptedException {
        holdTogether().open();
    }

    /** Como {@link #sendTogether}, com o lote de X e Y já retirado do buffer e preso no nó até a trava abrir. */
    private Gate holdTogether() throws InterruptedException {
        for (String key : List.of(FIRST, X, Y)) {
            dispatcher.beginGeneration(key, GENERATION, A);
        }
        Gate held = nodes.holdNext(A);
        write(FIRST, 1);
        held.awaitEntered();
        for (String key : List.of(X, Y)) {
            for (long ts = 1; ts <= 3; ts++) {
                write(key, ts);
            }
        }
        Gate together = nodes.holdNext(A);
        held.open();
        together.awaitEntered();
        return together;
    }

    private void write(String key, long ts) {
        dispatcher.enqueue(A, new SeriesWrite(key, "in", ts, ts, GENERATION));
    }

    private void awaitDeliveredOnce(String node, String key) {
        awaitDeliveredOnce(node, key, 3);
    }

    private void awaitDeliveredOnce(String node, String key, long last) {
        List<Long> expected = LongStream.rangeClosed(1, last).boxed().toList();
        Await.untilTrue(key + " em " + node, AWAIT, () -> nodes.delivered(node, key).size() >= expected.size());
        dispatcher.flushSeriesSync(key, A, AWAIT);
        assertEquals(expected, nodes.delivered(node, key));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void avisoDeSucessoQueLancaNaoPrendeNenhumaSerie(boolean asError) throws Exception {
        dispatcher.seriesSucceededListener(key -> {
            if (key.equals(X)) {
                if (asError) {
                    throw new Error("simulado");
                }
                throw new IllegalStateException("simulado");
            }
        });
        sendTogether();

        awaitDeliveredOnce(A, X);
        awaitDeliveredOnce(A, Y);
        assertEquals(7L, dispatcher.samplesSent());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void avisoDeSerieTerminalQueLancaNaoAtingeAsOutras() throws Exception {
        dispatcher.terminalListener((write, failure) -> {
            throw new IllegalStateException("simulado");
        });
        nodes.script(A, X, SeriesStatus.SERIES_DELETED);
        sendTogether();

        awaitDeliveredOnce(A, Y);
        assertEquals(3L, dispatcher.samplesFailed(), "as de X, uma vez");
        assertTrue(nodes.delivered(A, X).isEmpty());
        assertEquals(4L, dispatcher.samplesSent());
    }

    /** A falha vem antes de as amostras de X terem destino: elas voltam à frente das que entraram depois. */
    @Test
    void falhaAntesDoDestinoDevolveAsAmostrasEmOrdem() throws Exception {
        leader.invalidateFailure.set(new IllegalStateException("simulado"));
        nodes.script(A, X, SeriesStatus.WRONG_OWNER);
        Gate together = holdTogether();
        write(X, 4);
        write(X, 5);
        together.open();

        awaitDeliveredOnce(A, X, 5);
        awaitDeliveredOnce(A, Y);
        assertEquals(9L, dispatcher.samplesSent());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /**
     * O log da falha de X também lança e interrompe a aplicação: só Y, que ainda não tinha começado, volta ao buffer
     * nessa saída. X já tinha voltado.
     */
    @Test
    void falhaNoLogDaAplicacaoNaoRepeteASerieJaDevolvida() throws Exception {
        leader.invalidateFailure.set(new IllegalStateException("simulado"));
        nodes.script(A, X, SeriesStatus.WRONG_OWNER);
        nodes.script(A, Y, SeriesStatus.MIGRATING);
        AtomicBoolean thrown = new AtomicBoolean();
        Handler failing = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getMessage().startsWith("Falha ao aplicar a resposta de " + A)
                        && thrown.compareAndSet(false, true)) {
                    throw new IllegalStateException("simulado");
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger logger = Logger.getLogger(WriteDispatcher.class.getName());
        logger.addHandler(failing);
        try {
            sendTogether();
            awaitDeliveredOnce(A, X);
            awaitDeliveredOnce(A, Y);
        } finally {
            logger.removeHandler(failing);
        }
        assertTrue(thrown.get());
        assertEquals(7L, dispatcher.samplesSent());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** A falha vem depois de as amostras de X já estarem no buffer do dono novo: não voltam outra vez. */
    @Test
    void falhaDepoisDoDestinoNaoRepeteAsAmostras() throws Exception {
        leader.noteOwnerFailure.set(new IllegalStateException("simulado"));
        nodes.hint.put(A, B);
        nodes.script(A, X, SeriesStatus.WRONG_OWNER);
        sendTogether();

        awaitDeliveredOnce(B, X);
        awaitDeliveredOnce(A, Y);
        assertTrue(nodes.delivered(A, X).isEmpty());
        assertEquals(7L, dispatcher.samplesSent());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /**
     * A falha vem depois da resposta e antes da primeira série: X, que o nó gravou, não volta ao buffer. Um
     * {@link Error}, porque o dispatcher já isola as exceções da visão de manutenção; e só na thread do envio, porque o
     * tick também a consulta e morreria com ele.
     */
    @Test
    void falhaAntesDaPrimeiraSerieNaoRepeteOQueONoGravou() throws Exception {
        AtomicBoolean failed = new AtomicBoolean();
        dispatcher.maintenanceView(nodeId -> {
            if (Thread.currentThread() == sender && failed.compareAndSet(false, true)) {
                throw new Error("simulado");
            }
            return Optional.empty();
        });
        nodes.script(A, Y, SeriesStatus.MIGRATING);
        sendTogether();

        awaitDeliveredOnce(A, X);
        awaitDeliveredOnce(A, Y);
        assertTrue(failed.get());
        assertEquals(7L, dispatcher.samplesSent());
        assertEquals(0L, dispatcher.samplesFailed());
    }
}
