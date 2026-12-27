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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A causa que o storage manda numa recusa retentável chega ao log do {@link WriteDispatcher} e ao erro da barreira. */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class WriteDispatcherRetryCauseTest {

    private static final String A = "storage-a";
    private static final String CAUSE = "MIGRATING série=s1 nó=storage-a: exclusão da geração g1 não confirmada";
    private static final String RETRY_LOG = "Série s1 em retry (MIGRATING): ";
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(10), Duration.ofMillis(50));

    private volatile SeriesStatus answer = SeriesStatus.MIGRATING;
    private volatile String cause;
    /** Com {@code true}, o nó não responde. */
    private volatile boolean nodeDown;
    private WriteDispatcher dispatcher;
    private WriteDispatcherMaintenanceTest.LevelLog log;

    @BeforeEach
    void setUp() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondDefault((command, body) -> {
            if (nodeDown) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "nó fora do ar (simulado)");
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            ((WriteBatchRequest) body).writes().forEach(write -> status.put(write.seriesKey(), answer));
            return new WriteBatchResponse(status, Map.of(),
                    cause == null || answer == SeriesStatus.OK ? Map.of() : Map.of("s1", cause));
        });
        dispatcher = new WriteDispatcher(rpc, new WriteDispatcherMaintenanceTest.UnusedPlacementLookup(), RETRY, 10,
                Duration.ofMillis(20), new BufferLimit.Samples(1_000), NgrrdClusterConfig.BufferFullPolicy.BLOCK,
                Duration.ofSeconds(5), key -> true, (key, owner) -> { }, Clock.systemUTC(), null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, 2);
        dispatcher.beginGeneration("s1", "g1", A);
        log = WriteDispatcherMaintenanceTest.LevelLog.on(WriteDispatcher.class);
    }

    @AfterEach
    void tearDown() {
        log.close();
        cause = null;
        nodeDown = false;
        answer = SeriesStatus.OK;
        dispatcher.close(Duration.ofSeconds(2));
    }

    private NgrrdClusterException flushTimeout() {
        return assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushSeriesSync("s1", A, Duration.ofMillis(300)));
    }

    private void enqueue(long timestampMs) {
        dispatcher.enqueue(A, new SeriesWrite("s1", "in", timestampMs, 1.0, "g1"));
    }

    @Test
    void oLogEOErroDaBarreiraTrazemACausaENaoFalamEmMigracao() {
        cause = CAUSE;
        enqueue(1L);

        NgrrdClusterException timeout = flushTimeout();

        assertEquals(1L, log.count(Level.WARNING, RETRY_LOG), "o ritmo do log não muda");
        assertEquals(1L, log.count(Level.WARNING, CAUSE));
        assertEquals(0L, log.count(Level.WARNING, "aguardando fim da migração"));
        assertEquals(ErrorCode.TIMEOUT, timeout.code());
        assertTrue(timeout.getMessage().startsWith("escritas anteriores ao flush não confirmadas dentro de PT0.3S"),
                timeout.getMessage());
        assertTrue(timeout.getMessage().contains(CAUSE), timeout.getMessage());
    }

    @Test
    void semCausaOLogEOErroFicamComoAntes() {
        enqueue(1L);

        assertEquals("escritas anteriores ao flush não confirmadas dentro de PT0.3S", flushTimeout().getMessage());
        assertEquals(1L, log.count(Level.WARNING, RETRY_LOG + "aguardando fim da migração"));
    }

    @Test
    void aCausaTemTamanhoLimitadoEUmaLinhaSo() {
        cause = "linha 1\nlinha 2 " + "x".repeat(20_000);
        enqueue(1L);

        String message = flushTimeout().getMessage();

        assertTrue(message.contains("linha 1 linha 2 xxx"), message);
        assertTrue(message.length() < 600, "tamanho da mensagem: " + message.length());
        assertEquals(1L, log.count(Level.WARNING, "linha 1 linha 2 xxx"));
        assertEquals(0L, log.count(Level.WARNING, "x".repeat(400)));
    }

    @Test
    void aCausaDeUmaRecusaJaResolvidaNaoVaiNoErroSeguinte() {
        cause = CAUSE;
        enqueue(1L);
        flushTimeout();
        answer = SeriesStatus.OK;
        dispatcher.flushSeriesSync("s1", A, Duration.ofSeconds(10));

        nodeDown = true;
        enqueue(2L);

        assertFalse(flushTimeout().getMessage().contains(CAUSE));
    }
}
