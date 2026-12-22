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
import dev.nishisan.utils.oss.cluster.api.NodeBufferMetrics;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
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
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Manutenção no {@link WriteDispatcher} (T9, §4.3.5): a falha de transporte com o dono em manutenção retém o lote sem
 * WARN e anuncia a entrada e a saída, a taxa ofertada congela, a espera de {@code flush}/{@code checkpoint} estende o
 * prazo (pegajoso) e o fechamento não estende. A manutenção vem de uma {@link NodeMaintenanceView} de teste
 * (substituível).
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class WriteDispatcherMaintenanceTest {

    private static final String A = "storage-a";
    private static final MaintenanceInfo INFO = new MaintenanceInfo(7_000L, "storage-leader", "upgrade");
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(10), Duration.ofMillis(50));

    /** Nós em manutenção vistos pela view de teste. */
    private final Set<String> inMaintenance = ConcurrentHashMap.newKeySet();
    private final NodeMaintenanceView view = nodeId -> inMaintenance.contains(nodeId)
            ? Optional.of(INFO) : Optional.empty();
    private final FakeWriterContext writer = new FakeWriterContext();
    private volatile boolean nodeDown;
    private RecordingClusterRpc rpc;
    private WriteDispatcher dispatcher;
    private LevelLog log;

    @AfterEach
    void tearDown() {
        if (log != null) {
            log.close();
        }
        if (dispatcher != null) {
            nodeDown = false;
            dispatcher.close(Duration.ofSeconds(2));
        }
    }

    private void newDispatcher(Clock clock, Duration batchMaxDelay) {
        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondDefault((command, body) -> {
            if (nodeDown) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "nó fora do ar (simulado)");
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            ((WriteBatchRequest) body).writes().forEach(w -> status.put(w.seriesKey(), SeriesStatus.OK));
            return new WriteBatchResponse(status, Map.of(), Map.of());
        });
        dispatcher = new WriteDispatcher(rpc, new UnusedPlacementLookup(), RETRY, 10, batchMaxDelay,
                new BufferLimit.Samples(1_000_000), NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                clock, null, null, NgrrdClusterConfig.WriteFailureReporting.BARRIER, 2);
        dispatcher.maintenanceView(view);
        dispatcher.beginGeneration("s1", "g1", A);
        log = LevelLog.on(WriteDispatcher.class);
    }

    private void newDispatcher() {
        newDispatcher(Clock.systemUTC(), Duration.ofMillis(20));
    }

    private void enqueue(int count) {
        for (int i = 0; i < count; i++) {
            dispatcher.enqueue(A, new SeriesWrite("s1", "in", i, 1.0, "g1"), writer);
        }
    }

    private long writeBatchCalls() {
        return rpc.calls().stream().filter(call -> call.command().equals(Commands.WRITE_BATCH)).count();
    }

    @Test
    void noEmManutencaoReteremOLoteSemWarnEAnunciaEntradaESaidaUmaVez() {
        newDispatcher();
        inMaintenance.add(A);
        nodeDown = true;
        enqueue(5);

        Await.untilTrue("três tentativas de envio", Duration.ofSeconds(10), () -> writeBatchCalls() >= 3);
        assertEquals(1, dispatcher.maintenanceHeldNodes());
        assertEquals(1L, log.count(Level.INFO, "NGRRD_CLIENT_NODE_MAINTENANCE nó=storage-a retidas="));
        assertEquals(0L, log.count(Level.WARNING, ""), "falha de transporte em manutenção não gera WARN");
        assertEquals(0L, dispatcher.samplesFailed());
        assertEquals(5L, dispatcher.bufferedSamples().get(A), "as amostras ficam retidas no buffer");

        nodeDown = false;
        dispatcher.flushAllSync();

        assertEquals(5L, dispatcher.samplesSent());
        assertEquals(0, dispatcher.maintenanceHeldNodes());
        assertEquals(1L, log.count(Level.INFO, "NGRRD_CLIENT_NODE_MAINTENANCE_END nó=storage-a"));
        assertEquals(1L, log.count(Level.INFO, "NGRRD_CLIENT_NODE_MAINTENANCE nó="), "uma entrada só");
    }

    @Test
    void foraDeManutencaoAFalhaDeTransporteContinuaComWarn() {
        newDispatcher();
        nodeDown = true;
        enqueue(5);

        Await.untilTrue("WARN de transporte", Duration.ofSeconds(10),
                () -> log.count(Level.WARNING, "Falha de transporte ao enviar WRITE_BATCH para storage-a") >= 1);
        assertEquals(0, dispatcher.maintenanceHeldNodes());
        assertEquals(0L, log.count(Level.INFO, "NGRRD_CLIENT_NODE_MAINTENANCE"));
    }

    @Test
    void taxaOfertadaCongelaComONoEmManutencaoMesmoSemBackoff() {
        MutableClock clock = new MutableClock();
        newDispatcher(clock, Duration.ofSeconds(30));
        enqueue(1);
        dispatcher.refreshOfferedRates();
        enqueue(1_000);
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        NodeBufferMetrics before = dispatcher.bufferMetrics().get(A);

        inMaintenance.add(A);
        enqueue(10);
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();

        NodeBufferMetrics frozen = dispatcher.bufferMetrics().get(A);
        assertTrue(!dispatcher.isInTransportBackoff(A), "o congelamento vem da manutenção, não do backoff");
        assertEquals(before.bufferOfferedRate(), frozen.bufferOfferedRate(), 1e-9);
        assertEquals(before.bufferRateFrozenWindows() + 1, frozen.bufferRateFrozenWindows());

        inMaintenance.remove(A);
        clock.advance(1_000L);
        dispatcher.refreshOfferedRates();
        assertEquals(frozen.bufferRateFrozenWindows(), dispatcher.bufferMetrics().get(A).bufferRateFrozenWindows());
    }

    @Test
    void esperaDoFlushEstendeAteOMaintenanceTimeoutELancaTimeoutComAMensagem() {
        newDispatcher();
        inMaintenance.add(A);
        nodeDown = true;
        enqueue(5);
        ClientMaintenance maintenance = new ClientMaintenance(view, Duration.ofMillis(800));
        OperationDeadline deadline = maintenance.extendable(Clock.systemUTC(), Duration.ofMillis(100));

        long startedAt = System.nanoTime();
        NgrrdClusterException timeout = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync("s1", "g1", A, deadline.barrier()));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

        assertEquals(ErrorCode.TIMEOUT, timeout.code());
        assertEquals("nó storage-a em manutenção desde " + Instant.ofEpochMilli(7_000L)
                + "; maintenanceTimeout=PT0.8S esgotado", timeout.getMessage());
        assertTrue(elapsedMs >= 700, "o prazo foi estendido além do retryTimeout: " + elapsedMs + " ms");
        assertEquals(1L, maintenance.extendedOperations());
        assertEquals(0L, dispatcher.samplesFailed(), "o estouro não descarta a escrita");
        // Um flush agendado pela espera pode estar com o lote em voo (fora da fila, ainda sem requeue)
        // no instante do TIMEOUT; a escrita volta à fila quando o RPC ao nó caído falha.
        Await.untilTrue("a escrita continua retida", Duration.ofSeconds(5),
                () -> Long.valueOf(5L).equals(dispatcher.bufferedSamples().get(A)));
    }

    @Test
    void manutencaoQueComecaDuranteAEsperaEstendeEContinuaEstendidaDepoisDoOff() throws Exception {
        newDispatcher();
        nodeDown = true;
        enqueue(5);
        // A manutenção começa logo depois da primeira conferência da espera, que ainda não a vê, e não num instante do
        // relógio: num host carregado, um "operador" com horário marcado pode chegar depois do retryTimeout.
        ClientMaintenance maintenance = new ClientMaintenance(nodeId -> {
            Optional<MaintenanceInfo> seen = view.maintenance(nodeId);
            inMaintenance.add(A);
            return seen;
        }, Duration.ofSeconds(30));
        // Relógio parado: a espera ancora os 300 ms inteiros na primeira conferência e daí conta pelo monotônico.
        OperationDeadline deadline = maintenance.extendable(Clock.fixed(Instant.now(), ZoneOffset.UTC),
                Duration.ofMillis(300));
        Thread operator = Thread.ofVirtual().start(() -> {
            try {
                Await.untilTrue("a espera viu a manutenção", Duration.ofSeconds(10),
                        () -> maintenance.extendedOperations() == 1L);
                // Sai da manutenção bem depois do retryTimeout (300 ms) e só então o nó volta.
                Thread.sleep(500L);
                inMaintenance.remove(A);
                Thread.sleep(200L);
                nodeDown = false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        dispatcher.flushGenerationSync("s1", "g1", A, deadline.barrier());
        operator.join();

        assertTrue(deadline.extended(), "a conferência a cada volta viu a manutenção");
        assertEquals(5L, dispatcher.samplesSent());
    }

    @Test
    void fechamentoNaoEstendeComODonoEmManutencao() {
        newDispatcher();
        inMaintenance.add(A);
        nodeDown = true;
        enqueue(5);

        long startedAt = System.nanoTime();
        NgrrdClusterException timeout = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushSeriesSync("s1", A, Duration.ofMillis(200)));
        assertEquals(ErrorCode.TIMEOUT, timeout.code());
        assertTrue(timeout.getMessage().startsWith("escritas anteriores ao flush não confirmadas dentro de PT0.2S"),
                timeout.getMessage());

        dispatcher.close(Duration.ofMillis(300));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
        assertTrue(elapsedMs < 5_000, "flushSeriesSync + close respeitam o orçamento: " + elapsedMs + " ms");
        dispatcher = null;
    }

    @Test
    void esperaDoFlushMedeEmBaseMonotonicaComORelogioDeParedeParado() {
        newDispatcher();
        nodeDown = true;
        enqueue(5);
        MutableClock frozen = new MutableClock();
        OperationDeadline deadline = new ClientMaintenance(view, Duration.ofSeconds(30))
                .extendable(frozen, Duration.ofMillis(300));

        long startedAt = System.nanoTime();
        NgrrdClusterException timeout = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushGenerationSync("s1", "g1", A, deadline.barrier()));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

        // O relógio da operação não andou: só a base monotônica encerra a espera no prazo.
        assertEquals(ErrorCode.TIMEOUT, timeout.code());
        assertTrue(timeout.getMessage().startsWith("escritas anteriores ao flush não confirmadas dentro de PT0.3S"),
                timeout.getMessage());
        assertTrue(elapsedMs >= 250 && elapsedMs < 5_000, "espera de ~300 ms: " + elapsedMs + " ms");
    }

    @Test
    void viewQueLancaNaoDerrubaOTickNemOEnvioEViraForaDeManutencao() {
        newDispatcher();
        dispatcher.maintenanceView(nodeId -> {
            throw new IllegalStateException("view com defeito (simulado)");
        });
        nodeDown = true;
        enqueue(5);

        Await.untilTrue("WARN de transporte como fora de manutenção", Duration.ofSeconds(10),
                () -> log.count(Level.WARNING, "Falha de transporte ao enviar WRITE_BATCH para storage-a") >= 1);
        dispatcher.refreshOfferedRates();
        assertEquals(0, dispatcher.maintenanceHeldNodes());

        nodeDown = false;
        dispatcher.flushAllSync();
        assertEquals(5L, dispatcher.samplesSent(), "o tick e o envio continuaram");
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void retryPorNotOpenComODonoEmManutencaoVaiParaFine() {
        newDispatcher();
        inMaintenance.add(A);
        rpc.respondDefault((command, body) -> {
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            ((WriteBatchRequest) body).writes().forEach(w -> status.put(w.seriesKey(), SeriesStatus.NOT_OPEN));
            return new WriteBatchResponse(status, Map.of(), Map.of());
        });
        enqueue(1);

        Await.untilTrue("retry por NOT_OPEN registrado", Duration.ofSeconds(10),
                () -> log.count(Level.FINE, "Série s1 em retry (NOT_OPEN)") >= 1);
        assertEquals(0L, log.count(Level.WARNING, "em retry"), "sem WARN de retry com o dono em manutenção");
    }

    @Test
    void retryPorNotOpenForaDeManutencaoContinuaEmWarning() {
        newDispatcher();
        rpc.respondDefault((command, body) -> {
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            ((WriteBatchRequest) body).writes().forEach(w -> status.put(w.seriesKey(), SeriesStatus.NOT_OPEN));
            return new WriteBatchResponse(status, Map.of(), Map.of());
        });
        enqueue(1);

        Await.untilTrue("WARN de retry por NOT_OPEN", Duration.ofSeconds(10),
                () -> log.count(Level.WARNING, "Série s1 em retry (NOT_OPEN)") >= 1);
    }

    /** Captura nível e mensagem dos registros de um logger, com o logger em {@code FINE} durante o teste. */
    static final class LevelLog extends Handler {
        private final Logger logger;
        private final Level previous;
        private final List<LogRecord> records = Collections.synchronizedList(new ArrayList<>());

        private LevelLog(Logger logger) {
            this.logger = logger;
            this.previous = logger.getLevel();
        }

        static LevelLog on(Class<?> type) {
            Logger logger = Logger.getLogger(type.getName());
            LevelLog captured = new LevelLog(logger);
            logger.setLevel(Level.FINE);
            logger.addHandler(captured);
            return captured;
        }

        long count(Level level, String marker) {
            synchronized (records) {
                return records.stream().filter(record -> record.getLevel().equals(level))
                        .filter(record -> record.getMessage() != null && record.getMessage().contains(marker))
                        .count();
            }
        }

        /** Exceções anexadas aos registros de {@code level} cuja mensagem contém {@code marker}. */
        List<Throwable> thrown(Level level, String marker) {
            synchronized (records) {
                return records.stream().filter(record -> record.getLevel().equals(level))
                        .filter(record -> record.getMessage() != null && record.getMessage().contains(marker))
                        .map(LogRecord::getThrown).filter(java.util.Objects::nonNull).toList();
            }
        }

        @Override
        public void publish(LogRecord record) {
            records.add(record);
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
            logger.setLevel(previous);
        }
    }

    private static final class UnusedPlacementLookup implements PlacementLookup {
        @Override
        public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String seriesKey) {
            return Optional.empty();
        }

        @Override
        public void invalidate(String seriesKey) {
        }

        @Override
        public void noteOwner(String seriesKey, String ownerNodeId) {
        }
    }

    /** Relógio parado, que só anda com {@link #advance}. */
    private static final class MutableClock extends Clock {
        private volatile long now = 1_000_000L;

        void advance(long millis) {
            now += millis;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(now);
        }

        @Override
        public long millis() {
            return now;
        }
    }
}
