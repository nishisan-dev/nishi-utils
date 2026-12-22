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
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prazos do {@link RemoteSeriesHandle} com o dono em manutenção (T9, §4.3.5), com relógio controlado: {@code flush},
 * {@code checkpoint} e {@code open} estendem até {@code maintenanceTimeout} (pegajoso, prazo único na retentativa de
 * transporte); leituras e o fechamento não estendem; o estouro é {@code TIMEOUT} com a mensagem de manutenção.
 */
class RemoteSeriesMaintenanceTest {

    private static final long RETRY_TIMEOUT_MS = 100L;
    private static final Duration MAINTENANCE_TIMEOUT = Duration.ofSeconds(1);
    private static final MaintenanceInfo INFO = new MaintenanceInfo(7_000L, "storage-leader", "upgrade");
    private static final String MAINTENANCE_MESSAGE = "nó a em manutenção desde " + Instant.ofEpochMilli(7_000L)
            + "; maintenanceTimeout=PT1S esgotado";

    private final TestClock clock = new TestClock();
    private final Set<String> inMaintenance = ConcurrentHashMap.newKeySet();
    private final NodeMaintenanceView view =
            nodeId -> inMaintenance.contains(nodeId) ? Optional.of(INFO) : Optional.empty();
    /** Prazos do handle, trocados por testes antes de abri-lo. */
    private long retryTimeoutMs = RETRY_TIMEOUT_MS;
    private long requestTimeoutMs = 5_000L;
    /** Prazo do último RPC recebido pelo fake. */
    private Duration lastRpcTimeout = Duration.ZERO;
    /** Trocado pelos testes do modo degradado antes de abrir o handle. */
    private ClientMaintenance maintenance = new ClientMaintenance(view, MAINTENANCE_TIMEOUT);
    private final List<String> commands = new ArrayList<>();
    private final List<Duration> barrierWaits = new ArrayList<>();
    private final List<Duration> closeBarrierWaits = new ArrayList<>();
    private boolean initialOpen = true;
    /** Resposta do dono "a" a cada RPC depois da abertura inicial. */
    private Responder responder = command -> ok();
    /** Tempo de relógio consumido pela espera das escritas (barreira). */
    private long barrierMillis;
    /** Executado ao fim da barreira (ex.: sair da manutenção). */
    private Runnable afterBarrier = () -> { };

    private interface Responder {
        SeriesStatusResponse respond(String command);
    }

    @Test
    void checkpointComODonoEmManutencaoEsperaAlemDoRetryTimeoutSemCortePorExhausted() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(50L);
            if (clock.millis() < 500L) {
                throw transportFailure();
            }
            return ok();
        };

        handle.checkpoint();

        assertTrue(clock.millis() >= 500L, "a retentativa de transporte passou do retryTimeout: " + clock.millis());
        assertTrue(commands.stream().allMatch(Commands.CHECKPOINT::equals));
        assertEquals(1L, maintenance.extendedOperations(), "uma operação estendida, contada uma vez");
    }

    @Test
    void flushComODonoEmManutencaoEstouraComTimeoutEMensagemDeManutencao() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(50L);
            throw transportFailure();
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, handle::flush);

        assertEquals(ErrorCode.TIMEOUT, failure.code());
        assertEquals(MAINTENANCE_MESSAGE, failure.getMessage());
        assertEquals(MAINTENANCE_TIMEOUT.toMillis(), clock.millis());
    }

    @Test
    void reenvioDoOpenAposErroQueEstouraOPrazoEstendidoSaiComTimeoutDeManutencao() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        int[] opens = {0};
        responder = command -> {
            if (command.equals(Commands.CHECKPOINT)) {
                return new SeriesStatusResponse(SeriesStatus.NOT_OPEN, "a", null);
            }
            clock.advance(50L);
            if (++opens[0] == 1) {
                // O OPEN só com o hash volta ERROR; o reenvio com o YAML não alcança o nó em manutenção.
                return new SeriesStatusResponse(SeriesStatus.ERROR, "a", "falha do storage (simulada)");
            }
            throw transportFailure();
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, handle::checkpoint);

        // D12: o estouro do prazo estendido continua TIMEOUT com a mensagem de manutenção; o ERROR do nó vai junto.
        assertEquals(ErrorCode.TIMEOUT, failure.code());
        assertEquals(MAINTENANCE_MESSAGE, failure.getMessage());
        assertEquals(MAINTENANCE_TIMEOUT.toMillis(), clock.millis());
        assertTrue(opens[0] >= 2, "houve reenvio com o YAML");
        assertEquals(1, failure.getSuppressed().length);
        assertEquals("falha do storage (simulada)", failure.getSuppressed()[0].getMessage());
    }

    @Test
    void checkpointQueConcluiDepoisDoOffComTempoMaiorQueRetryTimeoutNaoEstoura() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        // A espera das escritas consome 400 ms (> retryTimeout) com o dono em manutenção; o operador tira a
        // manutenção antes do CHECKPOINT remoto.
        barrierMillis = 400L;
        afterBarrier = () -> inMaintenance.clear();

        handle.checkpoint();

        assertEquals(List.of(Duration.ofMillis(MAINTENANCE_TIMEOUT.toMillis())), barrierWaits,
                "a barreira já recebe o prazo estendido");
        assertEquals(List.of(Commands.CHECKPOINT), commands);
    }

    @Test
    void semManutencaoOPrazoContinuaORetryTimeout() {
        RemoteSeriesHandle handle = handle();
        responder = command -> {
            clock.advance(50L);
            throw transportFailure();
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, handle::checkpoint);

        // Sem manutenção, como antes: a falha de transporte que alcança o prazo é relançada como veio.
        assertEquals(ErrorCode.REMOTE_ERROR, failure.code());
        assertFalse(failure.getMessage().contains("manutenção"), failure.getMessage());
        assertTrue(clock.millis() <= RETRY_TIMEOUT_MS + 50L, "sem extensão: " + clock.millis());
        assertEquals(0L, maintenance.extendedOperations());
    }

    @Test
    void leituraNaoEEstendidaComODonoEmManutencao() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(50L);
            throw transportFailure();
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, () -> handle.read("daily"));

        assertFalse(failure.getMessage().contains("manutenção"), failure.getMessage());
        assertTrue(clock.millis() <= RETRY_TIMEOUT_MS + 50L, "leitura sem extensão: " + clock.millis());
        assertEquals(0L, maintenance.extendedOperations());
    }

    @Test
    void aberturaComODonoEmManutencaoEstende() {
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(50L);
            if (clock.millis() < 400L) {
                throw transportFailure();
            }
            return ok();
        };
        initialOpen = false;

        RemoteSeriesHandle handle = newHandle();
        handle.open();

        assertTrue(handle.isOpen());
        assertTrue(clock.millis() >= 400L, "a abertura esperou além do retryTimeout: " + clock.millis());
        assertEquals(1L, maintenance.extendedOperations());
    }

    @Test
    void reaberturaPedidaPeloDispatcherEstendeEEstouraComAMesmaMensagemEMetrica() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(50L);
            throw transportFailure();
        };
        WriteDispatcherMaintenanceTest.LevelLog log = WriteDispatcherMaintenanceTest.LevelLog.on(
                RemoteSeriesHandle.class);
        try {
            assertFalse(handle.reopen(), "a reabertura desiste no maintenanceTimeout; o dispatcher tenta de novo");

            assertEquals(MAINTENANCE_TIMEOUT.toMillis(), clock.millis(), "a reabertura foi estendida");
            assertEquals(1L, maintenance.extendedOperations());
            List<Throwable> failures = log.thrown(Level.WARNING, "Falha ao reabrir a série series");
            assertEquals(1, failures.size(), "o estouro do maintenanceTimeout fica visível em WARNING");
            NgrrdClusterException timeout = (NgrrdClusterException) failures.get(0);
            assertEquals(ErrorCode.TIMEOUT, timeout.code());
            assertEquals(MAINTENANCE_MESSAGE, timeout.getMessage());
            assertEquals(0L, log.count(Level.FINE, "Falha ao reabrir a série series"));
        } finally {
            log.close();
        }
    }

    @Test
    void falhaDeReaberturaComODonoEmManutencaoAntesDoPrazoVaiParaFine() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(50L);
            return new SeriesStatusResponse(SeriesStatus.ERROR, "a", "falha do storage (simulada)");
        };
        WriteDispatcherMaintenanceTest.LevelLog log = WriteDispatcherMaintenanceTest.LevelLog.on(
                RemoteSeriesHandle.class);
        try {
            assertFalse(handle.reopen());

            assertEquals(1L, log.count(Level.FINE, "Falha ao reabrir a série series"));
            assertEquals(0L, log.count(Level.WARNING, ""), "falha antes do prazo não gera WARNING por série");
        } finally {
            log.close();
        }
    }

    @Test
    void reaberturaSemAVagaFazUmaSondaDeUmRpcSemExtensaoEAsSeguintesEsperamOBackoff() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        assertTrue(maintenance.tryAcquireReopenSlot("a"), "outra reabertura já espera o nó a");
        responder = command -> {
            clock.advance(10L);
            throw transportFailure();
        };

        assertFalse(handle.reopen(), "a sonda falhou");
        assertEquals(List.of(Commands.OPEN), commands, "um único OPEN, sem laço de retentativa");
        assertEquals(10L, clock.millis(), "sem extensão nem retentativa de transporte");
        assertEquals(0L, maintenance.extendedOperations());
        assertFalse(handle.reopen(), "antes de vencer o backoff do dono, adia sem RPC");
        assertEquals(1, commands.size());
        assertFalse(maintenance.tryAcquireReopenSlot("a"), "a vaga continua com quem a tinha");

        maintenance.releaseReopenSlot("a");
        responder = command -> ok();
        assertTrue(handle.reopen());
        assertEquals(1L, maintenance.extendedOperations());
        assertTrue(maintenance.tryAcquireReopenSlot("a"), "a reabertura devolveu a vaga ao terminar");
    }

    @Test
    void tentativaUnicaSemVagaOcupaAThreadNoMaximoUmRequestTimeout() {
        retryTimeoutMs = 10_000L;
        requestTimeoutMs = 200L;
        maintenance = new ClientMaintenance(view, MAINTENANCE_TIMEOUT, 1);
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        // Nó fora do ar que segura o RPC até o prazo da tentativa.
        responder = command -> {
            clock.advance(lastRpcTimeout.toMillis());
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "sem resposta de a (simulado)");
        };

        assertFalse(handle.reopen());

        assertEquals(1, commands.size(), "uma tentativa só");
        assertEquals(requestTimeoutMs, clock.millis(), "limitada a requestTimeout, não a retryTimeout");
        assertEquals(0L, maintenance.extendedOperations());
    }

    @Test
    void episodioDaSerieEDescartadoNoFechamentoDoHandle() {
        maintenance = new ClientMaintenance(view, MAINTENANCE_TIMEOUT, 1);
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(10L);
            throw transportFailure();
        };
        assertFalse(handle.reopen());
        assertEquals(1, maintenance.deferredEpisodes());

        handle.close(Duration.ofMillis(50));

        assertEquals(0, maintenance.deferredEpisodes(), "o fechamento do handle descarta o episódio");
    }

    @Test
    void viewQueLancaNaoFalhaAOperacaoENaoEstende() {
        ClientMaintenance failing = new ClientMaintenance(nodeId -> {
            throw new IllegalStateException("view com defeito (simulado)");
        }, MAINTENANCE_TIMEOUT);
        OperationDeadline deadline = failing.extendable(clock, Duration.ofMillis(RETRY_TIMEOUT_MS));

        assertEquals(RETRY_TIMEOUT_MS, deadline.remainingMs("a"));
        assertFalse(deadline.extended());
    }

    @Test
    void modoDegradadoComReopenParallelismUmEmiteOD12EAMetricaUmaVezPorEpisodio() {
        maintenance = new ClientMaintenance(view, MAINTENANCE_TIMEOUT, 1);
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(10L);
            throw transportFailure();
        };
        WriteDispatcherMaintenanceTest.LevelLog log = WriteDispatcherMaintenanceTest.LevelLog.on(
                RemoteSeriesHandle.class);
        try {
            assertFalse(handle.reopen(), "com reopenParallelism = 1 a reabertura nunca é estendida: só a sonda");
            assertEquals(1, commands.size());
            clock.advance(MAINTENANCE_TIMEOUT.toMillis() - 20L);
            assertFalse(handle.reopen());
            assertEquals(0L, maintenance.extendedOperations());
            assertEquals(0L, log.count(Level.WARNING, ""));

            clock.advance(20L);
            assertFalse(handle.reopen());
            List<Throwable> warnings = log.thrown(Level.WARNING, "Falha ao reabrir a série series");
            assertEquals(1, warnings.size(), "o estouro do modo degradado sai em WARNING");
            NgrrdClusterException timeout = (NgrrdClusterException) warnings.get(0);
            assertEquals(ErrorCode.TIMEOUT, timeout.code());
            assertEquals(MAINTENANCE_MESSAGE, timeout.getMessage(), "o mesmo D12 do caminho estendido");
            assertEquals(1L, maintenance.extendedOperations(), "a mesma métrica do caminho estendido");

            clock.advance(500L);
            assertFalse(handle.reopen(), "depois do estouro a série segue retentando");
            assertEquals(1, log.thrown(Level.WARNING, "Falha ao reabrir a série series").size(),
                    "uma vez por série e episódio");
            assertEquals(1L, maintenance.extendedOperations());

            // --off e nó de volta: a reabertura conclui e encerra o episódio.
            inMaintenance.clear();
            responder = command -> ok();
            assertTrue(handle.reopen());
            assertEquals(0, maintenance.deferredEpisodes());
        } finally {
            log.close();
        }
    }

    @Test
    void modoDegradadoComOTetoGlobalOcupadoEmiteOMesmoD12() {
        maintenance = new ClientMaintenance(view, MAINTENANCE_TIMEOUT, 2);
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        assertTrue(maintenance.tryAcquireReopenSlot("b"), "outro dono ocupa a única vaga global");
        responder = command -> {
            clock.advance(10L);
            throw transportFailure();
        };

        assertFalse(handle.reopen());
        clock.advance(MAINTENANCE_TIMEOUT.toMillis());
        WriteDispatcherMaintenanceTest.LevelLog log = WriteDispatcherMaintenanceTest.LevelLog.on(
                RemoteSeriesHandle.class);
        try {
            assertFalse(handle.reopen());

            List<Throwable> warnings = log.thrown(Level.WARNING, "Falha ao reabrir a série series");
            assertEquals(1, warnings.size());
            assertEquals(MAINTENANCE_MESSAGE, warnings.get(0).getMessage());
            assertEquals(1L, maintenance.extendedOperations());
            assertEquals(2, commands.size(), "só as sondas, uma por intervalo de backoff");
        } finally {
            log.close();
        }
    }

    @Test
    void varreduraEmiteOEstouroSemNovoAdiamentoEDescartaEpisodiosMortos() {
        maintenance = new ClientMaintenance(view, MAINTENANCE_TIMEOUT, 1);
        inMaintenance.add("a");
        Object vivo = new Object();
        Object fechado = new Object();
        maintenance.noteDeferred("s-viva", vivo, "a", INFO, 0L);
        maintenance.noteDeferred("s-fechada", fechado, "a", INFO, 0L);
        WriteDispatcherMaintenanceTest.LevelLog log = WriteDispatcherMaintenanceTest.LevelLog.on(
                RemoteSeriesHandle.class);
        try {
            maintenance.sweep(MAINTENANCE_TIMEOUT.toMillis() - 1, (key, holder) -> holder == vivo);
            assertEquals(1, maintenance.deferredEpisodes(), "a série que não existe mais sai na varredura");
            assertEquals(0L, maintenance.extendedOperations());

            maintenance.sweep(MAINTENANCE_TIMEOUT.toMillis(), (key, holder) -> true);
            assertEquals(1L, maintenance.extendedOperations(), "o estouro sai sem outro adiamento");
            assertEquals(MAINTENANCE_MESSAGE, log.thrown(Level.WARNING, "Falha ao reabrir a série s-viva").get(0)
                    .getMessage());
            maintenance.sweep(MAINTENANCE_TIMEOUT.toMillis() * 2, (key, holder) -> true);
            assertEquals(1L, maintenance.extendedOperations(), "uma vez por episódio");

            inMaintenance.clear();
            maintenance.sweep(MAINTENANCE_TIMEOUT.toMillis() * 3, (key, holder) -> true);
            assertEquals(0, maintenance.deferredEpisodes(), "a manutenção sumiu: o episódio sai");
        } finally {
            log.close();
        }
    }

    @Test
    void limitadorDoWarningEPorNo() {
        maintenance = new ClientMaintenance(view, MAINTENANCE_TIMEOUT, 1);
        inMaintenance.add("a");
        inMaintenance.add("b");
        maintenance.noteDeferred("s-a1", this, "a", INFO, 0L);
        maintenance.noteDeferred("s-a2", this, "a", INFO, 0L);
        maintenance.noteDeferred("s-b1", this, "b", INFO, 0L);
        WriteDispatcherMaintenanceTest.LevelLog log = WriteDispatcherMaintenanceTest.LevelLog.on(
                RemoteSeriesHandle.class);
        try {
            maintenance.sweep(MAINTENANCE_TIMEOUT.toMillis(), (key, holder) -> true);

            assertEquals(3L, maintenance.extendedOperations(), "a métrica conta todas as séries");
            assertEquals(2L, log.count(Level.WARNING, "Falha ao reabrir a série s-"),
                    "um WARNING por nó: o primeiro D12 de b não cai para FINE por causa de a");
            assertEquals(1L, log.count(Level.FINE, "Falha ao reabrir a série s-a"));
        } finally {
            log.close();
        }
    }

    @Test
    void reaberturaForaDeManutencaoContinuaComWarning() {
        RemoteSeriesHandle handle = handle();
        responder = command -> {
            clock.advance(50L);
            throw transportFailure();
        };
        WriteDispatcherMaintenanceTest.LevelLog log = WriteDispatcherMaintenanceTest.LevelLog.on(
                RemoteSeriesHandle.class);
        try {
            assertFalse(handle.reopen());

            assertTrue(clock.millis() <= RETRY_TIMEOUT_MS + 50L, "sem extensão: " + clock.millis());
            assertEquals(1L, log.count(Level.WARNING, "Falha ao reabrir a série series"));
            assertEquals(0L, maintenance.extendedOperations());
        } finally {
            log.close();
        }
    }

    @Test
    void fechamentoComODonoEmManutencaoRespeitaOOrcamento() {
        RemoteSeriesHandle handle = handle();
        inMaintenance.add("a");
        responder = command -> {
            clock.advance(20L);
            throw transportFailure();
        };

        handle.close(Duration.ofMillis(60));

        assertEquals(List.of(Duration.ofMillis(60)), closeBarrierWaits, "o dreno do fechamento usa só o orçamento");
        assertTrue(clock.millis() <= 60L, "o CLOSE remoto não passa do orçamento: " + clock.millis());
        assertFalse(handle.isOpen());
        assertEquals(0L, maintenance.extendedOperations());
    }

    private RemoteSeriesHandle handle() {
        RemoteSeriesHandle handle = newHandle();
        handle.open();
        initialOpen = false;
        return handle;
    }

    private RemoteSeriesHandle newHandle() {
        var lookup = new PlacementLookup() {
            public SeriesPlacement resolve(String key, String hash) {
                return new SeriesPlacement("a", null, PlacementState.ACTIVE, null, 0, 0, null, false, null,
                        "fixture-generation", null);
            }

            public SeriesPlacement resolve(String key, String hash, GeometryDescriptor geometry, Duration maxWait) {
                return resolve(key, hash);
            }

            public SeriesPlacement resolveExisting(String key, Duration maxWait) {
                return resolve(key, null);
            }

            public SeriesPlacement resolveExistingAtLeader(String key, Duration maxWait) {
                return resolve(key, null);
            }

            public Optional<SeriesPlacement> placementCached(String key) {
                return Optional.of(resolve(key, null));
            }

            public void invalidate(String key) {
            }

            public void noteOwner(String key, String newOwner) {
            }
        };
        var rpc = new ClusterRpc() {
            public <R> R call(NodeId target, String command, Object body, Class<R> type) {
                throw new AssertionError("RPC must have an explicit budget");
            }

            public <R> R call(NodeId target, String command, Object body, Class<R> type, Duration timeout) {
                if (initialOpen) {
                    return type.cast(new SeriesStatusResponse(SeriesStatus.OK, "a", null, Boolean.TRUE));
                }
                commands.add(command);
                lastRpcTimeout = timeout;
                SeriesStatusResponse response = responder.respond(command);
                if (type == ReadPresetResponse.class) {
                    return type.cast(new ReadPresetResponse(response.status(), response.ownerNodeId(), Map.of(),
                            response.message()));
                }
                return type.cast(response);
            }

            public NodeId localId() {
                return NodeId.of("client");
            }

            public Optional<NodeId> leaderId() {
                return Optional.of(NodeId.of("leader"));
            }
        };
        var buffer = new WriteBuffer() {
            public void enqueue(String owner, SeriesWrite write, WriterContext context) {
            }

            public void flushNodeSync(String owner) {
                throw new AssertionError("unbounded flush");
            }

            public void flushNodeSync(String owner, Duration maxWait) {
                throw new AssertionError("a série tem barreira própria");
            }

            @Override
            public void flushGenerationSync(String key, String generation, String owner, Duration wait) {
                barrierWaits.add(wait);
                clock.advance(barrierMillis);
                afterBarrier.run();
            }

            @Override
            public void flushSeriesSync(String seriesKey, String ownerNodeId, Duration maxWait) {
                closeBarrierWaits.add(maxWait);
            }
        };
        return new RemoteSeriesHandle("series", "yaml", "hash", Map.of(), Ngrrd.OpenOptions.defaults(), lookup, rpc,
                buffer, new RetryPolicy(Duration.ofMillis(retryTimeoutMs), Duration.ofMillis(1),
                Duration.ofMillis(2)), Duration.ofMillis(requestTimeoutMs), Duration.ofSeconds(5), clock,
                (key, handle) -> { },
                CapabilityFixtures.advertisingAll(), () -> false, null, null, maintenance);
    }

    private static SeriesStatusResponse ok() {
        return new SeriesStatusResponse(SeriesStatus.OK, "a", null);
    }

    /** Falha de transporte como a do {@code TransportClusterRpc}: {@code REMOTE_ERROR} com {@link IOException}. */
    private static NgrrdClusterException transportFailure() {
        return new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "No connection available for a (simulado)",
                new IOException("connection refused"));
    }

    private static final class TestClock extends Clock {
        private long now;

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
