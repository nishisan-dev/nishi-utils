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
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.*;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.*;
import java.util.*;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class RemoteSeriesRetryBudgetTest {
    private final TestClock clock = new TestClock();
    private final List<Duration> rpcBudgets = new ArrayList<>();
    private final List<Duration> lookupBudgets = new ArrayList<>();
    private final List<String> commands = new ArrayList<>();
    private final List<String> targets = new ArrayList<>();
    private final List<Duration> atLeaderBudgets = new ArrayList<>();
    private String owner = "a";
    private boolean initialOpen = true;
    private Responder responder;
    /** Quando presente, substitui {@link #responder} e recebe também o nó de destino. */
    private TargetResponder targetResponder;
    /** Resposta do líder a {@code resolveExistingAtLeader}; por padrão, o dono corrente do fake. */
    private Function<String, SeriesPlacement> atLeader = key -> new SeriesPlacement(owner, null, dev.nishisan.utils.oss.cluster.catalog.PlacementState.ACTIVE, null, 0, 0, null, false, null, "fixture-generation", null);

    private interface Responder {
        SeriesStatusResponse respond(String command, Duration timeout);
    }

    private interface TargetResponder {
        SeriesStatusResponse respond(String target, String command, Duration timeout);
    }

    @Test
    void redirectReopenAndLookupShareTheOriginalBudget() {
        RemoteSeriesHandle handle = handle(0);
        responder = (command, timeout) -> {
            if (command.equals(Commands.OPEN)) {
                clock.advance(timeout.toMillis());
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "slow reopen");
            }
            if (owner.equals("a")) {
                clock.advance(40);
                return status(SeriesStatus.WRONG_OWNER, "b");
            }
            clock.advance(30);
            return status(SeriesStatus.NOT_OPEN, "b");
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, handle::checkpoint);

        assertEquals(ErrorCode.TIMEOUT, failure.code());
        assertEquals(List.of(Commands.CHECKPOINT, Commands.CHECKPOINT, Commands.OPEN), commands);
        assertEquals(List.of(Duration.ofMillis(100), Duration.ofMillis(60), Duration.ofMillis(30)), rpcBudgets);
        assertEquals(List.of(Duration.ofMillis(30)), lookupBudgets);
        assertEquals(100, clock.millis());
    }

    @Test
    void drainingPendingWritesAlsoConsumesTheOperationBudget() {
        RemoteSeriesHandle handle = handle(80);
        responder = (command, timeout) -> status(SeriesStatus.OK, owner);

        handle.checkpoint();

        assertEquals(List.of(Duration.ofMillis(20)), rpcBudgets);
    }

    @Test
    void noRpcStartsAfterTheWriteBarrierExhaustsTheBudget() {
        RemoteSeriesHandle handle = handle(100);
        assertEquals(ErrorCode.TIMEOUT,
                assertThrows(NgrrdClusterException.class, handle::flush).code());
        assertTrue(commands.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = SeriesStatus.class, names = {"NOT_OPEN", "WRONG_OWNER", "MIGRATING"})
    void persistentRetryableStatusesEventuallyFailWithinTheBudget(SeriesStatus status) {
        RemoteSeriesHandle handle = handle(0);
        responder = (command, timeout) -> {
            if (command.equals(Commands.OPEN)) return status(SeriesStatus.OK, owner);
            clock.advance(Math.min(40, timeout.toMillis()));
            return status(status, owner);
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, handle::checkpoint);

        assertEquals(status == SeriesStatus.MIGRATING ? ErrorCode.MIGRATING
                : status == SeriesStatus.WRONG_OWNER ? ErrorCode.WRONG_OWNER : ErrorCode.TIMEOUT, failure.code());
        assertEquals(100, clock.millis());
        assertTrue(commands.size() <= 5, "reopens must not reset the budget");
        assertTrue(rpcBudgets.stream().allMatch(d -> d.toMillis() > 0 && d.toMillis() <= 100));
    }

    @ParameterizedTest
    @ValueSource(strings = {"checkpoint", "flush", "leitura", "preset", "open", "reabertura"})
    void oErroFinalLevaACausaQueOStorageMandou(String operation) {
        RemoteSeriesHandle handle = handle(0);
        responder = (command, timeout) -> {
            clock.advance(Math.min(40, timeout.toMillis()));
            if (operation.equals("reabertura") && !command.equals(Commands.OPEN)) {
                return new SeriesStatusResponse(SeriesStatus.NOT_OPEN, owner, "série fechada");
            }
            return new SeriesStatusResponse(SeriesStatus.MIGRATING, owner, "cópia removida\n" + "x".repeat(20_000));
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, () -> {
            switch (operation) {
                case "leitura" -> handle.read("in_bps",
                        new ViewQuery(Duration.ofHours(1), 300, ConsolidationFunction.AVERAGE, 100), 0L);
                case "preset" -> handle.read("daily", 0L);
                case "open" -> handle.open();
                case "flush" -> handle.flush();
                default -> handle.checkpoint();
            }
        });

        assertEquals(ErrorCode.MIGRATING, failure.code());
        assertTrue(failure.getMessage().startsWith("prazo de retentativa esgotado em "), failure.getMessage());
        assertTrue(failure.getMessage().contains("(último status: MIGRATING; causa: cópia removida xxx"),
                failure.getMessage());
        assertTrue(failure.getMessage().length() < 600, "tamanho da mensagem: " + failure.getMessage().length());
        assertFalse(failure.getMessage().contains("\n"), "uma linha só");
    }

    @Test
    void semCausaDoStorageOErroFinalFicaComoAntes() {
        RemoteSeriesHandle handle = handle(0);
        responder = (command, timeout) -> {
            clock.advance(Math.min(40, timeout.toMillis()));
            return status(SeriesStatus.MIGRATING, owner);
        };

        assertEquals("prazo de retentativa esgotado em " + Commands.CHECKPOINT + " de series (último status: MIGRATING)",
                assertThrows(NgrrdClusterException.class, handle::checkpoint).getMessage());
    }

    @Test
    void permanentStorageErrorDuringReopenIsPreserved() {
        RemoteSeriesHandle handle = handle(0);
        responder = (command, timeout) -> command.equals(Commands.OPEN)
                ? new SeriesStatusResponse(SeriesStatus.ERROR, owner, "storage failure")
                : status(SeriesStatus.NOT_OPEN, owner);

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, handle::checkpoint);

        assertEquals(ErrorCode.REMOTE_ERROR, failure.code());
        assertEquals("storage failure", failure.getMessage());
        assertEquals(List.of(Commands.CHECKPOINT, Commands.OPEN), commands);
    }

    @Test
    void interruptionStopsRecoveryAndPreservesInterruptFlag() {
        RemoteSeriesHandle handle = handle(0);
        responder = (command, timeout) -> status(SeriesStatus.NOT_OPEN, owner);
        Thread.currentThread().interrupt();
        try {
            assertEquals(ErrorCode.CLOSED,
                    assertThrows(NgrrdClusterException.class, handle::checkpoint).code());
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(List.of(Commands.CHECKPOINT), commands);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void checkpointComDicasAlternadasConsultaOLiderUmaVez() {
        RemoteSeriesHandle handle = handle(0);
        atLeader = key -> new SeriesPlacement("c", null, dev.nishisan.utils.oss.cluster.catalog.PlacementState.ACTIVE, null, 0, 0, null, false, null, "fixture-generation", null);
        // #177: a origem "a" aponta o destino "c"; "c" (réplica atrasada) aponta de volta "a".
        targetResponder = (target, command, timeout) -> {
            clock.advance(10);
            if (target.equals("a")) return status(SeriesStatus.WRONG_OWNER, "c");
            return atLeaderBudgets.isEmpty() ? status(SeriesStatus.WRONG_OWNER, "a") : status(SeriesStatus.OK, "c");
        };

        handle.checkpoint();

        assertEquals(List.of(Duration.ofMillis(80)), atLeaderBudgets, "uma consulta, dentro do prazo restante");
        assertEquals(List.of("a", "c", "c"), targets);
    }

    @Test
    void leituraSomenteLeituraComDicasAlternadasConsultaOLiderUmaVez() {
        RemoteSeriesHandle handle = handle(0, false);
        atLeader = key -> new SeriesPlacement("c", null, dev.nishisan.utils.oss.cluster.catalog.PlacementState.ACTIVE, null, 0, 0, null, false, null, "fixture-generation", null);
        targetResponder = (target, command, timeout) -> {
            clock.advance(10);
            if (target.equals("a")) return status(SeriesStatus.WRONG_OWNER, "c");
            return atLeaderBudgets.isEmpty() ? status(SeriesStatus.WRONG_OWNER, "a") : status(SeriesStatus.OK, "c");
        };

        assertEquals(Map.of(), handle.read("daily"));

        assertEquals(1, atLeaderBudgets.size());
        assertEquals(List.of("a", "c", "c"), targets);
        assertTrue(handle.isOpen());
    }

    @Test
    void leituraComDicasContraditoriasESerieAusenteNoLiderFechaOHandle() {
        RemoteSeriesHandle handle = handle(0, false);
        atLeader = key -> {
            throw new SeriesNotFoundException(key, SeriesNotFoundException.Reason.NOT_PLACED);
        };
        targetResponder = (target, command, timeout) -> {
            clock.advance(10);
            return status(SeriesStatus.WRONG_OWNER, target.equals("a") ? "c" : "a");
        };

        SeriesNotFoundException absent = assertThrows(SeriesNotFoundException.class, () -> handle.read("daily"));

        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED, absent.reason());
        assertFalse(handle.isOpen(), "série ausente no líder encerra o handle somente leitura");
    }

    @Test
    void falhaNaConsultaAoLiderTerminaEmWrongOwnerDentroDoPrazo() {
        RemoteSeriesHandle handle = handle(0);
        atLeader = key -> {
            throw new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder (simulado)");
        };
        targetResponder = (target, command, timeout) -> {
            clock.advance(10);
            return status(SeriesStatus.WRONG_OWNER, target.equals("a") ? "c" : "a");
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, handle::checkpoint);

        assertEquals(ErrorCode.WRONG_OWNER, failure.code());
        assertEquals(100, clock.millis());
        assertFalse(atLeaderBudgets.isEmpty(), "a contradição deveria ter consultado o líder");
        assertTrue(atLeaderBudgets.stream().allMatch(d -> d.toMillis() > 0 && d.toMillis() <= 100));
    }

    @Test
    void falhaNaConsultaAoLiderSegueAUltimaDicaEConverge() {
        // O handle abre no dono real "c", cuja réplica atrasada aponta "a" uma vez; "a" (em dia) aponta "c".
        // Sem autoridade (consulta falha), seguir a última dica leva de volta a "c" — ficar em "a" esgotaria
        // o prazo com WRONG_OWNER.
        owner = "c";
        RemoteSeriesHandle handle = handle(0);
        atLeader = key -> {
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "líder sem catalog.lookup (simulado)");
        };
        int[] callsToC = {0};
        targetResponder = (target, command, timeout) -> {
            clock.advance(10);
            if (target.equals("a")) return status(SeriesStatus.WRONG_OWNER, "c");
            return ++callsToC[0] == 1 ? status(SeriesStatus.WRONG_OWNER, "a") : status(SeriesStatus.OK, "c");
        };

        handle.checkpoint();

        assertEquals(List.of("c", "a", "c"), targets);
        assertEquals(1, atLeaderBudgets.size());
    }

    private RemoteSeriesHandle handle(long writeDrainMillis) {
        return handle(writeDrainMillis, true);
    }

    private RemoteSeriesHandle handle(long writeDrainMillis, boolean writable) {
        var lookup = new PlacementLookup() {
            public SeriesPlacement resolve(String key, String hash) { return new SeriesPlacement(owner, null, dev.nishisan.utils.oss.cluster.catalog.PlacementState.ACTIVE, null, 0, 0, null, false, null, "fixture-generation", null); }
            public SeriesPlacement resolve(String key, String hash, GeometryDescriptor geometry, Duration maxWait) {
                if (!initialOpen) lookupBudgets.add(maxWait);
                return resolve(key, hash);
            }
            public SeriesPlacement resolveExisting(String key, Duration maxWait) {
                if (!initialOpen) lookupBudgets.add(maxWait);
                return resolve(key, null);
            }
            public SeriesPlacement resolveExistingAtLeader(String key, Duration maxWait) {
                atLeaderBudgets.add(maxWait);
                return atLeader.apply(key);
            }
            public Optional<SeriesPlacement> placementCached(String key) { return Optional.of(resolve(key, null)); }
            public void invalidate(String key) { }
            public void noteOwner(String key, String newOwner) { owner = newOwner; }
        };
        var rpc = new ClusterRpc() {
            public <R> R call(NodeId target, String command, Object body, Class<R> type) {
                throw new AssertionError("RPC must have an explicit budget");
            }
            public <R> R call(NodeId target, String command, Object body, Class<R> type, Duration timeout) {
                if (initialOpen) return type.cast(new SeriesStatusResponse(SeriesStatus.OK, owner, null, Boolean.TRUE));
                commands.add(command);
                targets.add(target.value());
                rpcBudgets.add(timeout);
                SeriesStatusResponse response = targetResponder != null
                        ? targetResponder.respond(target.value(), command, timeout)
                        : responder.respond(command, timeout);
                if (type == ReadPresetResponse.class) {
                    return type.cast(new ReadPresetResponse(response.status(), response.ownerNodeId(), Map.of(),
                            response.message()));
                }
                if (type == ReadResponse.class) {
                    return type.cast(new ReadResponse(response.status(), response.ownerNodeId(), null,
                            response.message()));
                }
                return type.cast(response);
            }
            public NodeId localId() { return NodeId.of("client"); }
            public Optional<NodeId> leaderId() { return Optional.of(NodeId.of("leader")); }
        };
        var buffer = new WriteBuffer() {
            public void enqueue(String owner, SeriesWrite write) { }
            public void flushNodeSync(String owner) { throw new AssertionError("unbounded flush"); }
            public void flushNodeSync(String owner, Duration maxWait) {
                assertEquals(Duration.ofMillis(100), maxWait);
                clock.advance(writeDrainMillis);
            }
        };
        var handle = new RemoteSeriesHandle("series", "yaml", "hash", Map.of(),
                Ngrrd.OpenOptions.defaults().withCreateIfMissing(writable),
                lookup, rpc, buffer, new RetryPolicy(Duration.ofMillis(100), Duration.ofMillis(1), Duration.ofMillis(2)),
                Duration.ofSeconds(5), Duration.ofSeconds(5), clock, (key, handle2) -> { },
                CapabilityFixtures.advertisingAll(), () -> false);
        handle.open();
        initialOpen = false;
        return handle;
    }

    private static SeriesStatusResponse status(SeriesStatus status, String owner) {
        return new SeriesStatusResponse(status, owner, null);
    }

    private static final class TestClock extends Clock {
        private long now;
        void advance(long millis) { now += millis; }
        public ZoneId getZone() { return ZoneOffset.UTC; }
        public Clock withZone(ZoneId zone) { return this; }
        public Instant instant() { return Instant.ofEpochMilli(now); }
        public long millis() { return now; }
    }
}
