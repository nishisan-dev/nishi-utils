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
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.ReadResponse;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre {@link RemoteSeriesHandle} com {@link RecordingClusterRpc} fake e um
 * {@link WriteBuffer}/{@link PlacementLookup} fakes locais — sem
 * {@code WriteDispatcher} nem cluster real.
 */
class RemoteSeriesHandleTest {

    private static final String SERIES_KEY = "device:r1/iface:eth0";
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(10);
    private static final NodeId OWNER_A = NodeId.of("storage-a");
    private static final NodeId OWNER_B = NodeId.of("storage-b");

    private RecordingClusterRpc rpc;
    private FakePlacementLookup resolver;
    private NoOpWriteBuffer dispatcher;
    private final List<String> onCloseCalls = new CopyOnWriteArrayList<>();
    /** Capacidades anunciadas pelos storages aos handles criados por {@link #newHandle}. */
    private NodeCapabilities capabilities = CapabilityFixtures.advertisingAll();
    /** Estado de fechamento do cliente visto pelos handles criados por {@link #newHandle}. */
    private volatile boolean clientClosed;

    private RemoteSeriesHandle newHandle() {
        return newHandle(Duration.ofSeconds(2), Ngrrd.OpenOptions.defaults());
    }

    private RemoteSeriesHandle newHandle(Duration retryTimeout) {
        return newHandle(retryTimeout, Ngrrd.OpenOptions.defaults());
    }

    private RemoteSeriesHandle newHandle(Ngrrd.OpenOptions options) {
        return newHandle(Duration.ofSeconds(2), options);
    }

    private RemoteSeriesHandle newHandle(Duration retryTimeout, Ngrrd.OpenOptions options) {
        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        resolver = new FakePlacementLookup(OWNER_A.value());
        dispatcher = new NoOpWriteBuffer();
        RetryPolicy retry = new RetryPolicy(retryTimeout, Duration.ofMillis(5), Duration.ofMillis(50));
        return new RemoteSeriesHandle(SERIES_KEY, "yaml: fake", "hash-1", Map.of(), options,
                resolver, rpc, dispatcher, retry, Duration.ofSeconds(5), Duration.ofSeconds(5), Clock.systemUTC(),
                (key, handle) -> onCloseCalls.add(key), capabilities, () -> clientClosed);
    }

    @Test
    void boundHandleWhosePlacementDisappearedNeverCreatesAnotherGeneration() {
        var handle = openedHandle();
        resolver.resolveExistingFailure = new SeriesNotFoundException(SERIES_KEY, SeriesNotFoundException.Reason.NOT_PLACED);
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        assertEquals(ErrorCode.SERIES_DELETED, assertThrows(NgrrdClusterException.class, () -> handle.read("daily")).code());
        assertEquals(1, resolver.resolveCalls.get());
        assertEquals(1, resolver.resolveExistingCalls.get());
        assertFalse(handle.isOpen());
    }

    @Test
    void openComPlacementUnavailableSobeIntactoSemOpenRemotoNemRetentativa() {
        RemoteSeriesHandle handle = newHandle();
        NgrrdClusterException unavailable = new NgrrdClusterException(ErrorCode.PLACEMENT_UNAVAILABLE,
                "series=" + SERIES_KEY + "; ngrrd.series.inspect sem resposta de [storage-b]", List.of("storage-b"));
        resolver.resolveFailure = unavailable;

        NgrrdClusterException thrown = assertThrows(NgrrdClusterException.class, handle::open);

        assertSame(unavailable, thrown, "código e nós chegam ao chamador do open sem reembrulho");
        assertEquals(ErrorCode.PLACEMENT_UNAVAILABLE, thrown.code());
        assertEquals(List.of("storage-b"), thrown.unavailableNodeIds());
        assertEquals(1, resolver.resolveCalls.get(), "o handle não reabre em laço");
        assertTrue(rpc.calls().isEmpty(), "nenhum OPEN sem placement");
        assertFalse(handle.isOpen());
    }

    @Test
    void openComWrongOwnerNaPrimeiraTentativaAbreNoSegundoDono() {
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.WRONG_OWNER, OWNER_B.value(), null));
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_B.value(), null));

        handle.open();

        assertEquals(2, rpc.calls().size());
        assertEquals(OWNER_A, rpc.calls().get(0).target());
        assertEquals(OWNER_B, rpc.calls().get(1).target());
        assertEquals(Commands.OPEN, rpc.calls().get(1).command());
    }

    @Test
    void checkpointComNotOpenReabreERepeteUmaVez() {
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));
        handle.open();

        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.NOT_OPEN, null, null));
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null)); // reopen
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null)); // checkpoint

        handle.checkpoint();

        List<String> commands = rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList();
        assertEquals(List.of(Commands.OPEN, Commands.CHECKPOINT, Commands.OPEN, Commands.CHECKPOINT), commands);
    }

    @ParameterizedTest
    @ValueSource(strings = {Commands.CHECKPOINT, Commands.FLUSH, Commands.READ, Commands.READ_PRESET})
    void redirectDoesNotConsumeReopenAttempt(String command) {
        RemoteSeriesHandle handle = openedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.WRONG_OWNER, OWNER_B.value()));
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_B.value()));
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_B.value()));

        invoke(handle, command);

        assertEquals(List.of(Commands.OPEN, command, command, Commands.OPEN, command),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList());
        assertEquals(List.of(OWNER_A, OWNER_A, OWNER_B, OWNER_B, OWNER_B),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::target).toList());
    }

    @ParameterizedTest
    @ValueSource(strings = {Commands.CHECKPOINT, Commands.FLUSH, Commands.READ, Commands.READ_PRESET})
    void migrationAfterReopenAllowsAnotherRedirectAndReopen(String command) {
        RemoteSeriesHandle handle = openedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.WRONG_OWNER, OWNER_B.value()));
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_B.value()));
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_B.value()));

        invoke(handle, command);

        assertEquals(List.of(Commands.OPEN, command, Commands.OPEN, command, command, Commands.OPEN, command),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList());
        assertEquals(OWNER_B, rpc.calls().getLast().target());
    }

    @ParameterizedTest
    @ValueSource(strings = {Commands.CHECKPOINT, Commands.FLUSH, Commands.READ, Commands.READ_PRESET})
    void ownerUpdatedByWriterStillAllowsSecondNotOpen(String command) {
        RemoteSeriesHandle handle = openedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));
        rpc.respondNext((cmd, body) -> {
            // A write response may update the handle while this RPC is in flight.
            resolver.noteOwner(SERIES_KEY, OWNER_B.value());
            handle.ownerChanged(OWNER_B.value());
            return response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value());
        });
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_B.value()));

        invoke(handle, command);

        assertEquals(List.of(Commands.OPEN, command, Commands.OPEN, command, Commands.OPEN, command),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList());
        assertEquals(OWNER_B, rpc.calls().getLast().target());
    }

    private RemoteSeriesHandle openedHandle() {
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));
        handle.open();
        return handle;
    }

    private static Object response(String command, SeriesStatus status, String owner) {
        var result = new SeriesResult("in_bps", "rra", ConsolidationFunction.AVERAGE, 300, List.of());
        return switch (command) {
            case Commands.READ -> new ReadResponse(status, owner, result, null);
            case Commands.READ_PRESET -> new ReadPresetResponse(status, owner, Map.of("in_bps", result), null);
            // Storage atual: OPEN OK confirma que honrou createIfMissing=false (ignorado por graváveis).
            case Commands.OPEN -> status == SeriesStatus.OK ? openOk(owner)
                    : new SeriesStatusResponse(status, owner, null);
            default -> new SeriesStatusResponse(status, owner, null);
        };
    }

    private static void invoke(RemoteSeriesHandle handle, String command) {
        switch (command) {
            case Commands.CHECKPOINT -> handle.checkpoint();
            case Commands.FLUSH -> handle.flush();
            case Commands.READ -> assertEquals("in_bps", handle.read("in_bps",
                    new ViewQuery(Duration.ofHours(1), 300, ConsolidationFunction.AVERAGE, 100)).dsName());
            case Commands.READ_PRESET -> assertEquals(1, handle.read("preset").size());
            default -> throw new AssertionError(command);
        }
    }

    @Test
    void migratingAlemDoPrazoLancaExcecaoMigrating() {
        RemoteSeriesHandle handle = newHandle(Duration.ofMillis(150));
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));
        handle.open();

        rpc.respondDefault((cmd, body) -> new SeriesStatusResponse(SeriesStatus.MIGRATING, OWNER_A.value(), null));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class, handle::checkpoint);
        assertEquals(ErrorCode.MIGRATING, ex.code());
    }

    @Test
    void handleFechadoLancaClosedAoEscrever() {
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));
        handle.open();

        rpc.respondDefault((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));
        handle.close();

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> handle.write("in_octets", new Sample(1L, 1.0)));
        assertEquals(ErrorCode.CLOSED, ex.code());
    }

    @Test
    void writeEnfileiraNoDispatcherComODonoAtual() {
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));
        handle.open();

        handle.write("in_octets", new Sample(1L, 42.0));

        assertEquals(1, dispatcher.enqueued.size());
        assertEquals(OWNER_A.value(), dispatcher.enqueued.get(0).owner());
        assertEquals("in_octets", dispatcher.enqueued.get(0).write().dsName());
    }

    @Test
    void openComTimeoutDeTransporteNaPrimeiraTentativaRetentaEAbreNaSegunda() {
        // B3(ii) (achado do Refuter): um TIMEOUT (ex.: o dono ainda reconectando após restart) não deve
        // subir direto como exceção ao chamador — o handle retenta com backoff.
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "timeout simulado");
        });
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));

        handle.open();

        assertEquals(2, rpc.calls().size());
        assertEquals(Commands.OPEN, rpc.calls().get(0).command());
        assertEquals(Commands.OPEN, rpc.calls().get(1).command());
    }

    @Test
    void checkpointComFalhaDeTransporteNoTransportRetentaEConclui() {
        // B3(ii): REMOTE_ERROR cuja causa é IOException (formato usado por TransportClusterRpc para
        // "No connection available") é o outro formato de falha de transporte reconhecido — mesma
        // retentativa do TIMEOUT.
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));
        handle.open();

        rpc.respondNext((cmd, body) -> {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "falha de transporte simulada",
                    new IOException("No connection available for storage-a"));
        });
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));

        handle.checkpoint();

        List<String> commands = rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList();
        assertEquals(List.of(Commands.OPEN, Commands.CHECKPOINT, Commands.CHECKPOINT), commands);
    }

    @Test
    void peerDisconnectDuringOpenIsRetried() {
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "peer disconnected",
                    new dev.nishisan.utils.ngrid.cluster.transport.PeerDisconnectedException(
                            OWNER_A, java.util.UUID.randomUUID()));
        });
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));
        handle.open();
        assertEquals(2, rpc.calls().size());
    }

    @Test
    void erroDeAplicacaoNaoEhRetentadoComoFalhaDeTransporte() {
        // Um REMOTE_ERROR de aplicação (sem IOException como causa — o próprio storage node reportou um
        // erro de verdade) não é falha de transporte: deve subir direto, sem retentativa.
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));
        handle.open();

        rpc.respondDefault((cmd, body) -> {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "erro de aplicação simulado");
        });

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class, handle::checkpoint);
        assertEquals(ErrorCode.REMOTE_ERROR, ex.code());
        List<String> commands = rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList();
        assertEquals(List.of(Commands.OPEN, Commands.CHECKPOINT), commands, "não deveria ter retentado");
    }

    @Test
    void openSemCriarNaoFazPlaceEEnviaFlag() {
        RemoteSeriesHandle handle = newHandle(Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));
        rpc.respondNext((cmd, body) -> openOk(OWNER_A.value()));

        handle.open();

        assertEquals(0, resolver.resolveCalls.get(), "open sem criar nunca posiciona (ngrrd.place)");
        assertEquals(1, resolver.resolveExistingCalls.get());
        OpenRequest request = (OpenRequest) rpc.calls().get(0).body();
        assertEquals(Boolean.FALSE, request.createIfMissing());
    }

    @Test
    void openPadraoEnviaFlagNula() {
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));

        handle.open();

        assertEquals(1, resolver.resolveCalls.get());
        assertEquals(0, resolver.resolveExistingCalls.get());
        OpenRequest request = (OpenRequest) rpc.calls().get(0).body();
        assertNull(request.createIfMissing(), "createIfMissing=true não deve viajar no request (compat)");
    }

    @Test
    void openSemCriarComNotFoundDoStorageLancaSeriesNotFound() {
        RemoteSeriesHandle handle = newHandle(Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.NOT_FOUND, OWNER_A.value(), null));

        SeriesNotFoundException ex = assertThrows(SeriesNotFoundException.class, () -> handle.open());
        assertEquals(SERIES_KEY, ex.seriesKey());
        assertEquals(SeriesNotFoundException.Reason.MISSING_ON_OWNER, ex.reason());
    }

    @Test
    void openSemCriarSemPlacementLancaSeriesNotFound() {
        RemoteSeriesHandle handle = newHandle(Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));
        resolver.resolveExistingFailure = new SeriesNotFoundException(SERIES_KEY,
                SeriesNotFoundException.Reason.NOT_PLACED);

        assertThrows(SeriesNotFoundException.class, () -> handle.open());
        assertTrue(rpc.calls().isEmpty(), "sem placement, o handle nunca chega a chamar OPEN no dono");
    }

    @Test
    void openSemCriarComDonoSemCapacidadeFalhaSemEnviarOpen() {
        capabilities = CapabilityFixtures.advertising(Set.of(StorageCapabilities.CATALOG_LOOKUP));
        RemoteSeriesHandle handle = newHandle(Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class, handle::open);

        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, ex.code());
        assertTrue(ex.getMessage().contains(OWNER_A.value()), ex.getMessage());
        assertTrue(ex.getMessage().contains(StorageCapabilities.OPEN_CREATE_IF_MISSING), ex.getMessage());
        assertTrue(rpc.calls().isEmpty(), "nenhum OPEN a um dono que não anuncia open.createIfMissing");
    }

    @Test
    void reaberturaSomenteLeituraEmDonoNovoSemCapacidadeFalhaSemEnviarOpen() {
        capabilities = CapabilityFixtures.advertisingByNode(Map.of(OWNER_A.value(), StorageCapabilities.ALL,
                OWNER_B.value(), Set.of(StorageCapabilities.CATALOG_LOOKUP)));
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.WRONG_OWNER, OWNER_B.value()));
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_B.value()));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class, () -> handle.read("daily"));

        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, ex.code());
        assertEquals(List.of(Commands.OPEN, Commands.READ_PRESET, Commands.READ_PRESET), commands(),
                "o redirecionamento não envia OPEN ao dono novo sem a capacidade");
    }

    @Test
    void openSemCriarComOkSemConfirmacaoDoStorageLancaUnsupportedByNode() {
        RemoteSeriesHandle handle = newHandle(Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class, handle::open);

        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, ex.code());
        assertTrue(ex.getMessage().contains(OWNER_A.value()), ex.getMessage());
        assertEquals(List.of(Commands.OPEN), commands());
        assertFalse(handle.isOpen(), "a abertura que falhou deixa o handle fechado");
        NgrrdClusterException again = assertThrows(NgrrdClusterException.class, () -> handle.read("daily"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, again.code());
        assertEquals(List.of(Commands.OPEN), commands(), "nenhum RPC depois da falha terminal");
    }

    @Test
    void aberturaInicialQueFalhaDescartaOHandle() {
        RemoteSeriesHandle handle = newHandle(Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.NOT_FOUND, OWNER_A.value(), null));

        assertThrows(SeriesNotFoundException.class, handle::open);

        assertFalse(handle.isOpen());
        assertThrows(NgrrdClusterException.class, () -> handle.read("daily"));
        assertEquals(List.of(Commands.OPEN), commands());
    }

    @Test
    void reaberturaSomenteLeituraComOkSemConfirmacaoLancaUnsupportedByNode() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class, () -> handle.read("daily"));

        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, ex.code());
        assertEquals(List.of(Commands.OPEN, Commands.READ_PRESET, Commands.OPEN), commands(),
                "a leitura não segue depois de um OPEN sem confirmação");
        assertFalse(handle.isOpen(), "falha terminal: o handle não segue funcional contra o storage antigo");
        assertEquals(List.of(SERIES_KEY), onCloseCalls, "sai do mapa do cliente (remoção condicional)");
        NgrrdClusterException again = assertThrows(NgrrdClusterException.class, () -> handle.read("daily"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, again.code(), "operações seguintes relançam a causa");
        assertEquals(3, commands().size(), "sem RPC depois da falha terminal");
    }

    @Test
    void handleDepoisDoCloseDoClienteFalhaNaHoraComClosed() {
        RemoteSeriesHandle readOnly = readOnlyOpenedHandle();
        clientClosed = true;

        NgrrdClusterException onRead = assertThrows(NgrrdClusterException.class, () -> readOnly.read("daily"));

        assertEquals(ErrorCode.CLOSED, onRead.code());
        assertEquals(List.of(Commands.OPEN), commands(), "nenhuma retentativa sobre o transporte fechado");
    }

    @Test
    void handleGravavelDepoisDoCloseDoClienteRecusaEscritaComClosed() {
        RemoteSeriesHandle writable = openedHandle();
        clientClosed = true;

        NgrrdClusterException onWrite = assertThrows(NgrrdClusterException.class,
                () -> writable.write("in_octets", new Sample(1L, 1.0)));

        assertEquals(ErrorCode.CLOSED, onWrite.code());
        assertTrue(dispatcher.enqueued.isEmpty());
    }

    @Test
    void openComCriarAceitaOkSemConfirmacao() {
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> new SeriesStatusResponse(SeriesStatus.OK, OWNER_A.value(), null));

        handle.open();

        assertTrue(handle.isOpen());
        assertEquals(List.of(Commands.OPEN), commands());
    }

    @Test
    void handleComCriarNaoConfereCapacidade() {
        // 8.17: a escolha entre OPEN por hash e com YAML só consulta o status local; nenhuma leitura forte.
        capabilities = CapabilityFixtures.localOnlyWithoutStatus();
        RemoteSeriesHandle handle = newHandle();
        rpc.respondNext((cmd, body) -> openOk(OWNER_A.value()));
        handle.open();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));

        handle.checkpoint();

        assertEquals(List.of(Commands.OPEN, Commands.CHECKPOINT, Commands.OPEN, Commands.CHECKPOINT), commands());
    }

    @Test
    void escritaEmHandleSomenteLeituraLancaIllegalStateSemTocarODispatcher() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();

        IllegalStateException onWrite = assertThrows(IllegalStateException.class,
                () -> handle.write("in_octets", new Sample(1L, 1.0)));
        assertTrue(onWrite.getMessage().contains(SERIES_KEY), onWrite.getMessage());
        assertTrue(onWrite.getMessage().contains("somente leitura"), onWrite.getMessage());
        assertThrows(IllegalStateException.class, handle::flush);
        assertThrows(IllegalStateException.class, handle::checkpoint);

        assertEquals(0, dispatcher.calls.get(), "handle somente leitura nunca chama o dispatcher");
        assertEquals(List.of(Commands.OPEN), commands(), "nenhum RPC além do OPEN inicial");
        assertTrue(handle.isOpen(), "a recusa não fecha o handle");
    }

    @Test
    void readDeHandleSomenteLeituraFunciona() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));

        SeriesResult result = handle.read("in_bps", new ViewQuery(Duration.ofHours(1), 300, ConsolidationFunction.AVERAGE, 100));
        Map<String, SeriesResult> preset = handle.read("daily");

        assertEquals("in_bps", result.dsName());
        assertTrue(preset.containsKey("in_bps"), preset.keySet().toString());
        assertEquals(List.of(Commands.OPEN, Commands.READ, Commands.READ_PRESET), commands());
        assertEquals(0, dispatcher.calls.get());
    }

    @Test
    void readComNotOpenReabreSemCriar() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));

        handle.read("in_bps", new ViewQuery(Duration.ofHours(1), 300, ConsolidationFunction.AVERAGE, 100));

        assertEquals(List.of(Commands.OPEN, Commands.READ, Commands.OPEN, Commands.READ), commands());
        assertEquals(0, resolver.resolveCalls.get(), "reabertura de handle somente leitura nunca posiciona");
        assertEquals(2, resolver.resolveExistingCalls.get());
        OpenRequest reopen = (OpenRequest) rpc.calls().get(2).body();
        assertEquals(Boolean.FALSE, reopen.createIfMissing());
    }

    @Test
    void readComNotOpenQueDescobreNotFoundFechaHandleSomenteLeitura() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpc.respondDefault((cmd, body) -> new SeriesStatusResponse(SeriesStatus.NOT_FOUND, OWNER_A.value(), null));

        SeriesNotFoundException ex = assertThrows(SeriesNotFoundException.class,
                () -> handle.read("in_bps", new ViewQuery(Duration.ofHours(1), 300, ConsolidationFunction.AVERAGE, 100)));
        assertEquals(SERIES_KEY, ex.seriesKey());
        assertEquals(SeriesNotFoundException.Reason.MISSING_ON_OWNER, ex.reason());
        assertEquals(List.of(SERIES_KEY), onCloseCalls, "handle deve se remover do mapa do cliente");
        assertFalse(handle.isOpen());

        SeriesNotFoundException again = assertThrows(SeriesNotFoundException.class, () -> handle.read("daily"));
        assertEquals(SeriesNotFoundException.Reason.MISSING_ON_OWNER, again.reason(),
                "depois de fechado pela ausência, o handle repete a mesma causa");
        assertEquals(0, dispatcher.calls.get());
    }

    @Test
    void wrongOwnerSemDonoInformadoQueDescobreSerieAusenteFechaHandleSomenteLeitura() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.WRONG_OWNER, null));
        resolver.resolveExistingFailure = new SeriesNotFoundException(SERIES_KEY,
                SeriesNotFoundException.Reason.NOT_PLACED);

        SeriesNotFoundException ex = assertThrows(SeriesNotFoundException.class, () -> handle.read("daily"));
        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED, ex.reason());
        assertEquals(List.of(SERIES_KEY), onCloseCalls);
        assertFalse(handle.isOpen());
        assertEquals(0, resolver.resolveCalls.get(), "reposicionamento de handle somente leitura nunca posiciona");
        assertEquals(1, resolver.resolveExistingAtLeaderCalls.get(), "WRONG_OWNER sem dono confirma no líder");
    }

    @Test
    void handleGravavelComWrongOwnerSemDonoReResolveSemConsultarOLider() {
        RemoteSeriesHandle handle = openedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.WRONG_OWNER, null));
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));

        handle.read("daily");

        assertEquals(1, resolver.resolveCalls.get(), "só o primeiro open pode criar uma geração");
        assertEquals(0, resolver.resolveExistingAtLeaderCalls.get());
        assertEquals(1, resolver.resolveExistingCalls.get());
    }

    @Test
    void closeDeHandleSomenteLeituraELocalSemRpcNemDispatcher() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();

        handle.close();
        handle.close();

        assertFalse(handle.isOpen());
        assertEquals(List.of(Commands.OPEN), commands(), "close de handle somente leitura não envia CLOSE");
        assertEquals(0, dispatcher.calls.get(), "close de handle somente leitura não drena o dispatcher");
        assertEquals(List.of(SERIES_KEY), onCloseCalls, "sai do mapa do cliente uma única vez");
        assertThrows(NgrrdClusterException.class, () -> handle.read("daily"));
    }

    @Test
    void reopenDeHandleSomenteLeituraNaoFazRpc() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();

        assertFalse(handle.reopen());

        assertEquals(List.of(Commands.OPEN), commands());
        assertTrue(handle.isOpen());
    }

    @Test
    void descarteDeHandleNaoPublicadoELocalSemRpcNemOnClose() {
        RemoteSeriesHandle handle = openedHandle();
        onCloseCalls.clear();

        handle.discard();

        assertFalse(handle.isOpen());
        assertEquals(List.of(Commands.OPEN), commands(), "o descarte não envia CLOSE");
        assertEquals(0, dispatcher.calls.get(), "o descarte não drena o dispatcher");
        assertTrue(onCloseCalls.isEmpty(), "um handle descartado nunca esteve no mapa do cliente");
        NgrrdClusterException closed = assertThrows(NgrrdClusterException.class,
                () -> handle.write("in_octets", new Sample(1L, 1.0)));
        assertEquals(ErrorCode.CLOSED, closed.code());
    }

    @Test
    void handleGravavelEHolderDaRotaEODescarteChamaEndGeneration() {
        RemoteSeriesHandle handle = openedHandle();
        String generation = handle.generationId();

        handle.discard();
        handle.discard();

        assertEquals(List.of(new NoOpWriteBuffer.GenerationEvent("begin", generation, handle),
                new NoOpWriteBuffer.GenerationEvent("end", generation, handle)), dispatcher.generations,
                "o descarte libera a rota uma única vez");
    }

    @Test
    void markTerminalDeHandleGravavelChamaEndGeneration() {
        RemoteSeriesHandle handle = openedHandle();
        String generation = handle.generationId();

        handle.failGeneration(generation, new NgrrdClusterException(ErrorCode.SERIES_DELETED, "removida"));

        assertFalse(handle.isOpen());
        assertEquals(List.of(SERIES_KEY), onCloseCalls);
        assertEquals(new NoOpWriteBuffer.GenerationEvent("end", generation, handle),
                dispatcher.generations.getLast());
        assertEquals(2, dispatcher.generations.size());
    }

    @Test
    void closeDeHandleGravavelChamaEndGenerationDepoisDoCloseRemoto() {
        RemoteSeriesHandle handle = openedHandle();
        String generation = handle.generationId();
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));

        handle.close();

        assertEquals(List.of(Commands.OPEN, Commands.CLOSE), commands());
        assertEquals(List.of(new NoOpWriteBuffer.GenerationEvent("begin", generation, handle),
                new NoOpWriteBuffer.GenerationEvent("end", generation, handle)), dispatcher.generations);
    }

    @Test
    void handleSomenteLeituraNaoEHolderDaRotaNemChamaEndGeneration() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        String generation = handle.generationId();

        handle.close();

        assertEquals(List.of(new NoOpWriteBuffer.GenerationEvent("begin", generation, null)),
                dispatcher.generations, "somente leitura abre sem holder e não libera rota");
    }

    @Test
    void reaberturaDeHandleFechadoNaoDeixaHolderOrfao() {
        RemoteSeriesHandle handle = openedHandle();
        String generation = handle.generationId();
        rpc.respondDefault((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));
        handle.close();

        assertTrue(handle.reopen(), "a reabertura de um handle gravável fechado ainda faz o OPEN");

        assertEquals(new NoOpWriteBuffer.GenerationEvent("end", generation, handle),
                dispatcher.generations.getLast(), "o holder religado pela reabertura é liberado de novo");
    }

    /** Handle gravável aberto sobre {@code buffer} (em vez do {@link NoOpWriteBuffer} padrão). */
    private RemoteSeriesHandle openedHandleWith(WriteBuffer buffer) {
        newHandle();
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMillis(5), Duration.ofMillis(50));
        RemoteSeriesHandle handle = new RemoteSeriesHandle(SERIES_KEY, "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults(), resolver, rpc, buffer, retry, Duration.ofSeconds(5), Duration.ofSeconds(5),
                Clock.systemUTC(), (key, h) -> onCloseCalls.add(key), capabilities, () -> clientClosed);
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.OK, OWNER_A.value()));
        handle.open();
        onCloseCalls.clear();
        return handle;
    }

    private WriteDispatcher newRealDispatcher() {
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMillis(5), Duration.ofMillis(50));
        return new WriteDispatcher(new RecordingClusterRpc(NodeId.of("client-under-test")), new FakePlacementLookup(
                OWNER_A.value()), retry, 1, Duration.ofMillis(10), 100, NgrrdClusterConfig.BufferFullPolicy.BLOCK,
                Duration.ofSeconds(2), Clock.systemUTC());
    }

    @Test
    void handleGravavelCujaRotaFoiRemovidaSeFechaAoEscrever() {
        WriteDispatcher realDispatcher = newRealDispatcher();
        try {
            RemoteSeriesHandle handle = openedHandleWith(realDispatcher);
            // A geração do handle foi trocada por uma abertura somente leitura e a rota saiu do mapa.
            realDispatcher.beginGeneration(SERIES_KEY, "outra-geracao", OWNER_A.value(), null);

            NgrrdClusterException closed = assertThrows(NgrrdClusterException.class,
                    () -> handle.write("in_octets", new Sample(1L, 1.0)));

            assertEquals(ErrorCode.CLOSED, closed.code());
            assertFalse(handle.isOpen(), "sem rota para a sua geração, o handle se fecha");
            assertEquals(List.of(SERIES_KEY), onCloseCalls, "e sai do mapa do cliente");
            assertEquals(ErrorCode.CLOSED, assertThrows(NgrrdClusterException.class,
                    () -> handle.write("in_octets", new Sample(2L, 2.0))).code());
            assertFalse(realDispatcher.hasRoute(SERIES_KEY), "a escrita recusada não recria a rota");
        } finally {
            realDispatcher.close();
        }
    }

    @Test
    void flushDeHandleGravavelCujaRotaFoiRemovidaNaoPassaEmSilencio() {
        WriteDispatcher realDispatcher = newRealDispatcher();
        try {
            RemoteSeriesHandle handle = openedHandleWith(realDispatcher);
            realDispatcher.beginGeneration(SERIES_KEY, "outra-geracao", OWNER_A.value(), null);

            NgrrdClusterException closed = assertThrows(NgrrdClusterException.class, handle::flush);

            assertEquals(ErrorCode.CLOSED, closed.code());
            assertFalse(handle.isOpen());
            assertEquals(List.of(SERIES_KEY), onCloseCalls);
            assertEquals(List.of(Commands.OPEN), commands(), "nenhum FLUSH remoto para uma geração sem rota");
        } finally {
            realDispatcher.close();
        }
    }

    @Test
    void closedDoDispatcherSemSerRotaRemovidaNaoFechaOHandle() {
        RemoteSeriesHandle handle = openedHandle();
        dispatcher.enqueueFailure = new NgrrdClusterException(ErrorCode.CLOSED, "dispatcher fechado");

        assertEquals(ErrorCode.CLOSED, assertThrows(NgrrdClusterException.class,
                () -> handle.write("in_octets", new Sample(1L, 1.0))).code());

        assertTrue(handle.isOpen(), "CLOSED por dispatcher fechado ou interrupção não fecha o handle");
        assertTrue(onCloseCalls.isEmpty(), "o handle continua no mapa do cliente");
    }

    @Test
    void modoDoHandleEhFixoDesdeAConstrucao() {
        assertTrue(openedHandle().isWritable());
        assertFalse(readOnlyOpenedHandle().isWritable());
    }

    @Test
    void corridaNaRemocaoNuncaApagaUmHandleNovoDaMesmaChave() throws InterruptedException {
        // Reproduz o wiring real do cliente: onClose remove do mapa condicionalmente por instância
        // (Map#remove(key, value)), nunca por chave sozinha. O handle A fica bloqueado no meio da
        // reabertura que vai descobrir NOT_FOUND (e por isso vai chamar onClose bem mais tarde); enquanto
        // ele está preso, um handle B "abre" na mesma chave (simulando um open() concorrente do cliente).
        // Quando A finalmente terminar e chamar onClose, B precisa sobreviver.
        ConcurrentMap<String, RemoteSeriesHandle> handles = new ConcurrentHashMap<>();
        CountDownLatch openGate = new CountDownLatch(1);
        RecordingClusterRpc rpcA = new RecordingClusterRpc(NodeId.of("client-under-test"));
        FakePlacementLookup resolverA = new FakePlacementLookup(OWNER_A.value());
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(50));

        RemoteSeriesHandle handleA = new RemoteSeriesHandle(SERIES_KEY, "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults().withCreateIfMissing(false), resolverA, rpcA, new NoOpWriteBuffer(),
                retry, Duration.ofSeconds(5), Duration.ofSeconds(5), Clock.systemUTC(),
                (key, handle) -> handles.remove(key, handle), CapabilityFixtures.advertisingAll(), () -> false);
        handles.put(SERIES_KEY, handleA);
        rpcA.respondNext((cmd, body) -> openOk(OWNER_A.value()));
        handleA.open();

        rpcA.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpcA.respondDefault((cmd, body) -> {
            awaitLatch(openGate);
            return new SeriesStatusResponse(SeriesStatus.NOT_FOUND, OWNER_A.value(), null);
        });

        Thread reader = new Thread(() -> {
            // A SeriesNotFoundException é esperada; o que importa aqui é a remoção condicional.
            assertThrows(SeriesNotFoundException.class, () -> handleA.read("daily"));
        }, "test-read-A");
        reader.start();
        Await.untilTrue("A bloqueado dentro do RPC de reabertura", AWAIT_TIMEOUT,
                () -> reader.getState() == Thread.State.WAITING || reader.getState() == Thread.State.TIMED_WAITING);

        RemoteSeriesHandle handleB = new RemoteSeriesHandle(SERIES_KEY, "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults(), new FakePlacementLookup(OWNER_A.value()),
                new RecordingClusterRpc(NodeId.of("client-under-test")), new NoOpWriteBuffer(), retry,
                Duration.ofSeconds(5), Duration.ofSeconds(5), Clock.systemUTC(),
                (key, handle) -> handles.remove(key, handle), CapabilityFixtures.advertisingAll(), () -> false);
        handles.put(SERIES_KEY, handleB);

        openGate.countDown();
        reader.join(AWAIT_TIMEOUT.toMillis());

        assertFalse(reader.isAlive(), "thread de leitura de A deveria ter terminado");
        assertFalse(handleA.isOpen());
        assertSame(handleB, handles.get(SERIES_KEY), "a remoção condicional de A não pode apagar o handle B");
    }

    @Test
    void leituraConcorrenteComDescobertaDeAusenciaNuncaVeClosedEspurio() throws InterruptedException {
        for (int iteration = 0; iteration < 300; iteration++) {
            RemoteSeriesHandle handle = readOnlyOpenedHandle();
            AtomicReference<Thread> discoverer = new AtomicReference<>();
            rpc.respondDefault((cmd, body) -> {
                boolean discovering = Thread.currentThread() == discoverer.get();
                if (discovering && Commands.READ_PRESET.equals(cmd)) {
                    return response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value());
                }
                if (Commands.OPEN.equals(cmd)) {
                    return new SeriesStatusResponse(SeriesStatus.NOT_FOUND, OWNER_A.value(), null);
                }
                return response(cmd, SeriesStatus.OK, OWNER_A.value());
            });
            CountDownLatch start = new CountDownLatch(1);
            List<Throwable> outcomes = new CopyOnWriteArrayList<>();
            List<Thread> readers = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                readers.add(new Thread(() -> {
                    awaitLatch(start);
                    for (;;) {
                        try {
                            handle.read("daily");
                        } catch (RuntimeException e) {
                            outcomes.add(e);
                            return;
                        }
                    }
                }, "test-reader-" + r));
            }
            Thread discovering = new Thread(() -> {
                awaitLatch(start);
                assertThrows(SeriesNotFoundException.class, () -> handle.read("daily"));
            }, "test-discoverer");
            discoverer.set(discovering);
            readers.forEach(Thread::start);
            discovering.start();
            start.countDown();
            discovering.join(AWAIT_TIMEOUT.toMillis());
            for (Thread reader : readers) {
                reader.join(AWAIT_TIMEOUT.toMillis());
            }

            assertEquals(readers.size(), outcomes.size(), "todo leitor precisa terminar com uma exceção");
            for (Throwable outcome : outcomes) {
                assertTrue(outcome instanceof SeriesNotFoundException,
                        "iteração " + iteration + ": leitura concorrente viu " + outcome);
                assertEquals(SeriesNotFoundException.Reason.MISSING_ON_OWNER,
                        ((SeriesNotFoundException) outcome).reason());
            }
        }
    }

    @Test
    void leituraDuranteONotificacaoDeAusenciaJaVeSeriesNotFound() {
        AtomicReference<RemoteSeriesHandle> self = new AtomicReference<>();
        AtomicReference<Throwable> seenInsideOnClose = new AtomicReference<>();
        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        resolver = new FakePlacementLookup(OWNER_A.value());
        dispatcher = new NoOpWriteBuffer();
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMillis(5), Duration.ofMillis(50));
        RemoteSeriesHandle handle = new RemoteSeriesHandle(SERIES_KEY, "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults().withCreateIfMissing(false), resolver, rpc, dispatcher, retry,
                Duration.ofSeconds(5), Duration.ofSeconds(5), Clock.systemUTC(), (key, h) -> {
                    // Outra thread lê no instante em que o handle é retirado do mapa do cliente.
                    Thread reader = new Thread(() -> {
                        try {
                            self.get().read("daily");
                        } catch (RuntimeException e) {
                            seenInsideOnClose.set(e);
                        }
                    }, "test-reader-on-close");
                    reader.start();
                    joinQuietly(reader);
                }, capabilities, () -> false);
        self.set(handle);
        rpc.respondNext((cmd, body) -> openOk(OWNER_A.value()));
        handle.open();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpc.respondDefault((cmd, body) -> new SeriesStatusResponse(SeriesStatus.NOT_FOUND, OWNER_A.value(), null));

        assertThrows(SeriesNotFoundException.class, () -> handle.read("daily"));

        Throwable seen = seenInsideOnClose.get();
        assertTrue(seen instanceof SeriesNotFoundException, "leitura concorrente viu " + seen);
        assertEquals(SeriesNotFoundException.Reason.MISSING_ON_OWNER, ((SeriesNotFoundException) seen).reason());
    }

    @Test
    void closeDepoisDaDescobertaDeAusenciaPreservaACausa() {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        rpc.respondNext((cmd, body) -> response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value()));
        rpc.respondDefault((cmd, body) -> new SeriesStatusResponse(SeriesStatus.NOT_FOUND, OWNER_A.value(), null));
        assertThrows(SeriesNotFoundException.class, () -> handle.read("daily"));

        handle.close();

        SeriesNotFoundException again = assertThrows(SeriesNotFoundException.class, () -> handle.read("daily"));
        assertEquals(SeriesNotFoundException.Reason.MISSING_ON_OWNER, again.reason());
        assertEquals(List.of(SERIES_KEY), onCloseCalls, "sai do mapa uma única vez");
    }

    @Test
    void descobertaDeAusenciaDepoisDoCloseNaoTrocaOEstadoFechado() throws InterruptedException {
        RemoteSeriesHandle handle = readOnlyOpenedHandle();
        CountDownLatch readInFlight = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        rpc.respondNext((cmd, body) -> {
            readInFlight.countDown();
            awaitLatch(release);
            return response(cmd, SeriesStatus.NOT_OPEN, OWNER_A.value());
        });
        rpc.respondDefault((cmd, body) -> new SeriesStatusResponse(SeriesStatus.NOT_FOUND, OWNER_A.value(), null));
        AtomicReference<Throwable> inFlightOutcome = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                handle.read("daily");
            } catch (RuntimeException e) {
                inFlightOutcome.set(e);
            }
        }, "test-read-in-flight");
        reader.start();
        awaitLatch(readInFlight);

        handle.close();
        release.countDown();
        reader.join(AWAIT_TIMEOUT.toMillis());

        assertTrue(inFlightOutcome.get() instanceof SeriesNotFoundException,
                "leitura em voo viu " + inFlightOutcome.get());
        NgrrdClusterException closed = assertThrows(NgrrdClusterException.class, () -> handle.read("daily"));
        assertEquals(ErrorCode.CLOSED, closed.code(), "fechado pelo chamador antes da descoberta continua CLOSED");
        assertEquals(List.of(SERIES_KEY), onCloseCalls, "sai do mapa uma única vez");
    }

    private RemoteSeriesHandle readOnlyOpenedHandle() {
        RemoteSeriesHandle handle = newHandle(Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));
        rpc.respondNext((cmd, body) -> openOk(OWNER_A.value()));
        handle.open();
        onCloseCalls.clear();
        return handle;
    }

    private List<String> commands() {
        return rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList();
    }

    /** Resposta {@code OK} de um {@code OPEN} por um storage atual, que confirma honrar createIfMissing=false. */
    private static SeriesStatusResponse openOk(String owner) {
        return new SeriesStatusResponse(SeriesStatus.OK, owner, null, Boolean.TRUE);
    }

    private static void joinQuietly(Thread thread) {
        try {
            thread.join(AWAIT_TIMEOUT.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /** {@link PlacementLookup} fake: sempre devolve o dono atual configurado, sem RPC ao líder. */
    private static final class FakePlacementLookup implements PlacementLookup {
        private volatile String owner;
        private final AtomicInteger resolveCalls = new AtomicInteger();
        private final AtomicInteger resolveExistingCalls = new AtomicInteger();
        private final AtomicInteger resolveExistingAtLeaderCalls = new AtomicInteger();
        private volatile RuntimeException resolveExistingFailure;
        /** Falha lançada por {@link #resolve} (o {@code PLACE} no líder), quando definida. */
        private volatile RuntimeException resolveFailure;

        FakePlacementLookup(String initialOwner) {
            this.owner = initialOwner;
        }

        @Override
        public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
            resolveCalls.incrementAndGet();
            if (resolveFailure != null) {
                throw resolveFailure;
            }
            return new SeriesPlacement(owner, null, dev.nishisan.utils.oss.cluster.catalog.PlacementState.ACTIVE, null, 0L, 0L, null, false, null, "fixture-generation", null);
        }

        @Override
        public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
            resolveExistingCalls.incrementAndGet();
            if (resolveExistingFailure != null) {
                throw resolveExistingFailure;
            }
            return new SeriesPlacement(owner, null, dev.nishisan.utils.oss.cluster.catalog.PlacementState.ACTIVE, null, 0L, 0L, null, false, null, "fixture-generation", null);
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
            resolveExistingAtLeaderCalls.incrementAndGet();
            if (resolveExistingFailure != null) {
                throw resolveExistingFailure;
            }
            return new SeriesPlacement(owner, null, dev.nishisan.utils.oss.cluster.catalog.PlacementState.ACTIVE, null, 0L, 0L, null, false, null, "fixture-generation", null);
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String seriesKey) {
            return Optional.of(new SeriesPlacement(owner, null, dev.nishisan.utils.oss.cluster.catalog.PlacementState.ACTIVE, null, 0L, 0L, null, false, null, "fixture-generation", null));
        }

        @Override
        public void invalidate(String seriesKey) {
            // não usado diretamente pelos cenários cobertos aqui
        }

        @Override
        public void noteOwner(String seriesKey, String ownerNodeId) {
            this.owner = ownerNodeId;
        }
    }

    /**
     * {@link WriteBuffer} fake: grava o que foi enfileirado e conta TODA chamada recebida, nunca envia
     * nada de fato.
     */
    private static final class NoOpWriteBuffer implements WriteBuffer {
        record Enqueued(String owner, SeriesWrite write) {
        }

        final List<Enqueued> enqueued = new CopyOnWriteArrayList<>();
        final AtomicInteger calls = new AtomicInteger();
        /** Se não nulo, {@link #enqueue} lança esta falha (ex.: {@code CLOSED} do dispatcher fechado). */
        volatile NgrrdClusterException enqueueFailure;
        /** {@code beginGeneration}/{@code endGeneration} recebidos, fora de {@link #calls}. */
        final List<GenerationEvent> generations = new CopyOnWriteArrayList<>();

        record GenerationEvent(String kind, String generation, Object holder) {
        }

        @Override
        public void beginGeneration(String key, String generation, String owner, WriterContext holder) {
            generations.add(new GenerationEvent("begin", generation, holder));
        }

        @Override
        public void endGeneration(String key, String generation, WriterContext holder) {
            generations.add(new GenerationEvent("end", generation, holder));
        }

        @Override
        public void enqueue(String ownerNodeId, SeriesWrite write, WriterContext context) {
            calls.incrementAndGet();
            NgrrdClusterException failure = enqueueFailure;
            if (failure != null) {
                throw failure;
            }
            enqueued.add(new Enqueued(ownerNodeId, write));
        }

        @Override
        public void flushNodeSync(String ownerNodeId) {
            calls.incrementAndGet();
        }

        @Override
        public void flushNodeSync(String ownerNodeId, Duration maxWait) {
            calls.incrementAndGet();
        }

        @Override
        public void flushSeriesSync(String seriesKey, String ownerNodeId) {
            calls.incrementAndGet();
        }

        @Override
        public void flushSeriesSync(String seriesKey, String ownerNodeId, Duration maxWait) {
            calls.incrementAndGet();
        }
    }
}
