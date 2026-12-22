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

package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.codec.JacksonMessageCodec;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteResult;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.DeleteControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.DeleteRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCommandRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesInspectResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.COMMITTED;
import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.DELETED;
import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.FINISHED;
import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.PREPARED;
import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.QUARANTINED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code DELETE_RECOVER} que chega depois de o condutor remover o placement e antes de o {@code DELETE_FINISH}
 * ser entregue: a exclusão já concluída não tem o placement recriado nem as fases reconduzidas, com o mesmo líder
 * ou com um líder novo. Também cobre o journal do participante depois que a série é recriada: a entrada da
 * geração substituída não gera reenvio perpétuo de {@code DELETE_RECOVER}. O participante {@link #OWNER} é real
 * (journal, volume e {@link SeriesLifecycleService}); {@link #COPY} é um participante em memória com as mesmas
 * fases. O catálogo é um mapa compartilhado pelos handlers, no papel do catálogo replicado.
 */
class SeriesDeleteCompletedRecoveryTest {

    private static final String OWNER = "owner";
    private static final String COPY = "copy";
    private static final String KEY = "s";
    private static final long HOUR = 3_600_000L;
    private static final long NOW = Instant.parse("2026-11-26T10:05:00Z").toEpochMilli();

    @TempDir
    Path base;

    private final MutableClock clock = new MutableClock(Instant.ofEpochMilli(NOW));
    private final MemoryCatalog catalog = new MemoryCatalog();
    private final CopyParticipant copy = new CopyParticipant();
    private final PhaseRpc rpc = new PhaseRpc();
    private final List<SeriesDeleteHandler> handlers = new ArrayList<>();
    /** Métricas de cada líder: o {@link SeriesLifecycleService} do nó dele. */
    private final Map<SeriesDeleteHandler, SeriesLifecycleService> lifecycles = new IdentityHashMap<>();
    private final List<SeriesLifecycleJournal> journals = new ArrayList<>();
    private BlobVolumeRegistry volumes;
    private BlobVolume volume;
    private SeriesHandleRegistry registry;
    private SeriesLifecycleJournal ownerJournal;
    private SeriesLifecycleService owner;
    private SeriesPlacement original;

    @BeforeEach
    void setUp() throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        volumes = NgrrdBlob.registry().basePath(base.resolve("blob")).volume("ngrrd").build();
        volume = volumes.require("ngrrd");
        registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 1000, clock);
        ownerJournal = journal("owner-lifecycle");
        owner = new SeriesLifecycleService(ownerJournal, volume, catalog, registry, OWNER, "series", clock, HOUR);
        registry.lifecycle(owner);
        catalog.nodes.put(OWNER, status(OWNER));
        catalog.nodes.put(COPY, status(COPY));
        original = SeriesPlacement.active(OWNER, NOW - HOUR);
        catalog.placements.put(KEY, original);
        var handle = registry.open(KEY, yaml, Ngrrd.OpenOptions.defaults());
        handle.write("in_octets", new Sample(NOW - Duration.ofDays(40).toMillis(), 42));
        handle.checkpoint();
        registry.close(KEY);
    }

    @AfterEach
    void tearDown() throws Exception {
        for (var handler : handlers) handler.close();
        registry.close();
        volumes.close();
        for (var journal : journals) journal.close();
    }

    private SeriesLifecycleJournal journal(String directory) throws Exception {
        var journal = new SeriesLifecycleJournal(base.resolve(directory));
        journals.add(journal);
        return journal;
    }

    private static StorageNodeStatus status(String nodeId) {
        return new StorageNodeStatus(nodeId, NodeState.ACTIVE, 0, 0, 0, NOW, DistributionMode.COUNT, 1, 0,
                StorageCapabilities.ALL);
    }

    /** Handler de um líder com o próprio {@link SeriesLifecycleService} (métricas do nó dele). */
    private SeriesDeleteHandler leader(String nodeDirectory, AtomicBoolean isLeader) throws Exception {
        return leader(nodeDirectory, isLeader, catalog);
    }

    /** Líder com a própria visão do catálogo ({@code view}), por exemplo a de um líder deposto. */
    private SeriesDeleteHandler leader(String nodeDirectory, AtomicBoolean isLeader, CatalogView view) throws Exception {
        var lifecycle = new SeriesLifecycleService(journal(nodeDirectory), null, view, null, nodeDirectory,
                "series", clock, HOUR);
        var handler = new SeriesDeleteHandler(fakeTransport(), view, rpc, lifecycle, isLeader::get, () -> true,
                clock, () -> Set.of(OWNER, COPY), Duration.ofSeconds(2));
        handlers.add(handler);
        lifecycles.put(handler, lifecycle);
        return handler;
    }

    /**
     * Handler do nó {@link #OWNER} como participante (não líder): o laço do journal dele manda
     * {@code DELETE_RECOVER} a {@code leaderHandler}, com o próprio nó como origem.
     */
    private SeriesDeleteHandler participant(SeriesDeleteHandler leaderHandler) {
        var handler = new SeriesDeleteHandler(fakeTransport(), catalog, new ParticipantRpc(OWNER, leaderHandler),
                owner, () -> false, () -> true, clock, () -> Set.of(OWNER, COPY), Duration.ofSeconds(2));
        handlers.add(handler);
        return handler;
    }

    /** Roda um ciclo de recuperação por segundo durante {@code seconds} segundos. */
    private void cyclesEverySecond(SeriesDeleteHandler handler, int seconds) {
        for (int second = 0; second < seconds; second++) {
            handler.recover();
            clock.advance(Duration.ofSeconds(1));
        }
    }

    private long completed(SeriesDeleteHandler handler) {
        return metric(handler, "seriesDelete.completed");
    }

    private long metric(SeriesDeleteHandler handler, String name) {
        Long value = lifecycles.get(handler).deleteMetrics().get(name);
        assertNotNull(value, "métrica ausente: " + name);
        return value;
    }

    private DeleteRequest request() {
        return new DeleteRequest(KEY, new DeletePrecondition(NOW - Duration.ofDays(30).toMillis()), "op-1",
                original.generationId());
    }

    private static DeleteResult recover(SeriesDeleteHandler handler, String participant, SeriesPlacement placement) {
        return (DeleteResult) handler.handle(Commands.DELETE_RECOVER, new DeleteControlRequest(KEY, placement),
                NodeId.of(participant));
    }

    @Test
    void recuperacaoNaJanelaEntreRemocaoEFinishNaoRecriaOPlacement() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        CountDownLatch finishReached = new CountDownLatch(1);
        CountDownLatch releaseFinish = new CountDownLatch(1);
        rpc.beforeCall = (node, command) -> {
            if (Commands.DELETE_FINISH.equals(command) && OWNER.equals(node) && finishReached.getCount() > 0) {
                finishReached.countDown();
                await(releaseFinish);
            }
        };
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<DeleteResult> client = pool.submit(() -> handler.delete(request()));
            assertTrue(finishReached.await(10, TimeUnit.SECONDS));
            // Janela: placement removido, FINISH ainda não entregue ao dono, journal dele em DELETED.
            assertTrue(catalog.placements.isEmpty());
            assertEquals(DELETED, ownerJournal.get(KEY).phase());
            SeriesPlacement journaled = ownerJournal.get(KEY).placement();
            int putsBefore = catalog.puts.size();
            AtomicReference<DeleteResult> recovered = new AtomicReference<>();
            Thread recovery = Thread.ofPlatform().start(() -> recovered.set(recover(handler, OWNER, journaled)));
            // O DELETE_RECOVER espera o driveLock da série, que o condutor segura até o fim dos FINISH.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (recovery.getState() != Thread.State.WAITING && System.nanoTime() < deadline) Thread.onSpinWait();
            assertEquals(Thread.State.WAITING, recovery.getState());
            releaseFinish.countDown();

            assertEquals(DeleteStatus.DELETED, client.get(10, TimeUnit.SECONDS).status());
            recovery.join(10_000);
            assertEquals(DeleteStatus.DELETED, recovered.get().status());
            assertEquals(putsBefore, catalog.puts.size(), "nenhum putPlacement depois da remoção");
        } finally {
            releaseFinish.countDown();
            pool.shutdownNow();
        }
        assertTrue(catalog.placements.isEmpty());
        assertEquals(1, catalog.removals.get());
        assertEquals(1, completed(handler));
        assertEquals(1, metric(handler, "seriesDelete.recoveryAttempts"));
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
        assertEquals(FINISHED, copy.phase);
        assertEquals(1, rpc.count(Commands.DELETE_APPLY, OWNER), "fases não reconduzidas");
        assertEquals(1, rpc.count(Commands.DELETE_COMMIT, OWNER), "fases não reconduzidas");
    }

    @Test
    void liderNovoNaJanelaNaoRecriaOPlacement() throws Exception {
        AtomicBoolean oldIsLeader = new AtomicBoolean(true);
        var oldLeader = leader("old-leader", oldIsLeader);
        // O líder antigo perde a liderança logo depois de remover o placement: nenhum FINISH sai dele.
        catalog.afterRemove = () -> oldIsLeader.set(false);

        assertEquals(DeleteStatus.DELETED, oldLeader.delete(request()).status());
        assertTrue(catalog.placements.isEmpty());
        assertEquals(DELETED, ownerJournal.get(KEY).phase());
        assertEquals(DELETED, copy.phase);
        assertEquals(0, rpc.count(Commands.DELETE_FINISH, OWNER) + rpc.count(Commands.DELETE_FINISH, COPY));
        int putsBefore = catalog.puts.size();
        rpc.calls.clear();

        // Líder novo, sem memória do anterior: só o catálogo replicado e os journals dos participantes.
        var newLeader = leader("new-leader", new AtomicBoolean(true));
        assertEquals(DeleteStatus.DELETED, recover(newLeader, OWNER, ownerJournal.get(KEY).placement()).status());
        assertEquals(DeleteStatus.DELETED, recover(newLeader, COPY, copy.placement).status());

        assertEquals(putsBefore, catalog.puts.size(), "o líder novo não recria o placement");
        assertTrue(catalog.placements.isEmpty());
        assertEquals(1, catalog.removals.get());
        assertEquals(1, completed(oldLeader));
        assertEquals(0, completed(newLeader), "completed conta uma vez por operação");
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
        assertEquals(FINISHED, copy.phase);
        for (String command : List.of(Commands.DELETE_PREPARE, Commands.DELETE_COMMIT, Commands.DELETE_APPLY)) {
            assertEquals(0, rpc.count(command, OWNER) + rpc.count(command, COPY), command + " não é reconduzido");
        }
    }

    @Test
    void catalogoQuePerdeuAReservaDeParticipanteNaoAplicadoAindaEConduzido() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        rpc.beforeCall = (node, command) -> {
            if (Commands.DELETE_APPLY.equals(command) && OWNER.equals(node))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "apply perdido");
        };
        assertEquals(DeleteStatus.ERROR, handler.delete(request()).status());
        assertEquals(COMMITTED, ownerJournal.get(KEY).phase());
        assertEquals(DELETED, copy.phase);
        // Catálogo restaurado sem a série (perda, não remoção pelo fluxo): o dono ainda não aplicou.
        catalog.placements.clear();
        rpc.beforeCall = (node, command) -> { };
        int putsBefore = catalog.puts.size();

        // A cópia já aplicou: recebe só o FINISH, sem regravar o placement.
        assertEquals(DeleteStatus.DELETED, recover(handler, COPY, copy.placement).status());
        assertEquals(putsBefore, catalog.puts.size());
        assertEquals(FINISHED, copy.phase);

        // O dono ainda está COMMITTED: a ausência não veio do fluxo e a exclusão é conduzida até o fim.
        assertEquals(DeleteStatus.DELETED, recover(handler, OWNER, ownerJournal.get(KEY).placement()).status());
        assertEquals(putsBefore + 1, catalog.puts.size());
        assertTrue(catalog.placements.isEmpty());
        assertFalse(volume.storage().exists("series/" + KEY + ".ngrr"));
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
        assertEquals(1, completed(handler));
    }

    @Test
    void pedidoDeQuemNaoEParticipanteNaoTemEfeito() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        assertEquals(DeleteStatus.DELETED, handler.delete(request()).status());
        SeriesPlacement journaled = ownerJournal.get(KEY).placement();
        int putsBefore = catalog.puts.size();
        rpc.calls.clear();

        assertEquals(DeleteStatus.NOT_FOUND, recover(handler, "stranger", journaled).status());

        assertEquals(putsBefore, catalog.puts.size());
        assertTrue(rpc.calls.isEmpty());
    }

    @Test
    void participanteComEntradaFinishedDeGeracaoSubstituidaNaoReenvia() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        assertEquals(DeleteStatus.DELETED, handler.delete(request()).status());
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
        // Série recriada com outro dono: o journal do dono antigo fica com a entrada FINISHED da geração antiga.
        SeriesPlacement recreated = SeriesPlacement.active(COPY, NOW);
        catalog.placements.put(KEY, recreated);
        int putsBefore = catalog.puts.size();
        rpc.calls.clear();

        cyclesEverySecond(participant(handler), 200);

        assertEquals(0, rpc.count(Commands.DELETE_RECOVER, "leader"), "nenhum reenvio para geração substituída");
        assertEquals(0, metric(handler, "seriesDelete.recoveryAttempts"));
        assertEquals(1, completed(handler));
        assertEquals(putsBefore, catalog.puts.size());
        assertEquals(recreated, catalog.placements.get(KEY));
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
    }

    @Test
    void participanteEmDeletedComGeracaoNovaRecebeFinishUmaVez() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        // O FINISH ao dono se perde: ele fica em DELETED depois da remoção do placement.
        rpc.beforeCall = (node, command) -> {
            if (Commands.DELETE_FINISH.equals(command) && OWNER.equals(node))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "finish perdido");
        };
        assertEquals(DeleteStatus.DELETED, handler.delete(request()).status());
        assertEquals(DELETED, ownerJournal.get(KEY).phase());
        rpc.beforeCall = (node, command) -> { };
        // Geração nova criada antes do reenvio (o gate de criação não conta DELETED como exclusão em curso).
        SeriesPlacement recreated = SeriesPlacement.active(COPY, NOW);
        catalog.placements.put(KEY, recreated);
        int putsBefore = catalog.puts.size();
        rpc.calls.clear();

        cyclesEverySecond(participant(handler), 200);

        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
        assertEquals(1, rpc.count(Commands.DELETE_RECOVER, "leader"), "um reenvio e nenhum depois do FINISH");
        assertEquals(1, rpc.count(Commands.DELETE_FINISH, OWNER));
        assertEquals(1, metric(handler, "seriesDelete.recoveryAttempts"));
        assertEquals(1, completed(handler), "completed conta uma vez por operação");
        assertEquals(putsBefore, catalog.puts.size(), "nenhum placement gravado pela recuperação");
        assertEquals(recreated, catalog.placements.get(KEY));
        for (String command : List.of(Commands.DELETE_PREPARE, Commands.DELETE_COMMIT, Commands.DELETE_APPLY)) {
            assertEquals(0, rpc.count(command, OWNER) + rpc.count(command, COPY), command + " não é reconduzido");
        }
    }

    @Test
    void recuperacaoDeGeracaoSubstituidaPedidaPorQuemNaoEParticipanteNaoMandaFinish() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        rpc.beforeCall = (node, command) -> {
            if (Commands.DELETE_FINISH.equals(command) && OWNER.equals(node))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "finish perdido");
        };
        assertEquals(DeleteStatus.DELETED, handler.delete(request()).status());
        rpc.beforeCall = (node, command) -> { };
        catalog.placements.put(KEY, SeriesPlacement.active(COPY, NOW));
        SeriesPlacement journaled = ownerJournal.get(KEY).placement();
        rpc.calls.clear();

        assertEquals(DeleteStatus.NOT_FOUND, recover(handler, "stranger", journaled).status());
        assertTrue(rpc.calls.isEmpty());
        assertEquals(DeleteStatus.NOT_FOUND, recover(handler, OWNER, journaled).status());
        assertEquals(List.of(OWNER + " " + Commands.DELETE_FINISH), rpc.calls);
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
        assertEquals(2, metric(handler, "seriesDelete.recoveryAttempts"), "uma tentativa por pedido");
        assertEquals(1, completed(handler));
    }

    @Test
    void finishDeGeracaoSubstituidaSaiComODriveLockLivre() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        rpc.beforeCall = (node, command) -> {
            if (Commands.DELETE_FINISH.equals(command) && OWNER.equals(node))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "finish perdido");
        };
        assertEquals(DeleteStatus.DELETED, handler.delete(request()).status());
        SeriesPlacement journaled = ownerJournal.get(KEY).placement();
        SeriesPlacement recreated = SeriesPlacement.active(COPY, NOW);
        catalog.placements.put(KEY, recreated);
        int putsBefore = catalog.puts.size();
        CountDownLatch finishReached = new CountDownLatch(1);
        CountDownLatch releaseFinish = new CountDownLatch(1);
        rpc.beforeCall = (node, command) -> {
            if (Commands.DELETE_FINISH.equals(command) && OWNER.equals(node)) {
                finishReached.countDown();
                await(releaseFinish);
            }
        };
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<DeleteResult> recovery = pool.submit(() -> recover(handler, OWNER, journaled));
            assertTrue(finishReached.await(10, TimeUnit.SECONDS));
            // O FINISH remoto está em andamento: o stripe da série (mesma chave) não pode estar preso a ele.
            Future<DeleteResult> other = pool.submit(() -> handler.delete(request()));
            assertEquals(DeleteStatus.NOT_FOUND, other.get(5, TimeUnit.SECONDS).status());
            assertFalse(recovery.isDone());
            releaseFinish.countDown();
            assertEquals(DeleteStatus.NOT_FOUND, recovery.get(10, TimeUnit.SECONDS).status());
        } finally {
            releaseFinish.countDown();
            pool.shutdownNow();
        }
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
        assertEquals(putsBefore, catalog.puts.size());
        assertEquals(recreated, catalog.placements.get(KEY));
        assertEquals(1, completed(handler));
    }

    @Test
    void participanteComEntradaCommittedDeGeracaoSubstituidaNaoReenvia() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        rpc.beforeCall = (node, command) -> {
            if (Commands.DELETE_APPLY.equals(command) && OWNER.equals(node))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "apply perdido");
        };
        assertEquals(DeleteStatus.ERROR, handler.delete(request()).status());
        assertEquals(COMMITTED, ownerJournal.get(KEY).phase());
        rpc.beforeCall = (node, command) -> { };
        // Outra geração ocupa o catálogo: a COMMITTED do journal não tem mais fase a conduzir pelo líder.
        SeriesPlacement recreated = SeriesPlacement.active(COPY, NOW);
        catalog.placements.put(KEY, recreated);
        int putsBefore = catalog.puts.size();
        rpc.calls.clear();

        cyclesEverySecond(participant(handler), 200);

        assertEquals(0, rpc.count(Commands.DELETE_RECOVER, "leader"), "nenhum reenvio para geração substituída");
        assertEquals(0, metric(handler, "seriesDelete.recoveryAttempts"));
        assertEquals(putsBefore, catalog.puts.size());
        assertEquals(recreated, catalog.placements.get(KEY));
        assertEquals(COMMITTED, ownerJournal.get(KEY).phase());
    }

    @Test
    void sondaDaRecuperacaoUsaOPrazoDeInspecao() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        rpc.beforeCall = (node, command) -> {
            if (Commands.DELETE_FINISH.equals(command) && OWNER.equals(node))
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "finish perdido");
        };
        assertEquals(DeleteStatus.DELETED, handler.delete(request()).status());
        rpc.beforeCall = (node, command) -> { };

        assertEquals(DeleteStatus.DELETED, recover(handler, OWNER, ownerJournal.get(KEY).placement()).status());

        assertEquals(List.of(Duration.ofSeconds(2)), rpc.inspectTimeouts, "placementInspectTimeout do handler");
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
    }

    // --- 8.16: exclusão confirmada com participante sem a geração em exclusão ---------------------------------

    /** Série nunca aberta no dono: sem entrada no journal e sem objeto. */
    private static final String GHOST = "ghost";
    private static final String GHOST_OPERATION = "op-ghost";

    /**
     * O estado real do incidente: placement {@code ACTIVE} de G com a reserva de exclusão já confirmada no catálogo,
     * {@code participants} na ordem dada; o líder repete o {@code DELETE_COMMIT} e o dono responde
     * {@code local deletion preparation missing}.
     */
    private SeriesPlacement committedReservation(String key, String operationId, List<String> participants) {
        SeriesPlacement reservation = SeriesPlacement.active(OWNER, NOW - HOUR).withDeletion(
                new SeriesDeletion(operationId, NOW - Duration.ofDays(30).toMillis(), participants, true), NOW);
        catalog.placements.put(key, reservation);
        return reservation;
    }

    private DeleteRequest request(String key, String operationId) {
        return new DeleteRequest(key, new DeletePrecondition(NOW - Duration.ofDays(30).toMillis()), operationId);
    }

    private LocalReconciler ownerReconciler() {
        return new LocalReconciler(volume, catalog, rpc, registry, OWNER, "series", Duration.ofMinutes(10),
                Duration.ofMinutes(1), () -> false, clock);
    }

    /**
     * Desfecho esperado de uma reserva confirmada cujo dono não tem a geração em exclusão: conclui na primeira
     * tentativa do laço do líder, o dono é pulado sem nenhuma escrita, a cópia recebe commit e apply.
     */
    private void assertConcludesSkippingOwner(SeriesDeleteHandler handler, LogCapture absent) {
        assertNull(catalog.placements.get(GHOST), "a exclusão conclui na primeira tentativa: placement removido");
        assertEquals(0, rpc.count(Commands.DELETE_APPLY, OWNER), "o dono pulado não recebe DELETE_APPLY");
        assertEquals(1, rpc.count(Commands.DELETE_APPLY, COPY));
        assertEquals(FINISHED, copy.phase);
        assertEquals(1, metric(handler, "seriesDelete.participantSkipped"));
        assertEquals(1, completed(handler));
        assertEquals(0, metric(handler, "seriesDelete.conflicted"));
        assertEquals(1, absent.messages().size(), absent.messages().toString());
        String warning = absent.messages().get(0);
        assertTrue(warning.contains("série=" + GHOST) && warning.contains("nó=" + OWNER)
                && warning.contains("operação=" + GHOST_OPERATION) && warning.contains("existe=false"), warning);
    }

    @Test
    void reservaConfirmadaSemPrepareNoDonoConcluiPulandoODono() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        SeriesPlacement reservation = committedReservation(GHOST, GHOST_OPERATION, List.of(COPY, OWNER));
        copy.phase = DELETED;
        copy.placement = reservation;
        try (LocalReconciler reconciler = ownerReconciler()) {
            assertEquals(1, reconciler.reconcileOnce().missing(), "MISSING_SERIES antes: ACTIVE no catálogo, sem objeto");
            assertEquals(SeriesStatus.MIGRATING, owner.beforeOpen(GHOST, null), "a chave presa recusa OPEN");

            try (var absent = LogCapture.of(Level.WARNING, "NGRRD_DELETE_PARTICIPANT_ABSENT")) {
                handler.recover();
                assertConcludesSkippingOwner(handler, absent);
                assertTrue(absent.messages().get(0).contains("geração=" + reservation.generationId()));
                assertTrue(absent.messages().get(0).contains("geraçãoLocal=null"));
            }
            assertNull(ownerJournal.get(GHOST), "o journal do dono pulado não ganha entrada");
            assertEquals(1, rpc.count(Commands.SERIES_INSPECT, OWNER), "só quem falhou é sondado");
            assertEquals(0, rpc.count(Commands.SERIES_INSPECT, COPY));

            assertEquals(0, reconciler.reconcileOnce().missing(), "MISSING_SERIES some no reconcile seguinte");
        }
        assertEquals(PlacementRequestHandler.CreationGateResult.OPEN, handler.creationGate(GHOST),
                "o gate de criação abre para um PLACE novo");
        SeriesPlacement recreated = SeriesPlacement.active(OWNER, NOW);
        catalog.placements.put(GHOST, recreated);
        // Mesmo caminho do OPEN no storage: a barreira local (beforeOpen) e depois a abertura no registro.
        assertNull(owner.beforeOpen(GHOST, recreated.generationId()), "a chave volta a aceitar OPEN");
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        var handle = registry.open(GHOST, yaml, Ngrrd.OpenOptions.defaults());
        handle.write("in_octets", new Sample(NOW, 7));
        handle.checkpoint();
        registry.close(GHOST);
        assertEquals(recreated.generationId(), ownerJournal.get(GHOST).generationId(), "OPEN da geração nova");
        assertTrue(volume.storage().exists("series/" + GHOST + ".ngrr"));
    }

    @Test
    void reservaConfirmadaComODonoPrimeiroNaOrdemAindaConduzACopia() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        SeriesPlacement reservation = committedReservation(GHOST, GHOST_OPERATION, List.of(OWNER, COPY));
        // A cópia chegou a preparar: precisa de commit e apply mesmo com o dono, primeiro da lista, pulado.
        copy.phase = PREPARED;
        copy.placement = reservation;

        try (var absent = LogCapture.of(Level.WARNING, "NGRRD_DELETE_PARTICIPANT_ABSENT")) {
            handler.recover();
            assertConcludesSkippingOwner(handler, absent);
        }
        assertEquals(1, rpc.count(Commands.DELETE_COMMIT, COPY));
        assertNull(ownerJournal.get(GHOST));
    }

    @Test
    void reservaConfirmadaComODonoEmOutraGeracaoSemObjetoConcluiPulandoODono() throws Exception {
        for (SeriesLifecycleJournal.Phase phase : List.of(FINISHED, COMMITTED)) {
            catalog.placements.remove(GHOST);
            copy.phase = null;
            rpc.calls.clear();
            var handler = leader("leader-" + phase, new AtomicBoolean(true));
            SeriesPlacement reservation = committedReservation(GHOST, GHOST_OPERATION, List.of(COPY, OWNER));
            copy.phase = DELETED;
            copy.placement = reservation;
            // Entrada de uma geração anterior G0, sem objeto. COMMITTED de G0 responde deleting=true na sonda, que é
            // estado de G0 e não impede o pulo de G.
            SeriesPlacement previous = SeriesPlacement.active(OWNER, NOW - 2 * HOUR).withDeletion(
                    new SeriesDeletion("op-g0", NOW - HOUR, List.of(COPY, OWNER), true), NOW - HOUR);
            ownerJournal.put(GHOST, new SeriesLifecycleJournal.Entry(previous.generationId(), NOW - HOUR, phase, previous));
            var g0 = ownerJournal.get(GHOST);

            try (var absent = LogCapture.of(Level.WARNING, "NGRRD_DELETE_PARTICIPANT_ABSENT")) {
                handler.recover();
                assertConcludesSkippingOwner(handler, absent);
                assertTrue(absent.messages().get(0).contains("geraçãoLocal=" + previous.generationId()),
                        absent.messages().get(0));
                assertTrue(absent.messages().get(0).contains("emExclusãoLocal=" + (phase == COMMITTED)),
                        absent.messages().get(0));
            }
            assertEquals(g0, ownerJournal.get(GHOST), phase + ": a entrada de G0 fica intocada");
        }
    }

    @Test
    void objetoDeOutraGeracaoParaEAlarma() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        // O dono tem o objeto e a entrada ACTIVE de G' (a geração do setUp); o catálogo mostra a reserva de G.
        owner.initialize(KEY, original);
        String live = original.generationId();
        SeriesPlacement reservation = committedReservation(KEY, "op-conflict", List.of(COPY, OWNER));
        copy.phase = DELETED;
        copy.placement = reservation;
        String object = "series/" + KEY + ".ngrr";

        try (var stuck = LogCapture.of(Level.SEVERE, "NGRRD_DELETE_STUCK")) {
            DeleteResult result = handler.delete(request(KEY, "op-conflict"));
            assertEquals(DeleteStatus.ERROR, result.status());
            assertEquals(ErrorCode.REMOTE_ERROR, result.errorCode());
            assertTrue(result.message().startsWith("NGRRD_DELETE_STUCK motivo=GENERATION_CONFLICT"), result.message());
            assertEquals(1, stuck.messages().size());
            String alarm = stuck.messages().get(0);
            assertTrue(alarm.contains("série=" + KEY) && alarm.contains("nó=" + OWNER)
                    && alarm.contains("geração=" + reservation.generationId()) && alarm.contains("geraçãoLocal=" + live)
                    && alarm.contains("quarentena=true") && alarm.contains("operação=op-conflict")
                    && alarm.contains("fase=" + Commands.DELETE_COMMIT)
                    && alarm.contains("doc/oss/ngrrd-cluster.md#exclusão-em-conflito"), alarm);
        }
        assertEquals(reservation, catalog.placements.get(KEY), "a reserva continua no catálogo");
        assertTrue(volume.storage().exists(object), "nada é apagado no conflito");
        assertEquals(QUARANTINED, ownerJournal.get(KEY).phase(), "efeito da sonda (inspect), documentado");
        assertEquals(1, metric(handler, "seriesDelete.attemptFailed.GENERATION_CONFLICT"));
        assertEquals(1, metric(handler, "seriesDelete.conflicted"));
        assertEquals(0, metric(handler, "seriesDelete.participantSkipped"));
        assertEquals(0, rpc.count(Commands.DELETE_APPLY, OWNER) + rpc.count(Commands.DELETE_APPLY, COPY),
                "o conflito para na hora, sem apply em ninguém");

        handler.recover();
        assertEquals(2, metric(handler, "seriesDelete.attemptFailed.GENERATION_CONFLICT"));
        assertEquals(1, metric(handler, "seriesDelete.conflicted"), "gauge de estado, não de taxa");
        assertTrue(volume.storage().exists(object));

        // O operador tira o objeto do volume (cópia de segurança fora dele): a próxima tentativa conclui.
        volume.storage().delete(object);
        clock.advance(SeriesDeleteHandler.RECOVERY_BACKOFF_MAX.plusSeconds(1));
        handler.recover();
        assertNull(catalog.placements.get(KEY));
        assertEquals(0, metric(handler, "seriesDelete.conflicted"));
        assertEquals(1, metric(handler, "seriesDelete.participantSkipped"));
        assertEquals(1, completed(handler));
        assertEquals(FINISHED, copy.phase);
    }

    @Test
    void procedimentoDeConflitoCompletoLiberaAChaveParaGeracaoNova() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        owner.initialize(KEY, original);
        SeriesPlacement reservation = committedReservation(KEY, "op-conflict", List.of(COPY, OWNER));
        copy.phase = DELETED;
        copy.placement = reservation;
        String object = "series/" + KEY + ".ngrr";
        assertEquals(DeleteStatus.ERROR, handler.delete(request(KEY, "op-conflict")).status());
        assertEquals(QUARANTINED, ownerJournal.get(KEY).phase(), "alarme com quarentena=true");

        // Passo 2: o operador tira o objeto do volume, e a exclusão conclui.
        byte[] backup = volume.storage().get(object).orElseThrow();
        volume.storage().delete(object);
        clock.advance(SeriesDeleteHandler.RECOVERY_BACKOFF_MAX.plusSeconds(1));
        handler.recover();
        assertNull(catalog.placements.get(KEY));

        // Sem o passo 3, a chave fica em quarentena no nó: OPEN de geração nova com ele como dono é recusado, e o
        // reconcile não enxerga a chave sem o objeto.
        SeriesPlacement fresh = SeriesPlacement.active(OWNER, NOW);
        catalog.placements.put(KEY, fresh);
        assertEquals(SeriesStatus.QUARANTINED, owner.beforeOpen(KEY, fresh.generationId()));
        catalog.placements.remove(KEY);
        assertTrue(owner.reconcile(new ReconcileRequest(ReconcileRequest.Action.PURGE, KEY), rpc).results().isEmpty());

        // Passo 3: devolve o objeto e descarta com --purge-orphans; a chave aceita a geração nova.
        volume.storage().put(object, backup);
        assertEquals("PURGED", owner.reconcile(new ReconcileRequest(ReconcileRequest.Action.PURGE, KEY), rpc)
                .results().get(KEY));
        catalog.placements.put(KEY, fresh);
        assertNull(owner.beforeOpen(KEY, fresh.generationId()), "a chave volta a aceitar OPEN");
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        var handle = registry.open(KEY, yaml, Ngrrd.OpenOptions.defaults());
        handle.write("in_octets", new Sample(NOW, 9));
        handle.checkpoint();
        registry.close(KEY);
        assertEquals(fresh.generationId(), ownerJournal.get(KEY).generationId());
    }

    @Test
    void gaugeDeConflitoSaiQuandoATentativaSeguinteFalhaAntesDoCommit() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        owner.initialize(KEY, original);
        SeriesPlacement reservation = committedReservation(KEY, "op-conflict", List.of(COPY, OWNER));
        copy.phase = DELETED;
        copy.placement = reservation;
        handler.recover();
        assertEquals(1, metric(handler, "seriesDelete.conflicted"));

        // A tentativa seguinte falha antes do commit (leitura forte do placement): o gauge não fica com o conflito.
        catalog.failNextStrong.set(new NgrrdClusterException(ErrorCode.TIMEOUT, "leitura forte sem resposta"));
        clock.advance(SeriesDeleteHandler.RECOVERY_BACKOFF_MAX.plusSeconds(1));
        handler.recover();
        assertEquals(0, metric(handler, "seriesDelete.conflicted"), "a última tentativa não terminou em conflito");
        assertEquals(1, metric(handler, "seriesDelete.attemptFailed.TIMEOUT"));

        clock.advance(SeriesDeleteHandler.RECOVERY_BACKOFF_MAX.plusSeconds(1));
        handler.recover();
        assertEquals(1, metric(handler, "seriesDelete.conflicted"), "o conflito volta na tentativa seguinte");
        assertEquals(2, metric(handler, "seriesDelete.attemptFailed.GENERATION_CONFLICT"));
    }

    @Test
    void objetoSemEntradaNoJournalEConflitoComGeracaoLocalNula() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        byte[] bytes = volume.storage().get("series/" + KEY + ".ngrr").orElseThrow();
        String object = "series/" + GHOST + ".ngrr";
        volume.storage().put(object, bytes);
        SeriesPlacement reservation = committedReservation(GHOST, GHOST_OPERATION, List.of(OWNER, COPY));

        try (var stuck = LogCapture.of(Level.SEVERE, "NGRRD_DELETE_STUCK")) {
            assertEquals(DeleteStatus.ERROR, handler.delete(request(GHOST, GHOST_OPERATION)).status());
            assertEquals(1, stuck.messages().size());
            assertTrue(stuck.messages().get(0).contains("geraçãoLocal=null quarentena=false"), stuck.messages().get(0));
        }
        assertEquals(reservation, catalog.placements.get(GHOST));
        assertTrue(volume.storage().exists(object), "bytes sem journal não provam a geração: nada é apagado");
        assertEquals(1, metric(handler, "seriesDelete.attemptFailed.GENERATION_CONFLICT"));
        assertEquals(1, metric(handler, "seriesDelete.conflicted"));
        assertEquals(0, rpc.count(Commands.DELETE_COMMIT, COPY), "parou no primeiro participante, sem seguir");
    }

    @Test
    void participanteInalcancavelNaoEPulado() throws Exception {
        AtomicBoolean isLeader = new AtomicBoolean(true);
        var handler = leader("leader", isLeader);
        SeriesPlacement reservation = committedReservation(GHOST, GHOST_OPERATION, List.of(OWNER, COPY));
        NgrrdClusterException timeout = new NgrrdClusterException(ErrorCode.TIMEOUT, "commit sem resposta");
        record Scenario(String name, BiConsumer<String, String> beforeCall, Supplier<SeriesInspectResponse> answer) { }
        List<Scenario> scenarios = List.of(
                new Scenario("sonda com timeout", (node, command) -> {
                    if (OWNER.equals(node)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, command + " sem resposta");
                }, null),
                new Scenario("sonda sem resposta", (node, command) -> {
                    if (OWNER.equals(node) && Commands.DELETE_COMMIT.equals(command)) throw timeout;
                }, () -> null),
                new Scenario("sonda com erro remoto", (node, command) -> {
                    if (!OWNER.equals(node)) return;
                    if (Commands.DELETE_COMMIT.equals(command)) throw timeout;
                    throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "inspect falhou");
                }, null),
                new Scenario("liderança perdida antes da sonda", (node, command) -> {
                    if (OWNER.equals(node) && Commands.DELETE_COMMIT.equals(command)) {
                        isLeader.set(false);
                        throw timeout;
                    }
                }, null));
        long failures = 0;
        for (Scenario scenario : scenarios) {
            isLeader.set(true);
            rpc.beforeCall = scenario.beforeCall();
            if (scenario.answer() == null) rpc.inspectAnswers.remove(OWNER);
            else rpc.inspectAnswers.put(OWNER, scenario.answer());

            DeleteResult result = handler.delete(request(GHOST, GHOST_OPERATION));

            assertEquals(DeleteStatus.ERROR, result.status(), scenario.name());
            assertEquals(ErrorCode.TIMEOUT, result.errorCode(), scenario.name() + ": a causa original da fase");
            assertEquals(++failures, metric(handler, "seriesDelete.attemptFailed.TIMEOUT"), scenario.name());
            assertEquals(0, metric(handler, "seriesDelete.participantSkipped"), scenario.name());
            assertEquals(0, metric(handler, "seriesDelete.attemptFailed.GENERATION_CONFLICT"), scenario.name());
            assertEquals(reservation, catalog.placements.get(GHOST), scenario.name() + ": placement mantido");
        }
        assertEquals(3, rpc.count(Commands.SERIES_INSPECT, OWNER), "sem liderança, nem sonda");
        assertEquals(0, rpc.count(Commands.DELETE_APPLY, OWNER) + rpc.count(Commands.DELETE_APPLY, COPY));
    }

    /** O dono não responde a nada, como um nó parado para sempre; a cópia segue no ar. */
    private void ownerNeverAnswers() {
        rpc.beforeCall = (node, command) -> {
            if (OWNER.equals(node)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, command + " sem resposta");
        };
    }

    @Test
    void exclusaoComODonoForaDoArFalhaEDesfazAReserva() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        ownerNeverAnswers();

        DeleteResult result = handler.delete(request());

        assertEquals(DeleteStatus.ERROR, result.status());
        assertEquals(ErrorCode.TIMEOUT, result.errorCode());
        SeriesPlacement placement = catalog.placements.get(KEY);
        assertNull(placement.deletion(), "a reserva sem commit é desfeita: a exclusão não fica pendente");
        assertEquals(PlacementState.ACTIVE, placement.state());
        assertTrue(placement.isOwnedBy(OWNER), "a série segue contando para o nó fora do ar");
        cyclesEverySecond(handler, 3);
        assertEquals(1, rpc.count(Commands.DELETE_PREPARE, OWNER), "nada a retomar: só um pedido novo tenta de novo");
        assertEquals(0, metric(handler, "seriesDelete.pending"));

        // Todo nó do catálogo participa: a série de um dono no ar também não é excluída.
        catalog.placements.put("other", SeriesPlacement.active(COPY, NOW - HOUR));
        assertEquals(DeleteStatus.ERROR, handler.delete(request("other", "op-other")).status());
        assertNull(catalog.placements.get("other").deletion());
    }

    @Test
    void exclusaoDeSerieMigrandoERecusadaSemChamarOsParticipantes() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        SeriesPlacement migrating = SeriesPlacement.migrating(original, COPY, "m-1", NOW);
        catalog.placements.put(KEY, migrating);

        assertEquals(DeleteStatus.REFUSED_MIGRATING, handler.delete(request()).status());

        assertEquals(migrating, catalog.placements.get(KEY));
        assertTrue(rpc.calls.isEmpty(), rpc.calls.toString());
    }

    @Test
    void donoQueVoltaVazioSoAceitaAExclusaoComCorteDepoisDaHoraSeguinte() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        // O dono voltou com o mesmo id e o volume vazio: ACTIVE no catálogo, sem objeto e sem entrada no journal.
        SeriesPlacement placement = SeriesPlacement.active(OWNER, NOW - HOUR);
        catalog.placements.put(GHOST, placement);

        DeleteResult refused = handler.delete(new DeleteRequest(GHOST, new DeletePrecondition(NOW), "op-now"));

        assertEquals(DeleteStatus.REFUSED_RECENT_WRITE, refused.status(),
                "sem histórico, a marca de recebimento vale o fim da hora corrente; NOW é o corte padrão da CLI");
        assertNull(catalog.placements.get(GHOST).deletion());

        DeleteResult deleted = handler.delete(new DeleteRequest(GHOST, new DeletePrecondition(NOW + 2 * HOUR), "op-later"));

        assertEquals(DeleteStatus.DELETED, deleted.status());
        assertNull(catalog.placements.get(GHOST), "a série deixa de contar para o nó");
        assertEquals(FINISHED, ownerJournal.get(GHOST).phase());
    }

    @Test
    void participanteQueVoltaComOObjetoDepoisDoPuloTemAExclusaoConcluida() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        // Fase 1: a cópia responde de um volume trocado (vazio, journal recriado): é pulada e a exclusão conclui.
        rpc.beforeCall = (node, command) -> {
            if (COPY.equals(node) && Commands.DELETE_COMMIT.equals(command))
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "local deletion preparation missing");
        };
        rpc.inspectAnswers.put(COPY, () -> new SeriesInspectResponse(false, false, null, false));
        assertEquals(DeleteStatus.DELETED, handler.delete(request()).status());
        assertNull(catalog.placements.get(KEY));
        assertEquals(1, metric(handler, "seriesDelete.participantSkipped"));
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
        SeriesPlacement journaled = ownerJournal.get(KEY).placement();
        assertTrue(journaled.deletion().committed());

        // Fase 2: o volume real volta, com COMMITTED de G e o objeto; o journal dela pede DELETE_RECOVER.
        rpc.beforeCall = (node, command) -> { };
        copy.phase = COMMITTED;
        copy.placement = journaled;
        rpc.inspectAnswers.put(COPY, () -> new SeriesInspectResponse(true, false, journaled.generationId(), true));

        assertEquals(DeleteStatus.DELETED, recover(handler, COPY, journaled).status());

        assertEquals(FINISHED, copy.phase, "a cópia aplica e fecha a exclusão de verdade");
        assertNull(catalog.placements.get(KEY), "o placement regravado sai de novo");
        assertEquals(FINISHED, ownerJournal.get(KEY).phase());
    }

    @Test
    void donoQueVoltaComAGeracaoAtivaEOObjetoFicaEmQuarentena() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        // O dono nunca preparou (ACTIVE de G com o objeto), mas respondeu de um volume trocado: foi pulado.
        owner.initialize(KEY, original);
        SeriesPlacement reservation = original.withDeletion(new SeriesDeletion("op-swapped",
                NOW - Duration.ofDays(30).toMillis(), List.of(COPY, OWNER), true), NOW);
        catalog.placements.put(KEY, reservation);
        copy.phase = DELETED;
        copy.placement = reservation;
        rpc.beforeCall = (node, command) -> {
            if (OWNER.equals(node) && Commands.DELETE_COMMIT.equals(command))
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "local deletion preparation missing");
        };
        rpc.inspectAnswers.put(OWNER, () -> new SeriesInspectResponse(false, false, null, false));
        assertEquals(DeleteStatus.DELETED, handler.delete(request(KEY, "op-swapped")).status());
        assertNull(catalog.placements.get(KEY));

        // O volume real volta: ACTIVE de G e o objeto, sem placement. Os bytes viram quarentena, nunca série servida.
        rpc.beforeCall = (node, command) -> { };
        rpc.inspectAnswers.remove(OWNER);
        assertTrue(owner.inspect(KEY).quarantined());
        assertEquals(QUARANTINED, ownerJournal.get(KEY).phase());
        assertEquals(original.generationId(), ownerJournal.get(KEY).generationId());
        assertTrue(volume.storage().exists("series/" + KEY + ".ngrr"), "bytes preservados");
        assertEquals(PlacementRequestHandler.CreationGateResult.blocked(SeriesStatus.QUARANTINED),
                handler.creationGate(KEY));
    }

    @Test
    void remocaoPerdidaDepoisDoPuloConvergeDeNovo() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        SeriesPlacement reservation = committedReservation(GHOST, GHOST_OPERATION, List.of(COPY, OWNER));
        copy.phase = DELETED;
        copy.placement = reservation;
        handler.recover();
        assertNull(catalog.placements.get(GHOST));
        assertEquals(FINISHED, copy.phase);

        // A remoção se perde (cauda descartada do catálogo assíncrono) e a reserva volta.
        catalog.placements.put(GHOST, reservation);
        clock.advance(Duration.ofSeconds(1));
        handler.recover();

        assertNull(catalog.placements.get(GHOST), "sonda, pula e remove de novo");
        assertEquals(2, metric(handler, "seriesDelete.participantSkipped"));
        assertEquals(FINISHED, copy.phase, "a cópia não reaplica: idempotente");
        assertEquals(0, rpc.count(Commands.DELETE_APPLY, OWNER));
        assertNull(ownerJournal.get(GHOST));
    }

    @Test
    void falhaComAMesmaGeracaoNoParticipanteNuncaEPulada() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        rpc.beforeCall = (node, command) -> {
            if (OWNER.equals(node) && Commands.DELETE_APPLY.equals(command))
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "falha de I/O no volume");
        };

        DeleteResult result = handler.delete(request());

        assertEquals(DeleteStatus.ERROR, result.status());
        assertEquals("falha de I/O no volume", result.message(), "a falha original, como antes");
        assertEquals(1, rpc.count(Commands.SERIES_INSPECT, OWNER), "sondado, mas a geração é a da reserva");
        assertEquals(COMMITTED, ownerJournal.get(KEY).phase());
        assertTrue(volume.storage().exists("series/" + KEY + ".ngrr"));
        assertTrue(catalog.placements.get(KEY).deletion().committed(), "reserva mantida");
        assertEquals(0, metric(handler, "seriesDelete.participantSkipped"));
        assertEquals(0, metric(handler, "seriesDelete.conflicted"));
        assertEquals(1, metric(handler, "seriesDelete.attemptFailed.PARTICIPANT"));
    }

    @Test
    void respostaSemFaseDeParticipanteAnteriorSegueARegraAntigaEPula() throws Exception {
        ObjectMapper mapper = JacksonMessageCodec.createDefaultMapper();
        // Resposta de um participante 8.15: o record dele não tem phase, e a entrada viva de G' não aparece.
        String legacyJson = mapper.writeValueAsString(new LegacyInspectResponse(false, false, "g-live", false));
        assertFalse(legacyJson.contains("phase"), legacyJson);
        SeriesInspectResponse legacy = mapper.readValue(legacyJson, SeriesInspectResponse.class);
        assertNull(legacy.phase(), "campo ausente vira nulo");
        assertEquals(new SeriesInspectResponse(false, false, "g-live", false), legacy);
        // E um líder 8.15 lê a resposta 8.16 ignorando o campo novo.
        String current = mapper.writeValueAsString(new SeriesInspectResponse(false, false, "g-live", false, "ACTIVE"));
        assertEquals(new LegacyInspectResponse(false, false, "g-live", false),
                mapper.readValue(current, LegacyInspectResponse.class));

        var handler = leader("leader", new AtomicBoolean(true));
        committedReservation(GHOST, GHOST_OPERATION, List.of(COPY, OWNER));
        copy.phase = DELETED;
        copy.placement = catalog.placements.get(GHOST);
        rpc.inspectAnswers.put(OWNER, () -> legacy);

        handler.recover();

        assertNull(catalog.placements.get(GHOST), "sem a fase, vale a regra de pulo da 8.16 sem o campo");
        assertEquals(1, metric(handler, "seriesDelete.participantSkipped"));
        assertEquals(0, metric(handler, "seriesDelete.attemptFailed.GENERATION_CONFLICT"));
    }

    @Test
    void faseDaEntradaDeOutraGeracaoDecideEntrePuloEConflito() throws Exception {
        Map<String, Boolean> conflictByPhase = new java.util.LinkedHashMap<>();
        conflictByPhase.put("ACTIVE", true);
        conflictByPhase.put("PREPARED", false);
        conflictByPhase.put("FASE_DE_VERSAO_FUTURA", true);
        conflictByPhase.put("FINISHED", false);
        conflictByPhase.put("DELETED", false);
        conflictByPhase.put("COMMITTED", false);
        conflictByPhase.put("QUARANTINED", false);
        for (var expected : conflictByPhase.entrySet()) {
            String phase = expected.getKey();
            catalog.placements.remove(GHOST);
            rpc.calls.clear();
            var handler = leader("leader-" + phase, new AtomicBoolean(true));
            SeriesPlacement reservation = committedReservation(GHOST, GHOST_OPERATION, List.of(COPY, OWNER));
            copy.phase = DELETED;
            copy.placement = reservation;
            // Sem bytes: só a fase da entrada de outra geração decide.
            rpc.inspectAnswers.put(OWNER, () -> new SeriesInspectResponse(false, false, "g-other", false, phase));

            try (var stuck = LogCapture.of(Level.SEVERE, "NGRRD_DELETE_STUCK")) {
                DeleteResult result = handler.delete(request(GHOST, GHOST_OPERATION));
                if (expected.getValue()) {
                    assertEquals(DeleteStatus.ERROR, result.status(), phase);
                    assertEquals(reservation, catalog.placements.get(GHOST), phase + ": nada removido");
                    assertEquals(1, metric(handler, "seriesDelete.attemptFailed.GENERATION_CONFLICT"), phase);
                    assertEquals(1, stuck.messages().size(), phase);
                    assertTrue(stuck.messages().get(0).contains("faseLocal=" + phase)
                            && stuck.messages().get(0).contains("quarentena=false"), stuck.messages().get(0));
                } else {
                    assertEquals(DeleteStatus.DELETED, result.status(), phase);
                    assertNull(catalog.placements.get(GHOST), phase);
                    assertEquals(1, metric(handler, "seriesDelete.participantSkipped"), phase);
                    assertTrue(stuck.messages().isEmpty(), phase);
                }
            }
        }
    }

    @Test
    void exclusaoPreparadaDeOutraGeracaoSemBytesNaoPrendeAReservaDeG() throws Exception {
        var handler = leader("leader", new AtomicBoolean(true));
        // O dono tem a exclusão de G' preparada (PREPARED, sem bytes) e o catálogo mostra a reserva confirmada de G.
        SeriesPlacement previous = SeriesPlacement.active(OWNER, NOW - 2 * HOUR).withDeletion(
                new SeriesDeletion("op-g-prime", NOW - HOUR, List.of(COPY, OWNER), false), NOW - HOUR);
        ownerJournal.put(GHOST, new SeriesLifecycleJournal.Entry(previous.generationId(), NOW - HOUR, PREPARED,
                previous));
        SeriesPlacement reservation = committedReservation(GHOST, GHOST_OPERATION, List.of(COPY, OWNER));
        copy.phase = DELETED;
        copy.placement = reservation;
        var ownerNode = participant(handler);
        // Enquanto a reserva de G está no catálogo, o journal do dono não cancela a preparação de G'.
        ownerNode.recover();
        assertEquals(PREPARED, ownerJournal.get(GHOST).phase());

        try (var absent = LogCapture.of(Level.WARNING, "NGRRD_DELETE_PARTICIPANT_ABSENT")) {
            handler.recover();
            assertEquals(1, absent.messages().size(), absent.messages().toString());
            assertTrue(absent.messages().get(0).contains("faseLocal=PREPARED"), absent.messages().get(0));
        }
        assertNull(catalog.placements.get(GHOST), "a exclusão de G conclui");
        assertEquals(0, metric(handler, "seriesDelete.attemptFailed.GENERATION_CONFLICT"));
        assertEquals(1, metric(handler, "seriesDelete.participantSkipped"));
        assertEquals(PREPARED, ownerJournal.get(GHOST).phase(), "o pulo não escreve no dono");

        // A de G' segue o próprio caminho: sem reserva no catálogo, o journal do dono cancela a preparação.
        ownerNode.recover();
        assertEquals(SeriesLifecycleJournal.Phase.ACTIVE, ownerJournal.get(GHOST).phase());
        assertEquals(previous.generationId(), ownerJournal.get(GHOST).generationId());
    }

    @Test
    void liderDepostoVendoGNaoRemoveOPlacementDaG2AindaSemBytes() throws Exception {
        // L2 já removeu G e criou G2 com o dono; o dono abriu G2 (entrada ACTIVE), ainda sem bytes.
        SeriesPlacement g2 = SeriesPlacement.active(OWNER, NOW);
        catalog.placements.put(GHOST, g2);
        assertNull(owner.beforeOpen(GHOST, g2.generationId()));
        assertEquals(g2.generationId(), ownerJournal.get(GHOST).generationId());
        // L1 (deposto) ainda vê a reserva confirmada de G; a gravação dele vai para o catálogo real.
        SeriesPlacement reservationG = SeriesPlacement.active(OWNER, NOW - HOUR).withDeletion(
                new SeriesDeletion(GHOST_OPERATION, NOW - Duration.ofDays(30).toMillis(), List.of(COPY, OWNER), true),
                NOW - HOUR);
        copy.phase = DELETED;
        copy.placement = reservationG;
        var deposed = leader("deposed-leader", new AtomicBoolean(true), new StaleCatalog(catalog, GHOST, reservationG));

        try (var stuck = LogCapture.of(Level.SEVERE, "NGRRD_DELETE_STUCK")) {
            deposed.recover();
            assertEquals(1, stuck.messages().size());
            assertTrue(stuck.messages().get(0).contains("faseLocal=ACTIVE")
                    && stuck.messages().get(0).contains("geraçãoLocal=" + g2.generationId()), stuck.messages().get(0));
        }
        assertEquals(g2, catalog.placements.get(GHOST), "o placement de G2 fica");
        assertEquals(0, catalog.removals.get());
        assertEquals(1, metric(deposed, "seriesDelete.attemptFailed.GENERATION_CONFLICT"));
        assertEquals(0, metric(deposed, "seriesDelete.participantSkipped"));
        assertEquals(SeriesLifecycleJournal.Phase.ACTIVE, ownerJournal.get(GHOST).phase(), "o dono não é tocado");
    }

    /** Forma da 8.15 da resposta de {@code SERIES_INSPECT}, sem {@code phase}. */
    record LegacyInspectResponse(boolean exists, boolean quarantined, String generationId, boolean deleting) { }

    /**
     * Visão de um líder deposto: a leitura da série {@code staleKey} devolve a reserva antiga; as gravações vão para o
     * catálogo real, como as de um líder antigo encaminhadas ao novo.
     */
    private static final class StaleCatalog implements CatalogView {
        private final MemoryCatalog real;
        private final String staleKey;
        private final SeriesPlacement stale;

        StaleCatalog(MemoryCatalog real, String staleKey, SeriesPlacement stale) {
            this.real = real;
            this.staleKey = staleKey;
            this.stale = stale;
        }

        @Override
        public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return staleKey.equals(seriesKey) ? Optional.of(stale) : real.placementStrong(seriesKey);
        }

        @Override
        public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) {
            return real.nodeStatusStrong(nodeId);
        }

        @Override
        public Collection<StorageNodeStatus> nodesLocal() {
            return real.nodesLocal();
        }

        @Override
        public Map<String, SeriesPlacement> placementsLocal() {
            Map<String, SeriesPlacement> view = new java.util.HashMap<>(real.placementsLocal());
            view.put(staleKey, stale);
            return Map.copyOf(view);
        }

        @Override
        public void putPlacement(String seriesKey, SeriesPlacement placement) {
            real.putPlacement(seriesKey, placement);
        }

        @Override
        public void removePlacement(String seriesKey) {
            real.removePlacement(seriesKey);
        }

        @Override
        public void putNodeStatus(StorageNodeStatus status) {
            real.putNodeStatus(status);
        }
    }

    /** Mensagens de um nível e prefixo emitidas pelo logger de {@link SeriesDeleteHandler}. */
    private static final class LogCapture extends Handler implements AutoCloseable {
        private static final Logger LOGGER = Logger.getLogger(SeriesDeleteHandler.class.getName());
        private final Level level;
        private final String prefix;
        private final List<String> messages = new CopyOnWriteArrayList<>();

        private LogCapture(Level level, String prefix) {
            this.level = level;
            this.prefix = prefix;
        }

        static LogCapture of(Level level, String prefix) {
            LogCapture capture = new LogCapture(level, prefix);
            LOGGER.addHandler(capture);
            return capture;
        }

        List<String> messages() {
            return messages;
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel() == level && record.getMessage() != null && record.getMessage().startsWith(prefix))
                messages.add(record.getMessage());
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            LOGGER.removeHandler(this);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("latch timed out");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Transport fakeTransport() {
        return (Transport) Proxy.newProxyInstance(Transport.class.getClassLoader(), new Class<?>[]{Transport.class},
                (proxy, method, args) -> {
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    /** Participante em memória: as mesmas transições de fase do {@link SeriesLifecycleService}, para uma série. */
    private static final class CopyParticipant {
        volatile SeriesLifecycleJournal.Phase phase;
        volatile SeriesPlacement placement;

        synchronized Object handle(String command, Object body) {
            if (Commands.SERIES_INSPECT.equals(command)) {
                boolean deleting = phase == SeriesLifecycleJournal.Phase.PREPARED || phase == COMMITTED;
                return new SeriesInspectResponse(false, false,
                        placement == null ? null : placement.generationId(), deleting);
            }
            var request = (DeleteControlRequest) body;
            switch (command) {
                case Commands.DELETE_PREPARE -> {
                    if (phase == null) { phase = SeriesLifecycleJournal.Phase.PREPARED; placement = request.placement(); }
                }
                case Commands.DELETE_COMMIT -> {
                    if (phase != DELETED && phase != FINISHED) { phase = COMMITTED; placement = request.placement(); }
                }
                case Commands.DELETE_APPLY -> {
                    if (phase != DELETED && phase != FINISHED) { phase = DELETED; placement = request.placement(); }
                }
                case Commands.DELETE_FINISH -> {
                    if (phase == DELETED && placement.deletion().operationId()
                            .equals(request.placement().deletion().operationId())) phase = FINISHED;
                }
                default -> throw new IllegalArgumentException(command);
            }
            return DeleteResult.of(DeleteStatus.DELETED, request.placement().ownerNodeId());
        }
    }

    /** {@link Clock} controlado pelo teste. */
    private static final class MutableClock extends Clock {
        private volatile Instant instant;

        MutableClock(Instant start) {
            this.instant = start;
        }

        void advance(Duration duration) {
            instant = instant.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException("não usado nos testes");
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }

    /**
     * RPC de um participante: {@code DELETE_RECOVER} ao líder vai a {@code leaderHandler} com {@code self} como
     * origem e fica registrado como {@code "leader DELETE_RECOVER"}; o resto passa pelo {@link PhaseRpc}.
     */
    private final class ParticipantRpc implements ClusterRpc {
        private final String self;
        private final SeriesDeleteHandler leaderHandler;

        ParticipantRpc(String self, SeriesDeleteHandler leaderHandler) {
            this.self = self;
            this.leaderHandler = leaderHandler;
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            if (!"leader".equals(target.value())) return rpc.call(target, command, body, responseType);
            rpc.calls.add("leader " + command);
            return responseType.cast(leaderHandler.handle(command, body, NodeId.of(self)));
        }

        @Override
        public NodeId localId() {
            return NodeId.of(self);
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.of(NodeId.of("leader"));
        }
    }

    /** Fases e sonda roteadas ao participante certo; registra cada chamada e aceita um gancho antes dela. */
    private final class PhaseRpc implements ClusterRpc {
        final List<String> calls = new CopyOnWriteArrayList<>();
        /** Prazo explícito de cada {@code SERIES_INSPECT}. */
        final List<Duration> inspectTimeouts = new CopyOnWriteArrayList<>();
        volatile BiConsumer<String, String> beforeCall = (node, command) -> { };
        /** Resposta forçada à sonda ({@code SERIES_INSPECT}) por nó, inclusive {@code null}. */
        final Map<String, Supplier<SeriesInspectResponse>> inspectAnswers = new ConcurrentHashMap<>();

        long count(String command, String node) {
            return calls.stream().filter((node + " " + command)::equals).count();
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            String node = target.value();
            calls.add(node + " " + command);
            beforeCall.accept(node, command);
            var answer = Commands.SERIES_INSPECT.equals(command) ? inspectAnswers.get(node) : null;
            if (answer != null) return responseType.cast(answer.get());
            if (COPY.equals(node)) return responseType.cast(copy.handle(command, body));
            if (!OWNER.equals(node)) throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "nó desconhecido: " + node);
            if (Commands.SERIES_INSPECT.equals(command))
                return responseType.cast(owner.inspect(((SeriesCommandRequest) body).seriesKey()));
            var request = (DeleteControlRequest) body;
            return responseType.cast(switch (command) {
                case Commands.DELETE_PREPARE -> owner.prepare(request);
                case Commands.DELETE_COMMIT -> owner.commit(request);
                case Commands.DELETE_APPLY -> owner.apply(request);
                case Commands.DELETE_ABORT -> owner.abort(request);
                case Commands.DELETE_FINISH -> owner.finish(request);
                default -> throw new IllegalArgumentException(command);
            });
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType, Duration timeout) {
            if (Commands.SERIES_INSPECT.equals(command)) inspectTimeouts.add(timeout);
            return call(target, command, body, responseType);
        }

        @Override
        public NodeId localId() {
            return NodeId.of("leader");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.of(localId());
        }
    }

    /** Catálogo em memória compartilhado pelos handlers, com o registro de cada gravação de placement. */
    private static final class MemoryCatalog implements CatalogView {
        final Map<String, SeriesPlacement> placements = new ConcurrentHashMap<>();
        final Map<String, StorageNodeStatus> nodes = new ConcurrentHashMap<>();
        final List<SeriesPlacement> puts = new CopyOnWriteArrayList<>();
        final AtomicInteger removals = new AtomicInteger();
        volatile Runnable afterRemove = () -> { };

        /** Falha a próxima leitura forte (uma vez). */
        final AtomicReference<RuntimeException> failNextStrong = new AtomicReference<>();

        @Override
        public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            RuntimeException failure = failNextStrong.getAndSet(null);
            if (failure != null) throw failure;
            return Optional.ofNullable(placements.get(seriesKey));
        }

        @Override
        public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) {
            return Optional.ofNullable(nodes.get(nodeId));
        }

        @Override
        public Collection<StorageNodeStatus> nodesLocal() {
            return List.copyOf(nodes.values());
        }

        @Override
        public Map<String, SeriesPlacement> placementsLocal() {
            return Map.copyOf(placements);
        }

        @Override
        public void putPlacement(String seriesKey, SeriesPlacement placement) {
            puts.add(placement);
            placements.put(seriesKey, placement);
        }

        @Override
        public void removePlacement(String seriesKey) {
            placements.remove(seriesKey);
            removals.incrementAndGet();
            afterRemove.run();
        }

        @Override
        public void putNodeStatus(StorageNodeStatus status) {
            nodes.put(status.nodeId(), status);
        }
    }
}
