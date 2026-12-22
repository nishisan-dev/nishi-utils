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

import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.ReleaseOptions;
import dev.nishisan.utils.oss.cluster.api.ReleaseResult;
import dev.nishisan.utils.oss.cluster.api.ReleaseStatus;
import dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.HeldNotice;
import dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.Window;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Level;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.B;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.GEN;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.ONLY_ON_FLUSH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Rota efêmera sob um {@link RemoteSeriesHandle} real (spec 8.17.0, §3.7 e §4.1): despejar e recriar a rota no dono do
 * último {@code OPEN} aceito é invisível para quem escreve, com o mesmo resultado da rota que não saiu do mapa.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class EphemeralRouteHandleTest {

    private static final NodeCapabilities.Support ADVERTISED = NodeCapabilities.Support.ADVERTISED;
    private static final NodeCapabilities.Support NOT_ADVERTISED = NodeCapabilities.Support.REFUSED;
    private static final NodeCapabilities.Support UNKNOWN = NodeCapabilities.Support.UNKNOWN;
    private static final String C = "storage-c";

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();
    /** Nós cuja capacidade {@code write.fencing} foi consultada (o caminho que pode ler o líder). */
    private final Queue<String> lookups = new ConcurrentLinkedQueue<>();

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    private void start(WriteFailureReporting reporting, boolean requireFencing,
            Function<String, NodeCapabilities.Support> capability) {
        fixture.start(reporting, 100, ONLY_ON_FLUSH);
        policy(requireFencing, capability);
    }

    /** Troca a política e esquece as conferências já memorizadas, que esconderiam uma consulta nova por 2 s. */
    private void policy(boolean requireFencing, Function<String, NodeCapabilities.Support> capability) {
        lookups.clear();
        fixture.dispatcher.fencingPolicy(requireFencing, node -> {
            lookups.add(node);
            return capability.apply(node);
        }, node -> -1L);
    }

    private RemoteSeriesHandle newHandle(String key, long epoch) {
        RemoteSeriesHandle handle = new RemoteSeriesHandle(key, "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults(), new FixedPlacementLookup(A, GEN), fixture.rpc, fixture.dispatcher,
                new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40)),
                Duration.ofSeconds(2), Duration.ofSeconds(2), Clock.systemUTC(), (closedKey, closed) -> { },
                CapabilityFixtures.advertisingAll(), () -> false);
        handle.initialWriterEpoch(epoch);
        handle.open();
        return handle;
    }

    private static void write(RemoteSeriesHandle handle, long ts) {
        handle.write("in", new Sample(ts, ts));
    }

    /** Escreve, entrega e despeja: a próxima operação do handle não acha rota. */
    private void writeAndEvict(RemoteSeriesHandle handle, long ts) {
        write(handle, ts);
        handle.flush();
        assertEquals(1, fixture.evict(), "rota ociosa despejada com o handle aberto");
    }

    /**
     * Como {@link #writeAndEvict}, com a escrita redirecionada: o dono novo pode concluir o lote, e com ele o flush,
     * antes de a thread do anterior terminar o aviso da troca, que segura a rota. Na volta, o handle já foi avisado.
     */
    private void writeRedirectedAndEvict(RemoteSeriesHandle handle, long ts) {
        write(handle, ts);
        handle.flush();
        Await.untilTrue("rota despejada depois do aviso da troca", AWAIT, () -> fixture.evict() == 1);
    }

    private long calls(String command) {
        return fixture.rpc.calls().stream().filter(call -> call.command().equals(command)).count();
    }

    // ------------------------------------------------------------------ escrita depois do despejo

    @ParameterizedTest
    @ValueSource(longs = {0L, 5L})
    void escritaQueRecriaARotaNoMesmoDonoNaoConsultaCapacidadeNemFazRpc(long epoch) {
        // A recusa tornaria o handle terminal se a consulta fosse feita.
        start(WriteFailureReporting.MARKS, false, node -> NOT_ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, epoch);
        writeAndEvict(handle, 1L);
        int callsBefore = fixture.nodes.calls();

        write(handle, 2L);

        assertEquals(List.of(), List.copyOf(lookups), "consultas de capacidade dentro do write");
        assertEquals(callsBefore, fixture.nodes.calls(), "RPCs dentro do write");
        handle.flush();
        assertEquals(Map.of(1L, epoch, 2L, epoch), fixture.nodes.acceptedEpochs(K));
        assertTrue(handle.isOpen());
    }

    @Test
    void donoDiferenteDoUltimoOpenConfereACapacidadeAntesDeEscrever() {
        start(WriteFailureReporting.MARKS, false, node -> node.equals(B) ? NOT_ADVERTISED : ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        writeAndEvict(handle, 1L);
        handle.ownerChanged(B);

        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE,
                assertThrows(NgrrdClusterException.class, () -> write(handle, 2L)).code());

        assertEquals(List.of(B), List.copyOf(lookups));
        assertEquals(0, fixture.nodes.batchesTo(B).size());
        assertFalse(handle.isOpen());
    }

    // ------------------------------------------------------------------ handle redirecionado

    /** Handle de época 5 aberto em A e levado para B por um redirecionamento, com a rota já despejada. */
    private RemoteSeriesHandle redirectedToB(boolean requireFencing, NodeCapabilities.Support onRedirect) {
        start(WriteFailureReporting.MARKS, requireFencing, node -> onRedirect);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        fixture.nodes.wrongOwner.put(A, B);
        writeRedirectedAndEvict(handle, 1L);
        assertEquals(B, handle.owner());
        assertEquals(List.of(B), List.copyOf(lookups), "o redirecionamento confere o dono novo uma vez");
        assertEquals(1, fixture.nodes.batchesTo(B).size());
        policy(requireFencing, node -> NOT_ADVERTISED);
        return handle;
    }

    @ParameterizedTest
    @CsvSource({"false,true", "false,false", "true,true", "true,false"})
    void depoisDoRedirecionamentoConferidoSoOEcoDoDonoNovoDecide(boolean requireFencing, boolean echo) {
        RemoteSeriesHandle handle = redirectedToB(requireFencing, ADVERTISED);
        if (!echo) {
            fixture.nodes.legacy.add(B);
        }
        int callsBefore = fixture.nodes.calls();

        write(handle, 2L);

        assertEquals(callsBefore, fixture.nodes.calls(), "RPCs dentro do write");
        fixture.dispatcher.flushNodeSync(B, AWAIT);
        assertEquals(2, fixture.nodes.batchesTo(B).size());
        assertEquals(List.of(), List.copyOf(lookups), "consultas de capacidade depois do despejo");
        if (requireFencing && !echo) {
            Await.untilTrue("handle fechado pela falta do eco de B", AWAIT, () -> !handle.isOpen());
        } else {
            assertTrue(handle.isOpen());
            assertEquals(echo ? 0 : 1, fixture.dispatcher.unfencedSeries());
        }
    }

    @Test
    void redirecionamentoConferidoValeSemOEcoDoDonoNovo() {
        fixture.nodes.legacy.add(B);
        RemoteSeriesHandle handle = redirectedToB(false, ADVERTISED);

        writeAndEvict(handle, 2L);

        assertEquals(List.of(), List.copyOf(lookups));
        assertEquals(2, fixture.nodes.batchesTo(B).size());
    }

    /** Sem o eco de B, só a consulta confirma: uma ao recriar a rota, e nenhuma depois dela. */
    @Test
    void redirecionamentoComCapacidadeDesconhecidaConfereDeNovoAoRecriarARota() {
        fixture.nodes.legacy.add(B);
        RemoteSeriesHandle handle = redirectedToB(false, UNKNOWN);
        policy(false, node -> ADVERTISED);

        writeAndEvict(handle, 2L);

        assertEquals(List.of(B), List.copyOf(lookups));
        policy(false, node -> NOT_ADVERTISED);
        writeAndEvict(handle, 3L);
        assertEquals(List.of(), List.copyOf(lookups), "consultas depois da confirmação");
        assertEquals(3, fixture.nodes.batchesTo(B).size());
        assertTrue(handle.isOpen());
    }

    /** O status no líder ainda diz que B não anuncia a cerca, mas B já a ecoou. */
    @Test
    void ecoDoDonoNovoConfirmaMesmoComStatusVelhoNoLider() {
        RemoteSeriesHandle handle = redirectedToB(false, UNKNOWN);
        // O aviso do eco sai depois da conclusão do lote, que libera o flush.
        Await.untilTrue("eco de B confirmado", AWAIT, () -> handle.openedOn(B));

        writeAndEvict(handle, 2L);

        assertEquals(List.of(), List.copyOf(lookups));
        assertEquals(2, fixture.nodes.batchesTo(B).size());
        assertTrue(handle.isOpen());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void donoConferidoAoRecriarARotaNaoEConferidoDeNovo(boolean echo) {
        start(WriteFailureReporting.MARKS, false, node -> ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        writeAndEvict(handle, 1L);
        if (!echo) {
            fixture.nodes.legacy.add(B);
        }
        handle.ownerChanged(B);
        writeAndEvict(handle, 2L);
        assertEquals(List.of(B), List.copyOf(lookups), "dono novo: uma consulta");
        policy(false, node -> NOT_ADVERTISED);

        writeAndEvict(handle, 3L);

        assertEquals(List.of(), List.copyOf(lookups));
        assertTrue(handle.isOpen());
    }

    // ------------------------------------------------------------------ confirmação que chega depois da troca de dono

    @Test
    void ecoAtrasadoDoDonoAnteriorNaoApagaAConfirmacaoDoAtual() {
        start(WriteFailureReporting.MARKS, false, node -> ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        HeldNotice echoOfA = fixture.holdConfirmation(A);
        writeAndEvict(handle, 1L);
        echoOfA.awaitReached();
        handle.ownerChanged(B);
        writeAndEvict(handle, 2L);
        assertTrue(handle.openedOn(B), "B confirmado com o aviso de A ainda segurado");

        echoOfA.release();
        fixture.settle(A);

        assertTrue(handle.openedOn(B), "o aviso atrasado de A não substitui a confirmação de B");
        policy(false, node -> NOT_ADVERTISED);
        writeAndEvict(handle, 3L);
        assertEquals(List.of(), List.copyOf(lookups));
        assertEquals(2, fixture.nodes.batchesTo(B).size());
        assertTrue(handle.isOpen());
    }

    /** A -> B -> A: a confirmação de B, a passagem, chega com a série de volta em A. */
    @Test
    void ecoAtrasadoDoDonoDePassagemNaoApagaAConfirmacaoDoDonoOriginal() {
        start(WriteFailureReporting.MARKS, false, node -> UNKNOWN);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        // O OPEN criou a rota em A; com ela viva, a escrita iria para A, e não para o dono novo do handle.
        assertEquals(1, fixture.evict());
        HeldNotice echoOfB = fixture.holdConfirmation(B);
        handle.ownerChanged(B);
        writeAndEvict(handle, 1L);
        assertEquals(List.of(List.of(1L)),
                fixture.nodes.batchesTo(B).stream().map(FencingNodes.Batch::timestamps).toList());
        echoOfB.awaitReached();
        handle.ownerChanged(A);

        echoOfB.release();
        fixture.settle(B);

        assertTrue(handle.openedOn(A), "A segue confirmado pelo OPEN");
        policy(false, node -> NOT_ADVERTISED);
        writeAndEvict(handle, 2L);
        assertEquals(List.of(), List.copyOf(lookups));
        assertEquals(1, fixture.nodes.batchesTo(A).size());
        assertTrue(handle.isOpen());
    }

    /** A -> B -> A: a confirmação atrasada de A encontra a série de volta nele, e vale. */
    @Test
    void ecoAtrasadoValeSeASerieVoltouAoDonoQueOEnviou() {
        start(WriteFailureReporting.MARKS, false, node -> ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        HeldNotice echoOfA = fixture.holdConfirmation(A);
        writeAndEvict(handle, 1L);
        echoOfA.awaitReached();
        handle.ownerChanged(B);
        writeAndEvict(handle, 2L);
        handle.ownerChanged(A);
        assertFalse(handle.openedOn(A), "o último confirmado é B");

        echoOfA.release();
        fixture.settle(A);

        assertTrue(handle.openedOn(A));
        policy(false, node -> NOT_ADVERTISED);
        writeAndEvict(handle, 3L);
        assertEquals(List.of(), List.copyOf(lookups));
        assertTrue(handle.isOpen());
    }

    // ------------------------------------------------------------------ redirecionamentos que se cruzam

    /** A -> B -> C com o aviso de B segurado: devolve com a amostra entregue em C e o handle ainda em A. */
    private HeldNotice redirectedTwiceBeforeTheNotice(RemoteSeriesHandle handle) {
        fixture.nodes.wrongOwner.put(A, B);
        fixture.nodes.wrongOwner.put(B, C);
        HeldNotice changeToB = fixture.holdOwnerChange(B);
        // B só responde com o aviso dele já a caminho: antes disso, a rota passaria a C e B nunca seria avisado.
        CountDownLatch answersOfB = fixture.nodes.holdBatchesTo(B);
        write(handle, 1L);
        // O lote segue para B e para C pelas threads deles, enquanto a de A está presa no aviso.
        CompletableFuture<Void> flushed = CompletableFuture.runAsync(handle::flush);
        changeToB.awaitReached();
        answersOfB.countDown();
        flushed.orTimeout(AWAIT.toSeconds(), TimeUnit.SECONDS).join();
        assertEquals(1, fixture.nodes.batchesTo(C).size());
        assertEquals(A, handle.owner());
        return changeToB;
    }

    /** Confirmado pela conferência (C não ecoa) ou só pelo eco de C, aplicado antes do aviso da troca. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void avisoAtrasadoDeUmRedirecionamentoNaoEscondeOMaisNovo(boolean checked) {
        start(WriteFailureReporting.MARKS, false, node -> checked ? ADVERTISED : UNKNOWN);
        if (checked) {
            fixture.nodes.legacy.add(C);
        }
        RemoteSeriesHandle handle = newHandle(K, 5L);
        HeldNotice changeToB = redirectedTwiceBeforeTheNotice(handle);

        changeToB.release();
        // A admissão espera o fim dos avisos da troca.
        write(handle, 2L);

        assertEquals(C, handle.owner());
        assertTrue(handle.openedOn(C), "a confirmação de C acompanha o aviso repetido");
        handle.flush();
        assertEquals(1, fixture.evict());
        policy(false, node -> NOT_ADVERTISED);
        writeAndEvict(handle, 3L);
        assertEquals(List.of(), List.copyOf(lookups));
        assertEquals(3, fixture.nodes.batchesTo(C).size());
        assertTrue(handle.isOpen());
    }

    /** O aviso repetido substitui o de B, não um OPEN aceito em outro dono depois dele. */
    @Test
    void avisoRepetidoNaoDesfazUmOpenMaisNovo() {
        start(WriteFailureReporting.MARKS, false, node -> UNKNOWN);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        HeldNotice changeToB = redirectedTwiceBeforeTheNotice(handle);
        HeldNotice changeToC = fixture.holdOwnerChange(C);
        changeToB.release();
        changeToC.awaitReached();
        assertEquals(B, handle.owner());
        assertTrue(handle.reopen(), "OPEN aceito em A");
        assertEquals(A, handle.owner());

        changeToC.release();
        write(handle, 2L);

        assertEquals(A, handle.owner());
        assertTrue(handle.openedOn(A));
        assertTrue(handle.isOpen());
    }

    /** Durante o aviso repetido, uma RPC do handle traz uma dica velha: não é um OPEN aceito, e o aviso prevalece. */
    @Test
    void dicaVelhaDuranteOAvisoNaoPrendeOHandleForaDoDonoDaRota() {
        start(WriteFailureReporting.MARKS, false, node -> UNKNOWN);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        HeldNotice changeToB = redirectedTwiceBeforeTheNotice(handle);
        HeldNotice changeToC = fixture.holdOwnerChange(C);
        changeToB.release();
        changeToC.awaitReached();
        // O mesmo que o handle grava com a dica de um WRONG_OWNER.
        handle.ownerChanged("storage-stale");

        changeToC.release();
        // A admissão espera o fim dos avisos da troca.
        write(handle, 2L);

        assertEquals(C, handle.owner());
        assertTrue(handle.openedOn(C));
        handle.flush();
        assertEquals(1, fixture.evict());
        // Recriada no dono da dica, a rota seria recusada e fecharia o handle.
        policy(false, node -> NOT_ADVERTISED);
        writeAndEvict(handle, 3L);
        assertEquals(List.of(), List.copyOf(lookups));
        assertTrue(handle.isOpen());
    }

    /** O aviso repetido vale sobre o dono que ele substitui, confirmado ou não, e sobre uma dica posterior a ele. */
    @Test
    void avisoRepetidoSeguePeloDonoSubstituidoEPelaDica() {
        start(WriteFailureReporting.MARKS, false, node -> UNKNOWN);
        RemoteSeriesHandle handle = newHandle(K, 5L);

        // A -> B -> A: de volta ao dono do OPEN, que segue confirmado.
        handle.onOwnerChanged(K, GEN, B, false, null);
        handle.onOwnerChanged(K, GEN, A, false, B);
        assertEquals(A, handle.owner());
        assertTrue(handle.openedOn(A));

        // B confirmado pelo primeiro aviso, sem dica no meio.
        handle.onOwnerChanged(K, GEN, B, true, null);
        handle.onOwnerChanged(K, GEN, C, false, B);
        assertEquals(C, handle.owner());

        // B confirmado pelo primeiro aviso, com uma dica velha antes do segundo.
        handle.onOwnerChanged(K, GEN, B, true, null);
        handle.ownerChanged(A);
        handle.onOwnerChanged(K, GEN, C, false, B);
        assertEquals(C, handle.owner());
        assertTrue(handle.openedOn(B), "C não confirmou a cerca");
    }

    /** Nenhum destino ecoa: só as conferências decidem em que dono a rota pode ser recriada sem consulta. */
    @Test
    void duasMigracoesSeguidasSoLembramODonoConfirmado() {
        fixture.nodes.legacy.addAll(List.of(B, C));
        RemoteSeriesHandle handle = redirectedToB(false, ADVERTISED);
        policy(false, node -> UNKNOWN);
        fixture.nodes.wrongOwner.put(B, C);
        writeRedirectedAndEvict(handle, 2L);
        assertEquals(C, handle.owner());
        assertEquals(List.of(C), List.copyOf(lookups), "B não é conferido ao recriar; C, no redirecionamento");

        policy(false, node -> UNKNOWN);
        fixture.nodes.wrongOwner.remove(B);
        fixture.nodes.wrongOwner.put(C, B);
        writeRedirectedAndEvict(handle, 3L);
        assertEquals(B, handle.owner());
        assertEquals(List.of(C, B), List.copyOf(lookups), "C ficou desconhecido: é conferido ao recriar");

        policy(false, node -> NOT_ADVERTISED);
        writeAndEvict(handle, 4L);

        assertEquals(List.of(), List.copyOf(lookups), "de volta ao último dono confirmado");
        assertEquals(List.of(1L, 2L, 3L, 4L), List.copyOf(fixture.nodes.acceptedEpochs(K).keySet()));
    }

    /** O handle fica terminal com a recusa: não aceita a que a escrita direta deixou na memória. */
    @Test
    void recusaRecenteDaEscritaDiretaNaoFechaOHandle() {
        start(WriteFailureReporting.MARKS, false, node -> NOT_ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        writeAndEvict(handle, 1L);
        handle.ownerChanged(B);
        AtomicReference<NodeCapabilities.Support> support = new AtomicReference<>(NOT_ADVERTISED);
        policy(false, node -> support.get());
        FakeWriterContext direct = new FakeWriterContext().unpinned().epoch(5L);
        assertThrows(NgrrdClusterException.class, () -> fixture.write(direct, B, "direta", 1L));
        support.set(ADVERTISED);

        write(handle, 2L);
        handle.flush();

        assertEquals(List.of(B, B), List.copyOf(lookups), "o handle conferiu de novo");
        assertEquals(1, fixture.nodes.batchesTo(B).size());
        assertTrue(handle.isOpen());
    }

    // ------------------------------------------------------------------ dono que deixou de honrar a cerca

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void semRequireFencingODonoQueParouDeEcoarSoGeraAviso(boolean evicted) {
        start(WriteFailureReporting.MARKS, false, node -> NOT_ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, 5L);
        write(handle, 1L);
        handle.flush();
        fixture.nodes.legacy.add(A);
        if (evicted) {
            assertEquals(1, fixture.evict());
        }
        var log = WriteDispatcherMaintenanceTest.LevelLog.on(WriteDispatcher.class);
        try {
            write(handle, 2L);
            handle.flush();
            Await.untilTrue("aviso de escrita sem cerca", AWAIT,
                    () -> log.count(Level.WARNING, "NGRRD_WRITER_UNFENCED nó=" + A) == 1);
        } finally {
            log.close();
        }

        assertTrue(handle.isOpen(), "sem requireFencing o handle segue aberto, com ou sem despejo");
        assertEquals(1, fixture.dispatcher.unfencedSeries());
        assertEquals(List.of(), List.copyOf(lookups));
        assertEquals(2, fixture.nodes.acceptedEpochs(K).size());
    }

    @Test
    void comRequireFencingValemOEcoDoLoteEORegistroPorNo() {
        start(WriteFailureReporting.MARKS, true, node -> NOT_ADVERTISED);
        RemoteSeriesHandle first = newHandle(K, 5L);
        writeAndEvict(first, 1L);
        RemoteSeriesHandle second = newHandle("s2", 5L);
        writeAndEvict(second, 1L);
        int batches = fixture.nodes.batchesTo(A).size();
        fixture.nodes.legacy.add(A);

        // O lote sai, e a falta do eco dele fecha o handle.
        write(first, 2L);
        // Barreira do nó, que não lança a falha da série: ela pode chegar antes ou depois de a rota ficar terminal.
        fixture.dispatcher.flushNodeSync(A, AWAIT);
        Await.untilTrue("handle fechado pela falta do eco", AWAIT, () -> !first.isOpen());
        // O segundo é recusado pelo registro do nó, sem lote e sem consulta.
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE,
                assertThrows(NgrrdClusterException.class, () -> write(second, 2L)).code());

        assertFalse(second.isOpen());
        assertEquals(batches + 1, fixture.nodes.batchesTo(A).size());
        assertEquals(List.of(), List.copyOf(lookups));
    }

    // ------------------------------------------------------------------ despejo entre as operações

    @ParameterizedTest
    @CsvSource({"BARRIER,0", "BARRIER,5", "MARKS,0", "MARKS,5"})
    void handleSobreviveAoDespejoEntreCadaOperacao(WriteFailureReporting reporting, long epoch) {
        start(reporting, false, node -> NOT_ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, epoch);
        writeAndEvict(handle, 1L);

        handle.flush();
        handle.checkpoint();
        assertFalse(fixture.dispatcher.hasRoute(K), "barreira sem escrita não recria a rota");
        write(handle, 2L);
        handle.checkpoint();
        assertEquals(1, fixture.evict());
        write(handle, 3L);
        handle.close();

        assertEquals(Map.of(1L, epoch, 2L, epoch, 3L, epoch), fixture.nodes.acceptedEpochs(K));
        assertEquals(List.of(1L, 2L, 3L), List.copyOf(fixture.nodes.acceptedEpochs(K).keySet()));
        assertEquals(1, calls(Commands.OPEN), "nenhuma reabertura");
        assertEquals(2, calls(Commands.FLUSH));
        assertEquals(2, calls(Commands.CHECKPOINT));
        assertEquals(1, calls(Commands.CLOSE));
        assertEquals(List.of(), List.copyOf(lookups));
        assertEquals(0, fixture.dispatcher.routes());
        assertEquals(0L, fixture.dispatcher.samplesFailed());
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 5L})
    void fechamentoComARotaDespejadaFazOCloseENaoRecriaARota(long epoch) {
        start(WriteFailureReporting.MARKS, false, node -> NOT_ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, epoch);
        writeAndEvict(handle, 1L);

        handle.close();

        assertEquals(1, calls(Commands.CLOSE));
        assertEquals(0, fixture.dispatcher.routes());
        assertThrows(NgrrdClusterException.class, () -> write(handle, 2L));
        assertEquals(0, fixture.dispatcher.routes());
    }

    @ParameterizedTest
    @CsvSource({"0,false", "0,true", "5,false", "5,true"})
    void releaseComARotaDespejadaOuRecriadaEntregaTudo(long epoch, boolean writeAfterEviction) throws Exception {
        start(WriteFailureReporting.MARKS, false, node -> NOT_ADVERTISED);
        SeriesHandleCache handles = new SeriesHandleCache();
        RemoteSeriesHandle handle = (RemoteSeriesHandle) handles.open(K, true, epoch, () -> newHandle(K, epoch));
        writeAndEvict(handle, 1L);
        if (writeAfterEviction) {
            write(handle, 2L);
        }
        try (SeriesReleaser releaser = new SeriesReleaser(handles, fixture.dispatcher,
                new FixedPlacementLookup(A, GEN), Duration.ofSeconds(5), () -> false)) {
            ReleaseResult result = releaser.release(List.of(K),
                    ReleaseOptions.defaults().withCheckpoint(true).withCloseOnNode(true))
                    .get(AWAIT.toSeconds(), TimeUnit.SECONDS);

            assertEquals(ReleaseStatus.RELEASED, result.series().get(K).status());
        }
        assertEquals(writeAfterEviction ? 2 : 1, fixture.nodes.acceptedEpochs(K).size());
        assertEquals(1, calls(Commands.CHECKPOINT));
        assertEquals(1, calls(Commands.CLOSE));
        assertFalse(handle.isOpen());
        assertFalse(fixture.dispatcher.hasRoute(K));
        assertEquals(List.of(), List.copyOf(lookups));
    }

    // ------------------------------------------------------------------ troca de geração sem rota nova

    @Test
    void barreiraDeContextoAindaNaoAvisadoDaTrocaDeGeracaoFalha() {
        start(WriteFailureReporting.MARKS, false, node -> ADVERTISED);
        AtomicReference<RemoteSeriesHandle> pending = new AtomicReference<>();
        AtomicReference<RuntimeException> barrier = new AtomicReference<>();
        AtomicBoolean ran = new AtomicBoolean();
        // Avisado antes do handle: a barreira do handle roda com a rota fora do mapa e ele ainda aberto.
        FakeWriterContext first = new FakeWriterContext().onTerminal(() -> {
            ran.set(pending.get().isOpen());
            try {
                pending.get().flush();
            } catch (RuntimeException e) {
                barrier.set(e);
            }
        });
        fixture.dispatcher.beginGeneration(K, GEN, A, first);
        pending.set(newHandle(K, 0L));
        write(pending.get(), 1L);

        fixture.dispatcher.beginGeneration(K, "g2", A, null);

        assertTrue(ran.get(), "a barreira rodou antes do aviso ao handle");
        assertEquals(1L, fixture.dispatcher.samplesFailed(), "a amostra do handle foi descartada na troca");
        assertEquals(ErrorCode.CLOSED, assertInstanceOf(NgrrdClusterException.class, barrier.get()).code());
        assertFalse(pending.get().isOpen());
        // Terminada a troca, a chave volta a ter só rotas que saem ociosas: a barreira sem rota volta sem erro.
        fixture.dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
    }

    /** Um aviso que lança não prende a troca: os demais contextos são avisados e a chave deixa de estar em troca. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void avisoDeTerminalQueLancaNaoDeixaAChaveEmTroca(boolean error) {
        start(WriteFailureReporting.MARKS, false, node -> ADVERTISED);
        FakeWriterContext failing = new FakeWriterContext().onTerminal(() -> {
            if (error) {
                throw new AssertionError("erro simulado no aviso");
            }
            throw new IllegalStateException("falha simulada no aviso");
        });
        fixture.dispatcher.beginGeneration(K, GEN, A, failing);
        FakeWriterContext other = new FakeWriterContext();
        fixture.dispatcher.beginGeneration(K, GEN, A, other);

        if (error) {
            // Um Error segue para quem trocou a geração, mas ainda assim a troca termina.
            assertThrows(AssertionError.class, () -> fixture.dispatcher.beginGeneration(K, "g2", A, null));
        } else {
            fixture.dispatcher.beginGeneration(K, "g2", A, null);
            assertEquals(1, other.terminals().size(), "o contexto seguinte também foi avisado");
        }

        assertEquals(1, failing.terminals().size());
        assertFalse(fixture.dispatcher.hasRoute(K));
        // Com a chave ainda em troca, esta barreira lançaria CLOSED.
        fixture.dispatcher.flushGenerationSync(K, GEN, A, AWAIT);
    }

    @Test
    void flushQueAchouARotaTrocadaDepoisDoAvisoFalha() {
        start(WriteFailureReporting.MARKS, false, node -> ADVERTISED);
        RemoteSeriesHandle handle = newHandle(K, 0L);
        write(handle, 1L);
        // O flush já passou pela conferência de handle aberto quando a troca inteira acontece.
        fixture.once(Window.BARRIER_LOCK, () -> fixture.dispatcher.beginGeneration(K, "g2", A, null));

        assertEquals(ErrorCode.CLOSED, assertThrows(NgrrdClusterException.class, handle::flush).code());

        assertEquals(1L, fixture.dispatcher.samplesFailed());
        assertEquals(0, calls(Commands.FLUSH), "nenhum FLUSH remoto depois da amostra descartada");
    }
}
