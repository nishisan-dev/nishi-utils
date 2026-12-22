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
import dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.HeldNotice;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.B;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.GEN;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Conferência da cerca do dono no {@link WriteDispatcher}: a vez de sondar um nó num redirecionamento que não o segue, a
 * memória da recusa na escrita direta e o eco que confirma o dono atual.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class OwnerFencingCheckTest {

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();
    private final FakeWriterContext context = new FakeWriterContext().epoch(5L);
    private final AtomicInteger lookups = new AtomicInteger();
    private final AtomicReference<NodeCapabilities.Support> support =
            new AtomicReference<>(NodeCapabilities.Support.ADVERTISED);
    /** Roda uma vez dentro da próxima conferência, com a vez de sondar já tomada e antes do lock da rota. */
    private final AtomicReference<Runnable> duringCheck = new AtomicReference<>();

    @BeforeEach
    void setUp() {
        fixture.start(WriteFailureReporting.MARKS, 1, Duration.ofMillis(2));
    }

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    private void policy(boolean requireFencing) {
        fixture.dispatcher.fencingPolicy(requireFencing, node -> {
            lookups.incrementAndGet();
            Runnable action = duringCheck.getAndSet(null);
            if (action != null) {
                action.run();
            }
            return support.get();
        }, node -> -1L);
    }

    // ------------------------------------------------------------------ vez de sondar no redirecionamento

    /** B registrado sem cerca confirmada, com a vez de sondar disponível para o próximo redirecionamento. */
    private void unfencedNodeReadyToProbe() {
        policy(true);
        // As escritas de K em A não consultam nada depois desta: a próxima conferência é a do redirecionamento.
        fixture.write(context, K, 1L);
        fixture.flush(K);
        fixture.dispatcher.noteUnfenced("outra", GEN, B, 5L, "OPEN");
        fixture.clock.advance(Duration.ofMillis(WriteDispatcher.UNFENCED_NODE_PROBE_MS));
    }

    /** O próximo lote recebe {@code WRONG_OWNER} com a dica {@code hint}. */
    private void hintNext(String hint) {
        fixture.rpc.respondNext((command, body) ->
                new WriteBatchResponse(Map.of(K, SeriesStatus.WRONG_OWNER), Map.of(K, hint), Map.of()));
    }

    /**
     * Uma escrita nova em B é admitida, e o eco dela encerra o registro. Sem a vez devolvida ela seguiria recusada por
     * mais {@link WriteDispatcher#UNFENCED_NODE_PROBE_MS}, mais que a espera.
     */
    private void assertProbeAvailable() {
        Await.untilTrue("vez de sondar B devolvida", AWAIT, () -> {
            try {
                fixture.write(context, B, "sonda", 1L);
                return true;
            } catch (NgrrdClusterException refused) {
                return false;
            }
        });
        fixture.dispatcher.flushSeriesSync("sonda", B, AWAIT);
        assertEquals(Map.of(1L, 5L), fixture.nodes.acceptedEpochs("sonda"));
    }

    @Test
    void dicaContraditoriaDevolveAVezDeSondar() {
        unfencedNodeReadyToProbe();
        // A primeira dica aponta o próprio A, e o líder confirma A; a segunda contradiz o líder.
        hintNext(A);
        hintNext(B);

        fixture.write(context, K, 2L);
        fixture.flush(K);

        assertEquals(2L, fixture.dispatcher.redirectCycles(), "as duas dicas foram contraditórias");
        assertEquals(0, fixture.nodes.batchesTo(B).size());
        assertEquals(Map.of(1L, 5L, 2L, 5L), fixture.nodes.acceptedEpochs(K));
        assertProbeAvailable();
    }

    @Test
    void rotaTrocadaDuranteAConferenciaDoRedirecionamentoDevolveAVez() {
        unfencedNodeReadyToProbe();
        AtomicBoolean replaced = new AtomicBoolean();
        duringCheck.set(() -> {
            fixture.dispatcher.beginGeneration(K, "g2", A, null);
            replaced.set(true);
        });
        hintNext(B);

        fixture.write(context, K, 2L);

        Await.untilTrue("rota trocada durante a conferência", AWAIT, replaced::get);
        assertProbeAvailable();
        assertTrue(fixture.nodes.batchesTo(B).stream().allMatch(batch -> batch.request().writes().stream()
                .noneMatch(write -> write.seriesKey().equals(K))), "nada de K seguiu para B");
    }

    @Test
    void rotaTrocadaDuranteAConsultaAoLiderDevolveAVez() {
        unfencedNodeReadyToProbe();
        AtomicBoolean replaced = new AtomicBoolean();
        duringCheck.set(() -> {
            fixture.dispatcher.beginGeneration(K, "g2", A, null);
            replaced.set(true);
        });
        // A dica aponta o próprio A; o líder responde B, e só então B é conferido.
        fixture.placement.owner = B;
        hintNext(A);

        fixture.write(context, K, 2L);

        Await.untilTrue("rota trocada durante a conferência", AWAIT, replaced::get);
        assertEquals(1L, fixture.dispatcher.redirectCycles());
        assertProbeAvailable();
        assertTrue(fixture.nodes.batchesTo(B).stream().allMatch(batch -> batch.request().writes().stream()
                .noneMatch(write -> write.seriesKey().equals(K))), "nada de K seguiu para B");
    }

    // ------------------------------------------------------------------ escrita direta

    @Test
    void escritaDiretaRecusadaLeOLiderUmaVezPorIntervalo() {
        policy(false);
        support.set(NodeCapabilities.Support.REFUSED);
        FakeWriterContext direct = new FakeWriterContext().unpinned().epoch(5L);
        long startedAt = System.nanoTime();
        for (long ts = 1L; ts <= 20L; ts++) {
            long at = ts;
            assertEquals(ErrorCode.UNSUPPORTED_BY_NODE,
                    assertThrows(NgrrdClusterException.class, () -> fixture.write(direct, K, at)).code());
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
        // Uma máquina parada por mais que a validade da memória pode renovar a consulta, uma vez por intervalo.
        assertTrue(lookups.get() <= 1 + elapsedMs / WriteDispatcher.FENCING_CHECK_TTL_MS,
                lookups.get() + " consultas para 20 escritas em " + elapsedMs + " ms");

        // O nó passa a anunciar a cerca: vencida a memória, a escrita é admitida.
        support.set(NodeCapabilities.Support.ADVERTISED);
        Await.untilTrue("escrita admitida depois do anúncio", AWAIT, () -> {
            try {
                fixture.write(direct, K, 21L);
                return true;
            } catch (NgrrdClusterException refused) {
                return false;
            }
        });
        fixture.flush(K);
        assertEquals(Map.of(21L, 5L), fixture.nodes.acceptedEpochs(K));
    }

    // ------------------------------------------------------------------ eco do lote

    @Test
    void ecoTardioDeUmDonoAnteriorNaoConfirma() throws ReflectiveOperationException {
        support.set(NodeCapabilities.Support.UNKNOWN);
        policy(false);
        CountDownLatch gate = fixture.nodes.holdNextBatch();
        fixture.write(context, K, 1L);
        fixture.nodes.awaitHeld();
        // O fluxo normal só troca o dono sem lote da série em voo; aqui a troca é forçada para exercitar a guarda.
        setRouteOwner(K, B);
        gate.countDown();
        fixture.flush(K);

        fixture.write(context, K, 2L);

        Await.untilTrue("eco de B confirmado", AWAIT, () -> context.confirmedOwners().contains(B));
        assertEquals(List.of(B), context.confirmedOwners(), "o eco de A chegou com a rota já em B");
        assertEquals(1, fixture.nodes.batchesTo(A).size());
    }

    // ------------------------------------------------------------------ aviso da troca de dono

    /** B não ecoa: a única confirmação dele é a do redirecionamento, e ela vai no próprio aviso da troca. */
    @Test
    void redirecionamentoConferidoLevaAConfirmacaoNoAvisoDaTroca() {
        policy(false);
        fixture.nodes.legacy.add(B);
        fixture.nodes.wrongOwner.put(A, B);

        fixture.write(context, K, 1L);
        fixture.flush(K);

        Await.untilTrue("aviso da troca de dono", AWAIT, () -> !context.ownerChanges().isEmpty());
        assertEquals(List.of(new FakeWriterContext.OwnerChange(K, GEN, B, true)), context.ownerChanges());
        // O único aviso avulso é o da conferência de A, ao criar a rota.
        assertEquals(List.of(A), context.confirmedOwners());
    }

    /** O contexto que ainda não sabe da troca descarta a confirmação de B: ela é repetida depois do aviso da troca. */
    @Test
    void ecoDoDonoNovoAntesDoAvisoDaTrocaERepetidoDepoisDele() {
        support.set(NodeCapabilities.Support.UNKNOWN);
        policy(false);
        HeldNotice ownerChange = new HeldNotice();
        context.onOwner((key, owner) -> ownerChange.hold());
        fixture.nodes.wrongOwner.put(A, B);
        // B só responde com o aviso já no contexto: antes disso, o eco iria no próprio aviso da troca.
        CountDownLatch answersOfB = fixture.nodes.holdBatchesTo(B);
        try {
            fixture.write(context, K, 1L);
            ownerChange.awaitReached();
            answersOfB.countDown();
            Await.untilTrue("eco de B com o aviso da troca segurado", AWAIT,
                    () -> context.confirmedOwners().equals(List.of(B)));
        } finally {
            ownerChange.release();
        }

        Await.untilTrue("confirmação de B repetida", AWAIT, () -> context.confirmedOwners().equals(List.of(B, B)));
        assertEquals(List.of(new FakeWriterContext.OwnerChange(K, GEN, B, false)), context.ownerChanges());
    }

    /**
     * A troca decidida pela consulta ao líder também é avisada, e a confirmação de A não passa para B, que não foi
     * conferido (capacidade desconhecida) nem ecoa.
     */
    @Test
    void trocaDecididaPeloLiderEAvisadaSemAConfirmacaoDoDonoAnterior() {
        support.set(NodeCapabilities.Support.UNKNOWN);
        policy(false);
        fixture.write(context, K, 1L);
        fixture.flush(K);
        // A dica aponta o próprio A; o líder responde B.
        fixture.nodes.legacy.add(B);
        fixture.placement.owner = B;
        hintNext(A);
        HeldNotice changeToB = fixture.holdOwnerChange(B);

        fixture.write(context, K, 2L);
        changeToB.awaitReached();
        fixture.flush(K);

        assertEquals(1L, fixture.dispatcher.redirectCycles());
        assertEquals(1, fixture.nodes.batchesTo(B).size());
        assertEquals(0, fixture.evict(), "a rota não sai com o aviso em andamento");
        changeToB.release();
        // A admissão espera o fim do aviso.
        fixture.write(context, K, 3L);
        fixture.flush(K);

        assertEquals(List.of(new FakeWriterContext.OwnerChange(K, GEN, B, false)), context.ownerChanges());
        assertEquals(1, fixture.evict());
    }

    /** O Error sai pela thread do lote; a exceção vai para o log e o aviso segue. Nenhum dos dois prende a rota. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void avisoDeTrocaQueLancaLiberaAsAdmissoes(boolean error) {
        policy(false);
        AtomicBoolean thrown = new AtomicBoolean();
        context.onOwner((key, owner) -> {
            if (thrown.compareAndSet(false, true)) {
                if (error) {
                    throw new AssertionError("erro simulado");
                }
                throw new IllegalStateException("falha simulada");
            }
        });
        fixture.nodes.wrongOwner.put(A, B);
        fixture.write(context, K, 1L);
        Await.untilTrue("aviso lançou", AWAIT, thrown::get);

        // Uma admissão presa no aviso não volta, e o limite da classe a interrompe.
        fixture.write(context, K, 2L);
        fixture.flush(K);

        assertEquals(Map.of(1L, 5L, 2L, 5L), fixture.nodes.acceptedEpochs(K));
        assertEquals(1, fixture.evict(), "a rota não fica presa no aviso");
    }

    /**
     * A -> B -> C e outra geração toma a chave com o aviso de B em andamento: os contextos da rota antiga não recebem o
     * aviso de C, a rota nova não espera o aviso da antiga e a escrita que o esperava é recusada.
     */
    @Test
    void rotaTrocadaDuranteOAvisoNaoAvisaDeNovoNemPrendeARotaNova() {
        support.set(NodeCapabilities.Support.UNKNOWN);
        policy(false);
        fixture.nodes.wrongOwner.put(A, B);
        fixture.nodes.wrongOwner.put(B, "storage-c");
        CountDownLatch answersOfB = fixture.nodes.holdBatchesTo(B);
        HeldNotice changeToB = fixture.holdOwnerChange(B);
        fixture.write(context, K, 1L);
        changeToB.awaitReached();
        answersOfB.countDown();
        fixture.flush(K);
        AtomicReference<Throwable> refusal = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                fixture.write(context, K, 2L);
            } catch (NgrrdClusterException refused) {
                refusal.set(refused);
            }
        }, "writer-during-notice");
        writer.start();
        Await.untilTrue("escrita à espera do aviso", AWAIT, () -> writer.getState() == Thread.State.WAITING);

        FakeWriterContext successor = new FakeWriterContext().epoch(6L);
        // A thread de A está presa no aviso: a geração nova vive em outro nó.
        fixture.dispatcher.beginGeneration(K, "g2", "storage-d", successor);
        fixture.dispatcher.enqueue("storage-d", new SeriesWrite(K, "in", 3L, 3.0, "g2"), successor);
        fixture.flush(K);
        assertEquals(Map.of(1L, 5L, 3L, 6L), fixture.nodes.acceptedEpochs(K));

        changeToB.release();
        Await.untilTrue("escrita da geração antiga liberada", AWAIT, () -> !writer.isAlive());
        fixture.nodes.wrongOwner.clear();
        fixture.settle(A);

        assertEquals(ErrorCode.SERIES_DELETED,
                assertInstanceOf(NgrrdClusterException.class, refusal.get()).code());
        assertEquals(List.of(new FakeWriterContext.OwnerChange(K, GEN, B, false)), context.ownerChanges());
        assertEquals(List.of(), successor.ownerChanges());
        assertEquals(1, context.terminals().size());
        assertEquals(Map.of(1L, 5L, 3L, 6L), fixture.nodes.acceptedEpochs(K));
    }

    private void setRouteOwner(String key, String owner) throws ReflectiveOperationException {
        Field routes = WriteDispatcher.class.getDeclaredField("routes");
        routes.setAccessible(true);
        Object route = ((Map<?, ?>) routes.get(fixture.dispatcher)).get(key);
        Field field = route.getClass().getDeclaredField("owner");
        field.setAccessible(true);
        field.set(route, owner);
    }
}
