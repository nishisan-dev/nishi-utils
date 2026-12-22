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
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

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

    private void setRouteOwner(String key, String owner) throws ReflectiveOperationException {
        Field routes = WriteDispatcher.class.getDeclaredField("routes");
        routes.setAccessible(true);
        Object route = ((Map<?, ?>) routes.get(fixture.dispatcher)).get(key);
        Field field = route.getClass().getDeclaredField("owner");
        field.setAccessible(true);
        field.set(route, owner);
    }
}
