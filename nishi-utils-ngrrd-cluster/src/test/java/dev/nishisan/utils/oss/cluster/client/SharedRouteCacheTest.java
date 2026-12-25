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
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.GEN;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Um só {@link BoundedRouteCache} real entre o {@link PlacementResolver} e o {@link WriteDispatcher}, como o cliente
 * monta na 8.17: o que um grava muda o que o outro faz.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class SharedRouteCacheTest {

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();
    private final BoundedRouteCache cache = new BoundedRouteCache(100, fixture.clock);
    private final SeriesHandleCache handles = new SeriesHandleCache();
    private PlacementResolver resolver;

    @BeforeEach
    void setUp() {
        fixture.start(WriteFailureReporting.MARKS, 1, Duration.ofMillis(2));
        fixture.dispatcher.routeCache(cache);
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40));
        resolver = new PlacementResolver(cache, fixture.rpc, retry, fixture.clock, new CatalogLookupClient(
                fixture.rpc, retry, fixture.clock, 100, CapabilityFixtures.advertisingAll()));
        resolver.liveRoutes(fixture.dispatcher::routeGeneration, fixture.dispatcher::noteGenerationDeleted);
    }

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    /** Handle gravável na geração {@code GEN}, registrado em {@link #handles} e com a rota de escrita viva. */
    private RemoteSeriesHandle writingHandle() {
        handles.open(K, true, () -> {
            RemoteSeriesHandle handle = new RemoteSeriesHandle(K, "yaml: fake", "hash-1", Map.of(),
                    Ngrrd.OpenOptions.defaults(), new FixedPlacementLookup(A, GEN), fixture.rpc, fixture.dispatcher,
                    new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40)),
                    Duration.ofSeconds(2), Duration.ofSeconds(2), Clock.systemUTC(), handles::remove,
                    CapabilityFixtures.advertisingAll(), () -> false);
            handle.open();
            return handle;
        });
        RemoteSeriesHandle handle = handles.get(K);
        handle.write("in", new Sample(1L, 1d));
        handle.flush();
        assertTrue(fixture.dispatcher.hasRoute(K));
        return handle;
    }

    private void awaitRouteRetired() {
        Await.untilTrue("rota do handle encerrado sai do mapa", AWAIT, () -> {
            fixture.evict();
            return !fixture.dispatcher.hasRoute(K);
        });
    }

    // ------------------------------------------------------------ geração apagada que o líder já não tem

    @Test
    void geracaoApagadaNaoVoltaAoCacheComoVivaQuandoARotaDoHandleSai() {
        RemoteSeriesHandle handle = writingHandle();

        DefaultNgrrdClusterClient.failRemovedGenerations(resolver, handles, K, List.of(GEN), "removida: ");
        awaitRouteRetired();

        assertFalse(handle.isOpen());
        assertTrue(resolver.placementCached(K).isEmpty(), "a rota retirada não ressuscita a geração");
        assertTrue(resolver.masksDeletedGeneration(K));
    }

    @Test
    void handleEmGeracaoDiferenteDaDoCacheTambemEEncerrado() {
        cache.routeRetired(K, A, "g0", null, 0L);
        RemoteSeriesHandle handle = writingHandle();

        Set<String> known = DefaultNgrrdClusterClient.knownGenerations(resolver, handles, K);
        assertEquals(Set.of("g0", GEN), known);
        DefaultNgrrdClusterClient.failRemovedGenerations(resolver, handles, K, known, "ausente: ");
        awaitRouteRetired();

        assertFalse(handle.isOpen(), "a série não existe no líder: o handle não pode seguir escrevendo");
        assertTrue(resolver.placementCached(K).isEmpty());
    }

    @Test
    void geracaoAntigaRemovidaNaoDerrubaANova() {
        RemoteSeriesHandle handle = writingHandle();
        cache.routeRetired(K, A, GEN, null, 0L);

        DefaultNgrrdClusterClient.failRemovedGenerations(resolver, handles, K, List.of("g0"), "removida: ");

        assertTrue(handle.isOpen());
        assertEquals(GEN, resolver.placementCached(K).orElseThrow().generationId());
    }

    @Test
    void semGeracaoConhecidaSoDescartaAEntrada() {
        assertEquals(Set.of(), DefaultNgrrdClusterClient.knownGenerations(resolver, handles, K));

        DefaultNgrrdClusterClient.failRemovedGenerations(resolver, handles, K, Set.of(), "ausente: ");

        assertFalse(resolver.masksDeletedGeneration(K));
    }

    /** Handle com um lote preso no nó: a rota só sai quando a resposta chegar. */
    private RemoteSeriesHandle handleWithBatchInFlight() {
        RemoteSeriesHandle handle = writingHandle();
        fixture.nodes.holdNextBatch();
        handle.write("in", new Sample(2L, 2d));
        fixture.nodes.awaitHeld();
        return handle;
    }

    /** A exclusão grava a lápide, e a resposta do líder a outra thread a tira antes de o lote preso voltar. */
    private void deleteAndLetTheLeaderClearTheTombstone() {
        DefaultNgrrdClusterClient.failRemovedGenerations(resolver, handles, K, List.of(GEN), "removida: ");
        assertTrue(resolver.masksDeletedGeneration(K));
        fixture.clock.advance(Duration.ofSeconds(1));
        cache.leaderAnswered(K, null, cache.now());
        assertFalse(resolver.masksDeletedGeneration(K));
    }

    @Test
    void geracaoApagadaComLoteEmVooNaoVoltaAoCacheMesmoDepoisDeALapideSair() {
        RemoteSeriesHandle handle = handleWithBatchInFlight();

        deleteAndLetTheLeaderClearTheTombstone();
        fixture.nodes.releaseAll();
        awaitRouteRetired();

        assertFalse(handle.isOpen());
        assertTrue(resolver.placementCached(K).isEmpty(), "geração apagada voltou: " + cache.get(K));
    }

    @Test
    void geracaoApagadaDepoisDeOHandleFecharTambemNaoVoltaAoCache() {
        RemoteSeriesHandle handle = handleWithBatchInFlight();
        handle.discard();
        assertTrue(fixture.dispatcher.hasRoute(K), "o lote em voo segura a rota do handle fechado");

        deleteAndLetTheLeaderClearTheTombstone();
        fixture.nodes.releaseAll();
        awaitRouteRetired();

        assertTrue(resolver.placementCached(K).isEmpty(), "geração apagada voltou: " + cache.get(K));
    }

    @Test
    void geracaoVivaVoltaAoCacheDepoisDoDespejoMesmoComOutraGeracaoApagada() {
        writingHandle();
        resolver.noteDeleted(K, "g0");
        fixture.clock.advance(Duration.ofSeconds(1));
        cache.leaderAnswered(K, null, cache.now());

        awaitRouteRetired();

        assertEquals(GEN, resolver.placementCached(K).orElseThrow().generationId());
    }

    // ------------------------------------------------------------ lápide que ficou para trás de um OPEN aceito

    /** Handle aberto com a lápide da mesma geração no cache, já com a primeira rota retirada por ociosidade. */
    private RemoteSeriesHandle reopenedOverTombstone() {
        resolver.noteDeleted(K, GEN);
        RemoteSeriesHandle handle = writingHandle();
        awaitRouteRetired();
        assertTrue(resolver.masksDeletedGeneration(K), "a lápide não cede à mesma geração");
        return handle;
    }

    @Test
    void lapideVelhaNaoEncerraOHandleReabertoQuandoARotaOciosaERecriada() {
        RemoteSeriesHandle handle = reopenedOverTombstone();

        handle.write("in", new Sample(2L, 2d));
        handle.flush();

        assertTrue(handle.isOpen());
        assertEquals(Set.of(1L, 2L), fixture.nodes.acceptedEpochs(K).keySet());

        awaitRouteRetired();
        assertEquals(ErrorCode.SERIES_DELETED, assertThrows(NgrrdClusterException.class,
                () -> fixture.write(new FakeWriterContext().unpinned(), K, 3L)).code(), "sem geração presa, recusa");
    }

    @Test
    void geracaoApagadaDeVerdadeEncerraOHandlePelaRecusaDoNo() {
        RemoteSeriesHandle handle = reopenedOverTombstone();
        fixture.rpc.respondNext((command, body) ->
                new WriteBatchResponse(Map.of(K, SeriesStatus.SERIES_DELETED), Map.of(), Map.of()));

        handle.write("in", new Sample(2L, 2d));

        Await.untilTrue("handle encerrado pela recusa do nó", AWAIT, () -> !handle.isOpen());
        assertEquals(ErrorCode.SERIES_DELETED, assertThrows(NgrrdClusterException.class,
                () -> handle.write("in", new Sample(3L, 3d))).code());
        assertEquals(Set.of(1L), fixture.nodes.acceptedEpochs(K).keySet());
        assertEquals(1L, fixture.markFailures(), "a amostra recusada é reportada");
    }

    // ------------------------------------------------------------ recusas guardadas

    @Test
    void quarentenaGuardadaNaoRecusaOHandleAbertoDepoisDelaEVenceParaAEscritaDireta() {
        cache.routeRetired(K, A, GEN, ErrorCode.QUARANTINED, 0L);
        FakeWriterContext direct = new FakeWriterContext().unpinned();
        assertEquals(ErrorCode.QUARANTINED, assertThrows(NgrrdClusterException.class,
                () -> fixture.write(direct, K, 1L)).code());

        // O OPEN aceito prova que a quarentena acabou: o handle escreve na hora, com a recusa ainda no cache.
        FakeWriterContext reopened = new FakeWriterContext();
        fixture.write(reopened, K, 2L);
        fixture.flush(K);
        assertEquals(Set.of(2L), fixture.nodes.acceptedEpochs(K).keySet());

        Await.untilTrue("rota despejada", AWAIT, () -> fixture.evict() == 1);
        fixture.clock.advance(BoundedRouteCache.QUARANTINE_HOLD);
        fixture.write(direct, K, 3L);
        fixture.flush(K);
        assertEquals(Set.of(2L, 3L), fixture.nodes.acceptedEpochs(K).keySet());
    }

    @ParameterizedTest
    @ValueSource(longs = {6L, 7L})
    void cercaGuardadaRecusaEpocaMenorOuIgual(long epoch) {
        cache.routeRetired(K, A, GEN, ErrorCode.FENCED, 7L);

        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class,
                () -> fixture.write(new FakeWriterContext().epoch(epoch), K, 1L)).code());

        assertEquals(0, fixture.nodes.batches.size(), "nada foi enviado");
    }

    /**
     * O nó aceita escrita sem época ({@code unfencedWrites=ACCEPT}, aqui um nó que ignora a época) depois de cercar o
     * escritor 5. A rota ociosa sai e volta mais de uma vez: a recusa não pode aparecer em nenhuma recriação.
     */
    @Test
    void cercaGuardadaNaoRecusaEscritorSemEpocaQuandoARotaOciosaERecriada() {
        fixture.nodes.stored.put(K, 6L);
        FakeWriterContext fenced = new FakeWriterContext().epoch(5L);
        fixture.write(fenced, K, 1L);
        Await.untilTrue("recusa do dono", AWAIT, () -> fixture.dispatcher.fenced() == 1L);
        assertEquals(1L, fixture.markFailures());
        awaitRouteRetired();
        assertEquals(ErrorCode.FENCED, cache.get(K).refusalCode());
        assertEquals(5L, cache.get(K).refusalEpoch());
        fixture.nodes.legacy.add(A);

        FakeWriterContext withoutEpoch = new FakeWriterContext();
        for (long ts = 2L; ts < 5L; ts++) {
            fixture.write(withoutEpoch, K, ts);
            fixture.flush(K);
            awaitRouteRetired();
        }
        assertEquals(Map.of(2L, 0L, 3L, 0L, 4L, 0L), fixture.nodes.acceptedEpochs(K));

        // O par: a cerca segue no cache e recusa no cliente quem tem a época cercada, mesmo com o nó aceitando.
        int batches = fixture.nodes.batches.size();
        assertEquals(ErrorCode.FENCED, assertThrows(NgrrdClusterException.class,
                () -> fixture.write(fenced, K, 5L)).code());
        assertEquals(batches, fixture.nodes.batches.size(), "nada foi enviado");
    }

    @Test
    void cercaGuardadaAdmiteEpocaMaiorMesmoDepoisDeTrocaDeDono() {
        cache.routeRetired(K, "storage-b", GEN, ErrorCode.FENCED, 7L);
        resolver.noteOwner(K, A);
        assertEquals(ErrorCode.FENCED, cache.get(K).refusalCode(), "a cerca é da geração, não do nó");

        fixture.write(new FakeWriterContext().epoch(8L), K, 1L);
        fixture.flush(K);

        assertEquals(Map.of(1L, 8L), fixture.nodes.acceptedEpochs(K));
    }
}
