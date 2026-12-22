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
import dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.FakeRouteCache;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.B;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.GEN;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Recusa terminal gravada no cache quando a rota sai e devolvida quando ela é recriada (spec 8.17.0, §3.6 e §4.2). */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RouteRefusalRestoreTest {

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();
    private final FakeRouteCache cache = new FakeRouteCache();
    private final FakeWriterContext context = new FakeWriterContext().epoch(5L);

    @BeforeEach
    void setUp() {
        fixture.start(WriteFailureReporting.MARKS, 1, Duration.ofMillis(2));
        fixture.dispatcher.routeCache(cache);
    }

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    private ErrorCode refusal(FakeWriterContext writer, long ts) {
        return assertThrows(NgrrdClusterException.class, () -> fixture.write(writer, K, ts)).code();
    }

    /** Colhe a falha e despeja a rota. */
    private void collectAndEvict(long failures) {
        assertEquals(failures, fixture.markFailures());
        Await.untilTrue("rota terminal despejada", AWAIT, () -> fixture.evict() == 1);
    }

    /** O dono já está na época 9: a escrita sob 5 é recusada, e a rota sai. */
    private void fenceAndEvict() {
        fixture.nodes.stored.put(K, 9L);
        fixture.write(context, K, 1L);
        Await.untilTrue("recusa do dono", AWAIT, () -> fixture.dispatcher.fenced() == 1L);
        collectAndEvict(1L);
    }

    @Test
    void ativacaoDepoisDoDespejoRecusaSemEnviar() {
        fenceAndEvict();
        assertEquals(ErrorCode.FENCED, cache.get(K).refusalCode());
        assertEquals(5L, cache.get(K).refusalEpoch());
        int batches = fixture.nodes.batches.size();

        assertEquals(ErrorCode.FENCED, refusal(context, 2L));

        assertEquals(batches, fixture.nodes.batches.size(), "nada foi enviado");
        assertEquals(1, fixture.dispatcher.fencedRoutesCount());
        assertEquals(1, fixture.evict());
        assertEquals(0, fixture.dispatcher.fencedRoutesCount(), "a rota restaurada também sai do contador");
        assertEquals(ErrorCode.FENCED, refusal(context, 3L), "e grava a recusa de novo ao sair");
    }

    @Test
    void epocaMaiorQueADaRecusaEAdmitida() {
        fenceAndEvict();
        context.epoch(10L);
        fixture.write(context, K, 2L);
        fixture.flush(K);
        assertEquals(Map.of(2L, 10L), fixture.nodes.acceptedEpochs(K));
    }

    @Test
    void semAEntradaDoCacheEnviaEONoRecusa() {
        fenceAndEvict();
        cache.entries.clear();

        fixture.write(context, K, 2L);

        Await.untilTrue("o nó recusa de novo", AWAIT, () -> fixture.dispatcher.fenced() == 2L);
        assertEquals(Map.of(), fixture.nodes.acceptedEpochs(K));
    }

    @Test
    void semCacheConfiguradoORetornoEDoNo() {
        fixture.dispatcher.routeCache(null);
        fenceAndEvict();
        fixture.write(context, K, 2L);
        Await.untilTrue("o nó recusa de novo", AWAIT, () -> fixture.dispatcher.fenced() == 2L);
    }

    @Test
    void recusaDeOutraGeracaoNaoVale() {
        cache.routeRetired(K, A, "g0", ErrorCode.FENCED, 50L);
        fixture.write(context, K, 1L);
        fixture.flush(K);
        assertEquals(Map.of(1L, 5L), fixture.nodes.acceptedEpochs(K));
    }

    /** O nó põe a série em quarentena no próximo lote; {@code terminals} é o total de avisos depois dele. */
    private void quarantine(FakeWriterContext writer, long ts, int terminals) {
        fixture.rpc.respondNext((command, body) ->
                new WriteBatchResponse(Map.of(K, SeriesStatus.QUARANTINED), Map.of(), Map.of()));
        fixture.write(writer, K, ts);
        Await.untilTrue("quarentena", AWAIT, () -> writer.terminals().size() == terminals);
    }

    @Test
    void quarentenaRestauradaNaoVoltaAoCacheComoNova() {
        FakeWriterContext direct = new FakeWriterContext().unpinned();
        quarantine(direct, 1L, 1);
        collectAndEvict(1L);
        assertEquals(1, cache.quarantinesRecorded.get());
        int calls = fixture.nodes.calls();

        for (long ts = 2L; ts < 7L; ts++) {
            assertEquals(ErrorCode.QUARANTINED, refusal(direct, ts));
            fixture.evict();
        }
        assertEquals(1, cache.quarantinesRecorded.get(), "o prazo do cache não recomeça");
        assertEquals(calls, fixture.nodes.calls(), "nada foi enviado");

        // Vencida, a escrita vai ao nó; se ele recusa outra vez, a recusa é nova.
        cache.expireRefusal(K);
        quarantine(direct, 7L, 2);
        collectAndEvict(1L);
        assertEquals(2, cache.quarantinesRecorded.get());
        assertEquals(ErrorCode.QUARANTINED, refusal(direct, 8L));
    }

    @Test
    void quarentenaVencidaNoCacheParaDeRecusarSobEscritaContinua() {
        FakeWriterContext direct = new FakeWriterContext().unpinned();
        quarantine(direct, 1L, 1);
        collectAndEvict(1L);
        // Nenhuma varredura daqui em diante: só o vencimento no cache pode encerrar a recusa.
        for (long ts = 2L; ts < 50L; ts++) {
            assertEquals(ErrorCode.QUARANTINED, refusal(direct, ts));
        }

        cache.expireRefusal(K);
        fixture.write(direct, K, 50L);
        fixture.flush(K);

        assertEquals(Map.of(50L, 0L), fixture.nodes.acceptedEpochs(K));
    }

    @Test
    void escritaRecusadaNaoMantemVivaARotaEmQuarentena() {
        FakeWriterContext direct = new FakeWriterContext().unpinned();
        quarantine(direct, 1L, 1);
        assertEquals(1L, fixture.markFailures());
        Duration ttl = Duration.ofSeconds(30);
        fixture.limits(ttl, Integer.MAX_VALUE);
        assertEquals(0, fixture.evict(), "a conclusão do lote é a última atividade");

        fixture.clock.advance(ttl.dividedBy(2));
        assertEquals(ErrorCode.QUARANTINED, refusal(direct, 2L));
        assertEquals(0, fixture.evict());
        fixture.clock.advance(ttl.dividedBy(2));
        assertEquals(ErrorCode.QUARANTINED, refusal(direct, 3L));

        assertEquals(1, fixture.evict(), "as escritas recusadas não contam como atividade");
        assertEquals(1, cache.quarantinesRecorded.get());
    }

    @Test
    void quarentenaDaCopiaDeOutroDonoNaoRecusaAEscritaDireta() {
        FakeWriterContext direct = new FakeWriterContext().unpinned();
        cache.routeRetired(K, B, GEN, ErrorCode.QUARANTINED, 0L);
        assertEquals(ErrorCode.QUARANTINED, assertThrows(NgrrdClusterException.class,
                () -> fixture.write(direct, B, K, 1L)).code(), "no dono da cópia em quarentena");

        fixture.write(direct, A, K, 2L);
        fixture.flush(K);

        assertEquals(Map.of(2L, 0L), fixture.nodes.acceptedEpochs(K));
        assertEquals(1, fixture.nodes.batchesTo(A).size());
    }

    @Test
    void quarentenaVoltaParaAEscritaDiretaENaoParaOHandleReaberto() {
        FakeWriterContext direct = new FakeWriterContext().unpinned();
        quarantine(direct, 1L, 1);
        collectAndEvict(1L);
        assertEquals(ErrorCode.QUARANTINED, cache.get(K).refusalCode());

        assertEquals(ErrorCode.QUARANTINED, refusal(direct, 2L));
        assertEquals(0, fixture.nodes.batches.size(), "nada foi enviado");
        assertFalse(fixture.dispatcher.hasRoute(K), "a quarentena do cache recusa sem criar rota");

        // Um handle que ainda admite abriu a série depois da quarentena.
        fixture.write(context, K, 3L);
        fixture.flush(K);
        assertEquals(Map.of(3L, 5L), fixture.nodes.acceptedEpochs(K));
    }

    @Test
    void lapideDaGeracaoRecusaAEscritaDiretaSemCriarRotaENaoOHandleReaberto() {
        cache.tombstone(K, GEN);
        assertEquals(ErrorCode.SERIES_DELETED, refusal(new FakeWriterContext().unpinned(), 1L));
        assertFalse(fixture.dispatcher.hasRoute(K));

        // Um handle que ainda admite abriu a série depois da lápide.
        fixture.write(context, K, 2L);
        fixture.flush(K);
        assertEquals(Map.of(2L, 5L), fixture.nodes.acceptedEpochs(K));
    }

    @Test
    void geracaoApagadaNaoVaiParaOCache() {
        fixture.rpc.respondNext((command, body) ->
                new WriteBatchResponse(Map.of(K, SeriesStatus.SERIES_DELETED), Map.of(), Map.of()));
        fixture.write(context, K, 1L);
        Await.untilTrue("série apagada", AWAIT, () -> !context.terminals().isEmpty());
        collectAndEvict(1L);
        assertNull(cache.get(K), "a lápide é de quem confirma a remoção");
    }

    @Test
    void falhaDoCacheNaoSeguraARota() {
        fixture.dispatcher.routeCache(new RouteCache() {
            @Override
            public RouteEntry get(String seriesKey) {
                return null;
            }

            @Override
            public void routeRetired(String seriesKey, String ownerNodeId, String generationId, ErrorCode refusalCode,
                    long refusalEpoch) {
                throw new IllegalStateException("falha simulada do cache");
            }
        });
        fixture.write(context, K, 1L);
        fixture.flush(K);
        assertEquals(1, fixture.evict());
        assertFalse(fixture.dispatcher.hasRoute(K));
    }
}
