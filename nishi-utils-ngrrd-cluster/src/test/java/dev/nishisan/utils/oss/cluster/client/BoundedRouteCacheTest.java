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
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Teto, LRU, precedência entre líder, dica e lápide, e recusas do cache de rotas (8.17, §4.2). */
class BoundedRouteCacheTest {

    private static final String KEY = "series-1";

    private final ManualClock clock = new ManualClock(100_000L);
    private final BoundedRouteCache cache = new BoundedRouteCache(1_000, clock);

    /** Relógio que só anda quando o teste manda. */
    private static final class ManualClock extends Clock {
        private final AtomicLong now;

        private ManualClock(long start) {
            this.now = new AtomicLong(start);
        }

        private void advance(long ms) {
            now.addAndGet(ms);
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
            return Instant.ofEpochMilli(now.get());
        }

        @Override
        public long millis() {
            return now.get();
        }
    }

    private static SeriesPlacement placement(String owner, String generation, long updatedAt) {
        return new SeriesPlacement(owner, null, PlacementState.ACTIVE, null, 1L, updatedAt, "geo-1", false, "def-1",
                generation, null);
    }

    /** Resposta do líder a uma pergunta feita agora, com o relógio andando 1 ms até a resposta. */
    private RouteEntry leaderSays(BoundedRouteCache target, String key, SeriesPlacement placement) {
        clock.advance(1);
        long asked = target.now();
        return target.leaderAnswered(key, placement, asked);
    }

    // ------------------------------------------------------------ teto e LRU

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 63, 64, 65, 127, 128, 200, 4_095, 4_096, 5_000})
    void totalNuncaPassaDoTetoEOcupaTodoOTeto(int maxEntries) {
        BoundedRouteCache bounded = new BoundedRouteCache(maxEntries, clock);
        int inserted = maxEntries * 4 + 200;
        int step = Math.max(1, inserted / 50);
        for (int i = 0; i < inserted; i++) {
            bounded.leaderAnswered("s-" + i, placement("n1", "g", 1L), clock.millis());
            if (i % step == 0) {
                assertTrue(bounded.size() <= maxEntries, "passou do teto com " + (i + 1) + " séries");
            }
        }

        assertEquals(maxEntries, bounded.size());
        assertEquals(inserted - maxEntries, bounded.evicted());
    }

    @Test
    void despejaAMenosUsada() {
        BoundedRouteCache small = new BoundedRouteCache(3, clock);
        for (String key : List.of("a", "b", "c")) {
            leaderSays(small, key, placement("n1", "g", 1L));
        }
        assertNotNull(small.get("a"), "a leitura renova o uso");

        leaderSays(small, "d", placement("n1", "g", 1L));

        assertNull(small.get("b"), "b é a menos usada");
        for (String key : List.of("a", "c", "d")) {
            assertNotNull(small.get(key), key);
        }
        assertEquals(1, small.evicted());
    }

    @Test
    void regravarUmaSerieNaoDespeja() {
        BoundedRouteCache single = new BoundedRouteCache(1, clock);
        leaderSays(single, KEY, placement("n1", "g", 1L));
        leaderSays(single, KEY, placement("n2", "g", 2L));

        assertEquals("n2", single.get(KEY).ownerNodeId());
        assertEquals(0, single.evicted());
    }

    @Test
    void lapidesContamNoTeto() {
        BoundedRouteCache small = new BoundedRouteCache(2, clock);
        for (int i = 0; i < 10; i++) {
            small.noteDeleted("s-" + i, "g");
        }
        assertEquals(2, small.size());
    }

    @Test
    void donoDefinicaoEGeometriaSaoAMesmaInstancia() {
        RouteEntry first = leaderSays(cache, "a", placement(new String("n1"), "g1", 1L));
        SeriesPlacement copy = new SeriesPlacement(new String("n1"), null, PlacementState.ACTIVE, null, 1L, 1L,
                new String("geo-1"), false, new String("def-1"), "g2", null);
        RouteEntry second = leaderSays(cache, "b", copy);

        assertSame(first.ownerNodeId(), second.ownerNodeId());
        assertSame(first.definitionName(), second.definitionName());
        assertSame(first.geometryId(), second.geometryId());
    }

    @Test
    void dicionarioDeInternalizacaoTemTeto() {
        for (int i = 0; i < BoundedRouteCache.MAX_INTERNED * 3; i++) {
            cache.leaderAnswered("s", placement("node-" + i, "g", 1L), clock.millis());
            assertTrue(cache.internedCount() <= BoundedRouteCache.MAX_INTERNED);
        }
    }

    // ------------------------------------------------------------ dica contra resposta do líder (#177)

    @Test
    void dicaContrariaPerdeParaRespostaDoLiderPorDoisSegundos() {
        leaderSays(cache, KEY, placement("n1", "g1", 50L));

        clock.advance(1_999);
        assertTrue(cache.noteOwner(KEY, "n2"));
        assertEquals("n1", cache.get(KEY).ownerNodeId(), "menos de 2 s: vale o líder");

        clock.advance(1);
        assertTrue(cache.noteOwner(KEY, "n2"));
        RouteEntry hint = cache.get(KEY);
        assertEquals("n2", hint.ownerNodeId(), "com 2 s, a dica volta a valer");
        assertFalse(hint.authoritative());
        assertEquals(50L, hint.updatedAtEpochMs(), "carimbo da entrada conhecida, não o do relógio");
        assertEquals("g1", hint.generationId());
        assertEquals("def-1", hint.definitionName());
        assertEquals("geo-1", hint.geometryId());
    }

    @Test
    void dicaQueConfirmaOLiderMantemAEntradaAutoritativa() {
        RouteEntry confirmed = leaderSays(cache, KEY, placement("n1", "g1", 50L));
        clock.advance(60_000);

        cache.noteOwner(KEY, "n1");

        assertSame(confirmed, cache.get(KEY));
    }

    @Test
    void dicaSemNadaConhecidoNaoViraEntrada() {
        assertFalse(cache.noteOwner(KEY, "n2"), "sem geração não há rota para escrever");
        assertNull(cache.get(KEY));
    }

    @Test
    void dicaSobreDicaSegueAMaisRecente() {
        leaderSays(cache, KEY, placement("n1", "g1", 50L));
        clock.advance(5_000);
        cache.noteOwner(KEY, "n2");
        cache.noteOwner(KEY, "n3");

        assertEquals("n3", cache.get(KEY).ownerNodeId(), "só a resposta do líder tem retenção");
    }

    @Test
    void respostaDoLiderVenceDicaGravadaDuranteAConsulta() {
        leaderSays(cache, KEY, placement("n1", "g1", 50L));
        clock.advance(5_000);
        long asked = cache.now();
        clock.advance(10);
        cache.noteOwner(KEY, "n9");
        clock.advance(10);

        cache.leaderAnswered(KEY, placement("n2", "g1", 40L), asked);

        assertEquals("n2", cache.get(KEY).ownerNodeId());
        assertTrue(cache.get(KEY).authoritative());
    }

    @Test
    void relogioQueVoltaNaoPrendeARetencao() {
        leaderSays(cache, KEY, placement("n1", "g1", 50L));
        clock.advance(-60_000);

        cache.noteOwner(KEY, "n2");

        assertEquals("n2", cache.get(KEY).ownerNodeId());
    }

    // ------------------------------------------------------------ respostas do líder que se cruzam

    @Test
    void entreRespostasCruzadasFicaADeCarimboMaior() {
        long askedFirst = cache.now();
        clock.advance(10);
        RouteEntry newer = leaderSays(cache, KEY, placement("n2", "g1", 90L));
        clock.advance(10);

        RouteEntry effective = cache.leaderAnswered(KEY, placement("n1", "g1", 80L), askedFirst);

        assertSame(newer, effective, "quem perguntou antes também recebe a resposta mais nova");
        assertSame(newer, cache.get(KEY));
    }

    @Test
    void respostaAPerguntaPosteriorVenceMesmoComCarimboMenor() {
        leaderSays(cache, KEY, placement("n2", "g1", 90L));

        // Líder novo com o relógio atrasado: a pergunta é posterior, então a resposta vale.
        leaderSays(cache, KEY, placement("n1", "g1", 80L));

        assertEquals("n1", cache.get(KEY).ownerNodeId());
    }

    @Test
    void ausenciaRemoveAEntradaMasNaoARespostaGravadaDepoisDaPergunta() {
        leaderSays(cache, KEY, placement("n1", "g1", 50L));
        assertNull(leaderSays(cache, KEY, null));
        assertNull(cache.get(KEY));

        long asked = cache.now();
        clock.advance(10);
        leaderSays(cache, KEY, placement("n1", "g2", 60L));
        cache.leaderAnswered(KEY, null, asked);
        assertEquals("g2", cache.get(KEY).generationId(), "criada depois da pergunta");
    }

    @Test
    void migracaoNaoEntraNoCacheESoDesmenteOutraGeracao() {
        SeriesPlacement migrating = SeriesPlacement.migrating(placement("n1", "g1", 50L), "n2", "mig-1", 60L);

        RouteEntry route = leaderSays(cache, KEY, migrating);
        assertEquals("n1", route.ownerNodeId());
        assertFalse(route.authoritative());
        assertNull(cache.get(KEY));

        RouteEntry known = leaderSays(cache, KEY, placement("n1", "g1", 50L));
        leaderSays(cache, KEY, migrating);
        assertSame(known, cache.get(KEY), "mesma geração: a entrada conhecida fica");

        leaderSays(cache, KEY, placement("n1", "g0", 50L));
        leaderSays(cache, KEY, migrating);
        assertNull(cache.get(KEY), "outra geração: a entrada está desmentida");
    }

    @Test
    void exclusaoEmCursoNaoEntraNoCacheETiraAEntradaDaGeracao() {
        SeriesPlacement deleting = placement("n1", "g1", 60L).withDeletion(deletion(), 60L);
        leaderSays(cache, KEY, placement("n1", "g1", 50L));

        assertNull(leaderSays(cache, KEY, deleting));
        assertNull(cache.get(KEY));
    }

    // ------------------------------------------------------------ lápide

    @Test
    void lapideNaoCedeANadaDaMesmaGeracao() {
        leaderSays(cache, KEY, placement("n1", "g1", 50L));
        cache.noteDeleted(KEY, "g1");
        clock.advance(60_000);

        leaderSays(cache, KEY, placement("n1", "g1", 99L));
        assertDeleted("g1");
        cache.noteOwner(KEY, "n2");
        assertDeleted("g1");
        cache.routeRetired(KEY, "n1", "g1", null, 0L);
        assertDeleted("g1");
        cache.invalidate(KEY);
        assertDeleted("g1");
    }

    @Test
    void lapideSaiComOutraGeracaoOuAusenciaNoLider() {
        cache.noteDeleted(KEY, "g1");
        leaderSays(cache, KEY, placement("n1", "g2", 60L));
        assertEquals("g2", cache.get(KEY).generationId());
        assertEquals(RouteEntry.State.ACTIVE, cache.get(KEY).state());

        cache.noteDeleted(KEY, "g2");
        leaderSays(cache, KEY, null);
        assertNull(cache.get(KEY));
    }

    @Test
    void respostaAnteriorALapideNaoATira() {
        long asked = cache.now();
        clock.advance(10);
        cache.noteDeleted(KEY, "g2");
        clock.advance(10);

        cache.leaderAnswered(KEY, placement("n1", "g1", 50L), asked);
        assertDeleted("g2");
        cache.leaderAnswered(KEY, null, asked);
        assertDeleted("g2");
        assertTrue(cache.deletedSince(KEY, "g2", asked));
        assertFalse(cache.deletedSince(KEY, "g1", asked));
        assertFalse(cache.deletedSince(KEY, "g2", cache.now()));
    }

    @Test
    void exclusaoDeGeracaoAntigaNaoDerrubaAEntradaNova() {
        RouteEntry current = leaderSays(cache, KEY, placement("n1", "g2", 60L));
        cache.noteDeleted(KEY, "g1");
        assertSame(current, cache.get(KEY));
    }

    @Test
    void exclusaoSemGeracaoSoDescartaAEntrada() {
        leaderSays(cache, KEY, placement("n1", "g2", 60L));
        cache.noteDeleted(KEY, null);
        assertNull(cache.get(KEY));
    }

    @Test
    void descarteCondicionalSoTiraAEntradaQueFoiLida() {
        RouteEntry current = leaderSays(cache, KEY, placement("n1", "g2", 60L));

        cache.invalidateIfUnchanged(KEY, "n2", "g2", 60L);
        cache.invalidateIfUnchanged(KEY, "n1", "g1", 60L);
        cache.invalidateIfUnchanged(KEY, "n1", "g2", 59L);
        assertSame(current, cache.get(KEY));

        cache.invalidateIfUnchanged(KEY, "n1", "g2", 60L);
        assertNull(cache.get(KEY));

        cache.noteDeleted(KEY, "g2");
        cache.invalidateIfUnchanged(KEY, null, "g2", 0L);
        assertDeleted("g2");
    }

    private void assertDeleted(String generation) {
        RouteEntry entry = cache.get(KEY);
        assertNotNull(entry);
        assertEquals(RouteEntry.State.DELETED, entry.state());
        assertEquals(generation, entry.generationId());
    }

    // ------------------------------------------------------------ rota que saiu e recusas

    @Test
    void rotaQueSaiSemEntradaGravaDica() {
        cache.routeRetired(KEY, "n1", "g1", null, 0L);

        RouteEntry entry = cache.get(KEY);
        assertEquals("n1", entry.ownerNodeId());
        assertEquals("g1", entry.generationId());
        assertFalse(entry.authoritative());
        assertFalse(entry.hasRefusal());
        assertNull(entry.definitionName());
    }

    @Test
    void rotaQueSaiMantemAEntradaDaMesmaGeracaoESoAtualizaARecusa() {
        RouteEntry before = leaderSays(cache, KEY, placement("n1", "g1", 50L));
        cache.routeRetired(KEY, "n9", "g1", null, 0L);
        assertSame(before, cache.get(KEY));

        cache.routeRetired(KEY, "n9", "g1", ErrorCode.FENCED, 7L);

        RouteEntry after = cache.get(KEY);
        assertEquals(new RouteEntry("n1", "g1", 50L, true, before.storedAtMs(), RouteEntry.State.ACTIVE, "def-1",
                "geo-1", ErrorCode.FENCED, 7L), after);
    }

    @Test
    void entreDuasCercasFicaADeEpocaMaiorESaidaSemRecusaNaoApaga() {
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.FENCED, 7L);
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.FENCED, 5L);
        assertEquals(7L, cache.get(KEY).refusalEpoch());
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.FENCED, 9L);
        assertEquals(9L, cache.get(KEY).refusalEpoch());
        cache.routeRetired(KEY, "n1", "g1", null, 0L);
        assertEquals(ErrorCode.FENCED, cache.get(KEY).refusalCode());
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        assertEquals(ErrorCode.QUARANTINED, cache.get(KEY).refusalCode());
    }

    @Test
    void rotaDeOutraGeracaoNaoMudaAEntrada() {
        RouteEntry current = leaderSays(cache, KEY, placement("n1", "g2", 60L));
        cache.routeRetired(KEY, "n9", "g1", ErrorCode.FENCED, 7L);
        assertSame(current, cache.get(KEY));
    }

    @Test
    void cercaSobreviveATrocaDeDonoNaGeracaoEQuarentenaNao() {
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.FENCED, 7L);
        cache.noteOwner(KEY, "n2");
        assertEquals(7L, cache.get(KEY).refusalEpoch());
        leaderSays(cache, KEY, placement("n3", "g1", 60L));
        assertEquals(ErrorCode.FENCED, cache.get(KEY).refusalCode());
        assertEquals(7L, cache.get(KEY).refusalEpoch());
        leaderSays(cache, KEY, placement("n3", "g2", 70L));
        assertFalse(cache.get(KEY).hasRefusal(), "a cerca é da geração anterior");

        cache.routeRetired(KEY, "n3", "g2", ErrorCode.QUARANTINED, 0L);
        leaderSays(cache, KEY, placement("n3", "g2", 70L));
        assertFalse(cache.get(KEY).hasRefusal(), "a quarentena pode ter sido resolvida");
    }

    @Test
    void quarentenaGuardadaVenceEmSessentaSegundos() {
        RouteEntry before = leaderSays(cache, KEY, placement("n1", "g1", 50L));
        clock.advance(5_000);
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);

        clock.advance(59_999);
        assertEquals(ErrorCode.QUARANTINED, cache.get(KEY).refusalCode());
        assertEquals(ErrorCode.QUARANTINED, cache.lookup(KEY).refusalCode());

        clock.advance(1);
        assertEquals(before, cache.lookup(KEY), "a mesma entrada, sem a recusa");
        assertEquals(before, cache.get(KEY));

        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        clock.advance(59_999);
        assertTrue(cache.get(KEY).hasRefusal(), "a recusa nova do nó tem prazo próprio");
    }

    @Test
    void quarentenaRepetidaNaoRenovaOPrazo() {
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        clock.advance(40_000);
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        clock.advance(20_000);

        assertFalse(cache.get(KEY).hasRefusal(), "a rota devolvia a recusa que recebeu do cache");
    }

    @Test
    void quarentenaNaoFicaPresaComORelogioDeVoltaECercaNaoVence() {
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        cache.routeRetired("cercada", "n1", "g1", ErrorCode.FENCED, 7L);
        clock.advance(-1);
        assertFalse(cache.get(KEY).hasRefusal());

        clock.advance(Duration.ofDays(30).toMillis());
        assertEquals(7L, cache.get("cercada").refusalEpoch());
    }

    @Test
    void quarentenaDoDonoAntigoNaoMarcaODonoNovo() {
        RouteEntry current = leaderSays(cache, KEY, placement("n2", "g1", 50L));

        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        assertSame(current, cache.get(KEY));

        cache.routeRetired(KEY, "n2", "g1", ErrorCode.QUARANTINED, 0L);
        assertTrue(cache.get(KEY).hasRefusal());
    }

    @Test
    void aberturaDevolveOQueFicouNoCache() {
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.FENCED, 7L);
        clock.advance(10);
        RouteEntry fenced = cache.opened(KEY, "n1", "g1", 10L, true, "def-1", "geo-1", cache.now());
        assertSame(fenced, cache.get(KEY));
        assertEquals(7L, fenced.refusalEpoch());

        long asked = cache.now();
        clock.advance(10);
        RouteEntry newer = leaderSays(cache, KEY, placement("n2", "g2", 90L));
        assertSame(newer, cache.opened(KEY, "n1", "g1", 10L, true, "def-1", "geo-1", asked));
        assertSame(newer, cache.get(KEY));
    }

    @Test
    void serieAbertaPassaALevarADefinicaoDoPedido() {
        leaderSays(cache, KEY, placement("n1", "g1", 50L));
        clock.advance(1);
        cache.opened(KEY, "n1", "g1", 50L, true, "def-2", "geo-2", cache.now());

        assertEquals("def-2", cache.get(KEY).definitionName());
        assertEquals("geo-2", cache.get(KEY).geometryId());
    }

    // ------------------------------------------------------------ contadores e aviso

    @Test
    void consultaDaAdmissaoContaAcertoEErroELapideEErro() {
        assertNull(cache.lookup(KEY));
        leaderSays(cache, KEY, placement("n1", "g1", 50L));
        assertNotNull(cache.lookup(KEY));
        cache.noteDeleted(KEY, "g1");
        assertNull(cache.lookup(KEY));
        cache.get(KEY);

        assertEquals(1, cache.hits());
        assertEquals(2, cache.misses());
    }

    @Test
    void avisoDeCachePequenoSaiComErrosEDespejosNaJanelaENoMaximoUmACadaDezMinutos() {
        BoundedRouteCache small = new BoundedRouteCache(2, clock);
        try (LogCapture log = new LogCapture()) {
            missesWithEvictions(small);
            assertEquals(0, log.count(), "a janela ainda não fechou");

            clock.advance(60_000);
            small.lookup("x");
            assertEquals(1, log.count());
            assertEquals(Level.WARNING, log.records.get(0).getLevel());

            missesWithEvictions(small);
            clock.advance(60_000);
            small.lookup("x");
            assertEquals(1, log.count(), "menos de 10 min depois do primeiro");

            clock.advance(540_000);
            small.lookup("x");
            missesWithEvictions(small);
            clock.advance(60_000);
            small.lookup("x");
            assertEquals(2, log.count());
        }
    }

    @Test
    void semDespejoOuComPoucosErrosNaoHaAviso() {
        BoundedRouteCache small = new BoundedRouteCache(2, clock);
        try (LogCapture log = new LogCapture()) {
            for (int i = 0; i < 10; i++) {
                cache.lookup("ausente-" + i);
            }
            clock.advance(60_000);
            cache.lookup("ausente");
            assertEquals(0, log.count(), "cache frio, sem despejo");

            // 20% exatos de erro: 2 erros e 8 acertos, com despejo.
            small.lookup("x");
            for (String key : List.of("a", "b", "c")) {
                leaderSays(small, key, placement("n1", "g", 1L));
            }
            small.lookup("ausente");
            for (int i = 0; i < 8; i++) {
                assertNotNull(small.lookup("c"));
            }
            // A janela de small começou antes dos 60 s de cima: a primeira consulta a fechou só com zeros.
            clock.advance(60_000);
            small.lookup("c");
            assertTrue(small.evicted() > 0);
            assertEquals(0, log.count(), "20% não é mais de 20%");
        }
    }

    private void missesWithEvictions(BoundedRouteCache target) {
        for (int i = 0; i < 10; i++) {
            target.lookup("s-" + i);
            target.leaderAnswered("s-" + i, placement("n1", "g", 1L), clock.millis());
        }
    }

    // ------------------------------------------------------------ concorrência

    @Test
    @Timeout(60)
    void operacoesConcorrentesRespeitamOTetoEOsContadores() throws Exception {
        int threads = 8;
        int operations = 20_000;
        BoundedRouteCache shared = new BoundedRouteCache(500, clock);
        CyclicBarrier start = new CyclicBarrier(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> tasks = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                tasks.add(pool.submit(() -> {
                    start.await();
                    ThreadLocalRandom random = ThreadLocalRandom.current();
                    for (int i = 0; i < operations; i++) {
                        String key = "s-" + random.nextInt(2_000);
                        shared.lookup(key);
                        switch (random.nextInt(5)) {
                            case 0 -> shared.noteOwner(key, "n" + random.nextInt(3));
                            case 1 -> shared.noteDeleted(key, "g");
                            case 2 -> shared.routeRetired(key, "n1", "g", ErrorCode.FENCED, random.nextInt(9));
                            case 3 -> shared.invalidate(key);
                            default -> shared.leaderAnswered(key, placement("n1", "g2", 1L), shared.now());
                        }
                        if (i % 500 == 0) {
                            assertTrue(shared.size() <= 500);
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> task : tasks) {
                task.get();
            }
        } finally {
            pool.shutdownNow();
        }
        assertTrue(shared.size() <= 500);
        assertEquals((long) threads * operations, shared.hits() + shared.misses());
    }

    @Test
    @Timeout(60)
    void exclusaoEmCorridaComRespostaDaMesmaGeracaoSempreTerminaEmLapide() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        CyclicBarrier start = new CyclicBarrier(2);
        try {
            for (int i = 0; i < 5_000; i++) {
                String key = "s-" + i;
                long asked = cache.now();
                Future<?> answer = pool.submit(() -> {
                    start.await();
                    return cache.leaderAnswered(key, placement("n1", "g1", 50L), asked);
                });
                start.await();
                cache.noteDeleted(key, "g1");
                answer.get();
                assertEquals(RouteEntry.State.DELETED, cache.get(key).state());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static SeriesDeletion deletion() {
        return new SeriesDeletion("op-1", 0L, List.of("n1"), false);
    }

    /** Captura os avisos de {@link BoundedRouteCache}. */
    private static final class LogCapture extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(BoundedRouteCache.class.getName());
        private final List<LogRecord> records = new CopyOnWriteArrayList<>();

        private LogCapture() {
            logger.addHandler(this);
        }

        private int count() {
            return records.size();
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getMessage().contains("NGRRD_CLIENT_ROUTE_CACHE_UNDERSIZED")) {
                records.add(record);
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
