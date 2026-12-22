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

import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.cluster.api.DefinitionRef;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.client.RouteResolver.OpenBudget;
import dev.nishisan.utils.oss.cluster.client.RouteResolver.OpenedRoute;
import dev.nishisan.utils.oss.cluster.client.RouteResolver.RouteRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Resolução de rotas da escrita direta (8.17, §3.4): agrupamento, uma resolução por chave, criação e falhas. */
@Timeout(60)
class RouteResolverTest {

    private static final String KEY = "series-1";
    private static final Duration LONG = Duration.ofSeconds(30);
    private static final DefinitionRef DEF = new FakeDefinition("def-1", "geo-1");
    private static final DefinitionRef OTHER_DEF = new FakeDefinition("def-2", "geo-2");
    private static final RouteRequest CREATE = request(DEF, true, 0L);
    private static final RouteRequest NO_CREATE = request(DEF, false, 0L);

    /** Avanço do relógio do resolvedor sobre o real: faz um prazo vencer sem esperar por ele. */
    private final AtomicLong skippedMs = new AtomicLong();
    private final Clock clock = new Clock() {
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
            return Instant.ofEpochMilli(System.currentTimeMillis() + skippedMs.get());
        }
    };
    private final BoundedRouteCache cache = new BoundedRouteCache(10_000, clock);
    private final ExecutorService lookupPool = Executors.newCachedThreadPool();
    private final ExecutorService openPool = Executors.newFixedThreadPool(4);

    /** Catálogo do líder. */
    private final Map<String, SeriesPlacement> leader = new ConcurrentHashMap<>();
    private final List<List<String>> lookups = new CopyOnWriteArrayList<>();
    private final List<Duration> lookupWaits = new CopyOnWriteArrayList<>();
    private final List<String> places = new CopyOnWriteArrayList<>();
    private final List<OpenCall> opens = new CopyOnWriteArrayList<>();
    /** Roda na thread da consulta, depois de registrada e antes da resposta. */
    private volatile Runnable duringLookup = () -> { };
    private volatile RouteResolver.RoutePlacer placer = (key, request, maxWait) -> {
        SeriesPlacement placed = placement("n1", "g-new", request.definition());
        leader.put(key, placed);
        return placed;
    };
    private volatile RouteResolver.RouteOpener opener = (key, placement, request, budget) ->
            new OpenedRoute(placement.ownerNodeId(), placement.generationId());

    private RouteResolver resolver = resolver(100, Duration.ZERO, (full, linger) -> { });

    private record FakeDefinition(String definitionName, String geometryId) implements DefinitionRef {
        @Override
        public String hash() {
            return "hash-" + definitionName;
        }

        @Override
        public String seriesKey(Map<String, String> tags) {
            throw new UnsupportedOperationException();
        }
    }

    private record OpenCall(String seriesKey, String owner, RouteRequest request) {
    }

    private static RouteRequest request(DefinitionRef definition, boolean create, long epoch) {
        return new RouteRequest(definition, create, epoch, null, null);
    }

    private static SeriesPlacement placement(String owner, String generation, DefinitionRef definition) {
        return new SeriesPlacement(owner, null, PlacementState.ACTIVE, null, 1L, 10L, definition.geometryId(), false,
                definition.definitionName(), generation, null);
    }

    private static SeriesPlacement deleting(SeriesPlacement placement) {
        return placement.withDeletion(new SeriesDeletion("op-1", 0L, List.of("n1"), false), 20L);
    }

    private RouteResolver resolver(int batchSize, Duration linger, RouteResolver.LingerWait lingerWait) {
        return resolver(cache, lookupPool, batchSize, linger, lingerWait);
    }

    private RouteResolver resolver(BoundedRouteCache cache, Executor lookupExecutor, int batchSize, Duration linger,
            RouteResolver.LingerWait lingerWait) {
        return new RouteResolver(cache, this::lookup, (key, request, maxWait) -> {
            places.add(key);
            return placer.place(key, request, maxWait);
        }, (key, placement, request, budget) -> {
            opens.add(new OpenCall(key, placement.ownerNodeId(), request));
            return opener.open(key, placement, request, budget);
        }, lookupExecutor, openPool, new RetryPolicy(LONG, Duration.ofMillis(1), Duration.ofMillis(5)), clock,
                batchSize, linger, lingerWait);
    }

    /** Relógio de um cache que avisa a cada leitura, para agir no meio de uma chamada. */
    private final class HookedClock extends Clock {
        private volatile Runnable onRead = () -> { };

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
            onRead.run();
            return clock.instant();
        }
    }

    private Map<String, SeriesPlacement> lookup(Collection<String> keys, Duration maxWait) {
        Map<String, SeriesPlacement> found = new ConcurrentHashMap<>();
        for (String key : keys) {
            SeriesPlacement placement = leader.get(key);
            if (placement != null) {
                found.put(key, placement);
            }
        }
        lookups.add(List.copyOf(keys));
        lookupWaits.add(maxWait);
        duringLookup.run();
        return found;
    }

    @AfterEach
    void tearDown() {
        resolver.close();
        lookupPool.shutdownNow();
        openPool.shutdownNow();
    }

    /** Chamada em thread própria. */
    private static final class Call<T> {
        private final FutureTask<T> task;
        private final Thread thread;

        private Call(Supplier<T> body) {
            this.task = new FutureTask<>(body::get);
            this.thread = new Thread(task, "route-caller");
            this.thread.setDaemon(true);
            this.thread.start();
        }

        /** Espera a chamada ficar parada à espera do desfecho da resolução. */
        private Call<T> awaitWaiting() {
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (thread.getState() != Thread.State.TIMED_WAITING) {
                assertFalse(task.isDone(), "terminou sem esperar");
                assertTrue(System.nanoTime() < limit, "a chamada não chegou à espera");
                Thread.onSpinWait();
            }
            return this;
        }

        private T get() throws Exception {
            return task.get(30, TimeUnit.SECONDS);
        }

        private <E extends Throwable> E failure(Class<E> type) {
            ExecutionException e = assertThrows(ExecutionException.class, this::get);
            return assertInstanceOf(type, e.getCause());
        }
    }

    private Call<RouteEntry> call(String key, RouteRequest request) {
        return new Call<>(() -> resolver.resolve(key, request, LONG));
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** Segura a primeira consulta ao líder até {@code release}; as seguintes passam. */
    private CountDownLatch holdFirstLookup(CountDownLatch entered) {
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        duringLookup = () -> {
            if (calls.getAndIncrement() == 0) {
                entered.countDown();
                await(release);
            }
        };
        return release;
    }

    // ------------------------------------------------------------ caminho comum

    @Test
    void serieExistenteEntraNoCacheEAProximaNaoConsulta() {
        leader.put(KEY, placement("n1", "g1", DEF));

        RouteEntry first = resolver.resolve(KEY, CREATE, LONG);
        RouteEntry second = resolver.resolve(KEY, NO_CREATE, LONG);

        assertEquals("n1", first.ownerNodeId());
        assertEquals("g1", first.generationId());
        assertTrue(first.authoritative());
        assertSame(first, second, "outro pedido com a mesma definição usa o acerto");
        assertEquals(List.of(List.of(KEY)), lookups);
        assertTrue(opens.isEmpty());
        assertEquals(1, resolver.lookupBatches());
        assertEquals(1, resolver.lookupKeys());
        assertEquals(1, cache.hits());
        assertEquals(1, cache.misses());
        assertEquals(0, resolver.inFlight());
    }

    // ------------------------------------------------------------ uma resolução por chave

    @Test
    void chamadasSimultaneasDaMesmaChaveCompartilhamAResolucao() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = holdFirstLookup(entered);
        leader.put(KEY, placement("n1", "g1", DEF));
        List<Call<RouteEntry>> calls = new ArrayList<>();
        calls.add(call(KEY, CREATE));
        await(entered);
        for (int i = 0; i < 7; i++) {
            calls.add(call(KEY, CREATE).awaitWaiting());
        }
        assertEquals(1, resolver.inFlight());
        release.countDown();

        RouteEntry route = calls.get(0).get();
        for (Call<RouteEntry> call : calls) {
            assertSame(route, call.get());
        }
        assertEquals(1, lookups.size());
        assertEquals(0, resolver.inFlight());
    }

    @Test
    void serieNovaPedidaPorVariosECriadaUmaVez() throws Exception {
        CountDownLatch opening = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        opener = (key, placement, request, budget) -> {
            opening.countDown();
            await(release);
            return new OpenedRoute(placement.ownerNodeId(), placement.generationId());
        };
        Call<RouteEntry> first = call(KEY, CREATE);
        await(opening);
        assertNull(cache.get(KEY), "nada no cache antes de o OPEN dar certo");
        Call<RouteEntry> second = call(KEY, CREATE).awaitWaiting();
        release.countDown();

        assertSame(first.get(), second.get());
        assertEquals(List.of(KEY), places);
        assertEquals(1, opens.size());
        assertEquals(1, resolver.created());
        assertSame(first.get(), cache.get(KEY));
    }

    @Test
    void ausenciaDeQuemNaoCriaNaoValeParaQuemCria() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = holdFirstLookup(entered);
        Call<RouteEntry> reader = call(KEY, NO_CREATE);
        await(entered);
        Call<RouteEntry> creator = call(KEY, CREATE).awaitWaiting();
        release.countDown();

        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED,
                reader.failure(SeriesNotFoundException.class).reason());
        assertEquals("g-new", creator.get().generationId());
        assertEquals(List.of(KEY), places);
    }

    @Test
    void recusaDaDefinicaoDeUmNaoValeParaOOutro() throws Exception {
        leader.put(KEY, placement("n1", "g1", DEF));
        CountDownLatch opening = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        opener = (key, placement, request, budget) -> {
            opening.countDown();
            await(release);
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "geometria diferente");
        };
        Call<RouteEntry> wrong = call(KEY, request(OTHER_DEF, true, 0L));
        await(opening);
        cache.invalidate(KEY);
        Call<RouteEntry> right = call(KEY, CREATE).awaitWaiting();
        release.countDown();

        assertEquals("geometria diferente", wrong.failure(NgrrdClusterException.class).getMessage());
        assertEquals("g1", right.get().generationId());
        assertEquals(1, opens.size(), "a definição certa não precisa de OPEN");
    }

    @Test
    void sucessoDeUmaDefinicaoNaoDispensaAConferenciaDaOutra() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = holdFirstLookup(entered);
        leader.put(KEY, placement("n1", "g1", DEF));
        opener = (key, placement, request, budget) -> {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "geometria diferente");
        };
        Call<RouteEntry> right = call(KEY, CREATE);
        await(entered);
        Call<RouteEntry> wrong = call(KEY, request(OTHER_DEF, true, 0L)).awaitWaiting();
        release.countDown();

        assertEquals("g1", right.get().generationId());
        assertEquals(ErrorCode.REMOTE_ERROR, wrong.failure(NgrrdClusterException.class).code());
        assertEquals(List.of(new OpenCall(KEY, "n1", request(OTHER_DEF, true, 0L))), opens);
    }

    @Test
    void cercaDaEpocaMenorNaoValeParaAMaior() throws Exception {
        CountDownLatch opening = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        opener = (key, placement, request, budget) -> {
            if (request.writerEpoch() == 5L) {
                opening.countDown();
                await(release);
                throw new NgrrdClusterException(ErrorCode.FENCED, "época 5 cercada");
            }
            return new OpenedRoute(placement.ownerNodeId(), placement.generationId());
        };
        RouteRequest older = request(DEF, true, 5L);
        Call<RouteEntry> first = call(KEY, older);
        await(opening);
        Call<RouteEntry> sameEpoch = call(KEY, older).awaitWaiting();
        Call<RouteEntry> newer = call(KEY, request(DEF, true, 7L)).awaitWaiting();
        release.countDown();

        assertEquals(ErrorCode.FENCED, first.failure(NgrrdClusterException.class).code());
        assertEquals(ErrorCode.FENCED, sameEpoch.failure(NgrrdClusterException.class).code());
        assertEquals("n1", newer.get().ownerNodeId());
    }

    // ------------------------------------------------------------ agrupamento

    @Test
    void chavesQueChegamDuranteAEsperaVaoNumaConsultaSo() throws Exception {
        CountDownLatch lingering = new CountDownLatch(1);
        CountDownLatch lingerOver = new CountDownLatch(1);
        AtomicReference<Duration> asked = new AtomicReference<>();
        resolver = resolver(100, Duration.ofMillis(7), (full, linger) -> {
            asked.set(linger);
            lingering.countDown();
            lingerOver.await();
        });
        Set<String> keys = new TreeSet<>();
        List<Call<RouteEntry>> calls = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String key = "s-" + i;
            keys.add(key);
            leader.put(key, placement("n1", "g", DEF));
            calls.add(call(key, CREATE));
        }
        await(lingering);
        for (Call<RouteEntry> call : calls) {
            call.awaitWaiting();
        }
        assertTrue(lookups.isEmpty());
        lingerOver.countDown();
        for (Call<RouteEntry> call : calls) {
            assertNotNull(call.get());
        }

        assertEquals(Duration.ofMillis(7), asked.get());
        assertEquals(1, lookups.size());
        assertEquals(keys, new TreeSet<>(lookups.get(0)));
        assertEquals(10, resolver.lookupKeys());
    }

    @Test
    void loteCheioNaoEsperaOLinger() throws Exception {
        // A espera só termina com o lote cheio: se o tamanho não a encerrasse, o teste estouraria o prazo.
        resolver = resolver(3, Duration.ofHours(1), (full, linger) -> full.await());
        List<Call<RouteEntry>> calls = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            leader.put("s-" + i, placement("n1", "g", DEF));
            calls.add(call("s-" + i, CREATE));
        }
        for (Call<RouteEntry> call : calls) {
            assertNotNull(call.get());
        }

        assertEquals(List.of(3, 3), lookups.stream().map(List::size).toList());
    }

    @Test
    void conjuntoDeChavesVaiEmLotesCheiosESemRepetir() {
        // Sem espera de agrupamento: os lotes só saem cheios se forem enchidos antes do disparo.
        resolver = resolver(4, Duration.ZERO, (full, linger) -> { });
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            keys.add("s-" + i);
            leader.put("s-" + i, placement("n1", "g", DEF));
        }
        keys.add("s-0");

        Map<String, RouteEntry> routes = resolver.resolveAll(keys, CREATE, LONG);

        assertEquals(10, routes.size());
        assertEquals(10, resolver.lookupKeys());
        assertEquals(List.of(keys.subList(0, 4), keys.subList(4, 8), keys.subList(8, 10)), lookups);
        assertEquals(routes, resolver.resolveAll(keys, CREATE, LONG));
        assertEquals(10, resolver.lookupKeys(), "a segunda vez sai do cache");
    }

    @Test
    void chavesNoCacheNaoOcupamLugarNoLoteDoConjuntoNemEleEsperaOAgrupamento() {
        // A espera do agrupamento só acabaria com o lote cheio: o último, incompleto, ficaria preso nela.
        resolver = resolver(3, Duration.ofHours(1), (full, linger) -> full.await());
        for (String key : List.of("a", "b", "c", "d", "e", "f")) {
            leader.put(key, placement("n1", "g", DEF));
        }
        cache.leaderAnswered("a", leader.get("a"), cache.now());
        cache.leaderAnswered("c", leader.get("c"), cache.now());

        assertEquals(6, resolver.resolveAll(List.of("a", "b", "c", "d", "e", "f"), CREATE, LONG).size());

        assertEquals(List.of(List.of("b", "d", "e"), List.of("f")), lookups);
    }

    @Test
    void prazoDaConsultaEOMaiorDoLote() throws Exception {
        CountDownLatch lingering = new CountDownLatch(1);
        CountDownLatch lingerOver = new CountDownLatch(1);
        resolver = resolver(100, Duration.ofMillis(1), (full, linger) -> {
            lingering.countDown();
            lingerOver.await();
        });
        leader.put("curta", placement("n1", "g", DEF));
        leader.put("longa", placement("n1", "g", DEF));
        Call<RouteEntry> hurried = new Call<>(() -> resolver.resolve("curta", CREATE, LONG));
        await(lingering);
        Call<RouteEntry> patient = new Call<>(() -> resolver.resolve("longa", CREATE, Duration.ofHours(1)))
                .awaitWaiting();
        lingerOver.countDown();

        assertNotNull(hurried.get());
        assertNotNull(patient.get());
        assertEquals(1, lookupWaits.size());
        assertTrue(lookupWaits.get(0).compareTo(Duration.ofMinutes(30)) > 0,
                "a chave de prazo curto não corta a consulta da outra: " + lookupWaits.get(0));
    }

    @Test
    void falhaDeUmaChaveDoConjuntoNaoImpedeAsOutras() {
        leader.put("a", placement("n1", "g", DEF));
        leader.put("c", placement("n1", "g", DEF));

        SeriesNotFoundException failure = assertThrows(SeriesNotFoundException.class,
                () -> resolver.resolveAll(List.of("a", "b", "c"), NO_CREATE, LONG));

        assertEquals("b", failure.seriesKey());
        assertNotNull(cache.get("a"));
        assertNotNull(cache.get("c"));
    }

    @Test
    void criacoesDeChavesDiferentesRodamEmParalelo() {
        // Quatro OPENs só passam juntos: em sequência, a barreira nunca abriria.
        CyclicBarrier together = new CyclicBarrier(4);
        opener = (key, placement, request, budget) -> {
            try {
                together.await(20, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            return new OpenedRoute(placement.ownerNodeId(), placement.generationId());
        };

        assertEquals(4, resolver.resolveAll(List.of("a", "b", "c", "d"), CREATE, LONG).size());
        assertEquals(4, resolver.created());
    }

    // ------------------------------------------------------------ o que não entra no cache

    @Test
    void migracaoDevolveODonoAtualSemGravar() {
        leader.put(KEY, SeriesPlacement.migrating(placement("n1", "g1", DEF), "n2", "mig-1", 20L));

        RouteEntry route = resolver.resolve(KEY, CREATE, LONG);

        assertEquals("n1", route.ownerNodeId());
        assertEquals("g1", route.generationId());
        assertFalse(route.authoritative());
        assertNull(cache.get(KEY));
        assertTrue(opens.isEmpty());
        resolver.resolve(KEY, CREATE, LONG);
        assertEquals(2, lookups.size(), "a próxima pergunta de novo");
    }

    @Test
    void migracaoDeOutraDefinicaoFazOpenESegueForaDoCache() {
        leader.put(KEY, SeriesPlacement.migrating(placement("n1", "g1", OTHER_DEF), "n2", "mig-1", 20L));
        opener = (key, placement, request, budget) -> new OpenedRoute("n2", placement.generationId());

        assertEquals("n2", resolver.resolve(KEY, CREATE, LONG).ownerNodeId());
        assertNull(cache.get(KEY));
    }

    @Test
    void exclusaoEmCursoSemCriacaoEsperaAteAAusencia() {
        leader.put(KEY, deleting(placement("n1", "g1", DEF)));
        duringLookup = () -> {
            if (lookups.size() == 3) {
                leader.remove(KEY);
            }
        };

        assertThrows(SeriesNotFoundException.class, () -> resolver.resolve(KEY, NO_CREATE, LONG));

        assertEquals(4, lookups.size());
        assertNull(cache.get(KEY));
        assertTrue(places.isEmpty());
    }

    @Test
    void exclusaoDesfeitaDevolveASerie() {
        leader.put(KEY, deleting(placement("n1", "g1", DEF)));
        duringLookup = () -> leader.put(KEY, placement("n1", "g1", DEF));

        assertEquals("g1", resolver.resolve(KEY, NO_CREATE, LONG).generationId());
        assertEquals(2, lookups.size());
    }

    @Test
    void exclusaoQueNaoTerminaSaiComMigratingNoPrazo() {
        leader.put(KEY, deleting(placement("n1", "g1", DEF)));
        duringLookup = () -> {
            if (lookups.size() == 2) {
                skippedMs.addAndGet(LONG.toMillis());
            }
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve(KEY, NO_CREATE, LONG));

        assertEquals(ErrorCode.MIGRATING, failure.code());
    }

    @Test
    void consultaQueEstouraOPrazoDuranteAExclusaoSaiComMigrating() {
        leader.put(KEY, deleting(placement("n1", "g1", DEF)));
        duringLookup = () -> {
            if (lookups.size() == 2) {
                skippedMs.addAndGet(LONG.toMillis());
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "prazo esgotado");
            }
        };

        assertEquals(ErrorCode.MIGRATING, assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve(KEY, NO_CREATE, LONG)).code(), "o último estado visto, não TIMEOUT");
    }

    @Test
    void exclusaoEmCursoComCriacaoVaiAoPlace() {
        leader.put(KEY, deleting(placement("n1", "g1", DEF)));

        assertEquals("g-new", resolver.resolve(KEY, CREATE, LONG).generationId());

        assertEquals(List.of(KEY), places);
        assertEquals("g-new", cache.get(KEY).generationId());
    }

    // ------------------------------------------------------------ ausência, criação e definição

    @Test
    void ausenteSemCriacaoNaoFazPlace() {
        SeriesNotFoundException failure = assertThrows(SeriesNotFoundException.class,
                () -> resolver.resolve(KEY, NO_CREATE, LONG));

        assertEquals(KEY, failure.seriesKey());
        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED, failure.reason());
        assertTrue(places.isEmpty());
        assertTrue(opens.isEmpty());
    }

    @Test
    void openDeCriacaoQueFalhaNaoDeixaEntradaNoCache() {
        AtomicInteger attempts = new AtomicInteger();
        NgrrdClusterException refused = new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "disco cheio");
        opener = (key, placement, request, budget) -> {
            attempts.incrementAndGet();
            throw refused;
        };

        assertSame(refused, assertThrows(NgrrdClusterException.class, () -> resolver.resolve(KEY, CREATE, LONG)));

        assertNull(cache.get(KEY));
        assertEquals(1, attempts.get());
        assertEquals(0, resolver.created());
    }

    @Test
    void falhaDoPlaceSaiSemEmbrulhoESemOpen() {
        NgrrdClusterException refused = new NgrrdClusterException(ErrorCode.PLACEMENT_UNAVAILABLE, "sem resposta",
                List.of("n3"));
        placer = (key, request, maxWait) -> {
            throw refused;
        };

        assertSame(refused, assertThrows(NgrrdClusterException.class, () -> resolver.resolve(KEY, CREATE, LONG)));
        assertTrue(opens.isEmpty());
    }

    @Test
    void placementSemNomeDeDefinicaoFazUmOpenEOCacheAprende() {
        leader.put(KEY, new SeriesPlacement("n1", null, PlacementState.ACTIVE, null, 1L, 10L, null, false, null, "g1",
                null));

        resolver.resolve(KEY, NO_CREATE, LONG);
        RouteEntry second = resolver.resolve(KEY, NO_CREATE, LONG);

        assertEquals(1, opens.size());
        assertEquals("def-1", second.definitionName());
        assertTrue(places.isEmpty());
    }

    @Test
    void acertoDeCacheDeOutraDefinicaoConfereNoDono() {
        leader.put(KEY, placement("n1", "g1", DEF));
        resolver.resolve(KEY, CREATE, LONG);
        opener = (key, placement, request, budget) -> {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "geometria diferente");
        };

        assertThrows(NgrrdClusterException.class, () -> resolver.resolve(KEY, request(OTHER_DEF, true, 0L), LONG));
        assertEquals("def-1", cache.get(KEY).definitionName(), "a recusa de um não estraga a entrada do outro");
        assertThrows(NgrrdClusterException.class, () -> resolver.resolve(KEY,
                request(new FakeDefinition("def-1", "geo-9"), true, 0L), LONG), "mesmo nome, outra geometria");
        assertEquals(2, opens.size());
    }

    @Test
    void openRedirecionadoGravaODonoQueAbriuComoDica() {
        opener = (key, placement, request, budget) -> new OpenedRoute("n7", placement.generationId());

        RouteEntry route = resolver.resolve(KEY, CREATE, LONG);

        assertEquals("n7", route.ownerNodeId());
        assertFalse(cache.get(KEY).authoritative());
    }

    @Test
    void openQueAchaASerieApagadaSoFalhaNoFimDoPrazoEDeixaALapide() {
        leader.put(KEY, placement("n1", "g1", OTHER_DEF));
        NgrrdClusterException refused = new NgrrdClusterException(ErrorCode.SERIES_DELETED, "apagada no nó n1");
        opener = (key, placement, request, budget) -> {
            if (opens.size() == 3) {
                skippedMs.addAndGet(LONG.toMillis());
            }
            throw refused;
        };

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve(KEY, CREATE, LONG));

        assertEquals(ErrorCode.SERIES_DELETED, failure.code());
        assertSame(refused, failure.getCause());
        assertTrue(failure.getMessage().contains("apagada no nó n1"), failure.getMessage());
        assertEquals(3, opens.size());
        assertEquals(RouteEntry.State.DELETED, cache.get(KEY).state());
        assertEquals("g1", cache.get(KEY).generationId());
    }

    @Test
    void serieRecriadaEntreAConsultaEOOpenResolveNaGeracaoNova() {
        leader.put(KEY, placement("n1", "g1", OTHER_DEF));
        opener = (key, placement, request, budget) -> {
            leader.put(key, placement("n2", "g2", DEF));
            throw new NgrrdClusterException(ErrorCode.SERIES_DELETED, "apagada");
        };

        assertEquals("g2", resolver.resolve(KEY, NO_CREATE, LONG).generationId());

        assertEquals(1, opens.size());
        assertEquals("g2", cache.get(KEY).generationId());
    }

    @Test
    void serieNovaApagadaAntesDoOpenECriadaDeNovo() {
        AtomicInteger generation = new AtomicInteger();
        placer = (key, request, maxWait) -> placement("n1", "g" + generation.incrementAndGet(), DEF);
        opener = (key, placement, request, budget) -> {
            if (placement.generationId().equals("g1")) {
                throw new NgrrdClusterException(ErrorCode.SERIES_DELETED, "apagada");
            }
            return new OpenedRoute("n1", placement.generationId());
        };

        assertEquals("g2", resolver.resolve(KEY, CREATE, LONG).generationId());

        assertEquals(2, places.size());
        assertEquals(1, resolver.created(), "só a que abriu conta como criada");
    }

    @Test
    void exclusaoDuranteOOpenNaoDevolveAGeracaoApagada() {
        leader.put(KEY, placement("n1", "g1", OTHER_DEF));
        opener = (key, placement, request, budget) -> {
            cache.noteDeleted(key, "g1");
            leader.put(key, placement("n1", "g2", DEF));
            return new OpenedRoute("n1", "g1");
        };

        assertEquals("g2", resolver.resolve(KEY, CREATE, LONG).generationId());
    }

    @Test
    void exclusaoDuranteOOpenDeSerieEmMigracaoTambemPerguntaDeNovo() {
        leader.put(KEY, SeriesPlacement.migrating(placement("n1", "g1", OTHER_DEF), "n2", "mig-1", 20L));
        opener = (key, placement, request, budget) -> {
            cache.noteDeleted(key, "g1");
            leader.put(key, placement("n1", "g2", DEF));
            return new OpenedRoute("n1", "g1");
        };

        assertEquals("g2", resolver.resolve(KEY, CREATE, LONG).generationId());
    }

    @Test
    void lapideAntigaComOLiderNaMesmaGeracaoConfereNoDono() {
        cache.noteDeleted(KEY, "g1");
        skippedMs.addAndGet(10L);
        leader.put(KEY, placement("n1", "g1", DEF));

        // Exclusão desfeita: o dono aceita, e a rota vale para quem chamou.
        assertEquals("g1", resolver.resolve(KEY, CREATE, LONG).generationId());
        assertEquals(1, opens.size());
        assertEquals(RouteEntry.State.DELETED, cache.get(KEY).state(), "a lápide não cede à mesma geração");
    }

    @Test
    void quarentenaVencidaVoltaAoNoSemConsultarOLider() {
        leader.put(KEY, placement("n1", "g1", DEF));
        resolver.resolve(KEY, CREATE, LONG);
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        assertTrue(resolver.resolve(KEY, CREATE, LONG).hasRefusal());

        skippedMs.addAndGet(BoundedRouteCache.QUARANTINE_HOLD.toMillis());

        assertFalse(resolver.resolve(KEY, CREATE, LONG).hasRefusal());
        assertEquals(1, lookups.size());
    }

    // ------------------------------------------------------------ eventos durante a resolução

    @Test
    void serieApagadaDuranteAConsultaPerguntaDeNovo() {
        leader.put(KEY, placement("n1", "g1", DEF));
        duringLookup = () -> {
            if (lookups.size() == 1) {
                cache.noteDeleted(KEY, "g1");
                leader.put(KEY, placement("n2", "g2", DEF));
            }
        };

        RouteEntry route = resolver.resolve(KEY, CREATE, LONG);

        assertEquals("g2", route.generationId(), "a resposta com g1 é de antes da exclusão");
        assertEquals("g2", cache.get(KEY).generationId());
        assertEquals(2, lookups.size());
    }

    @Test
    void dicaDuranteAConsultaPerdeParaOLider() {
        cache.routeRetired(KEY, "n8", "g1", null, 0L);
        leader.put(KEY, placement("n1", "g1", DEF));
        duringLookup = () -> cache.noteOwner(KEY, "n9", null);

        assertEquals("n1", resolver.resolve(KEY, CREATE, LONG).ownerNodeId());
        assertEquals("n1", cache.get(KEY).ownerNodeId());
    }

    // ------------------------------------------------------------ falhas, prazo e fechamento

    @Test
    void falhaDaConsultaChegaATodosComAMesmaExcecao() throws Exception {
        CountDownLatch lingering = new CountDownLatch(1);
        CountDownLatch lingerOver = new CountDownLatch(1);
        resolver = resolver(100, Duration.ofMillis(1), (full, linger) -> {
            lingering.countDown();
            lingerOver.await();
        });
        NgrrdClusterException noLeader = new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder");
        duringLookup = () -> {
            throw noLeader;
        };
        List<Call<RouteEntry>> calls = new ArrayList<>();
        calls.add(call(KEY, CREATE));
        await(lingering);
        calls.add(call(KEY, CREATE));
        calls.add(call(KEY, NO_CREATE));
        calls.add(call(KEY, request(OTHER_DEF, true, 3L)));
        calls.add(call("outra", CREATE));
        for (Call<RouteEntry> call : calls) {
            call.awaitWaiting();
        }
        lingerOver.countDown();

        for (Call<RouteEntry> call : calls) {
            assertSame(noLeader, call.failure(NgrrdClusterException.class));
        }
        assertEquals(1, lookups.size());
        assertEquals(0, resolver.inFlight());
    }

    @Test
    void falhaNaoFicaGuardada() {
        AtomicInteger calls = new AtomicInteger();
        leader.put(KEY, placement("n1", "g1", DEF));
        duringLookup = () -> {
            if (calls.getAndIncrement() == 0) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "líder lento");
            }
        };

        assertEquals(ErrorCode.TIMEOUT, assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve(KEY, CREATE, LONG)).code());
        assertEquals("g1", resolver.resolve(KEY, CREATE, LONG).generationId());
    }

    @Test
    void prazoDeQuemEsperaSaiComTimeoutEAResolucaoSegueParaOsOutros() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = holdFirstLookup(entered);
        leader.put(KEY, placement("n1", "g1", DEF));
        Call<RouteEntry> patient = call(KEY, CREATE);
        await(entered);

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve(KEY, CREATE, Duration.ofMillis(30)));
        assertEquals(ErrorCode.TIMEOUT, failure.code());

        release.countDown();
        assertEquals("g1", patient.get().generationId());
    }

    @Test
    void prazoCurtoDeQuemComecouNaoDerrubaQuemTemMaisTempo() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        leader.put(KEY, placement("n1", "g1", DEF));
        duringLookup = () -> {
            if (calls.getAndIncrement() == 0) {
                entered.countDown();
                await(release);
                throw new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder até o prazo");
            }
        };
        Call<RouteEntry> hurried = new Call<>(() -> resolver.resolve(KEY, CREATE, Duration.ofSeconds(20)));
        await(entered);
        Call<RouteEntry> patient = new Call<>(() -> resolver.resolve(KEY, CREATE, Duration.ofHours(1)))
                .awaitWaiting();
        skippedMs.addAndGet(20_000L);
        release.countDown();

        assertEquals(ErrorCode.NO_LEADER, hurried.failure(NgrrdClusterException.class).code());
        assertEquals("g1", patient.get().generationId());
        assertEquals(2, lookups.size());
    }

    @Test
    void openQueEstendeOPrazoSeguraQuemEspera() throws Exception {
        CountDownLatch opening = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Long> limit = new AtomicReference<>();
        opener = (key, placement, request, budget) -> {
            extend(budget, limit);
            opening.countDown();
            await(release);
            return new OpenedRoute(placement.ownerNodeId(), placement.generationId());
        };
        Call<RouteEntry> waiting = new Call<>(() -> resolver.resolve(KEY, CREATE, Duration.ofSeconds(2)));
        await(opening);
        // A espera real de quem chamou precisa vencer para provar que ela foi estendida.
        long pastDeadline = limit.get() + RouteResolver.EXPIRY_GRACE.toMillis() + 100;
        while (clock.millis() < pastDeadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
        release.countDown();

        assertEquals("n1", waiting.get().ownerNodeId());
    }

    private static void extend(OpenBudget budget, AtomicReference<Long> original) {
        original.set(budget.deadlineMs());
        budget.extendTo(budget.deadlineMs() + 25_000L);
    }

    @Test
    void fecharTerminaTodosOsQueEsperamERecusaOsNovos() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = holdFirstLookup(entered);
        Call<RouteEntry> looking = call(KEY, CREATE);
        await(entered);
        Call<RouteEntry> joined = call(KEY, NO_CREATE).awaitWaiting();

        resolver.close();

        assertEquals(ErrorCode.CLOSED, looking.failure(NgrrdClusterException.class).code());
        assertEquals(ErrorCode.CLOSED, joined.failure(NgrrdClusterException.class).code());
        assertEquals(ErrorCode.CLOSED, assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve("nova", CREATE, LONG)).code());
        release.countDown();
        lookupPool.shutdown();
        assertTrue(lookupPool.awaitTermination(30, TimeUnit.SECONDS));
        openPool.shutdown();
        assertTrue(openPool.awaitTermination(30, TimeUnit.SECONDS));
        assertTrue(places.isEmpty(), "a consulta que volta depois do fechamento não cria a série");
        assertEquals(0, resolver.inFlight());
    }

    @Test
    void fecharDuranteAEsperaDoLoteEDuranteAPausaDaExclusao() throws Exception {
        resolver = resolver(100, Duration.ofHours(1), (full, linger) -> full.await());
        Call<RouteEntry> lingering = call(KEY, CREATE).awaitWaiting();
        resolver.close();
        assertEquals(ErrorCode.CLOSED, lingering.failure(NgrrdClusterException.class).code());
        assertTrue(lookups.isEmpty());

        leader.put(KEY, deleting(placement("n1", "g1", DEF)));
        CountDownLatch askedTwice = new CountDownLatch(2);
        duringLookup = askedTwice::countDown;
        resolver = resolver(100, Duration.ZERO, (full, linger) -> { });
        Call<RouteEntry> pausing = call(KEY, NO_CREATE);
        await(askedTwice);
        resolver.close();
        assertEquals(ErrorCode.CLOSED, pausing.failure(NgrrdClusterException.class).code());
    }

    @Test
    void loteSoltoPeloFechamentoNaoConsultaOLider() throws Exception {
        for (int i = 0; i < 300; i++) {
            CountDownLatch lingerStarted = new CountDownLatch(1);
            resolver = resolver(100, Duration.ofHours(1), (full, linger) -> {
                lingerStarted.countDown();
                full.await();
            });
            Call<RouteEntry> lingering = call(KEY, CREATE);
            await(lingerStarted);
            resolver.close();
            assertEquals(ErrorCode.CLOSED, lingering.failure(NgrrdClusterException.class).code());
        }
        lookupPool.shutdown();
        assertTrue(lookupPool.awaitTermination(30, TimeUnit.SECONDS));
        assertEquals(List.of(), lookups);
    }

    @Test
    void fecharDuranteOPlaceNaoFazOpen() throws Exception {
        CountDownLatch placing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        placer = (key, request, maxWait) -> {
            placing.countDown();
            await(release);
            return placement("n1", "g1", DEF);
        };
        Call<RouteEntry> creating = call(KEY, CREATE);
        await(placing);

        resolver.close();
        release.countDown();

        assertEquals(ErrorCode.CLOSED, creating.failure(NgrrdClusterException.class).code());
        openPool.shutdown();
        assertTrue(openPool.awaitTermination(30, TimeUnit.SECONDS));
        assertTrue(opens.isEmpty(), "o OPEN não pode sair depois do close()");
    }

    @Test
    void fecharAntesDoRegistroDaChaveSaiComClosed() throws Exception {
        // O cache lê o relógio na consulta de resolve(), que fica entre a conferência do fechamento e o registro.
        HookedClock hooked = new HookedClock();
        AtomicInteger reads = new AtomicInteger();
        leader.put(KEY, placement("n1", "g1", DEF));
        RouteResolver closing = resolver(new BoundedRouteCache(100, hooked), lookupPool, 100, Duration.ZERO,
                (full, linger) -> { });
        hooked.onRead = () -> {
            reads.incrementAndGet();
            closing.close();
        };

        assertEquals(ErrorCode.CLOSED, assertThrows(NgrrdClusterException.class,
                () -> closing.resolve(KEY, CREATE, LONG)).code());

        assertTrue(reads.get() > 0, "o fechamento aconteceu no meio da chamada");
        assertEquals(0, closing.inFlight());
        lookupPool.shutdown();
        assertTrue(lookupPool.awaitTermination(30, TimeUnit.SECONDS));
        assertEquals(List.of(), lookups);
    }

    @Test
    void chaveNulaNoConjuntoERecusadaAntesDeRegistrarAsOutras() {
        HookedClock hooked = new HookedClock();
        AtomicInteger reads = new AtomicInteger();
        resolver = resolver(new BoundedRouteCache(100, hooked), lookupPool, 100, Duration.ZERO, (full, linger) -> { });
        hooked.onRead = reads::incrementAndGet;

        assertThrows(NullPointerException.class,
                () -> resolver.resolveAll(Arrays.asList(KEY, null), CREATE, LONG));

        assertEquals(0, reads.get(), "nenhuma chave foi procurada nem registrada: ninguém pôde se juntar a ela");
        assertEquals(0, resolver.inFlight());
    }

    @Test
    void erroEntreORegistroEOLoteSoltaAChave() {
        HookedClock hooked = new HookedClock();
        BoundedRouteCache hookedCache = new BoundedRouteCache(100, hooked);
        resolver = resolver(hookedCache, lookupPool, 100, Duration.ZERO, (full, linger) -> { });
        leader.put(KEY, placement("n1", "g1", DEF));
        hookedCache.leaderAnswered(KEY, placement("n1", "g1", OTHER_DEF), hookedCache.now());
        // Em quarentena, toda leitura da entrada consulta o relógio, inclusive a que segue o registro da chave.
        hookedCache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        hooked.onRead = () -> {
            if (resolver.inFlight() > 0) {
                throw new OutOfMemoryError("sem memória");
            }
        };

        assertThrows(OutOfMemoryError.class, () -> resolver.resolve(KEY, CREATE, LONG));
        assertEquals(0, resolver.inFlight());
        assertThrows(OutOfMemoryError.class, () -> resolver.resolveAll(List.of(KEY), CREATE, LONG));
        assertEquals(0, resolver.inFlight());

        hooked.onRead = () -> { };
        assertEquals("def-1", resolver.resolve(KEY, CREATE, LONG).definitionName());
    }

    @Test
    void prazoVencidoNoPlaceNaoFazOpen() {
        placer = (key, request, maxWait) -> {
            skippedMs.addAndGet(LONG.toMillis());
            return placement("n1", "g1", DEF);
        };

        assertEquals(ErrorCode.TIMEOUT, assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve(KEY, CREATE, LONG)).code());

        assertEquals(List.of(KEY), places);
        assertTrue(opens.isEmpty());
        assertNull(cache.get(KEY));
    }

    @Test
    void erroDoExecutorDaConsultaSoltaOLoteEAsChaves() {
        AtomicInteger calls = new AtomicInteger();
        resolver = resolver(cache, task -> {
            if (calls.getAndIncrement() < 2) {
                throw new OutOfMemoryError("unable to create native thread");
            }
            lookupPool.execute(task);
        }, 100, Duration.ZERO, (full, linger) -> { });
        leader.put(KEY, placement("n1", "g1", DEF));
        leader.put("outra", placement("n1", "g1", DEF));

        assertThrows(OutOfMemoryError.class, () -> resolver.resolve(KEY, CREATE, LONG));
        assertEquals(0, resolver.inFlight());
        assertThrows(OutOfMemoryError.class, () -> resolver.resolveAll(List.of(KEY, "outra"), CREATE, LONG));
        assertEquals(0, resolver.inFlight());

        assertEquals("g1", resolver.resolve(KEY, CREATE, LONG).generationId());
        assertEquals(2, resolver.resolveAll(List.of(KEY, "outra"), CREATE, LONG).size());
    }

    @Test
    void executorEncerradoRecusaComClosed() {
        openPool.shutdownNow();
        assertEquals(ErrorCode.CLOSED, assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve(KEY, CREATE, LONG)).code());
        lookupPool.shutdownNow();
        assertEquals(ErrorCode.CLOSED, assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve(KEY, CREATE, LONG)).code());
        assertEquals(0, resolver.inFlight());
    }

    @Test
    void interrupcaoDeUmNaoAfetaOsOutros() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = holdFirstLookup(entered);
        leader.put(KEY, placement("n1", "g1", DEF));
        Call<RouteEntry> first = call(KEY, CREATE);
        await(entered);
        Call<RouteEntry> second = call(KEY, CREATE).awaitWaiting();

        first.awaitWaiting().thread.interrupt();
        assertEquals(ErrorCode.CLOSED, first.failure(NgrrdClusterException.class).code());
        release.countDown();
        assertEquals("g1", second.get().generationId());
    }

    @Test
    void muitasThreadsEChavesTerminamComUmaCriacaoPorChave() throws Exception {
        resolver = resolver(8, Duration.ofMillis(1),
                (full, linger) -> full.await(linger.toNanos(), TimeUnit.NANOSECONDS));
        List<Call<Integer>> calls = new ArrayList<>();
        CyclicBarrier start = new CyclicBarrier(12);
        for (int t = 0; t < 12; t++) {
            RouteRequest request = request(DEF, true, t % 3);
            calls.add(new Call<>(() -> {
                try {
                    start.await();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                int resolved = 0;
                for (int i = 0; i < 200; i++) {
                    if (resolver.resolve("s-" + i, request, LONG).generationId().equals("g-new")) {
                        resolved++;
                    }
                }
                return resolved;
            }));
        }
        for (Call<Integer> call : calls) {
            assertEquals(200, call.get());
        }
        assertEquals(200, places.size());
        assertEquals(200, new TreeSet<>(places).size());
        assertEquals(0, resolver.inFlight());
    }
}
