package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.oss.cluster.api.DefinitionRef;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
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
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Sondas do delta 2d07a14a..b0d50ba1. Cada caso afirma o esperado; vermelho confirma o achado. Não versionar. */
@Timeout(60)
class RefuterT4DeltaProbeTest {

    private static final String KEY = "series-1";
    private static final DefinitionRef DEF = new FakeDefinition("def-1", "geo-1");
    private static final RouteRequest REQUEST = new RouteRequest(DEF, true, 0L, null, null);

    /** Relógio do cache: anda à mão e roda um gancho em cada leitura. */
    private static final class HookedClock extends Clock {
        private final AtomicLong skippedMs = new AtomicLong();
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
            return Instant.ofEpochMilli(System.currentTimeMillis() + skippedMs.get());
        }
    }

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

    private final HookedClock cacheClock = new HookedClock();
    private final BoundedRouteCache cache = new BoundedRouteCache(100, cacheClock);
    private final ExecutorService lookupPool = Executors.newCachedThreadPool();
    private final ExecutorService openPool = Executors.newCachedThreadPool();

    @AfterEach
    void tearDown() {
        lookupPool.shutdownNow();
        openPool.shutdownNow();
    }

    private static SeriesPlacement placement(String definitionName, String geometryId) {
        return new SeriesPlacement("n1", null, PlacementState.ACTIVE, null, 1L, 10L, geometryId, false,
                definitionName, "g1", null);
    }

    private RouteResolver resolver() {
        return new RouteResolver(cache, (keys, wait) -> Map.of(KEY, placement("def-1", "geo-1")),
                (key, request, wait) -> placement("def-1", "geo-1"),
                (key, placement, request, budget) -> new OpenedRoute("n1", "g1"), lookupPool, openPool,
                new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(1), Duration.ofMillis(5)), Clock.systemUTC(),
                100, Duration.ZERO);
    }

    /** A rota devolve a recusa que recebeu do cache, mas alguém leu a entrada depois de ela vencer. */
    @Test
    void q1RecusaRestauradaNaoGanhaPrazoNovoDepoisDeUmaLeitura() {
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        cacheClock.skippedMs.addAndGet(50_000L);
        // Ativação: a rota nasce com a recusa guardada, sem perguntar ao nó.
        assertEquals(ErrorCode.QUARANTINED, cache.get(KEY).refusalCode());
        cacheClock.skippedMs.addAndGet(15_000L);
        assertFalse(cache.get(KEY).hasRefusal());
        cacheClock.skippedMs.addAndGet(15_000L);
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        assertFalse(cache.get(KEY).hasRefusal(), "o nó não recusou de novo: a recusa é a de 80 s atrás");
    }

    /** Uma chave nula no conjunto de um não pode derrubar quem espera uma chave válida. */
    @Test
    void q2ChaveNulaDoConjuntoNaoFalhaQuemEsperaOutraChave() throws Exception {
        try (RouteResolver resolver = resolver()) {
            FutureTask<RouteEntry> joined = new FutureTask<>(
                    () -> resolver.resolve(KEY, REQUEST, Duration.ofSeconds(30)));
            Thread joiner = new Thread(joined, "joiner");
            joiner.setDaemon(true);
            Thread filler = Thread.currentThread();
            AtomicInteger reads = new AtomicInteger();
            cacheClock.onRead = () -> {
                // 1ª leitura: consulta de KEY. 2ª: consulta da chave nula, com KEY já registrada.
                if (Thread.currentThread() == filler && reads.incrementAndGet() == 2) {
                    joiner.start();
                    while (joiner.getState() != Thread.State.TIMED_WAITING) {
                        Thread.onSpinWait();
                    }
                }
            };
            assertThrows(NullPointerException.class,
                    () -> resolver.resolveAll(Arrays.asList(KEY, null), REQUEST, Duration.ofSeconds(30)));
            assertEquals("g1", joined.get(30, TimeUnit.SECONDS).generationId());
        }
    }

    /** Erro entre o registro da chave e a entrada dela no lote: a chave não pode ficar em resolução. */
    @Test
    void q3ErroDepoisDoRegistroNaoPrendeAChave() {
        cache.leaderAnswered(KEY, placement("def-2", "geo-2"), cache.now());
        // Entrada em quarentena: toda leitura dela consulta o relógio.
        cache.routeRetired(KEY, "n1", "g1", ErrorCode.QUARANTINED, 0L);
        try (RouteResolver resolver = resolver()) {
            AtomicInteger reads = new AtomicInteger();
            cacheClock.onRead = () -> {
                // 1ª e 2ª: lookup(). 3ª: a reconferência do cache, com a chave já registrada.
                if (reads.incrementAndGet() == 3) {
                    throw new OutOfMemoryError("sonda");
                }
            };
            assertThrows(OutOfMemoryError.class,
                    () -> resolver.resolveAll(Arrays.asList(KEY), REQUEST, Duration.ofSeconds(1)));
            assertEquals(0, resolver.inFlight(), "a chave ficou registrada sem lote");
        }
    }
}
