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

import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.cluster.api.DefinitionRef;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Resolve a rota de uma série para a escrita direta (8.17, §3.4): cache, consulta em lote ao líder e, para a série nova
 * ou de outra definição, {@code PLACE} e {@code OPEN}.
 *
 * <p><b>Uma resolução por chave por vez.</b> Quem chega durante uma resolução com o mesmo {@link RouteRequest} recebe o
 * desfecho dela. Quem chega com outro pedido (definição, época, {@code createIfMissing}, ...) espera e decide de novo
 * por conta própria: nem o sucesso nem a recusa decididos com os parâmetros de outro escritor valem para ele. A
 * exceção é a falha da consulta ao líder, que não depende do pedido e chega a todos os que esperam.</p>
 *
 * <p><b>Threads.</b> Quem chama só espera. A consulta em lote roda no {@code lookupExecutor} e o {@code PLACE} e o
 * {@code OPEN}, no {@code openExecutor}; a classe não cria nem encerra executor. Os dois têm de ser separados: num pool
 * só, OPENs lentos (dono em manutenção) ocupariam todas as threads e segurariam a consulta de séries que já existem.
 * Quem os criou fecha primeiro o resolvedor e depois os executores, para quem espera sair com {@code CLOSED}.</p>
 *
 * <p>As falhas chegam a quem chamou como a exceção de origem, sem embrulho. Thread-safe.</p>
 */
final class RouteResolver implements AutoCloseable {

    /**
     * Folga sobre o prazo de quem espera uma operação que termina junto com ele, para sair com o erro de origem
     * ({@code NO_LEADER}, {@code MIGRATING}, ...) e não com um {@code TIMEOUT} genérico.
     */
    static final Duration EXPIRY_GRACE = Duration.ofMillis(500);

    /** O que decide uma resolução além da chave: dois pedidos iguais compartilham o desfecho. */
    record RouteRequest(DefinitionRef definition, boolean createIfMissing, long writerEpoch, Durability durability,
            OnGeometryChange onGeometryChange) {
        RouteRequest {
            Objects.requireNonNull(definition, "definition");
            if (writerEpoch < 0) {
                throw new IllegalArgumentException("writerEpoch deve ser >= 0: " + writerEpoch);
            }
        }
    }

    /** Consulta ao catálogo no líder ({@link CatalogLookupClient#lookup}): as chaves ausentes ficam fora do mapa. */
    @FunctionalInterface
    interface BatchLookup {
        Map<String, SeriesPlacement> lookup(Collection<String> seriesKeys, Duration maxWait);
    }

    /** {@code ngrrd.place} de uma série ausente ou em exclusão ({@link PlacementResolver#placeForRoute}). */
    @FunctionalInterface
    interface RoutePlacer {
        SeriesPlacement place(String seriesKey, RouteRequest request, Duration maxWait);
    }

    /**
     * {@code OPEN} por hash no dono (§6), com a época e o {@code createIfMissing} do pedido. Trata os redirecionamentos
     * e as retentativas e lança o que {@code open()} lançaria.
     */
    @FunctionalInterface
    interface RouteOpener {
        OpenedRoute open(String seriesKey, SeriesPlacement placement, RouteRequest request, OpenBudget budget);
    }

    /** Dono e geração em que o {@code OPEN} deu certo. */
    record OpenedRoute(String ownerNodeId, String generationId) {
        OpenedRoute {
            Objects.requireNonNull(ownerNodeId, "ownerNodeId");
            Objects.requireNonNull(generationId, "generationId");
        }
    }

    /** Prazo do {@code OPEN}. */
    interface OpenBudget {
        /** Instante-limite, no relógio do resolvedor. */
        long deadlineMs();

        /**
         * Leva o limite até {@code deadlineMs}, se for mais tarde: quem espera por este {@code OPEN} passa a esperar
         * até lá (dono em manutenção, D12 da 8.16).
         */
        void extendTo(long deadlineMs);
    }

    /** Espera do agrupamento: volta quando o lote enche ({@code full}) ou depois de {@code linger}. */
    @FunctionalInterface
    interface LingerWait {
        void await(CountDownLatch full, Duration linger) throws InterruptedException;
    }

    private final BoundedRouteCache cache;
    private final BatchLookup lookup;
    private final RoutePlacer placer;
    private final RouteOpener opener;
    private final Executor lookupExecutor;
    private final Executor openExecutor;
    private final RetryPolicy retry;
    private final Clock clock;
    private final int batchSize;
    private final Duration linger;
    private final LingerWait lingerWait;

    /** Só as chaves em resolução agora. */
    private final ConcurrentMap<String, Resolution> inFlight = new ConcurrentHashMap<>();
    private final ReentrantLock batchLock = new ReentrantLock();
    /** Lote que ainda aceita chaves; {@code null} se não há. Sob {@link #batchLock}. */
    private Batch openBatch;
    private final CountDownLatch closed = new CountDownLatch(1);

    private final LongAdder lookupBatches = new LongAdder();
    private final LongAdder lookupKeys = new LongAdder();
    private final LongAdder created = new LongAdder();

    /**
     * @param cache          cache de rotas do cliente
     * @param lookup         consulta em lote ao líder
     * @param placer         {@code PLACE} de série nova
     * @param opener         {@code OPEN} de criação e de conferência da definição
     * @param lookupExecutor roda a espera do agrupamento e a consulta ao líder; não pode ser o {@code openExecutor}
     * @param openExecutor   roda o {@code PLACE} e o {@code OPEN}; o tamanho dele é o paralelismo entre chaves
     * @param retry          pausa entre as consultas que esperam o fim de uma exclusão
     * @param clock          relógio dos prazos, o mesmo do cache
     * @param batchSize      máximo de chaves por consulta ({@code client.catalogLookupBatchSize})
     * @param linger         espera para agrupar ({@code client.routes.lookupLinger}); zero não espera
     */
    RouteResolver(BoundedRouteCache cache, BatchLookup lookup, RoutePlacer placer, RouteOpener opener,
            Executor lookupExecutor, Executor openExecutor, RetryPolicy retry, Clock clock, int batchSize,
            Duration linger) {
        this(cache, lookup, placer, opener, lookupExecutor, openExecutor, retry, clock, batchSize, linger,
                (full, max) -> full.await(max.toNanos(), TimeUnit.NANOSECONDS));
    }

    /** Com a espera do agrupamento trocada, para testes. */
    RouteResolver(BoundedRouteCache cache, BatchLookup lookup, RoutePlacer placer, RouteOpener opener,
            Executor lookupExecutor, Executor openExecutor, RetryPolicy retry, Clock clock, int batchSize,
            Duration linger, LingerWait lingerWait) {
        this.cache = Objects.requireNonNull(cache, "cache");
        this.lookup = Objects.requireNonNull(lookup, "lookup");
        this.placer = Objects.requireNonNull(placer, "placer");
        this.opener = Objects.requireNonNull(opener, "opener");
        this.lookupExecutor = Objects.requireNonNull(lookupExecutor, "lookupExecutor");
        this.openExecutor = Objects.requireNonNull(openExecutor, "openExecutor");
        this.retry = Objects.requireNonNull(retry, "retry");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize deve ser >= 1: " + batchSize);
        }
        this.batchSize = batchSize;
        this.linger = Objects.requireNonNull(linger, "linger");
        this.lingerWait = Objects.requireNonNull(lingerWait, "lingerWait");
    }

    // ---------------------------------------------------------------- API

    /**
     * Rota de {@code seriesKey} para o pedido. Um acerto de cache com a mesma definição volta sem RPC; o resto bloqueia
     * até a resolução terminar ou até {@code maxWait}.
     *
     * <p>A entrada devolvida pode não estar no cache (série em migração) e pode levar uma recusa guardada
     * ({@link RouteEntry#hasRefusal()}), que cabe a quem ativa a rota aplicar.</p>
     *
     * @throws SeriesNotFoundException se a série não existe e o pedido não a cria
     * @throws NgrrdClusterException   com o código da causa; {@code TIMEOUT} se {@code maxWait} acabou antes de um
     *                                 desfecho; {@code CLOSED} com o resolvedor fechado ou a thread interrompida
     */
    RouteEntry resolve(String seriesKey, RouteRequest request, Duration maxWait) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(request, "request");
        long deadlineMs = clock.millis() + maxWait.toMillis();
        ensureOpen();
        RouteEntry hit = cache.lookup(seriesKey);
        if (hit != null && matches(hit, request)) {
            return hit;
        }
        return await(seriesKey, request, deadlineMs, startOrJoin(seriesKey, request, deadlineMs, this::enqueue));
    }

    /**
     * Rotas de várias chaves para o mesmo pedido ({@code prepare}), em lotes cheios e com {@code PLACE} e {@code OPEN}
     * em paralelo. Cada lote é enchido antes de sair e não espera o agrupamento; as chaves que já estão no cache ou em
     * resolução não ocupam lugar nele. {@code maxWait} vale para o conjunto. Uma chave que falha não impede as outras:
     * a primeira falha sai depois de todas terem desfecho. Uma chave nula recusa o conjunto antes de começar.
     */
    Map<String, RouteEntry> resolveAll(Collection<String> seriesKeys, RouteRequest request, Duration maxWait) {
        Objects.requireNonNull(request, "request");
        long deadlineMs = clock.millis() + maxWait.toMillis();
        ensureOpen();
        List<String> keys = new ArrayList<>(new LinkedHashSet<>(seriesKeys));
        // Antes de registrar qualquer chave: outra chamada pode estar esperando por uma delas.
        keys.forEach(key -> Objects.requireNonNull(key, "seriesKey"));
        Map<String, RouteEntry> routes = new LinkedHashMap<>();
        RuntimeException firstFailure = null;
        // Um lote por vez: um conjunto grande não vira uma rajada de consultas simultâneas ao líder.
        int next = 0;
        while (next < keys.size()) {
            Map<String, Resolution> pending = new LinkedHashMap<>();
            List<Resolution> toLookUp = new ArrayList<>();
            try {
                while (next < keys.size() && toLookUp.size() < batchSize) {
                    String key = keys.get(next++);
                    RouteEntry hit = cache.lookup(key);
                    if (hit != null && matches(hit, request)) {
                        routes.put(key, hit);
                    } else {
                        pending.put(key, startOrJoin(key, request, deadlineMs, toLookUp::add));
                    }
                }
            } catch (RuntimeException | Error e) {
                // As chaves já registradas não têm quem as consulte: não podem prender as próximas chamadas.
                failAll(toLookUp, e);
                throw e;
            }
            if (!toLookUp.isEmpty()) {
                dispatch(new Batch(toLookUp));
            }
            for (Map.Entry<String, Resolution> item : pending.entrySet()) {
                try {
                    routes.put(item.getKey(), await(item.getKey(), request, deadlineMs, item.getValue()));
                } catch (NgrrdClusterException e) {
                    if (e.code() == ErrorCode.CLOSED) {
                        throw e;
                    }
                    firstFailure = firstFailure == null ? e : firstFailure;
                } catch (RuntimeException e) {
                    firstFailure = firstFailure == null ? e : firstFailure;
                }
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
        return routes;
    }

    /** Termina com {@code CLOSED} toda resolução em curso e recusa as novas. Não espera as tarefas já em execução. */
    @Override
    public void close() {
        closed.countDown();
        for (Resolution resolution : inFlight.values()) {
            finish(resolution, Outcome.failedForAll(closedFailure()));
        }
        // Só depois de encerrar as chaves: o lote que acorda não encontra nenhuma pendente e não consulta o líder.
        batchLock.lock();
        try {
            if (openBatch != null) {
                openBatch.full.countDown();
                openBatch = null;
            }
        } finally {
            batchLock.unlock();
        }
    }

    /** Chaves em resolução agora. */
    int inFlight() {
        return inFlight.size();
    }

    /** Consultas em lote enviadas ao líder ({@code routes.lookupBatches}). */
    long lookupBatches() {
        return lookupBatches.sum();
    }

    /** Chaves consultadas no líder ({@code routes.lookupKeys}). */
    long lookupKeys() {
        return lookupKeys.sum();
    }

    /** Séries colocadas e abertas por este resolvedor. */
    long created() {
        return created.sum();
    }

    // ---------------------------------------------------------------- uma resolução

    /**
     * Desfecho de uma resolução: {@code entry}, {@code failure} ou, com {@code retryCode}, perguntar de novo; neste
     * caso {@code failure} é o que o nó respondeu, se foi ele quem mandou perguntar.
     */
    private record Outcome(RouteEntry entry, Throwable failure, boolean forAll, ErrorCode retryCode) {

        static Outcome resolved(RouteEntry entry) {
            return new Outcome(entry, null, false, null);
        }

        /** Falha decidida com os parâmetros do pedido: não vale para um pedido diferente. */
        static Outcome failed(Throwable failure) {
            return new Outcome(null, failure, false, null);
        }

        /** Falha que não depende do pedido: vale para todos os que esperam. */
        static Outcome failedForAll(Throwable failure) {
            return new Outcome(null, failure, true, null);
        }

        /** Perguntar de novo depois de uma pausa; no fim do prazo, a falha sai com {@code code}. */
        static Outcome askAgain(ErrorCode code) {
            return askAgain(code, null);
        }

        /** Como {@link #askAgain(ErrorCode)}, com a falha do nó, que vira a causa da falha no fim do prazo. */
        static Outcome askAgain(ErrorCode code, NgrrdClusterException nodeFailure) {
            return new Outcome(null, nodeFailure, true, code);
        }
    }

    /** Resolução em curso de uma chave, com o pedido e o prazo de quem a começou. */
    private static final class Resolution implements OpenBudget {
        private final String seriesKey;
        private final RouteRequest request;
        private final CompletableFuture<Outcome> outcome = new CompletableFuture<>();
        private volatile long deadlineMs;
        /** O {@code OPEN} levou o prazo além do de quem começou a resolução. */
        private volatile boolean extended;

        private Resolution(String seriesKey, RouteRequest request, long deadlineMs) {
            this.seriesKey = seriesKey;
            this.request = request;
            this.deadlineMs = deadlineMs;
        }

        @Override
        public long deadlineMs() {
            return deadlineMs;
        }

        /** Só a tarefa do {@code OPEN} desta resolução chama: um escritor por vez. */
        @Override
        public void extendTo(long newDeadlineMs) {
            if (newDeadlineMs > deadlineMs) {
                deadlineMs = newDeadlineMs;
                extended = true;
            }
        }
    }

    private static final class Batch {
        private final List<Resolution> items;
        private final CountDownLatch full;

        /** Lote que ainda aceita chaves. */
        private Batch() {
            this.items = new ArrayList<>();
            this.full = new CountDownLatch(1);
        }

        /** Lote já formado: sai sem esperar o agrupamento. */
        private Batch(List<Resolution> items) {
            this.items = items;
            this.full = new CountDownLatch(0);
        }
    }

    /** Entra na resolução em curso da chave ou começa uma, que {@code starter} põe num lote. */
    private Resolution startOrJoin(String seriesKey, RouteRequest request, long deadlineMs,
            Consumer<Resolution> starter) {
        Resolution mine = new Resolution(seriesKey, request, deadlineMs);
        Resolution current = inFlight.putIfAbsent(seriesKey, mine);
        if (current != null) {
            return current;
        }
        // Registrada: daqui em diante, ou o close() a vê no mapa, ou esta leitura vê o fechamento.
        if (isClosed()) {
            finish(mine, Outcome.failedForAll(closedFailure()));
            return mine;
        }
        try {
            // Outra resolução pode ter terminado entre a consulta ao cache e o registro.
            RouteEntry hit = matchInCache(seriesKey, request);
            if (hit != null) {
                finish(mine, Outcome.resolved(hit));
                return mine;
            }
            starter.accept(mine);
        } catch (RuntimeException | Error e) {
            // Registrada e fora de um lote, a chave ficaria presa até o close().
            finish(mine, Outcome.failedForAll(e));
            throw e;
        }
        return mine;
    }

    /** Espera o desfecho que vale para {@code request}, recomeçando a resolução quando o de outro pedido não serve. */
    private RouteEntry await(String seriesKey, RouteRequest request, long deadlineMs, Resolution first) {
        Resolution resolution = first;
        int asked = 0;
        // Último desfecho que mandou perguntar de novo: é ele, e não um TIMEOUT, que sai se o prazo acabar.
        Outcome lastState = null;
        for (;;) {
            Outcome outcome = awaitOutcome(resolution, request, deadlineMs, lastState);
            if (outcome.forAll() || resolution.request.equals(request)) {
                if (outcome.entry() != null) {
                    return outcome.entry();
                }
                if (outcome.retryCode() != null) {
                    if (lastState == null || lastState.retryCode() != outcome.retryCode()
                            || outcome.failure() != null) {
                        // O mesmo estado visto sem a resposta do nó não apaga a que já chegou.
                        lastState = outcome;
                    }
                    pause(seriesKey, lastState, ++asked, deadlineMs);
                } else if (!ranOutOfSomeoneElsesTime(resolution, deadlineMs)) {
                    if (lastState != null && isTimeout(outcome.failure()) && clock.millis() >= deadlineMs) {
                        throw expired(seriesKey, lastState);
                    }
                    throw rethrow(outcome.failure());
                }
            }
            RouteEntry hit = matchInCache(seriesKey, request);
            if (hit != null) {
                return hit;
            }
            resolution = startOrJoin(seriesKey, request, deadlineMs, this::enqueue);
        }
    }

    /**
     * {@code true} se a resolução falhou depois do prazo de quem a começou e quem espera ainda tem prazo: a falha é do
     * orçamento de outra chamada.
     */
    private boolean ranOutOfSomeoneElsesTime(Resolution resolution, long deadlineMs) {
        long now = clock.millis();
        return !isClosed() && resolution.deadlineMs < deadlineMs && now >= resolution.deadlineMs && now < deadlineMs;
    }

    private static boolean isTimeout(Throwable failure) {
        return failure instanceof NgrrdClusterException e && e.code() == ErrorCode.TIMEOUT;
    }

    /**
     * Prazo esgotado: com o último estado visto da série, ou {@code TIMEOUT} se nenhum desfecho chegou. Se foi o nó que
     * informou o estado, a resposta dele vai na mensagem e na causa.
     */
    private static NgrrdClusterException expired(String seriesKey, Outcome lastState) {
        String message = "prazo esgotado para resolver a rota da série " + seriesKey;
        if (lastState == null) {
            return new NgrrdClusterException(ErrorCode.TIMEOUT, message);
        }
        String detail;
        if (lastState.failure() != null) {
            detail = lastState.failure().getMessage();
        } else if (lastState.retryCode() == ErrorCode.SERIES_DELETED) {
            detail = "a geração informada pelo líder foi apagada";
        } else {
            detail = "exclusão da série em curso";
        }
        return new NgrrdClusterException(lastState.retryCode(), message + ": " + detail, lastState.failure());
    }

    private Outcome awaitOutcome(Resolution resolution, RouteRequest request, long deadlineMs, Outcome lastState) {
        for (;;) {
            long limitMs = deadlineMs;
            if (resolution.extended && resolution.request.equals(request)) {
                // O OPEN estendeu o prazo (dono em manutenção).
                limitMs = Math.max(limitMs, resolution.deadlineMs);
            }
            if (resolution.deadlineMs <= limitMs) {
                limitMs += EXPIRY_GRACE.toMillis();
            }
            long waitMs = limitMs - clock.millis();
            if (waitMs <= 0 && !resolution.outcome.isDone()) {
                throw expired(resolution.seriesKey, lastState);
            }
            try {
                return resolution.outcome.get(Math.max(0L, waitMs), TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                // O limite pode ter mudado durante a espera: confere de novo.
                continue;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new NgrrdClusterException(ErrorCode.CLOSED,
                        "interrompido ao resolver a rota da série " + resolution.seriesKey, e);
            } catch (ExecutionException e) {
                throw new IllegalStateException("a resolução só termina com um Outcome", e);
            }
        }
    }

    /** Pausa antes de perguntar de novo, limitada ao prazo; no fim dele, falha com {@code state}. */
    private void pause(String seriesKey, Outcome state, int attempt, long deadlineMs) {
        long remainingMs = deadlineMs - clock.millis();
        if (remainingMs <= 0) {
            throw expired(seriesKey, state);
        }
        long backoffMs = Math.max(1L, Math.min(remainingMs, retry.backoffFor(attempt).toMillis()));
        boolean closedMeanwhile;
        try {
            closedMeanwhile = closed.await(backoffMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.CLOSED,
                    "interrompido ao resolver a rota da série " + seriesKey, e);
        }
        if (closedMeanwhile) {
            throw closedFailure();
        }
    }

    /** Tira a chave das resoluções em curso e entrega o desfecho. Só o primeiro desfecho vale. */
    private void finish(Resolution resolution, Outcome outcome) {
        inFlight.remove(resolution.seriesKey, resolution);
        resolution.outcome.complete(outcome);
    }

    // ---------------------------------------------------------------- consulta em lote

    private void enqueue(Resolution resolution) {
        Batch started = null;
        batchLock.lock();
        try {
            Batch batch = openBatch;
            boolean fresh = batch == null;
            if (fresh) {
                batch = new Batch();
            }
            batch.items.add(resolution);
            // Publicado só com a chave dentro: uma falha até aqui não deixa um lote aberto que ninguém disparou.
            started = fresh ? batch : null;
            openBatch = batch;
            if (batch.items.size() >= batchSize) {
                openBatch = null;
                batch.full.countDown();
            }
        } finally {
            batchLock.unlock();
        }
        if (started != null) {
            dispatch(started);
        }
    }

    private void dispatch(Batch batch) {
        try {
            lookupExecutor.execute(() -> runBatch(batch));
        } catch (RejectedExecutionException e) {
            failAll(seal(batch), closedFailure(e));
        } catch (RuntimeException | Error e) {
            // Ex.: falta de thread. Sem isto, o lote ficaria aberto sem tarefa e prenderia as chaves dele e as
            // próximas.
            failAll(seal(batch), e);
            throw e;
        }
    }

    /** Fecha o lote para novas chaves e devolve as que ainda esperam desfecho. */
    private List<Resolution> seal(Batch batch) {
        batchLock.lock();
        try {
            if (openBatch == batch) {
                openBatch = null;
            }
            batch.items.removeIf(item -> item.outcome.isDone());
            return List.copyOf(batch.items);
        } finally {
            batchLock.unlock();
        }
    }

    private void runBatch(Batch batch) {
        List<Resolution> items = null;
        try {
            if (!linger.isZero() && batch.full.getCount() > 0) {
                lingerWait.await(batch.full, linger);
            }
            items = seal(batch);
            if (items.isEmpty()) {
                return;
            }
            // O prazo do lote é o maior entre as chaves dele: o de uma não corta a consulta das outras.
            long deadlineMs = items.stream().mapToLong(Resolution::deadlineMs).max().orElseThrow();
            List<String> keys = items.stream().map(item -> item.seriesKey).toList();
            Duration maxWait = LeaderCalls.remainingUntil(clock, deadlineMs, "resolver " + keys.size() + " rota(s)");
            long askedAtMs = cache.now();
            lookupBatches.increment();
            lookupKeys.add(keys.size());
            Map<String, SeriesPlacement> found = lookup.lookup(keys, maxWait);
            for (Resolution item : items) {
                try {
                    decide(item, found.get(item.seriesKey), askedAtMs);
                } catch (RuntimeException e) {
                    // Uma resposta inválida para uma chave não derruba as outras do lote.
                    finish(item, Outcome.failed(e));
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failAll(seal(batch), closedFailure(e));
        } catch (RuntimeException e) {
            failAll(items == null ? seal(batch) : items, e);
        } catch (Error e) {
            failAll(items == null ? seal(batch) : items, e);
            throw e;
        }
    }

    private void failAll(List<Resolution> items, Throwable failure) {
        for (Resolution item : items) {
            finish(item, Outcome.failedForAll(failure));
        }
    }

    /** Etapas 3 a 5 de §3.4 sobre a resposta do líder para uma chave. */
    private void decide(Resolution item, SeriesPlacement placement, long askedAtMs) {
        if (item.outcome.isDone()) {
            return;
        }
        if (placement != null && placement.deletion() == null
                && cache.deletedSince(item.seriesKey, placement.generationId(), askedAtMs)) {
            // A série foi apagada enquanto o líder respondia: a resposta é de antes da exclusão.
            finish(item, Outcome.askAgain(ErrorCode.SERIES_DELETED));
            return;
        }
        RouteEntry route = cache.leaderAnswered(item.seriesKey, placement, askedAtMs);
        if (route != null) {
            // Com lápide antiga da mesma geração, o líder pode estar atrasado (ou a exclusão foi desfeita): o dono
            // decide num OPEN.
            if (matches(route, item.request) && !cache.isDeleted(item.seriesKey, route.generationId())) {
                finish(item, Outcome.resolved(route));
            } else {
                placeAndOpen(item, placement);
            }
        } else if (item.request.createIfMissing()) {
            // Ausente ou em exclusão: o PLACE responde MIGRATING enquanto a exclusão dura e espera por ela.
            placeAndOpen(item, null);
        } else if (placement != null) {
            // Em exclusão, que ainda pode ser desfeita: só a ausência confirmada vira "não existe".
            finish(item, Outcome.askAgain(ErrorCode.MIGRATING));
        } else {
            finish(item, Outcome.failed(new SeriesNotFoundException(item.seriesKey,
                    SeriesNotFoundException.Reason.NOT_PLACED)));
        }
    }

    // ---------------------------------------------------------------- PLACE e OPEN

    /** {@code PLACE}, se {@code known} é nulo, e {@code OPEN} com o pedido, no {@code openExecutor}. */
    private void placeAndOpen(Resolution item, SeriesPlacement known) {
        try {
            openExecutor.execute(() -> runPlaceAndOpen(item, known));
        } catch (RejectedExecutionException e) {
            finish(item, Outcome.failedForAll(closedFailure(e)));
        }
    }

    private void runPlaceAndOpen(Resolution item, SeriesPlacement known) {
        String key = item.seriesKey;
        SeriesPlacement placement = known;
        try {
            if (placement == null) {
                if (item.outcome.isDone()) {
                    return;
                }
                placement = placer.place(key, item.request,
                        LeaderCalls.remainingUntil(clock, item.deadlineMs, "posicionar a série " + key));
            }
            if (item.outcome.isDone()) {
                return;
            }
            LeaderCalls.remainingUntil(clock, item.deadlineMs, "abrir a série " + key);
            long askedAtMs = cache.now();
            OpenedRoute opened = opener.open(key, placement, item.request, item);
            Outcome outcome = openedOutcome(item, placement, opened, askedAtMs);
            if (known == null && outcome.entry() != null) {
                created.increment();
            }
            finish(item, outcome);
        } catch (RuntimeException e) {
            if (placement != null && e instanceof NgrrdClusterException failure
                    && failure.code() == ErrorCode.SERIES_DELETED) {
                // Nenhuma amostra foi admitida nesta geração: vale resolver de novo, como a escrita seguinte faria
                // (§3.5). SERIES_DELETED só sai com o prazo esgotado.
                cache.noteDeleted(key, placement.generationId());
                finish(item, Outcome.askAgain(ErrorCode.SERIES_DELETED, failure));
                return;
            }
            finish(item, Outcome.failed(e));
        } catch (Error e) {
            finish(item, Outcome.failed(e));
            throw e;
        }
    }

    /**
     * Desfecho de um {@code OPEN} que deu certo: a entrada da série com a definição do pedido. Em migração, ela não vai
     * para o cache. Se a geração aberta foi apagada ou substituída durante o {@code OPEN}, manda perguntar de novo.
     */
    private Outcome openedOutcome(Resolution item, SeriesPlacement placement, OpenedRoute opened, long askedAtMs) {
        DefinitionRef definition = item.request.definition();
        RouteEntry stored = placement.state() != PlacementState.ACTIVE ? null
                : cache.opened(item.seriesKey, opened.ownerNodeId(), opened.generationId(),
                        placement.updatedAtEpochMs(), opened.ownerNodeId().equals(placement.ownerNodeId()),
                        definition.definitionName(), definition.geometryId(), askedAtMs);
        if (cache.deletedSince(item.seriesKey, opened.generationId(), askedAtMs)
                || (stored != null && !stored.generationId().equals(opened.generationId()))) {
            return Outcome.askAgain(ErrorCode.SERIES_DELETED);
        }
        if (stored != null && matches(stored, item.request)) {
            return Outcome.resolved(stored);
        }
        return Outcome.resolved(new RouteEntry(opened.ownerNodeId(), opened.generationId(),
                placement.updatedAtEpochMs(), false, clock.millis(), RouteEntry.State.ACTIVE,
                definition.definitionName(), definition.geometryId(), null, 0L));
    }

    // ---------------------------------------------------------------- apoio

    private RouteEntry matchInCache(String seriesKey, RouteRequest request) {
        RouteEntry entry = cache.get(seriesKey);
        return entry != null && entry.state() == RouteEntry.State.ACTIVE && matches(entry, request) ? entry : null;
    }

    /**
     * {@code true} se a série é da definição do pedido, pelo nome e pela geometria. Uma entrada ou placement sem o nome
     * não confere: o dono decide num {@code OPEN}. Duas definições de mesmo nome e geometria com YAML diferente não são
     * distinguidas aqui (§3.4).
     */
    private static boolean matches(RouteEntry entry, RouteRequest request) {
        return entry.definitionName() != null
                && entry.definitionName().equals(request.definition().definitionName())
                && Objects.equals(entry.geometryId(), request.definition().geometryId());
    }

    private boolean isClosed() {
        return closed.getCount() == 0;
    }

    private void ensureOpen() {
        if (isClosed()) {
            throw closedFailure();
        }
    }

    private static NgrrdClusterException closedFailure() {
        return new NgrrdClusterException(ErrorCode.CLOSED, "cliente do cluster ngrrd fechado");
    }

    private static NgrrdClusterException closedFailure(Exception cause) {
        return new NgrrdClusterException(ErrorCode.CLOSED, "cliente do cluster ngrrd fechado", cause);
    }

    /** Relança a falha de origem, a mesma instância para todos os que esperavam. */
    private static RuntimeException rethrow(Throwable failure) {
        if (failure instanceof Error error) {
            throw error;
        }
        return (RuntimeException) failure;
    }
}
