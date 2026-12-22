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
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Cache de rotas do cliente com teto (8.17, §4.2): LRU segmentado em até {@value #STRIPES} faixas, cada uma um
 * {@link LinkedHashMap} em ordem de acesso sob um lock próprio. O total de entradas nunca passa do teto.
 *
 * <p>Precedência entre as fontes de uma entrada, da mais forte para a mais fraca:</p>
 * <ol>
 *   <li><b>Lápide</b> ({@link RouteEntry.State#DELETED}): nada com a mesma geração a substitui. Sai quando o líder
 *       mostra outra geração ou a ausência da série, em resposta a uma pergunta feita depois da lápide.</li>
 *   <li><b>Resposta do líder</b> (autoritativa): substitui dicas e respostas anteriores. Entre duas respostas cujas
 *       perguntas se cruzaram, fica a de {@code updatedAtEpochMs} maior.</li>
 *   <li><b>Dica</b> de {@code WRONG_OWNER}: só muda o dono de uma entrada conhecida, e não vale contra uma resposta do
 *       líder com menos de {@link #AUTHORITATIVE_HINT_HOLD} (#177).</li>
 * </ol>
 *
 * <p>Uma recusa guardada pode ser perdida (despejo, resposta do líder): a consequência é um reenvio que o nó recusa de
 * novo, nunca uma escrita aceita indevidamente (I6). A de quarentena vence sozinha ({@link #QUARANTINE_HOLD}): sem isso, a
 * série cuja quarentena foi resolvida no nó continuaria recusada aqui.</p>
 *
 * <p>Thread-safe, sem I/O e sem chamadas a outros componentes sob os locks. O aviso de cache pequeno só sai de
 * {@link #lookup}, fora do lock da faixa; {@link #get} e {@link #routeRetired} podem ser chamados sob o lock da
 * rota.</p>
 */
final class BoundedRouteCache implements RouteCache {

    private static final Logger LOGGER = Logger.getLogger(BoundedRouteCache.class.getName());

    /**
     * Por quanto tempo uma entrada confirmada pelo líder resiste a uma dica de {@code WRONG_OWNER} que aponte outro dono
     * (#177): a dica pode vir de um storage com a réplica do catálogo atrasada, e sobrepor a resposta que o líder acabou
     * de dar recolocaria o cliente no pingue-pongue entre origem e destino.
     */
    static final Duration AUTHORITATIVE_HINT_HOLD = Duration.ofSeconds(2);

    /**
     * Validade de uma recusa {@link ErrorCode#QUARANTINED} guardada, contada de quando ela foi gravada. Depois disso a
     * entrada volta sem a recusa, e quem decide é o nó. A de cerca ({@link ErrorCode#FENCED}) não vence.
     */
    static final Duration QUARANTINE_HOLD = Duration.ofSeconds(60);

    static final int STRIPES = 64;
    /** Abaixo disto por faixa, o cache usa menos faixas: faixas minúsculas despejariam muito antes do teto. */
    static final int MIN_ENTRIES_PER_STRIPE = 64;
    /** Teto do dicionário de nós, definições e geometrias. Cheio, ele recomeça vazio. */
    static final int MAX_INTERNED = 8_192;

    static final Duration UNDERSIZED_WINDOW = Duration.ofMinutes(1);
    static final Duration UNDERSIZED_LOG_INTERVAL = Duration.ofMinutes(10);
    private static final int UNDERSIZED_MISS_PERCENT = 20;

    private final int maxEntries;
    private final Clock clock;
    private final Stripe[] stripes;
    private final ConcurrentMap<String, String> interned = new ConcurrentHashMap<>();

    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder evictions = new LongAdder();

    private final ReentrantLock windowLock = new ReentrantLock();
    private volatile long windowStartMs;
    private long windowHits;
    private long windowMisses;
    private long windowEvictions;
    private boolean undersizedLogged;
    private long undersizedLoggedAtMs;

    /**
     * @param maxEntries teto de entradas ({@code client.routes.maxEntries}), lápides incluídas
     * @param clock      relógio da retenção da resposta do líder e do aviso de cache pequeno
     */
    BoundedRouteCache(int maxEntries, Clock clock) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries deve ser >= 1: " + maxEntries);
        }
        this.maxEntries = maxEntries;
        this.clock = Objects.requireNonNull(clock, "clock");
        int count = Math.max(1, Math.min(STRIPES, maxEntries / MIN_ENTRIES_PER_STRIPE));
        this.stripes = new Stripe[count];
        for (int i = 0; i < count; i++) {
            stripes[i] = new Stripe(maxEntries / count + (i < maxEntries % count ? 1 : 0));
        }
        this.windowStartMs = clock.millis();
    }

    /** Faixa do cache: LRU próprio, com a sua parte do teto. */
    private static final class Stripe {
        private final ReentrantLock lock = new ReentrantLock();
        private final LinkedHashMap<String, RouteEntry> entries = new LinkedHashMap<>(16, 0.75f, true);
        /** Quando cada recusa de quarentena guardada em {@link #entries} foi gravada. Quase sempre vazio. */
        private final Map<String, Long> quarantinedAtMs = new HashMap<>();
        private final int capacity;

        private Stripe(int capacity) {
            this.capacity = capacity;
        }

        private void remove(String seriesKey) {
            entries.remove(seriesKey);
            quarantinedAtMs.remove(seriesKey);
        }
    }

    /**
     * Faixa da chave, pelos bits altos do hash multiplicado: os bits baixos escolhem o balde dentro do mapa da faixa, e
     * reusá-los deixaria a maior parte dos baldes vazia.
     */
    private Stripe stripe(String seriesKey) {
        long spread = (seriesKey.hashCode() * 0x9E3779B9) & 0xFFFFFFFFL;
        return stripes[(int) ((spread * stripes.length) >>> 32)];
    }

    /** Grava a entrada e despeja a menos usada se a faixa passou da sua parte do teto. Chamado sob o lock da faixa. */
    private void put(Stripe stripe, String seriesKey, RouteEntry entry) {
        stripe.entries.put(seriesKey, entry);
        if (entry.refusalCode() == ErrorCode.QUARANTINED) {
            stripe.quarantinedAtMs.put(seriesKey, clock.millis());
        } else {
            stripe.quarantinedAtMs.remove(seriesKey);
        }
        if (stripe.entries.size() > stripe.capacity) {
            stripe.remove(stripe.entries.keySet().iterator().next());
            evictions.increment();
        }
    }

    /**
     * Tira a recusa de quarentena vencida. Com o relógio local de volta ao passado ela também sai: perder uma recusa é
     * seguro, prendê-la não. Chamado sob o lock da faixa.
     */
    private RouteEntry withoutExpiredQuarantine(Stripe stripe, String seriesKey, RouteEntry entry) {
        if (entry == null || entry.refusalCode() != ErrorCode.QUARANTINED) {
            return entry;
        }
        long age = clock.millis() - stripe.quarantinedAtMs.get(seriesKey);
        if (age >= 0 && age < QUARANTINE_HOLD.toMillis()) {
            return entry;
        }
        RouteEntry released = withRefusal(entry, null, 0L);
        put(stripe, seriesKey, released);
        return released;
    }

    // ---------------------------------------------------------------- leitura

    /** {@inheritDoc} Inclui lápides. Conta como uso para o LRU, mas não como acerto nem erro ({@link #lookup}). */
    @Override
    public RouteEntry get(String seriesKey) {
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            return withoutExpiredQuarantine(stripe, seriesKey, stripe.entries.get(seriesKey));
        } finally {
            stripe.lock.unlock();
        }
    }

    /**
     * Entrada {@code ACTIVE} da série para a admissão de uma escrita, contada como acerto; {@code null}, contado como
     * erro, se não há entrada ou se ela é uma lápide. Pode registrar o aviso de cache pequeno: não chamar sob o lock da
     * rota.
     */
    RouteEntry lookup(String seriesKey) {
        checkUndersized();
        RouteEntry entry = get(seriesKey);
        if (entry == null || entry.state() != RouteEntry.State.ACTIVE) {
            misses.increment();
            return null;
        }
        hits.increment();
        return entry;
    }

    // ---------------------------------------------------------------- resposta do líder

    /** Instante a passar como {@code askedAtMs}: lido antes de perguntar ao líder ou ao dono. */
    long now() {
        return clock.millis();
    }

    /**
     * Aplica a resposta do líder sobre uma série.
     *
     * <ul>
     *   <li>{@code ACTIVE} sem exclusão em curso: grava a entrada autoritativa.</li>
     *   <li>{@code MIGRATING} ou com exclusão em curso: nada é gravado; a entrada conhecida sai se a resposta a
     *       desmente (outra geração, ou a geração que está sendo apagada).</li>
     *   <li>Ausente ({@code null}): a entrada conhecida e a lápide saem.</li>
     * </ul>
     *
     * @param askedAtMs {@link #now()} de antes da pergunta: a resposta não desfaz uma lápide nem uma resposta do líder
     *                  gravadas depois disso
     * @return a rota a usar: a entrada gravada, a do cache se ela for mais nova que a resposta, ou, para o que não se
     *         grava, uma entrada não autoritativa só para quem chamou; {@code null} se a série está ausente ou em
     *         exclusão
     */
    RouteEntry leaderAnswered(String seriesKey, SeriesPlacement placement, long askedAtMs) {
        long now = clock.millis();
        boolean cacheable = placement != null && placement.state() == PlacementState.ACTIVE
                && placement.deletion() == null;
        RouteEntry answer = placement == null || placement.deletion() != null ? null
                : entry(placement.ownerNodeId(), placement.generationId(), placement.updatedAtEpochMs(), cacheable, now,
                        placement.definitionName(), placement.geometryId());
        if (cacheable) {
            return store(seriesKey, answer, askedAtMs);
        }
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            RouteEntry current = stripe.entries.get(seriesKey);
            if (current == null) {
                return answer;
            }
            boolean active = current.state() == RouteEntry.State.ACTIVE;
            // Uma dica não segura a entrada contra a resposta do líder, mesmo gravada depois da pergunta.
            boolean crossed = storedSince(current, askedAtMs, now) && (!active || current.authoritative());
            boolean contradicted = placement == null
                    || !current.generationId().equals(placement.generationId())
                    || (active && placement.deletion() != null);
            if (contradicted && !crossed) {
                stripe.remove(seriesKey);
            }
            return answer;
        } finally {
            stripe.lock.unlock();
        }
    }

    /**
     * Registra uma série que o dono acabou de abrir com a definição de quem escreve: a entrada passa a levar essa
     * definição, e os próximos acertos não repetem o {@code OPEN}.
     *
     * @param authoritative {@code true} se o dono que abriu é o que o líder informou
     * @return o que ficou no cache, com a recusa de cerca que a entrada já levava, ou a resposta do líder mais nova que
     *         esta abertura; diante de uma lápide, que não cede, uma entrada só para quem chamou (ver
     *         {@link #deletedSince})
     */
    RouteEntry opened(String seriesKey, String ownerNodeId, String generationId, long updatedAtEpochMs,
            boolean authoritative, String definitionName, String geometryId, long askedAtMs) {
        RouteEntry answer = entry(ownerNodeId, generationId, updatedAtEpochMs, authoritative, clock.millis(),
                definitionName, geometryId);
        return store(seriesKey, answer, askedAtMs);
    }

    /** Aplica a precedência da classe e devolve a entrada que vale: {@code answer} ou a do cache, se mais nova. */
    private RouteEntry store(String seriesKey, RouteEntry answer, long askedAtMs) {
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            RouteEntry current = stripe.entries.get(seriesKey);
            if (current != null) {
                boolean sameGeneration = current.generationId().equals(answer.generationId());
                boolean crossed = storedSince(current, askedAtMs, answer.storedAtMs());
                if (current.state() == RouteEntry.State.DELETED) {
                    if (sameGeneration || crossed) {
                        return answer;
                    }
                } else if (crossed && current.authoritative()
                        && current.updatedAtEpochMs() > answer.updatedAtEpochMs()) {
                    return current;
                } else if (sameGeneration && current.refusalCode() == ErrorCode.FENCED) {
                    // A cerca é da geração e sobrevive à troca de dono. A quarentena é da cópia de um nó e pode já ter
                    // sido resolvida: não é levada adiante.
                    answer = withRefusal(answer, ErrorCode.FENCED, current.refusalEpoch());
                }
            }
            put(stripe, seriesKey, answer);
            return answer;
        } finally {
            stripe.lock.unlock();
        }
    }

    /**
     * {@code true} se a lápide da geração foi gravada depois da pergunta: uma resposta {@code ACTIVE} com essa mesma
     * geração é anterior à exclusão, e vale perguntar de novo.
     */
    boolean deletedSince(String seriesKey, String generationId, long askedAtMs) {
        RouteEntry current = get(seriesKey);
        return current != null && current.state() == RouteEntry.State.DELETED
                && current.generationId().equals(generationId) && storedSince(current, askedAtMs, clock.millis());
    }

    /** {@code true} se há uma lápide desta geração, gravada antes ou depois de qualquer pergunta. */
    boolean isDeleted(String seriesKey, String generationId) {
        RouteEntry current = get(seriesKey);
        return current != null && current.state() == RouteEntry.State.DELETED
                && current.generationId().equals(generationId);
    }

    /**
     * {@code true} se a entrada foi gravada em {@code askedAtMs} ou depois. O empate conta como depois. Uma entrada
     * carimbada no futuro (o relógio local voltou) não conta.
     */
    private static boolean storedSince(RouteEntry entry, long askedAtMs, long now) {
        return entry.storedAtMs() >= askedAtMs && entry.storedAtMs() <= now;
    }

    // ---------------------------------------------------------------- dicas, lápides e invalidação

    /**
     * Registra a dica de dono de um {@code WRONG_OWNER} (#177). A dica leva o maior {@code updatedAtEpochMs} conhecido
     * da série, nunca o relógio do cliente, para não passar por mais fresca do que é. É ignorada quando só confirma o
     * que o líder disse, quando contradiz uma resposta do líder com menos de {@link #AUTHORITATIVE_HINT_HOLD}, ou diante
     * de uma lápide.
     *
     * @param replica placement da réplica local, ou {@code null} se o cliente não a tem
     * @return {@code false} se nada se sabe da série: sem geração, a dica não vira entrada
     */
    boolean noteOwner(String seriesKey, String ownerNodeId, SeriesPlacement replica) {
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            long now = clock.millis();
            RouteEntry current = stripe.entries.get(seriesKey);
            if (current != null && current.state() == RouteEntry.State.DELETED) {
                return true;
            }
            if (current == null && replica == null) {
                return false;
            }
            if (current != null && current.authoritative()
                    && (ownerNodeId.equals(current.ownerNodeId()) || held(current, now))) {
                return true;
            }
            RouteEntry hint;
            if (current == null) {
                hint = entry(ownerNodeId, replica.generationId(), replica.updatedAtEpochMs(), false, now,
                        replica.definitionName(), replica.geometryId());
            } else {
                long stamp = replica == null ? current.updatedAtEpochMs()
                        : Math.max(current.updatedAtEpochMs(), replica.updatedAtEpochMs());
                hint = entry(ownerNodeId, current.generationId(), stamp, false, now, current.definitionName(),
                        current.geometryId());
                if (current.refusalCode() == ErrorCode.FENCED) {
                    hint = withRefusal(hint, ErrorCode.FENCED, current.refusalEpoch());
                }
            }
            put(stripe, seriesKey, hint);
            return true;
        } finally {
            stripe.lock.unlock();
        }
    }

    private static boolean held(RouteEntry entry, long now) {
        long age = now - entry.storedAtMs();
        return age >= 0 && age < AUTHORITATIVE_HINT_HOLD.toMillis();
    }

    /**
     * Grava a lápide de {@code generationId}. Uma entrada {@code ACTIVE} de outra geração fica como está: a notícia é de
     * uma geração que o cache já não usa. Sem geração, só descarta a entrada.
     */
    void noteDeleted(String seriesKey, String generationId) {
        if (generationId == null) {
            invalidate(seriesKey);
            return;
        }
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            RouteEntry current = stripe.entries.get(seriesKey);
            if (current != null && current.state() == RouteEntry.State.ACTIVE
                    && !current.generationId().equals(generationId)) {
                return;
            }
            put(stripe, seriesKey, new RouteEntry(null, generationId, 0L, false, clock.millis(),
                    RouteEntry.State.DELETED, null, null, null, 0L));
        } finally {
            stripe.lock.unlock();
        }
    }

    /** Descarta a entrada {@code ACTIVE} da série. A lápide fica: ela só sai por resposta do líder ou despejo. */
    void invalidate(String seriesKey) {
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            RouteEntry current = stripe.entries.get(seriesKey);
            if (current != null && current.state() == RouteEntry.State.ACTIVE) {
                stripe.remove(seriesKey);
            }
        } finally {
            stripe.lock.unlock();
        }
    }

    /** Remove a entrada só se ela ainda é {@code expected} (a mesma instância). */
    void remove(String seriesKey, RouteEntry expected) {
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            if (stripe.entries.get(seriesKey) == expected) {
                stripe.remove(seriesKey);
            }
        } finally {
            stripe.lock.unlock();
        }
    }

    /** Grava uma dica para uma série de que o cache nada sabe; não faz nada se já há entrada ou lápide. */
    void putHintIfAbsent(String seriesKey, SeriesPlacement hint) {
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            if (stripe.entries.get(seriesKey) == null) {
                put(stripe, seriesKey, entry(hint.ownerNodeId(), hint.generationId(), hint.updatedAtEpochMs(), false,
                        clock.millis(), hint.definitionName(), hint.geometryId()));
            }
        } finally {
            stripe.lock.unlock();
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>A entrada criada aqui não tem carimbo de placement ({@code updatedAtEpochMs = 0}) nem definição: quem escreve
     * direto confere a definição no líder antes de usá-la.</p>
     *
     * <p>A recusa {@link ErrorCode#QUARANTINED} é da cópia de um nó: só marca a entrada que aponta para o mesmo dono da
     * rota. Repetida sobre uma já guardada, não renova o prazo dela ({@link #QUARANTINE_HOLD}): a rota pode só estar
     * devolvendo a recusa que recebeu do cache ao ser ativada.</p>
     */
    @Override
    public void routeRetired(String seriesKey, String ownerNodeId, String generationId, ErrorCode refusalCode,
            long refusalEpoch) {
        Stripe stripe = stripe(seriesKey);
        stripe.lock.lock();
        try {
            RouteEntry current = stripe.entries.get(seriesKey);
            if (current == null) {
                RouteEntry retired = entry(ownerNodeId, generationId, 0L, false, clock.millis(), null, null);
                put(stripe, seriesKey, refusalCode == null ? retired
                        : withRefusal(retired, refusalCode, refusalEpoch));
                return;
            }
            if (refusalCode == null || current.state() != RouteEntry.State.ACTIVE
                    || !current.generationId().equals(generationId)) {
                return;
            }
            if (refusalCode == ErrorCode.FENCED && current.refusalCode() == ErrorCode.FENCED
                    && current.refusalEpoch() >= refusalEpoch) {
                return;
            }
            if (refusalCode == ErrorCode.QUARANTINED && (current.refusalCode() == ErrorCode.QUARANTINED
                    || !current.ownerNodeId().equals(ownerNodeId))) {
                return;
            }
            put(stripe, seriesKey, withRefusal(current, refusalCode, refusalEpoch));
        } finally {
            stripe.lock.unlock();
        }
    }

    // ---------------------------------------------------------------- montagem das entradas

    private RouteEntry entry(String ownerNodeId, String generationId, long updatedAtEpochMs, boolean authoritative,
            long storedAtMs, String definitionName, String geometryId) {
        return new RouteEntry(intern(ownerNodeId), generationId, updatedAtEpochMs, authoritative, storedAtMs,
                RouteEntry.State.ACTIVE, intern(definitionName), intern(geometryId), null, 0L);
    }

    private static RouteEntry withRefusal(RouteEntry entry, ErrorCode refusalCode, long refusalEpoch) {
        return new RouteEntry(entry.ownerNodeId(), entry.generationId(), entry.updatedAtEpochMs(),
                entry.authoritative(), entry.storedAtMs(), entry.state(), entry.definitionName(), entry.geometryId(),
                refusalCode, refusalEpoch);
    }

    /**
     * Mesma instância para todas as entradas de um nó, de uma definição ou de uma geometria. Cheio, o dicionário
     * recomeça: as entradas antigas mantêm a instância delas e as novas voltam a compartilhar.
     */
    private String intern(String value) {
        if (value == null) {
            return null;
        }
        String known = interned.get(value);
        if (known != null) {
            return known;
        }
        if (interned.size() >= MAX_INTERNED) {
            interned.clear();
        }
        String previous = interned.putIfAbsent(value, value);
        return previous != null ? previous : value;
    }

    // ---------------------------------------------------------------- métricas e aviso

    /** Entradas no cache agora, lápides incluídas ({@code routes.cached}). */
    int size() {
        int total = 0;
        for (Stripe stripe : stripes) {
            stripe.lock.lock();
            try {
                total += stripe.entries.size();
            } finally {
                stripe.lock.unlock();
            }
        }
        return total;
    }

    /** Admissões que acharam a rota no cache ({@code routes.cacheHits}). */
    long hits() {
        return hits.sum();
    }

    /** Admissões que não acharam a rota no cache ({@code routes.cacheMisses}). */
    long misses() {
        return misses.sum();
    }

    /** Entradas despejadas pelo teto ({@code routes.evicted}). */
    long evicted() {
        return evictions.sum();
    }

    /** Tamanho do dicionário de {@link #intern}: visível para testes. */
    int internedCount() {
        return interned.size();
    }

    /**
     * Fecha a janela de {@link #UNDERSIZED_WINDOW} vencida e avisa se, nela, mais de 20% das admissões erraram o cache e
     * houve despejo pelo teto. No máximo um aviso a cada {@link #UNDERSIZED_LOG_INTERVAL}.
     */
    private void checkUndersized() {
        long now = clock.millis();
        long windowMs = UNDERSIZED_WINDOW.toMillis();
        long elapsed = now - windowStartMs;
        if ((elapsed >= 0 && elapsed < windowMs) || !windowLock.tryLock()) {
            return;
        }
        long hitCount;
        long missCount;
        long evictionCount;
        boolean warn;
        try {
            elapsed = now - windowStartMs;
            if (elapsed >= 0 && elapsed < windowMs) {
                return;
            }
            long totalHits = hits.sum();
            long totalMisses = misses.sum();
            long totalEvictions = evictions.sum();
            hitCount = totalHits - windowHits;
            missCount = totalMisses - windowMisses;
            evictionCount = totalEvictions - windowEvictions;
            windowHits = totalHits;
            windowMisses = totalMisses;
            windowEvictions = totalEvictions;
            windowStartMs = now;
            long sinceLog = now - undersizedLoggedAtMs;
            warn = evictionCount > 0 && missCount * 100 > (hitCount + missCount) * UNDERSIZED_MISS_PERCENT
                    && (!undersizedLogged || sinceLog < 0 || sinceLog >= UNDERSIZED_LOG_INTERVAL.toMillis());
            if (warn) {
                undersizedLogged = true;
                undersizedLoggedAtMs = now;
            }
        } finally {
            windowLock.unlock();
        }
        if (warn) {
            LOGGER.log(Level.WARNING, () -> "NGRRD_CLIENT_ROUTE_CACHE_UNDERSIZED maxEntries=" + maxEntries
                    + " acertos=" + hitCount + " erros=" + missCount + " despejos=" + evictionCount
                    + " acao=\"aumente client.routes.maxEntries para o número de séries que este processo escreve\"");
        }
    }
}
