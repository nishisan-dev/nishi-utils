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

import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Handles abertos pelo cliente — no máximo UM handle principal por chave de série — com as regras de
 * reaproveitamento de {@code DefaultNgrrdClusterClient.open}:
 * <ul>
 *   <li>{@code open} com criação: principal gravável aberto → devolve-o; principal somente leitura
 *       aberto → abre um gravável NOVO (com as opções de quem pediu criar) e o publica no lugar do
 *       somente leitura, que fica destacado do mapa (segue válido para quem o tem, com close local);
 *       sem principal ou principal fechado → abre um gravável e o publica;</li>
 *   <li>{@code open} sem criar: principal gravável aberto → devolve uma {@link ReadOnlyHandleView} sobre
 *       ele (o close da vista nunca fecha o gravável; a vista não entra no mapa); principal somente
 *       leitura aberto → devolve-o (compartilhado); sem principal ou principal fechado → abre um somente
 *       leitura e o publica.</li>
 * </ul>
 *
 * <p>Toda publicação e remoção é condicional à instância ({@code putIfAbsent}, {@code replace(key, antigo,
 * novo)}, {@code remove(key, handle)}): se o principal mudou entre a decisão e a publicação, a decisão é
 * refeita com o handle já aberto — ele é publicado sobre o principal novo ou, se este já servir ao
 * chamador, descartado localmente ({@link RemoteSeriesHandle#discard()}), sem nenhum RPC a mais.</p>
 *
 * <p>Nunca faz RPC dentro de {@code computeIfAbsent} — isso manteria o bin lock interno do
 * {@link ConcurrentHashMap} preso durante a chamada de rede do {@code OPEN}, bloqueando qualquer outra
 * série do mapa. O lock por chave ({@code openLocks}, construído sem I/O, adquirido via
 * {@link CoordinationLocks}) serializa as aberturas DA MESMA série, e o {@code OPEN} remoto do handle novo
 * roda sob ele, como na 8.5.0 — é um {@code ReentrantLock}, que libera o carrier de uma virtual thread
 * durante a espera, e só bloqueia quem abre a mesma chave. Ele evita que aberturas concorrentes abram
 * vários handles; a correção da publicação não depende dele — depende da publicação condicional. Já o release
 * depende dele para que nenhum {@code open} da mesma chave intercale com a admissão encerrada.</p>
 *
 * <p><strong>Epoch do escritor (8.16, §3.3.4 item 2).</strong> Com {@code writerEpoch > 0}, o principal que serviria
 * ao chamador só é reaproveitado se o epoch dele for igual; maior no pedido, o principal sobe o epoch
 * ({@link RemoteSeriesHandle#raiseWriterEpoch}, sob o lock da chave) e então é reaproveitado; menor no pedido,
 * {@link ErrorCode#FENCED} na hora, sem RPC. Sem epoch no pedido, o principal é reaproveitado e mantém o epoch dele.
 * Um principal sem epoch diante de um pedido com epoch é o caso "maior". Epoch com pedido sem criação (somente
 * leitura) é recusado com {@link IllegalArgumentException}.</p>
 *
 * <p>O lock da chave só sai de {@code openLocks} quando o último usuário (dono ou em espera) o devolve: a contagem
 * muda dentro de {@code compute}, então quem chega depois sempre recebe o mesmo lock de quem ainda espera por ele. Sem
 * isso, o dono soltava o lock e o tirava do mapa; quem já esperava entrava com o lock antigo, e quem chegava em seguida
 * criava um novo — os dois rodavam juntos.</p>
 *
 * <p><strong>Teto e ociosidade (8.17, §4.4).</strong> Com {@code client.handles.maxOpen} ou
 * {@code client.handles.idleTtl} ligados, a entrada de um handle ocioso pode passar a uma referência fraca
 * ({@link IdleHandleTracker}). O cache não perde um handle vivo: {@link #get} devolve o mesmo objeto enquanto alguém o
 * guardar, e o {@code open} seguinte o reaproveita sem RPC. A entrada de um handle que a aplicação largou sem fechar sai
 * depois que o coletor o recolhe, sem {@code CLOSE} ao nó, que tem a própria ociosidade. Sem as duas chaves, toda
 * entrada é forte e nenhuma operação registra uso.</p>
 */
final class SeriesHandleCache {

    /** Entrada do cache: alcança o handle, ou {@code null} se o coletor já o recolheu. */
    interface Entry {
        RemoteSeriesHandle handle();
    }

    /** Entrada sem teto nem ociosidade: segura o handle até ele sair do cache. */
    private record PinnedEntry(RemoteSeriesHandle handle) implements Entry { }

    private final ConcurrentMap<String, Entry> handles = new ConcurrentHashMap<>();
    /** Teto e ociosidade; {@code null} com as duas chaves desligadas. */
    private final IdleHandleTracker tracker;
    private final LongAdder collectedHandles = new LongAdder();

    /** Cache sem teto nem ociosidade. */
    SeriesHandleCache() {
        this(0, Duration.ZERO, key -> false, System::nanoTime);
    }

    /**
     * @param maxOpen       {@code client.handles.maxOpen}; {@code 0} = sem teto
     * @param idleTtl       {@code client.handles.idleTtl}; zero = desligado
     * @param pendingWrites se a rota de escrita da série pode ter amostra sem desfecho
     *                      ({@link WriteDispatcher#mayHavePendingWrites}); não pode bloquear
     * @param nanoClock     relógio monotônico, como {@link System#nanoTime()}
     */
    SeriesHandleCache(int maxOpen, Duration idleTtl, Predicate<String> pendingWrites, LongSupplier nanoClock) {
        this.tracker = maxOpen > 0 || !idleTtl.isZero()
                ? new IdleHandleTracker(maxOpen, idleTtl, pendingWrites, nanoClock) : null;
    }

    void fail(String key, String generation, dev.nishisan.utils.oss.cluster.api.NgrrdClusterException failure) {
        fail(key, generation, failure, 0L);
    }

    /**
     * Terminal da geração {@code generation} de {@code key} para o handle principal; com {@code fencedEpoch > 0} (cerca),
     * o handle só fecha se ainda estiver nesse epoch ou abaixo (um handle que já subiu, ou que substituiu o cercado,
     * fica aberto).
     */
    void fail(String key, String generation, NgrrdClusterException failure, long fencedEpoch) {
        RemoteSeriesHandle handle = get(key);
        if (handle != null) handle.failGeneration(generation, failure, fencedEpoch);
    }

    private final ConcurrentMap<String, OpenLock> openLocks = new ConcurrentHashMap<>();

    /** Lock de abertura de uma chave e quantos o seguram ou esperam por ele. {@code users} só muda dentro de {@code compute}. */
    private static final class OpenLock {
        private final Object identity = CoordinationLocks.newStripe();
        private int users;
    }

    /**
     * Devolve o handle de {@code seriesKey} segundo as regras da classe, abrindo um novo com
     * {@code opener} (que faz o {@code OPEN} remoto) quando nada no mapa serve — o handle novo só é
     * publicado se a abertura der certo.
     *
     * @param createIfMissing se o chamador pediu criação
     * @param opener          cria e abre um handle novo com as opções do chamador; o que ele lançar sobe
     *                        ao chamador
     */
    NgrrdHandle open(String seriesKey, boolean createIfMissing, Supplier<RemoteSeriesHandle> opener) {
        return open(seriesKey, createIfMissing, 0L, opener);
    }

    /**
     * Como {@link #open(String, boolean, Supplier)}, com o epoch do escritor pedido ({@code 0} = sem epoch) e a matriz
     * da classe: igual reaproveita, maior sobe o epoch do principal antes de reaproveitá-lo, menor lança
     * {@code FENCED} sem RPC.
     */
    NgrrdHandle open(String seriesKey, boolean createIfMissing, long writerEpoch, Supplier<RemoteSeriesHandle> opener) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(opener, "opener");
        if (writerEpoch > 0 && !createIfMissing) {
            // Um leitor nunca sobe o epoch do gravável (a vista somente leitura não cerca o escritor).
            throw new IllegalArgumentException("WriterOptions exige handle gravável (createIfMissing=true)");
        }
        NgrrdHandle reusable = reusable(get(seriesKey), createIfMissing, writerEpoch);
        if (reusable != null) {
            return reusable;
        }
        return withOpenLock(seriesKey, () -> {
            RemoteSeriesHandle opened = null;
            for (;;) {
                RemoteSeriesHandle current = get(seriesKey);
                NgrrdHandle existing = reusable(current, createIfMissing, writerEpoch);
                if (existing != null) {
                    if (opened != null) {
                        opened.discard();
                    }
                    return existing;
                }
                if (serves(current, createIfMissing)) {
                    // Epoch maior que o do principal: sobe o dele (drena, reabre) e decide de novo; se ele ficou
                    // terminal no meio, a próxima volta abre um novo. Um handle já aberto por esta chamada (o principal
                    // apareceu depois) é descartado: nunca substitui um principal que serve.
                    if (opened != null) {
                        opened.discard();
                        opened = null;
                    }
                    current.raiseWriterEpoch(writerEpoch);
                    continue;
                }
                if (opened == null) {
                    opened = opener.get();
                }
                if (publish(seriesKey, current, opened)) {
                    return opened;
                }
            }
        });
    }

    /**
     * Executa {@code action} sob o lock de abertura de {@code seriesKey}, o mesmo de {@link #open}: um {@code open}
     * concorrente da mesma chave só decide e publica depois. Usado pelo release para tirar o handle do mapa e fotografar
     * a fronteira da rota de escrita numa única seção crítica. {@code action} não deve fazer RPC.
     */
    <T> T withOpenLock(String seriesKey, Supplier<T> action) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(action, "action");
        OpenLock lock = openLocks.compute(seriesKey, (key, current) -> {
            OpenLock acquired = current != null ? current : new OpenLock();
            acquired.users++;
            return acquired;
        });
        try {
            try (var guard = CoordinationLocks.acquire(lock.identity)) {
                return action.get();
            }
        } finally {
            openLocks.computeIfPresent(seriesKey, (key, current) -> {
                if (current != lock) {
                    return current;
                }
                return --current.users == 0 ? null : current;
            });
        }
    }

    /** Locks de abertura no mapa agora — visível para testes. */
    int openLocks() {
        return openLocks.size();
    }

    /**
     * O que um {@code open} com (ou sem) criação recebe do principal {@code current}: o próprio handle,
     * uma vista somente leitura sobre ele, ou {@code null} se for preciso abrir um novo (sem principal,
     * principal fechado, ou somente leitura diante de um pedido de criação).
     */
    private static NgrrdHandle reusable(RemoteSeriesHandle current, boolean createIfMissing, long writerEpoch) {
        if (!serves(current, createIfMissing)) {
            return null;
        }
        if (writerEpoch > 0) {
            long held = current.writerEpoch();
            if (writerEpoch < held) {
                throw new NgrrdClusterException(ErrorCode.FENCED, "open de " + current.seriesKey()
                        + " com writerEpoch=" + writerEpoch + " menor que o do handle aberto (" + held + ")");
            }
            if (writerEpoch > held) {
                return null;
            }
        }
        current.noteUse();
        return current.isWritable() && !createIfMissing ? new ReadOnlyHandleView(current) : current;
    }

    /** O principal aberto serve ao modo pedido: gravável sempre; somente leitura só para quem não pede criação. */
    private static boolean serves(RemoteSeriesHandle current, boolean createIfMissing) {
        return current != null && current.isOpen() && (current.isWritable() || !createIfMissing);
    }

    /**
     * Publica {@code opened} no lugar de {@code current} só se o principal ainda for {@code current}. Uma entrada cujo
     * handle o coletor já recolheu vale como ausente.
     */
    private boolean publish(String seriesKey, RemoteSeriesHandle current, RemoteSeriesHandle opened) {
        removeCollected();
        Entry existing = handles.get(seriesKey);
        if (existing != null && existing.handle() != current) {
            return false;
        }
        Entry entry = tracker == null ? new PinnedEntry(opened) : tracker.track(seriesKey, opened);
        boolean published = existing == null ? handles.putIfAbsent(seriesKey, entry) == null
                : handles.replace(seriesKey, existing, entry);
        if (!published) {
            discard(entry);
            return false;
        }
        if (existing != null) {
            discard(existing);
            if (current == null) {
                collectedHandles.increment();
            }
        }
        if (entry instanceof IdleHandleTracker.TrackedHandle tracked) {
            tracker.published(tracked);
        }
        return true;
    }

    /** Remove {@code handle} de {@code seriesKey} só se ainda for ele o registrado (nunca um handle mais novo). */
    void remove(String seriesKey, RemoteSeriesHandle handle) {
        Entry entry = handles.get(seriesKey);
        if (entry != null && entry.handle() == handle && handles.remove(seriesKey, entry)) {
            discard(entry);
        }
    }

    private static void discard(Entry entry) {
        if (entry instanceof IdleHandleTracker.TrackedHandle tracked) {
            tracked.discard();
        }
    }

    /**
     * Handle principal registrado para {@code seriesKey}, aberto ou não; {@code null} se não houver. Não conta como uso:
     * a entrada fraca continua fraca.
     */
    RemoteSeriesHandle get(String seriesKey) {
        Entry entry = handles.get(seriesKey);
        return entry == null ? null : entry.handle();
    }

    /** Entrada de {@code seriesKey}, ou {@code null} — visível para testes. */
    Entry entry(String seriesKey) {
        return handles.get(seriesKey);
    }

    /** Quantidade de handles principais registrados, com referência forte ou fraca. */
    int size() {
        removeCollected();
        return handles.size();
    }

    /** Handles registrados só com referência fraca ({@code handles.weak}). */
    int weakHandles() {
        return tracker == null ? 0 : Math.max(0, size() - tracker.strongHandles());
    }

    /** Candidatos na fila do teto e da ociosidade — visível para testes. */
    int idleCandidates() {
        return tracker == null ? 0 : tracker.candidates();
    }

    /** Handles que o coletor recolheu sem {@code close}, desde a criação do cache ({@code handles.collected}). */
    long collectedHandles() {
        removeCollected();
        return collectedHandles.sum();
    }

    /**
     * Aplica o teto e a ociosidade e tira as entradas de handles recolhidos. Chamada a cada volta do tick do dispatcher;
     * não faz nada com as duas chaves desligadas.
     */
    void sweep() {
        if (tracker != null) {
            removeCollected();
            tracker.sweep();
        }
    }

    private void removeCollected() {
        if (tracker == null) {
            return;
        }
        for (var entry = tracker.nextCollected(); entry != null; entry = tracker.nextCollected()) {
            // Condicional à entrada: a chave já pode ter um handle mais novo.
            if (handles.remove(entry.seriesKey(), entry)) {
                collectedHandles.increment();
            }
            entry.discard();
        }
    }

    /** Cópia dos handles principais registrados neste instante, inclusive os que só têm referência fraca. */
    List<RemoteSeriesHandle> snapshot() {
        return handles.values().stream().map(Entry::handle).filter(Objects::nonNull).toList();
    }
}
