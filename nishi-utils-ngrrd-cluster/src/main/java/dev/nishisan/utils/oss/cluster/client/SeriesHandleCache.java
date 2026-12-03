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

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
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
 */
final class SeriesHandleCache {

    private final ConcurrentMap<String, RemoteSeriesHandle> handles = new ConcurrentHashMap<>();
    void fail(String key, String generation, dev.nishisan.utils.oss.cluster.api.NgrrdClusterException failure) {
        fail(key, generation, failure, 0L);
    }

    /**
     * Terminal da geração {@code generation} de {@code key} para o handle principal; com {@code fencedEpoch > 0} (cerca),
     * o handle só fecha se ainda estiver nesse epoch ou abaixo (um handle que já subiu, ou que substituiu o cercado,
     * fica aberto).
     */
    void fail(String key, String generation, NgrrdClusterException failure, long fencedEpoch) {
        RemoteSeriesHandle handle = handles.get(key);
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
        NgrrdHandle reusable = reusable(handles.get(seriesKey), createIfMissing, writerEpoch);
        if (reusable != null) {
            return reusable;
        }
        return withOpenLock(seriesKey, () -> {
            RemoteSeriesHandle opened = null;
            for (;;) {
                RemoteSeriesHandle current = handles.get(seriesKey);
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
        return current.isWritable() && !createIfMissing ? new ReadOnlyHandleView(current) : current;
    }

    /** O principal aberto serve ao modo pedido: gravável sempre; somente leitura só para quem não pede criação. */
    private static boolean serves(RemoteSeriesHandle current, boolean createIfMissing) {
        return current != null && current.isOpen() && (current.isWritable() || !createIfMissing);
    }

    /** Publica {@code opened} no lugar de {@code current} só se o principal ainda for {@code current}. */
    private boolean publish(String seriesKey, RemoteSeriesHandle current, RemoteSeriesHandle opened) {
        if (current == null) {
            return handles.putIfAbsent(seriesKey, opened) == null;
        }
        return handles.replace(seriesKey, current, opened);
    }

    /** Remove {@code handle} de {@code seriesKey} só se ainda for ele o registrado (nunca um handle mais novo). */
    void remove(String seriesKey, RemoteSeriesHandle handle) {
        handles.remove(seriesKey, handle);
    }

    /** Handle principal registrado para {@code seriesKey}, aberto ou não; {@code null} se não houver. */
    RemoteSeriesHandle get(String seriesKey) {
        return handles.get(seriesKey);
    }

    /** Quantidade de handles principais registrados. */
    int size() {
        return handles.size();
    }

    /** Cópia dos handles principais registrados neste instante. */
    List<RemoteSeriesHandle> snapshot() {
        return List.copyOf(handles.values());
    }
}
