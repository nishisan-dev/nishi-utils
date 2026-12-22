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
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Resolução e correção de placement consumida por {@link RemoteSeriesHandle} e
 * {@link WriteDispatcher} — isola a dependência de {@link PlacementResolver} para
 * permitir fakes nos testes unitários desses dois colaboradores. O cliente não
 * tem réplica do catálogo (8.17): o que se conhece sem RPC vem do cache de rotas.
 */
public interface PlacementLookup {

    /**
     * Placement atual da série, resolvendo com o líder ({@code ngrrd.place})
     * quando ainda não conhecido.
     */
    SeriesPlacement resolve(String seriesKey, String definitionHashHex);

    /** Fresh explicit open must bypass a removed generation in local caches. */
    default SeriesPlacement resolveFresh(String key, String hash,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry, Duration wait, String definitionName) {
        return resolve(key, hash, geometry, wait, definitionName);
    }

    /** Placement with exact requested physical geometry. */
    default SeriesPlacement resolve(String key, String hash,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry) { return resolve(key, hash); }

    /**
     * Resolves within the caller's remaining operation budget. Blocking implementations should
     * override this method to bound leader discovery, RPCs and retries by {@code maxWait}.
     * The default preserves compatibility with existing in-memory lookups.
     */
    default SeriesPlacement resolve(String key, String hash,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry, java.time.Duration maxWait) {
        return resolve(key, hash, geometry);
    }

    /**
     * Como {@link #resolve(String, String, GeometryDescriptor, Duration)}, levando também o
     * {@code metadata.name} da definição ao líder ({@code PlaceRequest.definitionName}, issue #167 item 3)
     * para as regras de placement. O default ignora o nome (compatibilidade com lookups em memória).
     */
    default SeriesPlacement resolve(String key, String hash,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry, java.time.Duration maxWait,
            String definitionName) {
        return resolve(key, hash, geometry, maxWait);
    }

    /**
     * Placement existente de {@code seriesKey}, resolvendo com o líder ({@code ngrrd.catalog.lookup})
     * quando o cache de rotas não a conhece — nunca cria posicionamento novo (nunca dispara
     * {@code ngrrd.place}). O dono que vem do cache pode estar velho de horas. Um miss verdadeiro (a
     * série não existe) é diferente de uma falha ao consultar: só o primeiro caso vira
     * {@code SeriesNotFoundException}.
     *
     * @throws dev.nishisan.utils.oss.api.SeriesNotFoundException se o líder confirmar que não há
     *         placement para {@code seriesKey}
     * @throws dev.nishisan.utils.oss.cluster.api.NgrrdClusterException se não foi possível confirmar
     *         com o líder (sem líder, timeout, falha de transporte, resposta inválida) — nunca
     *         interpretado como ausência da série
     */
    SeriesPlacement resolveExisting(String seriesKey, Duration maxWait);

    /**
     * Como {@link #resolveExisting}, mas SEMPRE confirma com o líder ({@code ngrrd.catalog.lookup}),
     * ignorando o cache de rotas — usado quando um dono respondeu {@code WRONG_OWNER} sem informar o dono
     * novo a um handle somente leitura, ou quando o dono que veio do cache não responde: a entrada pode
     * apontar um nó que já não tem a série, e a operação voltaria a ele até o prazo de retentativa se
     * esgotar. Nunca cria posicionamento.
     *
     * @throws dev.nishisan.utils.oss.api.SeriesNotFoundException com
     *         {@code NOT_PLACED} se o líder confirmar que não há placement para {@code seriesKey}
     * @throws dev.nishisan.utils.oss.cluster.api.NgrrdClusterException se não foi possível confirmar
     *         com o líder — nunca interpretado como ausência da série
     */
    SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait);

    /**
     * Versão em lote de {@link #resolveExistingAtLeader(String, Duration)}: placements presentes no líder
     * para {@code seriesKeys}, com as chaves ausentes fora do mapa (nunca {@code SeriesNotFoundException}).
     * Usada pelo {@link WriteDispatcher} para desempatar, com autoridade, dicas de dono contraditórias
     * de várias séries numa única consulta.
     *
     * <p>A implementação padrão consulta chave a chave dentro de um prazo único ({@code maxWait} vale
     * para o lote inteiro); implementações com consulta em lote real ({@link PlacementResolver}) devem
     * sobrescrevê-la com uma só chamada ao líder.</p>
     *
     * @throws dev.nishisan.utils.oss.cluster.api.NgrrdClusterException se não foi possível confirmar
     *         com o líder — nunca interpretado como ausência das séries
     */
    default Map<String, SeriesPlacement> resolveExistingAtLeader(Collection<String> seriesKeys, Duration maxWait) {
        Objects.requireNonNull(seriesKeys, "seriesKeys");
        Objects.requireNonNull(maxWait, "maxWait");
        long deadlineNanos = System.nanoTime() + maxWait.toNanos();
        Map<String, SeriesPlacement> found = new LinkedHashMap<>();
        for (String seriesKey : new LinkedHashSet<>(seriesKeys)) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                        "prazo esgotado ao consultar o líder sobre " + seriesKeys.size() + " série(s)");
            }
            try {
                found.put(seriesKey, resolveExistingAtLeader(seriesKey, Duration.ofNanos(remainingNanos)));
            } catch (SeriesNotFoundException absent) {
                // Ausente no líder: fica fora do mapa, como na consulta em lote.
            }
        }
        return found;
    }

    /**
     * Placement no cache de rotas, sem nenhum RPC ao líder — {@link Optional#empty()} se a série não está
     * nele. Traz só dono, geração, carimbo e definição; não serve para responder existência.
     */
    Optional<SeriesPlacement> placementCached(String seriesKey);

    /** Descarta a entrada de {@code seriesKey} no cache de rotas, se houver. */
    void invalidate(String seriesKey);

    /**
     * Como {@link #invalidate}, mas só se a entrada ainda for {@code seen}, lida antes por
     * {@link #placementCached}: outra thread pode já ter posto no lugar a resposta do líder. O default
     * confere e descarta em dois passos; {@link PlacementResolver} faz os dois sob o mesmo lock.
     */
    default void invalidateIfUnchanged(String seriesKey, SeriesPlacement seen) {
        if (placementCached(seriesKey).filter(seen::equals).isPresent()) {
            invalidate(seriesKey);
        }
    }

    /**
     * Aponta a entrada do cache de rotas para {@code ownerNodeId} sem consultar
     * o líder — usado quando uma resposta {@code WRONG_OWNER} já traz o dono
     * correto.
     */
    void noteOwner(String seriesKey, String ownerNodeId);
    /** Esconde a geração apagada: ela não volta a ser usada enquanto o líder não mostrar outra. */
    default void noteDeleted(String seriesKey, String generation) { invalidate(seriesKey); }

}
