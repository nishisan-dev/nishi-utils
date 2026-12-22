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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.SeriesInfo;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Lógica de {@code exists}/{@code find} de {@link DefaultNgrrdClusterClient}, isolada num
 * colaborador testável sem {@code NGridNode} real: sempre o líder, em lote, via
 * {@link CatalogLookupClient} — que nunca cria placement e nunca devolve resposta parcial (qualquer
 * falha ao consultar propaga {@link NgrrdClusterException}).
 *
 * <p>Não lê nem grava o cache de rotas (8.17, §5.2): uma entrada dele pode ter horas e não responde
 * existência, e uma consulta a muitas chaves despejaria as rotas de quem escreve.</p>
 *
 * <p>{@code MIGRATING} conta como existente: o líder devolve a entrada do catálogo independente do estado, e
 * presença já basta.</p>
 */
final class SeriesExistence {

    private final CatalogLookupClient catalogLookupClient;

    SeriesExistence(CatalogLookupClient catalogLookupClient) {
        this.catalogLookupClient = Objects.requireNonNull(catalogLookupClient, "catalogLookupClient");
    }

    /** @see NgrrdClusterClient#exists(String) */
    boolean exists(String seriesKey, Duration maxWait) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        return exists(List.of(seriesKey), maxWait).get(seriesKey);
    }

    /** @see NgrrdClusterClient#exists(Collection) */
    Map<String, Boolean> exists(Collection<String> seriesKeys, Duration maxWait) {
        Objects.requireNonNull(seriesKeys, "seriesKeys");
        Objects.requireNonNull(maxWait, "maxWait");
        List<String> distinctKeys = List.copyOf(new LinkedHashSet<>(seriesKeys));
        if (distinctKeys.isEmpty()) {
            return Map.of();
        }
        Map<String, SeriesPlacement> found = catalogLookupClient.lookup(distinctKeys, maxWait);
        Map<String, Boolean> result = new LinkedHashMap<>();
        for (String key : distinctKeys) {
            result.put(key, found.containsKey(key));
        }
        return Map.copyOf(result);
    }

    /** @see NgrrdClusterClient#find(String) */
    Optional<SeriesInfo> find(String seriesKey, Duration maxWait) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(maxWait, "maxWait");
        SeriesPlacement placement = catalogLookupClient.lookup(List.of(seriesKey), maxWait).get(seriesKey);
        return placement == null ? Optional.empty() : Optional.of(SeriesInfo.of(seriesKey, placement));
    }
}
