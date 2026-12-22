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
package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;

import java.util.Map;

/**
 * Séries {@link PlacementState#MIGRATING} que ainda têm um nó como dono, segundo a cópia local do catálogo. Uso interno do
 * módulo. {@code CatalogService#seriesByOwnerLocal()} só lista as {@code ACTIVE}; estas ficam fora dele, e enquanto o
 * registro não é resolvido a única cópia que conta pode ser a do dono.
 *
 * @param count         quantas são
 * @param exampleSeries a de menor chave, ou {@code null} se não houver nenhuma
 * @param exampleTarget destino gravado em {@code exampleSeries}
 */
public record OutboundMigrations(long count, String exampleSeries, String exampleTarget) {

    /** Conta em {@code placements} as migrações com {@code ownerNodeId} como dono. */
    public static OutboundMigrations of(Map<String, SeriesPlacement> placements, String ownerNodeId) {
        long count = 0;
        String series = null;
        String target = null;
        for (Map.Entry<String, SeriesPlacement> entry : placements.entrySet()) {
            SeriesPlacement placement = entry.getValue();
            if (placement.state() != PlacementState.MIGRATING || !placement.isOwnedBy(ownerNodeId)) {
                continue;
            }
            count++;
            if (series == null || entry.getKey().compareTo(series) < 0) {
                series = entry.getKey();
                target = placement.targetNodeId();
            }
        }
        return new OutboundMigrations(count, series, target);
    }

    /** Se não há nenhuma. */
    public boolean isEmpty() {
        return count == 0;
    }

    /** Quantidade e exemplo, para as mensagens ao operador. */
    public String describe() {
        return count + " série(s) em MIGRATING (ex.: " + exampleSeries + " -> " + exampleTarget + ")";
    }
}
