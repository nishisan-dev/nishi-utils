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

import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * {@link NodeMaintenanceView} do cliente: lê o status do nó na réplica local de {@code ngrrd.nodes}
 * ({@link ClientCatalogView#nodeStatusLocal}) e guarda o resultado por {@link #CACHE_TTL} por nó. A réplica pode estar
 * atrasada em relação ao líder (R-M1), ou ainda vazia logo depois da conexão: isso só atrasa a supressão do WARN e a
 * extensão do prazo.
 */
final class CatalogNodeMaintenanceView implements NodeMaintenanceView {

    private static final Logger LOGGER = Logger.getLogger(CatalogNodeMaintenanceView.class.getName());

    /** Validade de cada leitura em cache, por nó. */
    static final Duration CACHE_TTL = Duration.ofSeconds(1);

    private final Function<String, Optional<StorageNodeStatus>> localStatus;
    private final Clock clock;
    private final ConcurrentMap<String, Cached> cache = new ConcurrentHashMap<>();

    private record Cached(long expiresAtMs, Optional<MaintenanceInfo> maintenance) { }

    /**
     * @param localStatus leitura local (sem rede) do status de um nó no catálogo
     * @param clock       relógio da validade do cache
     */
    CatalogNodeMaintenanceView(Function<String, Optional<StorageNodeStatus>> localStatus, Clock clock) {
        this.localStatus = Objects.requireNonNull(localStatus, "localStatus");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public Optional<MaintenanceInfo> maintenance(String nodeId) {
        if (nodeId == null) {
            return Optional.empty();
        }
        long now = clock.millis();
        Cached cached = cache.get(nodeId);
        if (cached != null && now < cached.expiresAtMs()) {
            return cached.maintenance();
        }
        Optional<MaintenanceInfo> maintenance = read(nodeId);
        cache.put(nodeId, new Cached(now + CACHE_TTL.toMillis(), maintenance));
        return maintenance;
    }

    /** Lê a réplica local; uma falha vira "sem manutenção" (só afeta log e prazo) e fica no log em FINE. */
    private Optional<MaintenanceInfo> read(String nodeId) {
        try {
            return localStatus.apply(nodeId).flatMap(StorageNodeStatus::maintenance);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, e, () -> "Falha ao ler o status de " + nodeId + " na réplica local de ngrrd.nodes;"
                    + " tratando como fora de manutenção");
            return Optional.empty();
        }
    }
}
