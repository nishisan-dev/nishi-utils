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

import dev.nishisan.utils.ngrid.structures.Consistency;
import dev.nishisan.utils.ngrid.structures.DistributedMap;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;

import java.util.Objects;
import java.util.Optional;

/**
 * O que o cliente lê do catálogo do cluster (8.17, §5.1): só o status dos storage nodes ({@code ngrrd.nodes}).
 *
 * <p>É o único lugar do cliente que chama {@code NGridNode.getMap}, e só para esse mapa: {@code getMap} cria o mapa que
 * não existe, então pedir {@code ngrrd.catalog} ou {@code ngrrd.geometries} recriaria a réplica em silêncio. O placement
 * de uma série vem do cache de rotas ou do líder ({@link PlacementResolver}, {@link CatalogLookupClient}).</p>
 */
final class ClientCatalogView {

    private final DistributedMap<String, StorageNodeStatus> nodes;

    ClientCatalogView(NGridNode node) {
        this.nodes = Objects.requireNonNull(node, "node")
                .getMap(CatalogService.NODES_MAP, String.class, StorageNodeStatus.class);
    }

    /** Status do nó na réplica local de {@code ngrrd.nodes}: eventual e sem rede; vazia logo depois da conexão. */
    Optional<StorageNodeStatus> nodeStatusLocal(String nodeId) {
        return nodes.getOptional(nodeId, Consistency.EVENTUAL);
    }

    /** Status do nó lido no líder. */
    Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) {
        return nodes.getOptional(nodeId, Consistency.STRONG);
    }
}
