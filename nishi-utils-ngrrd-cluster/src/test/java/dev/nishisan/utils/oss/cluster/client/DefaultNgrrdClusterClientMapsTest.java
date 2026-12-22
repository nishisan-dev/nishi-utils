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

import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.ngrid.structures.NGridNodeBuilder;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mapas do nó de um cliente (8.17, §5.1), com um nó NGrid real e sozinho. Que o {@code connect} monta o nó assim é
 * coberto por {@code LightClientMembershipClusterTest}, que precisa de storages.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class DefaultNgrrdClusterClientMapsTest {

    @Test
    void noDoClienteSoRegistraNgrrdNodesEAVisaoNaoCriaOutrosMapas(@TempDir Path dataDir) throws Exception {
        NGridNodeBuilder builder = NGrid.node("127.0.0.1", 0).id("client-maps").priority(0)
                .roles("client", NodeInfo.ROLE_LEADER_INELIGIBLE).dataDir(dataDir);
        CatalogService.declareClientMaps(builder);

        try (NGridNode node = builder.start()) {
            assertOnlyNodesMap(node);

            ClientCatalogView catalog = new ClientCatalogView(node);
            NodeCapabilities capabilities = NodeCapabilities.from(catalog);
            CatalogNodeMaintenanceView maintenance =
                    new CatalogNodeMaintenanceView(catalog::nodeStatusLocal, Clock.systemUTC());

            // Logo depois da conexão o mapa ainda está vazio: nada disto espera, vai à rede ou inventa resposta.
            assertTrue(catalog.nodeStatusLocal("storage-a").isEmpty());
            assertEquals(-1L, capabilities.localAdvertisedAt("storage-a", StorageCapabilities.OPEN_DEFINITION_REF));
            assertTrue(maintenance.maintenance("storage-a").isEmpty());

            assertOnlyNodesMap(node);
        }
        assertFalse(Files.exists(dataDir.resolve("maps").resolve(CatalogService.CATALOG_MAP)));
        assertFalse(Files.exists(dataDir.resolve("maps").resolve(CatalogService.GEOMETRIES_MAP)));
    }

    private static void assertOnlyNodesMap(NGridNode node) {
        Set<String> maps = Set.copyOf(node.getMapNames());
        assertTrue(maps.contains(CatalogService.NODES_MAP), "registra ngrrd.nodes: " + maps);
        assertFalse(maps.contains(CatalogService.CATALOG_MAP), "sem réplica do catálogo: " + maps);
        assertFalse(maps.contains(CatalogService.GEOMETRIES_MAP), "sem réplica das geometrias: " + maps);
    }
}
