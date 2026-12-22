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

import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Montagem do cliente (8.17, §5.1) pelos métodos que o {@code connect} usa, com um nó NGrid real e sozinho: o peer
 * configurado não responde, e nada aqui espera por líder.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class DefaultNgrrdClusterClientMapsTest {

    private static NgrrdClusterConfig config(Path dataDir) {
        return NgrrdClusterConfig.builder().clientId("client-maps").host("127.0.0.1").port(0).peers("127.0.0.1:1")
                .dataDir(dataDir).build();
    }

    @Test
    void noDoClienteSoRegistraNgrrdNodesEAVisaoNaoCriaOutrosMapas(@TempDir Path dataDir) throws Exception {
        NgrrdClusterConfig config = config(dataDir);

        try (NGridNode node = DefaultNgrrdClusterClient.nodeBuilder(config, dataDir).start()) {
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
        assertNoCatalogOnDisk(dataDir);
    }

    @Test
    void clienteMontadoTemUmCacheDeRotasSoESegueSemOutrosMapas(@TempDir Path dataDir) throws Exception {
        NgrrdClusterConfig config = config(dataDir);
        NGridNode node = DefaultNgrrdClusterClient.nodeBuilder(config, dataDir).start();

        try (DefaultNgrrdClusterClient client = DefaultNgrrdClusterClient.assemble(config, node, dataDir, false)) {
            // A lápide gravada pelo resolver recusa a escrita no dispatcher, sem rede: só vale se o cache for o mesmo.
            // Contexto sem geração presa: a lápide do cache não recusa um handle aberto.
            client.resolver().noteDeleted("series-1", "g1");
            NgrrdClusterException refused = assertThrows(NgrrdClusterException.class,
                    () -> client.dispatcher().enqueue("storage-a", new SeriesWrite("series-1", "in", 1L, 1d, "g1"),
                            new FakeWriterContext().unpinned()));

            assertEquals(ErrorCode.SERIES_DELETED, refused.code());
            assertOnlyNodesMap(client.node());
        }
        assertNoCatalogOnDisk(dataDir);
    }

    private static void assertNoCatalogOnDisk(Path dataDir) {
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
