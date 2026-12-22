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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.SeriesInfo;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupRequest;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre {@link SeriesExistence} (lógica de {@code exists}/{@code find} do cliente) com
 * {@link CatalogLookupClient} real sobre {@link RecordingClusterRpc} — sem {@code NGridNode} real. A resposta vem
 * sempre do líder (8.17): {@link #leader} é o catálogo dele.
 */
class ClientExistenceTest {

    private static final Duration MAX_WAIT = Duration.ofSeconds(2);
    private static final NodeId LEADER = NodeId.of("storage-leader");

    private final Map<String, SeriesPlacement> leader = new HashMap<>();
    private RecordingClusterRpc rpc;
    private SeriesExistence existence;

    private void newExistence(int batchSize) {
        newExistence(batchSize, CapabilityFixtures.advertisingAll());
    }

    private void newExistence(int batchSize, NodeCapabilities capabilities) {
        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.leader(LEADER);
        rpc.respondDefault((cmd, body) -> {
            assertEquals(Commands.CATALOG_LOOKUP, cmd);
            Map<String, SeriesPlacement> found = new HashMap<>(leader);
            found.keySet().retainAll(((CatalogLookupRequest) body).seriesKeys());
            return CatalogLookupResponse.ok(found);
        });
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(50));
        existence = new SeriesExistence(
                new CatalogLookupClient(rpc, retry, Clock.systemUTC(), batchSize, capabilities));
    }

    @Test
    void existsEFindComLiderSemCatalogLookupFalhamRapidoSemRpc() {
        newExistence(2_000, CapabilityFixtures.advertising(Set.of(StorageCapabilities.OPEN_CREATE_IF_MISSING)));

        NgrrdClusterException onExists = assertThrows(NgrrdClusterException.class,
                () -> existence.exists("m1", MAX_WAIT));
        NgrrdClusterException onBatch = assertThrows(NgrrdClusterException.class,
                () -> existence.exists(List.of("m1", "m2"), MAX_WAIT));
        NgrrdClusterException onFind = assertThrows(NgrrdClusterException.class,
                () -> existence.find("m1", MAX_WAIT));

        for (NgrrdClusterException ex : List.of(onExists, onBatch, onFind)) {
            assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, ex.code());
            assertTrue(ex.getMessage().contains(LEADER.value()), ex.getMessage());
            assertTrue(ex.getMessage().contains(StorageCapabilities.CATALOG_LOOKUP), ex.getMessage());
        }
        assertTrue(rpc.calls().isEmpty(), "nenhum CATALOG_LOOKUP a um líder que não o anuncia");
    }

    @Test
    void existsComStatusDoLiderAusenteLocalmenteConfereNaLeituraForteESegue() {
        AtomicInteger strongReads = new AtomicInteger();
        newExistence(2_000, new NodeCapabilities(nodeId -> Optional.empty(), nodeId -> {
            strongReads.incrementAndGet();
            return Optional.of(CapabilityFixtures.status(nodeId, StorageCapabilities.ALL));
        }));
        leader.put("m1", SeriesPlacement.active("storage-a", 1L));

        assertTrue(existence.exists("m1", MAX_WAIT));
        assertEquals(1, strongReads.get());
        assertEquals(1, rpc.calls().size());
    }

    @Test
    void cadaChamadaPerguntaAoLiderEVeASeriePostaEApagadaPorOutroCliente() {
        newExistence(2_000);
        assertFalse(existence.exists("s1", MAX_WAIT));
        assertTrue(existence.find("s1", MAX_WAIT).isEmpty());

        leader.put("s1", SeriesPlacement.active("storage-a", 1L));
        assertTrue(existence.exists("s1", MAX_WAIT));
        assertEquals("storage-a", existence.find("s1", MAX_WAIT).orElseThrow().ownerNodeId());

        leader.remove("s1");
        assertFalse(existence.exists("s1", MAX_WAIT), "nada guardado de antes responde existência");
        assertTrue(existence.find("s1", MAX_WAIT).isEmpty());
        assertEquals(6, rpc.calls().size());
    }

    @Test
    void existsConsultaLiderEmLote() {
        newExistence(2_000);
        for (String key : List.of("m1", "m2", "m3")) {
            leader.put(key, SeriesPlacement.active("storage-a", 1L));
        }

        Map<String, Boolean> result = existence.exists(List.of("m1", "m2", "m3"), MAX_WAIT);

        assertEquals(Map.of("m1", true, "m2", true, "m3", true), result);
        assertEquals(1, rpc.calls().size(), "3 chaves cabem numa única página de CATALOG_LOOKUP");
        assertEquals(LEADER, rpc.calls().get(0).target());
    }

    @Test
    void existsSemChavesNaoFazRpc() {
        newExistence(2_000, CapabilityFixtures.unused());

        assertEquals(Map.of(), existence.exists(List.of(), MAX_WAIT));
        assertTrue(rpc.calls().isEmpty());
    }

    @Test
    void existsSemLiderLancaExcecaoENuncaFalse() {
        newExistence(2_000);
        rpc.leader(null);

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> existence.exists("s1", Duration.ofMillis(100)));
        assertEquals(ErrorCode.NO_LEADER, ex.code());
    }

    @Test
    void existsDevolveTodasAsChavesPedidasMesmoRepetidas() {
        newExistence(2);
        leader.put("presente-1", SeriesPlacement.active("storage-a", 1L));
        leader.put("presente-2", SeriesPlacement.active("storage-b", 1L));

        Map<String, Boolean> result = existence.exists(
                List.of("presente-1", "ausente", "presente-2", "presente-1"), MAX_WAIT);

        assertEquals(Map.of("presente-1", true, "ausente", false, "presente-2", true), result);
        assertEquals(2, rpc.calls().size(), "3 chaves distintas em páginas de 2");
    }

    @Test
    void existsMigrandoEhTrue() {
        newExistence(2_000);
        leader.put("s1", SeriesPlacement.migrating(SeriesPlacement.active("storage-a", 1L), "storage-b", "mig-1", 2L));

        assertTrue(existence.exists("s1", MAX_WAIT));
    }

    @Test
    void findDevolveDonoEstadoEAlvo() {
        newExistence(2_000);
        leader.put("s1", SeriesPlacement.migrating(SeriesPlacement.active("storage-a", 1L), "storage-b", "mig-1", 2L));

        SeriesInfo info = existence.find("s1", MAX_WAIT).orElseThrow();

        assertEquals("s1", info.seriesKey());
        assertEquals("storage-a", info.ownerNodeId());
        assertEquals(PlacementState.MIGRATING, info.state());
        assertEquals("storage-b", info.targetNodeId());
    }
}
