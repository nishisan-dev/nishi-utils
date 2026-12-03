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
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@code ngridLeaderLineage} no cliente (8.16.0): vai ao líder, que tem de anunciar {@code ngrid.lineage}. */
class NgridLineageClientTest {

    private static final NodeId LEADER = NodeId.of("storage-0");
    private static final NodeId OTHER = NodeId.of("storage-1");
    private static final AdminLineageRequest REQUEST = new AdminLineageRequest("storage-2", "map:ngrrd.catalog",
            "storage-0", 12L, "operador", true, false);

    /** Capacidades de um nó 8.15, sem {@code ngrid.lineage}. */
    private static Set<String> previousVersion() {
        Set<String> capabilities = new HashSet<>(StorageCapabilities.ALL);
        capabilities.remove(StorageCapabilities.NGRID_LINEAGE);
        return capabilities;
    }

    private static AdminLineageResponse ok(String leader) {
        return new AdminLineageResponse(SeriesStatus.OK, leader, null, "storage-2", "map:ngrrd.catalog", false, leader,
                true, "DIVERGED", leader, 12L, 12L, 3L, 1L, false, false, 3L, "ACCEPTED",
                false, null);
    }

    private static AdminLineageResponse call(RecordingClusterRpc rpc, NodeCapabilities capabilities) {
        return DefaultNgrrdClusterClient.ngridLeaderLineage(rpc, capabilities, Duration.ofSeconds(1),
                () -> LEADER, REQUEST);
    }

    @Test
    void enviaOPedidoAoLiderEDevolveAResposta() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("cli"));
        AdminLineageResponse response = ok(LEADER.value());
        rpc.respondDefault((command, body) -> response);

        assertSame(response, call(rpc, CapabilityFixtures.advertisingAll()));
        assertEquals(1, rpc.calls().size());
        assertEquals(new RecordingClusterRpc.Recorded(LEADER, Commands.ADMIN_NGRID_LINEAGE, REQUEST),
                rpc.calls().get(0));
    }

    @Test
    void liderDeVersaoAnteriorRespondeUnsupportedSemEnviarOPedido() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("cli"));
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> call(rpc, CapabilityFixtures.advertising(previousVersion())));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code());
        assertTrue(rpc.calls().isEmpty(), "um líder 8.15 não recebe o comando que não conhece");
    }

    @Test
    void dicaNotLeaderEConferidaESeguida() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("cli"));
        rpc.respondNext((command, body) -> AdminLineageResponse.notLeader(OTHER.value(), REQUEST));
        AdminLineageResponse response = ok(OTHER.value());
        rpc.respondNext((command, body) -> response);

        assertSame(response, call(rpc, CapabilityFixtures.advertisingAll()));
        assertEquals(OTHER, rpc.calls().get(1).target());

        RecordingClusterRpc mixed = new RecordingClusterRpc(NodeId.of("cli"));
        mixed.respondNext((command, body) -> AdminLineageResponse.notLeader(OTHER.value(), REQUEST));
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, () -> call(mixed,
                CapabilityFixtures.advertisingByNode(Map.of(LEADER.value(), StorageCapabilities.ALL,
                        OTHER.value(), previousVersion()))));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code());
        assertEquals(1, mixed.calls().size(), "a dica para um líder sem a capacidade não recebe o pedido");
    }

    @Test
    void erroDoLiderViraRemoteErrorComOMotivo() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("cli"));
        rpc.respondDefault((command, body) -> AdminLineageResponse.error(LEADER.value(), REQUEST,
                "storage-2 não anuncia ngrid.lineage (versão anterior à 8.16.0)"));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> call(rpc, CapabilityFixtures.advertisingAll()));
        assertEquals(ErrorCode.REMOTE_ERROR, failure.code());
        assertTrue(failure.getMessage().contains("versão anterior à 8.16.0"), failure.getMessage());
    }
}
