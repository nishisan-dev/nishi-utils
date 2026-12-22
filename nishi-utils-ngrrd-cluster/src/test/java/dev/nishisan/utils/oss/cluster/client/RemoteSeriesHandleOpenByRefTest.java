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
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre o OPEN por referência de definição no cliente (8.17, §6.4): hash primeiro quando o status local do dono
 * anuncia {@code open.definitionRef}, um reenvio com o YAML em {@code DEFINITION_UNKNOWN} e em {@code ERROR}, a
 * suspensão até o status local mudar, e a consulta local sem leitura forte (D26).
 */
class RemoteSeriesHandleOpenByRefTest {

    private static final String SERIES_KEY = "device:r1/iface:eth0";
    private static final String YAML = "metadata:\n  name: fake\n";
    private static final String HASH = DefinitionHash.hex(YAML);
    private static final String OWNER = "storage-a";

    /** Status local de cada nó; ausente = nenhum status publicado. */
    private final Map<String, StorageNodeStatus> localStatus = new ConcurrentHashMap<>();
    private final AtomicInteger strongReads = new AtomicInteger();
    private final LongAdder resent = new LongAdder();
    private NodeCapabilities capabilities;
    private RecordingClusterRpc rpc;

    @BeforeEach
    void setUp() {
        capabilities = new NodeCapabilities(nodeId -> Optional.ofNullable(localStatus.get(nodeId)), nodeId -> {
            strongReads.incrementAndGet();
            throw new AssertionError("o OPEN por hash não pode fazer leitura forte (" + nodeId + ")");
        });
        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        publish(OWNER, 1L, StorageCapabilities.ALL);
    }

    @Test
    void donoQueAnunciaRecebeSoOHash() {
        rpc.respondDefault((cmd, body) -> ok());

        newHandle().open();

        OpenRequest request = opens().get(0);
        assertNull(request.yaml(), "OPEN por hash vai sem YAML");
        assertEquals(HASH, request.definitionHash());
        assertEquals(1, opens().size());
        assertEquals(0, resent.sum());
        assertEquals(0, strongReads.get());
    }

    @Test
    void definitionUnknownLevaAUmReenvioComOYaml() {
        rpc.respondNext((cmd, body) -> status(SeriesStatus.DEFINITION_UNKNOWN));
        rpc.respondDefault((cmd, body) -> ok());

        RemoteSeriesHandle handle = newHandle();
        handle.open();

        assertTrue(handle.isOpen());
        List<OpenRequest> opens = opens();
        assertEquals(2, opens.size());
        assertNull(opens.get(0).yaml());
        assertEquals(YAML, opens.get(1).yaml(), "o reenvio leva o YAML");
        assertEquals(HASH, opens.get(1).definitionHash(), "e continua levando o hash");
        assertEquals(1, resent.sum());
        assertEquals(0, strongReads.get());
    }

    @Test
    void reaberturaPorHashComDefinitionUnknownReenviaOYamlERetomaAOperacao() {
        rpc.respondDefault((cmd, body) -> ok());
        RemoteSeriesHandle handle = newHandle();
        handle.open();
        assertNull(opens().get(0).yaml());

        // O dono perdeu o handle (NOT_OPEN no checkpoint) e não conhece mais o hash na reabertura (OpenMode.REOPEN).
        rpc.respondNext((cmd, body) -> status(SeriesStatus.NOT_OPEN));
        rpc.respondNext((cmd, body) -> status(SeriesStatus.DEFINITION_UNKNOWN));

        handle.checkpoint();

        List<OpenRequest> opens = opens();
        assertEquals(3, opens.size(), "abertura inicial, reabertura por hash e um reenvio com o YAML");
        assertNull(opens.get(1).yaml(), "a reabertura também vai primeiro só com o hash");
        assertEquals(YAML, opens.get(2).yaml());
        assertEquals(HASH, opens.get(2).definitionHash());
        assertEquals(List.of(Commands.OPEN, Commands.CHECKPOINT, Commands.OPEN, Commands.OPEN, Commands.CHECKPOINT),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList());
        assertEquals(1, resent.sum());
        assertTrue(handle.isOpen());
        assertEquals(0, strongReads.get());
    }

    @Test
    void depoisDoDefinitionUnknownORestoDaChamadaVaiComYamlSemNovoReenvio() {
        rpc.respondNext((cmd, body) -> status(SeriesStatus.DEFINITION_UNKNOWN));
        rpc.respondNext((cmd, body) -> status(SeriesStatus.MIGRATING));
        rpc.respondDefault((cmd, body) -> ok());

        RemoteSeriesHandle handle = newHandle();
        handle.open();

        assertTrue(handle.isOpen());
        List<OpenRequest> opens = opens();
        assertEquals(3, opens.size(), "hash, reenvio com YAML (MIGRATING) e a volta seguinte direto com YAML");
        assertNull(opens.get(0).yaml());
        assertEquals(YAML, opens.get(1).yaml());
        assertEquals(YAML, opens.get(2).yaml(), "a volta seguinte não manda só o hash de novo");
        assertEquals(1, resent.sum(), "um reenvio por chamada");

        // Sem suspensão entre operações para DEFINITION_UNKNOWN: a abertura seguinte volta ao hash.
        newHandle().open();
        assertNull(opens().get(3).yaml());
        assertEquals(0, strongReads.get());
    }

    @Test
    void segundoDefinitionUnknownViraRemoteError() {
        rpc.respondDefault((cmd, body) -> status(SeriesStatus.DEFINITION_UNKNOWN));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, newHandle()::open);

        assertEquals(ErrorCode.REMOTE_ERROR, failure.code());
        assertEquals(2, opens().size(), "um único reenvio");
        assertEquals(1, resent.sum());
    }

    @Test
    void errorNoOpenPorHashLevaAUmReenvioEAoYamlAteOStatusMudar() {
        rpc.respondNext((cmd, body) -> status(SeriesStatus.ERROR));
        rpc.respondDefault((cmd, body) -> ok());

        newHandle().open();

        List<OpenRequest> opens = opens();
        assertEquals(2, opens.size());
        assertNull(opens.get(0).yaml());
        assertEquals(YAML, opens.get(1).yaml());
        assertEquals(1, resent.sum());

        // Mesmo status local: o nó recebe o YAML direto, sem tentar o hash.
        newHandle().open();
        assertEquals(YAML, opens().get(2).yaml());
        assertEquals(3, opens().size());

        // Status local novo (republicado) ainda com a capacidade: volta ao hash.
        publish(OWNER, 2L, StorageCapabilities.ALL);
        newHandle().open();
        assertNull(opens().get(3).yaml());
        assertEquals(4, opens().size());
        assertEquals(1, resent.sum());
        assertEquals(0, strongReads.get());
    }

    @Test
    void errorNumOpenComYamlNaoReenvia() {
        publish(OWNER, 1L, Set.of(StorageCapabilities.WRITE_FENCING));
        rpc.respondDefault((cmd, body) -> status(SeriesStatus.ERROR));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, newHandle()::open);

        assertEquals(ErrorCode.REMOTE_ERROR, failure.code());
        assertEquals(1, opens().size());
        assertEquals(0, resent.sum());
    }

    @Test
    void donoSemACapacidadeRecebeOYamlComOHash() {
        publish(OWNER, 1L, Set.of(StorageCapabilities.OPEN_CREATE_IF_MISSING));
        rpc.respondDefault((cmd, body) -> ok());

        newHandle().open();

        OpenRequest request = opens().get(0);
        assertEquals(YAML, request.yaml());
        assertEquals(HASH, request.definitionHash(), "um nó 8.16 ignora o campo");
        assertEquals(0, strongReads.get());
    }

    @Test
    void donoSemStatusLocalRecebeOYamlSemLeituraForte() {
        localStatus.clear();
        rpc.respondDefault((cmd, body) -> ok());

        newHandle().open();

        assertEquals(YAML, opens().get(0).yaml());
        assertEquals(0, strongReads.get(), "a consulta é local: status ausente não espera o líder");
    }

    @Test
    void suspensaoNaoRecuaComStatusMaisVelho() {
        capabilities.suspendLocally(OWNER, StorageCapabilities.OPEN_DEFINITION_REF, 5L);
        capabilities.suspendLocally(OWNER, StorageCapabilities.OPEN_DEFINITION_REF, 3L);
        publish(OWNER, 4L, StorageCapabilities.ALL);

        assertEquals(-1L, capabilities.localAdvertisedAtUnlessSuspended(OWNER, StorageCapabilities.OPEN_DEFINITION_REF));
        assertEquals(4L, capabilities.localAdvertisedAt(OWNER, StorageCapabilities.OPEN_DEFINITION_REF));

        publish(OWNER, 6L, StorageCapabilities.ALL);
        assertEquals(6L, capabilities.localAdvertisedAtUnlessSuspended(OWNER, StorageCapabilities.OPEN_DEFINITION_REF));
        assertEquals(0, strongReads.get());
    }

    private RemoteSeriesHandle newHandle() {
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMillis(5), Duration.ofMillis(50));
        return new RemoteSeriesHandle(SERIES_KEY, YAML, HASH, Map.of(), Ngrrd.OpenOptions.defaults(),
                new FixedPlacement(), rpc, new IgnoringWriteBuffer(), retry, Duration.ofSeconds(5),
                Duration.ofSeconds(5), Clock.systemUTC(), (key, handle) -> { }, capabilities, () -> false, null,
                null, ClientMaintenance.NONE, resent);
    }

    private void publish(String nodeId, long reportedAt, Set<String> caps) {
        localStatus.put(nodeId, new StorageNodeStatus(nodeId, NodeState.ACTIVE, 0, 0, 0, reportedAt,
                DistributionMode.COUNT, 1, 0, caps));
    }

    private List<OpenRequest> opens() {
        return rpc.calls().stream().filter(call -> call.command().equals(Commands.OPEN))
                .map(call -> (OpenRequest) call.body()).toList();
    }

    private static SeriesStatusResponse ok() {
        return new SeriesStatusResponse(SeriesStatus.OK, OWNER, null);
    }

    private static SeriesStatusResponse status(SeriesStatus status) {
        return new SeriesStatusResponse(status, OWNER, null);
    }

    private static SeriesPlacement placement() {
        return new SeriesPlacement(OWNER, null, PlacementState.ACTIVE, null, 0L, 0L, null, false, null,
                "fixture-generation", null);
    }

    /** Placement fixo no {@link #OWNER}, sem RPC ao líder. */
    private static final class FixedPlacement implements PlacementLookup {
        @Override
        public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
            return placement();
        }

        @Override
        public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
            return placement();
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
            return placement();
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String seriesKey) {
            return Optional.of(placement());
        }

        @Override
        public void invalidate(String seriesKey) {
            // sem cache neste fake
        }

        @Override
        public void noteOwner(String seriesKey, String ownerNodeId) {
            // dono fixo neste fake
        }
    }

    /** {@link WriteBuffer} que não envia nada: os cenários só abrem o handle. */
    private static final class IgnoringWriteBuffer implements WriteBuffer {
        @Override
        public void enqueue(String ownerNodeId, SeriesWrite write, WriterContext context) {
            throw new AssertionError("nenhuma escrita nestes cenários");
        }

        @Override
        public void flushNodeSync(String ownerNodeId) {
            // nada pendente
        }

        @Override
        public void flushNodeSync(String ownerNodeId, Duration maxWait) {
            // nada pendente
        }
    }
}
