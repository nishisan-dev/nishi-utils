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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireResponse;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@code acquireWriterEpoch(scope)} no cliente (8.16.0, §3.3.6, §12.1 "Época (cliente)"). */
class WriterEpochClientTest {

    private static final NodeId LEADER = NodeId.of("storage-0");
    private static final NodeId OTHER = NodeId.of("storage-1");
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMillis(5),
            Duration.ofMillis(20));

    /** Líder 8.16: anuncia {@code writer.epoch.acquire} (fixa da versão, em {@link StorageCapabilities#ALL}). */
    private static NodeCapabilities providers() {
        return CapabilityFixtures.advertising(StorageCapabilities.ALL);
    }

    /** Capacidades de um líder de versão anterior, sem {@code writer.epoch.acquire}. */
    private static Set<String> previousVersion() {
        Set<String> capabilities = new HashSet<>(StorageCapabilities.ALL);
        capabilities.remove(StorageCapabilities.WRITER_EPOCH_ACQUIRE);
        return capabilities;
    }

    private static RecordingClusterRpc rpcWithLeader() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client"));
        rpc.leader(LEADER);
        return rpc;
    }

    private static long acquire(RecordingClusterRpc rpc, NodeCapabilities capabilities, String scope) {
        return DefaultNgrrdClusterClient.acquireWriterEpoch(rpc, capabilities, RETRY, Clock.systemUTC(), scope);
    }

    @Test
    void scopeEValidado() {
        assertThrows(NullPointerException.class, () -> DefaultNgrrdClusterClient.validateWriterEpochScope(null));
        assertThrows(IllegalArgumentException.class, () -> DefaultNgrrdClusterClient.validateWriterEpochScope(""));
        assertThrows(IllegalArgumentException.class, () -> DefaultNgrrdClusterClient.validateWriterEpochScope("   "));
        // "é" ocupa 2 bytes em UTF-8: 128 cabem (256 bytes), 129 não.
        assertDoesNotThrow(() -> DefaultNgrrdClusterClient.validateWriterEpochScope("é".repeat(128)));
        assertThrows(IllegalArgumentException.class,
                () -> DefaultNgrrdClusterClient.validateWriterEpochScope("é".repeat(129)));
        RecordingClusterRpc rpc = rpcWithLeader();
        assertThrows(IllegalArgumentException.class, () -> acquire(rpc, providers(), ""));
        assertTrue(rpc.calls().isEmpty(), "scope inválido não chega ao líder");
    }

    @Test
    void devolveAEpocaDoLiderComOScopeNoPedido() {
        RecordingClusterRpc rpc = rpcWithLeader();
        rpc.respondDefault((command, body) -> WriterEpochAcquireResponse.ok(LEADER.value(), 1_700_000_000_000_001L));

        assertEquals(1_700_000_000_000_001L, acquire(rpc, providers(), "partição-7"));
        assertEquals(List.of(new RecordingClusterRpc.Recorded(LEADER, Commands.WRITER_EPOCH_ACQUIRE,
                new WriterEpochAcquireRequest("partição-7"))), rpc.calls());
    }

    @Test
    void liderSemACapacidadeRespondeUnsupportedSemEnviarOPedido() {
        RecordingClusterRpc rpc = rpcWithLeader();
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> acquire(rpc, CapabilityFixtures.advertising(previousVersion()), "p"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code());
        assertTrue(rpc.calls().isEmpty());
    }

    @Test
    void dicaNotLeaderEConferidaESeguida() {
        RecordingClusterRpc rpc = rpcWithLeader();
        rpc.respondNext((command, body) -> new WriterEpochAcquireResponse(SeriesStatus.NOT_LEADER, OTHER.value(), 0L,
                null, null));
        rpc.respondNext((command, body) -> WriterEpochAcquireResponse.ok(OTHER.value(), 42L));

        assertEquals(42L, acquire(rpc, providers(), "p"));
        assertEquals(OTHER, rpc.calls().get(1).target());

        // Dica para um líder sem a capacidade: UNSUPPORTED_BY_NODE antes de enviar.
        RecordingClusterRpc mixed = rpcWithLeader();
        NodeCapabilities byNode = CapabilityFixtures.advertisingByNode(Map.of(LEADER.value(), StorageCapabilities.ALL,
                OTHER.value(), previousVersion()));
        mixed.respondNext((command, body) -> new WriterEpochAcquireResponse(SeriesStatus.NOT_LEADER, OTHER.value(), 0L,
                null, null));
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, () -> acquire(mixed, byNode, "p"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code());
        assertEquals(1, mixed.calls().size());
    }

    @Test
    void recusaTransitoriaEFalhaDeTransporteSaoRetentadas() {
        RecordingClusterRpc rpc = rpcWithLeader();
        rpc.respondNext((command, body) -> WriterEpochAcquireResponse.error(LEADER.value(), ErrorCode.TIMEOUT,
                "sem maioria no PROMISE de época"));
        rpc.respondNext((command, body) -> {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "transporte");
        });
        rpc.respondNext((command, body) -> WriterEpochAcquireResponse.ok(LEADER.value(), 7L));

        assertEquals(7L, acquire(rpc, providers(), "p"));
        assertEquals(3, rpc.calls().size());
    }

    @Test
    void liderEmBootstrapQueAindaNaoAnunciaOProviderNaoEDesistidoNaHora() {
        // O líder 8.16 ainda faz o bootstrap do próprio teto: não anuncia writer.epoch.provider, mas anuncia a
        // capacidade fixa e responde TIMEOUT retentável até ficar pronto.
        RecordingClusterRpc rpc = rpcWithLeader();
        rpc.respondNext((command, body) -> WriterEpochAcquireResponse.error(LEADER.value(), ErrorCode.TIMEOUT,
                "votantes de época ainda em bootstrap"));
        rpc.respondNext((command, body) -> WriterEpochAcquireResponse.ok(LEADER.value(), 9L));

        assertEquals(9L, acquire(rpc, providers(), "p"));
    }

    @Test
    void motivoDoTetoCorrompidoChegaAoCliente() {
        RecordingClusterRpc rpc = rpcWithLeader();
        rpc.respondDefault((command, body) -> WriterEpochAcquireResponse.error(LEADER.value(),
                ErrorCode.UNSUPPORTED_BY_NODE, "votantes de época abaixo da maioria: 0 de |V|=1 (maioria 1); "
                        + StorageCapabilities.WRITER_EPOCH_CORRUPT_REASON + ": [storage-0]"));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> acquire(rpc, providers(), "p"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code());
        assertTrue(failure.getMessage().contains("teto de época corrompido, sem pares para bootstrap"),
                failure.getMessage());
    }

    @Test
    void votantesAbaixoDaMaioriaPropagamNaHora() {
        RecordingClusterRpc rpc = rpcWithLeader();
        rpc.respondDefault((command, body) -> WriterEpochAcquireResponse.error(LEADER.value(),
                ErrorCode.UNSUPPORTED_BY_NODE, "votantes de época abaixo da maioria"));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> acquire(rpc, providers(), "p"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code());
        assertEquals(1, rpc.calls().size());
    }

    @Test
    void semMaioriaAteORetryTimeoutViraTimeout() {
        RecordingClusterRpc rpc = rpcWithLeader();
        rpc.respondDefault((command, body) -> WriterEpochAcquireResponse.error(LEADER.value(), ErrorCode.TIMEOUT,
                "sem maioria"));
        RetryPolicy shortRetry = new RetryPolicy(Duration.ofMillis(200), Duration.ofMillis(5), Duration.ofMillis(20));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> DefaultNgrrdClusterClient.acquireWriterEpoch(rpc, providers(), shortRetry, Clock.systemUTC(), "p"));
        assertEquals(ErrorCode.TIMEOUT, failure.code());
        assertTrue(rpc.calls().size() > 1, "retentou dentro do prazo: " + rpc.calls().size());
    }

    @Test
    void semLiderViraNoLeader() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client"));
        RetryPolicy shortRetry = new RetryPolicy(Duration.ofMillis(150), Duration.ofMillis(5), Duration.ofMillis(20));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> DefaultNgrrdClusterClient.acquireWriterEpoch(rpc, providers(), shortRetry, Clock.systemUTC(), "p"));
        assertEquals(ErrorCode.NO_LEADER, failure.code());
    }

    @Test
    void implementacaoSemEpocasLancaUnsupportedOperation() {
        NgrrdClusterClient bare = (NgrrdClusterClient) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {NgrrdClusterClient.class}, (proxy, method, args) -> {
                    if (method.isDefault()) {
                        return java.lang.reflect.InvocationHandler.invokeDefault(proxy, method, args);
                    }
                    throw new AssertionError("não deveria chamar " + method.getName());
                });
        assertThrows(UnsupportedOperationException.class, () -> bare.acquireWriterEpoch("p"));
    }
}
