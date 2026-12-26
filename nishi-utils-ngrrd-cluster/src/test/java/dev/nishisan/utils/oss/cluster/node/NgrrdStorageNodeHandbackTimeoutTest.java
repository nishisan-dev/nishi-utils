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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.replication.ReplicationConfig;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.structures.NGridConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * O {@code ngrrd.handback.timeout} do {@link StorageNodeConfig} chega aos dois prazos da devolução no NGrid do nó
 * montado: o de quem serve ({@code handoverMaxDuration}) e o de quem copia ({@code handoverSnapshotTimeout}). O prazo
 * do pedido e o intervalo entre tentativas ficam no padrão do NGrid. Um único nó sem peers sobe rápido, então roda na
 * suíte padrão do módulo (não é {@code *ClusterTest}).
 */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class NgrrdStorageNodeHandbackTimeoutTest {

    @Test
    void oPrazoConfiguradoChegaAosDoisLadosDaDevolucao(@TempDir Path tempDir) throws Exception {
        try (NgrrdStorageNode node = NgrrdStorageNode.start(
                config(tempDir).handbackTimeout(Duration.ofSeconds(300)).build())) {
            assertHandbackTimeouts(node, Duration.ofSeconds(300));
        }
    }

    @Test
    void semAChaveOsDoisLadosFicamEmCentoEVinteSegundos(@TempDir Path tempDir) throws Exception {
        try (NgrrdStorageNode node = NgrrdStorageNode.start(config(tempDir).build())) {
            assertHandbackTimeouts(node, Duration.ofSeconds(120));
        }
    }

    private static void assertHandbackTimeouts(NgrrdStorageNode node, Duration expected)
            throws ReflectiveOperationException {
        NGridConfig config = node.node().config();
        assertEquals(expected, config.handoverMaxDuration());
        assertEquals(expected, config.handoverSnapshotTimeout());

        ReplicationConfig effective = effectiveReplicationConfig(node);
        assertEquals(expected, effective.handoverMaxDuration());
        assertEquals(expected, effective.handoverSnapshotTimeout());
        // A validação do limite inferior (StorageNodeConfig) supõe este prazo do pedido.
        assertEquals(Duration.ofSeconds(30), effective.handoverRequestTimeout());
        assertEquals(Duration.ofSeconds(60), effective.handoverCooldown());
    }

    /** O {@link ReplicationManager} não expõe a configuração que usa: lida por reflexão. */
    private static ReplicationConfig effectiveReplicationConfig(NgrrdStorageNode node)
            throws ReflectiveOperationException {
        Field config = ReplicationManager.class.getDeclaredField("config");
        config.setAccessible(true);
        return (ReplicationConfig) config.get(node.node().replicationManager());
    }

    private static StorageNodeConfig.Builder config(Path tempDir) throws IOException {
        return StorageNodeConfig.builder()
                .nodeId("storage-solo")
                .port(allocateFreeLocalPort())
                .dataDir(tempDir.resolve("data"))
                .volumeDir(tempDir.resolve("volume"))
                .shardCount(2)
                .segmentBytes(1L << 20)
                .initialShardCapacityBytes(1L << 20)
                .bootDiscoveryWindow(Duration.ZERO);
    }

    private static int allocateFreeLocalPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
