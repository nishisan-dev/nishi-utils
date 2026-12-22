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

package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.oss.cluster.NgrrdClusterTestHarness.ClientMember;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.17.0 (spec §11.2 e item 2 de §5.4): o heap de um cliente ocioso não cresce com as séries que outros criam.
 *
 * <p>Os storages rodam na mesma JVM e guardam o catálogo inteiro, então o heap do cliente não é lido sozinho. O teste
 * mede quanto o heap cresce com a mesma carga em três clusters: só com os storages, com o cliente real ocioso e com um
 * membro que replica os três mapas, como o cliente 8.16. O último é o controle: se ele não aparece na medida, a medida
 * não prova nada, e o teste falha.</p>
 */
@Timeout(value = 900, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class LightClientCatalogMemoryClusterTest {

    /** A execução de aceite usa {@code -DlightClient.bulkSeries=50000}. */
    private static final int BULK_SERIES = Integer.getInteger("lightClient.bulkSeries", 5_000);
    /** Chaves longas deixam uma réplica do catálogo bem acima do ruído da medida, mesmo com poucas séries. */
    private static final String KEY_PREFIX = "bulk/" + "x".repeat(1_000) + "/";
    /** Só o texto da chave, a um byte por caractere: o mínimo que uma réplica retém por série. */
    private static final long REPLICA_FLOOR_BYTES = (long) BULK_SERIES * KEY_PREFIX.length();

    /** Quem entra no cluster antes da carga. */
    private enum Member { NONE, LIGHT_CLIENT, CATALOG_REPLICA }

    @Test
    void clienteOciosoNaoRetemAsSeriesCriadasPorOutros(@TempDir Path base) throws Exception {
        assertTrue(BULK_SERIES > 0, "lightClient.bulkSeries tem de ser positivo; lido: " + BULK_SERIES);

        long storagesOnly = heapGrowth(base.resolve("none"), Member.NONE);
        long withClient = heapGrowth(base.resolve("light"), Member.LIGHT_CLIENT) - storagesOnly;
        long withReplica = heapGrowth(base.resolve("replica"), Member.CATALOG_REPLICA) - storagesOnly;

        System.out.println("LIGHT_CLIENT_HEAP bulkSeries=" + BULK_SERIES + " storagesOnlyBytes=" + storagesOnly
                + " clientBytes=" + withClient + " catalogReplicaBytes=" + withReplica + " replicaFloorBytes="
                + REPLICA_FLOOR_BYTES);
        assertTrue(withReplica > REPLICA_FLOOR_BYTES / 2, "controle: a réplica do catálogo tem de aparecer na medida ("
                + withReplica + " bytes, mínimo esperado " + REPLICA_FLOOR_BYTES + ")");
        assertTrue(withClient < REPLICA_FLOOR_BYTES / 2, "o cliente ocioso cresceu " + withClient + " bytes com "
                + BULK_SERIES + " séries alheias; uma réplica reteria ao menos " + REPLICA_FLOOR_BYTES);
    }

    /** Crescimento do heap da JVM com a criação das séries, com {@code member} já conectado e ocioso. */
    private static long heapGrowth(Path base, Member member) throws IOException {
        try (NgrrdClusterTestHarness harness = NgrrdClusterTestHarness.start(base, 3, (builder, index) -> builder
                .rebalanceEnabled(false)
                .placementGraceAfterLeadership(Duration.ofMillis(500)))) {
            harness.awaitLeader();
            harness.awaitNodeStatuses(3);
            ClientMember replica = null;
            if (member == Member.LIGHT_CLIENT) {
                harness.connectClient(builder -> builder.clientId("idle-client"));
            } else if (member == Member.CATALOG_REPLICA) {
                replica = harness.startClientMember("replica-client", base.resolve("replica-client"), true);
            }

            long before = usedHeapAfterGc();
            NgrrdStorageNode leader = harness.leaderNode();
            long now = System.currentTimeMillis();
            for (int i = 0; i < BULK_SERIES; i++) {
                leader.catalog().putPlacement(KEY_PREFIX + i, SeriesPlacement.active("storage-0", now));
            }
            NgrrdClusterTestHarness.awaitCondition(BULK_SERIES + " placements em todos os storages", () ->
                    harness.nodes().stream().allMatch(node -> node.catalog().placementsLocal().size() == BULK_SERIES));
            if (replica != null) {
                ClientMember full = replica;
                NgrrdClusterTestHarness.awaitCondition("a réplica do controle recebe todas as séries",
                        () -> full.catalogReplicaSize() == BULK_SERIES);
            }
            return usedHeapAfterGc() - before;
        }
    }

    /** Menor heap usado depois de algumas coletas: o que ainda sai na coleta seguinte não é retido. */
    private static long usedHeapAfterGc() {
        long used = Long.MAX_VALUE;
        for (int i = 0; i < 5; i++) {
            System.gc();
            used = Math.min(used, ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        }
        return used;
    }
}
