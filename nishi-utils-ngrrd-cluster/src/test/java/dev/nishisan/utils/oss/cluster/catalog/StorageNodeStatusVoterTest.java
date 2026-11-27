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

package dev.nishisan.utils.oss.cluster.catalog;

import dev.nishisan.utils.ngrid.cluster.transport.codec.JacksonMessageCodec;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Votante de época pegajoso ({@code writerEpochVoterSince}, 8.16.0) em {@link StorageNodeStatus}. */
class StorageNodeStatusVoterTest {

    private static Set<String> with(String... extra) {
        Set<String> capabilities = new HashSet<>(StorageCapabilities.ALL);
        capabilities.addAll(Set.of(extra));
        return capabilities;
    }

    private static NodeStatusReport report(long at, Set<String> capabilities) {
        return report(at, capabilities, null);
    }

    private static NodeStatusReport report(long at, Set<String> capabilities, Long ceiling) {
        return new NodeStatusReport("storage-a", 1, 2, 3, at, DistributionMode.COUNT, 1.0, 0, capabilities, null, 0, 0,
                null, ceiling);
    }

    @Test
    void mergeNuncaGravaOVotanteSoAAdmissaoEPreservaODaAdmissao() {
        StorageNodeStatus announced = report(200L, with(StorageCapabilities.WRITER_EPOCH_PROVIDER), 10L)
                .mergeInto(Optional.empty());
        assertNull(announced.writerEpochVoterSince(), "anunciar o provider não admite o nó");

        StorageNodeStatus voter = announced.withWriterEpochVoterSince(250L);
        // Reinício com teto corrompido, reinício sem arquivo e report de um nó 8.15 em rollback (sem a
        // capacidade nem o teto): o merge preserva a admissão.
        StorageNodeStatus corrupt = report(300L, with(StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT), null)
                .mergeInto(Optional.of(voter));
        StorageNodeStatus absent = report(400L, StorageCapabilities.ALL, null).mergeInto(Optional.of(corrupt));
        StorageNodeStatus legacy = new NodeStatusReport("storage-a", 1, 2, 3, 500L, DistributionMode.COUNT, 1.0, 0,
                Set.of(StorageCapabilities.CATALOG_LOOKUP), null, 0, 0, null).mergeInto(Optional.of(absent));
        StorageNodeStatus again = report(600L, with(StorageCapabilities.WRITER_EPOCH_PROVIDER), 10L)
                .mergeInto(Optional.of(legacy));
        for (StorageNodeStatus status : new StorageNodeStatus[] {corrupt, absent, legacy, again}) {
            assertEquals(250L, status.writerEpochVoterSince(), String.valueOf(status));
            assertEquals(10L, status.writerEpochCeiling(), "report sem teto mantém o último registrado");
        }
    }

    @Test
    void tetoReportadoMenorQueORegistradoRebaixaOVotante() {
        StorageNodeStatus voter = report(200L, with(StorageCapabilities.WRITER_EPOCH_PROVIDER), 100L)
                .mergeInto(Optional.empty()).withWriterEpochVoterSince(200L);
        StorageNodeStatus higher = report(300L, with(StorageCapabilities.WRITER_EPOCH_PROVIDER), 150L)
                .mergeInto(Optional.of(voter));
        assertEquals(200L, higher.writerEpochVoterSince());
        assertEquals(150L, higher.writerEpochCeiling());

        // Volume restaurado de backup: o teto cai, o nó perde a admissão e passa por uma nova.
        StorageNodeStatus restored = report(400L, with(StorageCapabilities.WRITER_EPOCH_PROVIDER), 120L)
                .mergeInto(Optional.of(higher));
        assertNull(restored.writerEpochVoterSince());
        assertEquals(120L, restored.writerEpochCeiling());
    }

    @Test
    void transicoesDoAdminPreservamOCampo() {
        StorageNodeStatus voter = report(200L, with(StorageCapabilities.WRITER_EPOCH_PROVIDER), 7L)
                .mergeInto(Optional.empty()).withWriterEpochVoterSince(200L);
        assertEquals(7L, voter.withState(NodeState.DRAINING, 300L).writerEpochCeiling());
        assertEquals(200L, voter.withState(NodeState.DRAINING, 300L).writerEpochVoterSince());
        assertEquals(200L, voter.withLoad(1, 1, 1, 300L).writerEpochVoterSince());
        assertEquals(200L, voter.withMaintenance(new MaintenanceInfo(1L, "op", null), 300L).writerEpochVoterSince());
        assertEquals(200L, voter.withMaintenance(null, 300L).writerEpochVoterSince());
    }

    @Test
    void construtorDaAssinaturaAnteriorDeixaOCampoNulo() {
        StorageNodeStatus status = new StorageNodeStatus("storage-a", NodeState.ACTIVE, 1, 2, 3, 4L,
                DistributionMode.COUNT, 1.0, 0L, StorageCapabilities.ALL, null, 0L, 0L, null, null, null, null);
        assertFalse(status.writerEpochVoter());
        StorageNodeStatus previous = new StorageNodeStatus("storage-a", NodeState.ACTIVE, 1, 2, 3, 4L,
                DistributionMode.COUNT, 1.0, 0L, StorageCapabilities.ALL, null, 0L, 0L, null, null, null, null, 9L);
        assertEquals(9L, previous.writerEpochVoterSince());
        assertNull(previous.writerEpochCeiling());
    }

    @Test
    void jsonSemOCampoDesserializaEComOCampoFazRoundTrip() throws IOException {
        var mapper = JacksonMessageCodec.createDefaultMapper();
        StorageNodeStatus old = mapper.readValue("{\"nodeId\":\"node-a\",\"state\":\"ACTIVE\",\"seriesCount\":5,"
                + "\"usedBytes\":1000,\"capacityBytes\":10000,\"reportedAtEpochMs\":5000,"
                + "\"distributionMode\":\"COUNT\",\"weight\":1.0,\"reservedBytes\":0}", StorageNodeStatus.class);
        assertNull(old.writerEpochVoterSince());

        StorageNodeStatus voter = report(200L, with(StorageCapabilities.WRITER_EPOCH_PROVIDER), 33L)
                .mergeInto(Optional.empty()).withWriterEpochVoterSince(200L);
        assertEquals(voter, mapper.readValue(mapper.writeValueAsString(voter), StorageNodeStatus.class));
        assertNull(old.writerEpochCeiling());
    }
}
