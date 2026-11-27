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

package dev.nishisan.utils.oss.cluster.protocol;

import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Corpo de {@link Commands#NODE_STATUS_REPORT}: só os campos que o próprio storage node <em>mede</em> —
 * carga, capacidade, capacidades anunciadas, réplica do catálogo, cotas, pesos e hash das regras. Os campos
 * que pertencem ao admin ({@code state} e manutenção) ficam de fora de propósito: o líder os preserva ao
 * mesclar o report ao status do catálogo, sob o lock do nó (ver {@link #mergeInto}).
 *
 * @param nodeId            storage node que reporta
 * @param seriesCount       séries que o nó possui
 * @param usedBytes         bytes ocupados no volume local
 * @param capacityBytes     capacidade configurada do volume ({@code <= 0} = desconhecida/sem limite)
 * @param reportedAtEpochMs instante da coleta
 * @param distributionMode  estratégia de distribuição configurada
 * @param weight            peso relativo positivo
 * @param reservedBytes     bytes reservados localmente para alocações de entrada
 * @param capabilities      capacidades de protocolo anunciadas
 * @param catalogReplica    estado da réplica local do catálogo; {@code null} = não coletado
 * @param quotaMaxSeries    cota dura de séries ({@code 0} = sem limite)
 * @param quotaMaxBytes     cota dura de bytes ({@code 0} = sem limite)
 * @param placementRulesHash fingerprint das regras de placement; {@code null} = sem regras
 */
public record NodeStatusReport(
        String nodeId,
        long seriesCount,
        long usedBytes,
        long capacityBytes,
        long reportedAtEpochMs,
        DistributionMode distributionMode,
        double weight,
        long reservedBytes,
        Set<String> capabilities,
        CatalogReplicaStatus catalogReplica,
        long quotaMaxSeries,
        long quotaMaxBytes,
        String placementRulesHash) {

    public NodeStatusReport {
        Objects.requireNonNull(nodeId, "nodeId é obrigatório");
        capabilities = capabilities == null ? Set.of() : Set.copyOf(capabilities);
    }

    /** Extrai de {@code measured} só os campos medidos; {@code state} e manutenção dele são descartados. */
    public static NodeStatusReport from(StorageNodeStatus measured) {
        return new NodeStatusReport(measured.nodeId(), measured.seriesCount(), measured.usedBytes(),
                measured.capacityBytes(), measured.reportedAtEpochMs(), measured.distributionMode(),
                measured.weight(), measured.reservedBytes(), measured.capabilities(), measured.catalogReplica(),
                measured.quotaMaxSeries(), measured.quotaMaxBytes(), measured.placementRulesHash());
    }

    /**
     * Aplica os campos medidos sobre {@code current}, preservando o {@code state}, a manutenção e o votante de
     * época ({@code writerEpochVoterSince}) dele. Sem status anterior (nó que nunca reportou nada) o nó entra
     * {@link NodeState#ACTIVE} e fora de manutenção. O votante de época só é gravado quando ainda não existe e o
     * report anuncia {@code writer.epoch.provider}; nunca é limpo aqui.
     */
    public StorageNodeStatus mergeInto(Optional<StorageNodeStatus> current) {
        NodeState state = current.map(StorageNodeStatus::state).orElse(NodeState.ACTIVE);
        Long since = current.map(StorageNodeStatus::maintenanceSinceEpochMs).orElse(null);
        String requestedBy = current.map(StorageNodeStatus::maintenanceRequestedBy).orElse(null);
        String reason = current.map(StorageNodeStatus::maintenanceReason).orElse(null);
        // Votante de época pegajoso (8.16.0): nunca é limpo nem trocado pelo merge, mesmo com um report sem a
        // capacidade (teto perdido, corrompido ou nó de versão anterior); só é gravado na primeira vez em que o
        // nó anuncia writer.epoch.provider.
        Long voterSince = current.map(StorageNodeStatus::writerEpochVoterSince)
                .orElse(capabilities.contains(StorageCapabilities.WRITER_EPOCH_PROVIDER) ? reportedAtEpochMs : null);
        return new StorageNodeStatus(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs,
                distributionMode, weight, reservedBytes, capabilities, catalogReplica, quotaMaxSeries,
                quotaMaxBytes, placementRulesHash, since, requestedBy, reason, voterSince);
    }
}
