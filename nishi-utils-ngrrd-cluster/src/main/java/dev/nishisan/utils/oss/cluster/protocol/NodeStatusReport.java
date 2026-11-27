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
import java.util.logging.Logger;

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
 * @param writerEpochCeiling teto de época do nó (8.16.0); {@code null} = sem teto válido ou não informado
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
        String placementRulesHash,
        Long writerEpochCeiling) {

    private static final Logger LOGGER = Logger.getLogger(NodeStatusReport.class.getName());

    public NodeStatusReport {
        Objects.requireNonNull(nodeId, "nodeId é obrigatório");
        capabilities = capabilities == null ? Set.of() : Set.copyOf(capabilities);
    }

    /** Report sem o teto de época — a forma anterior a {@code writerEpochCeiling}: o teto fica nulo. */
    public NodeStatusReport(String nodeId, long seriesCount, long usedBytes, long capacityBytes,
            long reportedAtEpochMs, DistributionMode distributionMode, double weight, long reservedBytes,
            Set<String> capabilities, CatalogReplicaStatus catalogReplica, long quotaMaxSeries, long quotaMaxBytes,
            String placementRulesHash) {
        this(nodeId, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs, distributionMode, weight,
                reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes, placementRulesHash, null);
    }

    /** Extrai de {@code measured} só os campos medidos; {@code state} e manutenção dele são descartados. */
    public static NodeStatusReport from(StorageNodeStatus measured) {
        return new NodeStatusReport(measured.nodeId(), measured.seriesCount(), measured.usedBytes(),
                measured.capacityBytes(), measured.reportedAtEpochMs(), measured.distributionMode(),
                measured.weight(), measured.reservedBytes(), measured.capabilities(), measured.catalogReplica(),
                measured.quotaMaxSeries(), measured.quotaMaxBytes(), measured.placementRulesHash(),
                measured.writerEpochCeiling());
    }

    /**
     * Aplica os campos medidos sobre {@code current}, preservando o {@code state}, a manutenção e o votante de
     * época ({@code writerEpochVoterSince}) dele. Sem status anterior (nó que nunca reportou nada) o nó entra
     * {@link NodeState#ACTIVE}, fora de manutenção e não admitido.
     *
     * <p>O merge nunca grava o votante de época: só a admissão pelo líder o faz. A única exceção é o
     * rebaixamento: se o nó admitido reporta um teto menor que o último registrado para ele (volume restaurado de
     * backup), o campo é limpo, com {@code SEVERE NGRRD_WRITER_EPOCH_CEILING_REGRESSED motivo=volumeRestaurado}, e
     * o nó passa por nova admissão. Se o nó anuncia {@code writer.epoch.repaired} (teto reparado por bootstrap, que
     * pode ficar abaixo de um {@code PROMISE} aceito só por ele), o rebaixamento é o mesmo, com {@code WARNING} e
     * {@code motivo=reparoPorBootstrap}. Um report sem teto (nó sem teto válido ou de versão anterior) mantém o último teto registrado.</p>
     */
    public StorageNodeStatus mergeInto(Optional<StorageNodeStatus> current) {
        NodeState state = current.map(StorageNodeStatus::state).orElse(NodeState.ACTIVE);
        Long since = current.map(StorageNodeStatus::maintenanceSinceEpochMs).orElse(null);
        String requestedBy = current.map(StorageNodeStatus::maintenanceRequestedBy).orElse(null);
        String reason = current.map(StorageNodeStatus::maintenanceReason).orElse(null);
        Long voterSince = current.map(StorageNodeStatus::writerEpochVoterSince).orElse(null);
        Long lastCeiling = current.map(StorageNodeStatus::writerEpochCeiling).orElse(null);
        if (voterSince != null && lastCeiling != null && writerEpochCeiling != null
                && writerEpochCeiling < lastCeiling) {
            String message = "NGRRD_WRITER_EPOCH_CEILING_REGRESSED node=" + nodeId + " reported=" + writerEpochCeiling
                    + " last=" + lastCeiling;
            if (capabilities.contains(StorageCapabilities.WRITER_EPOCH_REPAIRED)) {
                // Reparo por bootstrap: o teto lido da maioria pode ficar abaixo de um PROMISE aceito só por este nó.
                LOGGER.warning(message + " motivo=reparoPorBootstrap — votante rebaixado até nova admissão");
            } else {
                LOGGER.severe(message + " motivo=volumeRestaurado — votante rebaixado até nova admissão");
            }
            voterSince = null;
        }
        Long ceiling = writerEpochCeiling != null ? writerEpochCeiling : lastCeiling;
        return new StorageNodeStatus(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs,
                distributionMode, weight, reservedBytes, capabilities, catalogReplica, quotaMaxSeries,
                quotaMaxBytes, placementRulesHash, since, requestedBy, reason, voterSince, ceiling);
    }
}
