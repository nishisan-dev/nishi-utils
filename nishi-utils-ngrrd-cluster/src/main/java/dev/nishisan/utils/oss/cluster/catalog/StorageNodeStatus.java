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

import dev.nishisan.utils.oss.cluster.placement.DistributionMode;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Entrada do catálogo {@code ngrrd.nodes}: último status conhecido de um storage
 * node, publicado periodicamente pelo próprio nó ({@code NodeStatusReporter}).
 *
 * @param nodeId           identificador do storage node
 * @param state            estado operacional do nó
 * @param seriesCount      quantidade de séries que o nó possui hoje
 * @param usedBytes        bytes ocupados no volume local
 * @param capacityBytes    capacidade configurada do volume; {@code <= 0} = desconhecida/sem limite
 * @param reportedAtEpochMs instante da coleta da carga deste status
 * @param distributionMode configured distribution strategy
 * @param weight explicit positive relative weight
 * @param reservedBytes incoming allocation bytes reserved locally
 * @param capabilities     capacidades de protocolo que o nó anuncia ({@link StorageCapabilities}); vazio
 *                         num status publicado por uma versão anterior a elas (campo ausente na
 *                         serialização Java ou no JSON replicado) — nunca {@code null}, cópia imutável
 * @param catalogReplica   estado da réplica local do catálogo neste nó (issue #177); {@code null} quando o
 *                         status foi publicado por uma versão anterior (campo ausente na serialização Java
 *                         ou no JSON replicado) ou não pôde ser coletado — "não reportado", nunca "em dia"
 * @param quotaMaxSeries   cota dura de séries deste nó ({@code ngrrd.quota.maxSeries}, issue #167 item 3);
 *                         {@code 0} = sem limite (também num status publicado por uma versão anterior)
 * @param quotaMaxBytes    cota dura de bytes ocupados+reservados ({@code ngrrd.quota.maxBytes}); {@code 0} =
 *                         sem limite
 * @param placementRulesHash fingerprint das regras de placement carregadas por este nó
 *                         ({@code PlacementRules#fingerprint()}); {@code null} sem regras ou num status
 *                         publicado por uma versão anterior
 * @param maintenanceSinceEpochMs instante em que o operador marcou o nó em manutenção; {@code null} = fora de
 *                         manutenção (também num status publicado por uma versão anterior). Só tipos do JDK
 *                         neste record: o {@code ngrrd.nodes} é persistido com serialização Java e um tipo
 *                         novo impediria o rollback para a 8.15 (D30). Montado em {@link MaintenanceInfo}
 *                         por {@link #maintenance()}
 * @param maintenanceRequestedBy quem marcou a manutenção; {@code null} sem manutenção
 * @param maintenanceReason motivo informado pelo operador; {@code null} sem manutenção ou sem motivo
 * @param writerEpochVoterSince instante em que o líder admitiu o nó como votante do registrador de época
 *                         (8.16.0), depois de propagar a ele o teto lido da maioria; {@code null} = não admitido. O
 *                         merge do status preserva o valor; só o {@code forget-node} e o rebaixamento por teto
 *                         regredido o removem
 * @param writerEpochCeiling último teto de época reportado pelo nó (8.16.0); {@code null} = não reportado. Um teto
 *                         reportado menor que este indica volume restaurado de backup
 */
public record StorageNodeStatus(
        String nodeId,
        NodeState state,
        long seriesCount,
        long usedBytes,
        long capacityBytes,
        long reportedAtEpochMs,
        DistributionMode distributionMode, double weight, long reservedBytes,
        Set<String> capabilities,
        CatalogReplicaStatus catalogReplica,
        long quotaMaxSeries,
        long quotaMaxBytes,
        String placementRulesHash,
        Long maintenanceSinceEpochMs, String maintenanceRequestedBy, String maintenanceReason,
        Long writerEpochVoterSince,
        Long writerEpochCeiling)
        implements Serializable {

    /** B1 (achado do Debugger): ver Javadoc de {@code SeriesPlacement#serialVersionUID}. */
    private static final long serialVersionUID = 1L;

    public StorageNodeStatus(String nodeId, NodeState state, long seriesCount, long usedBytes,
            long capacityBytes, long reportedAtEpochMs) {
        this(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs, DistributionMode.COUNT, 1, 0);
    }

    /** Status sem capacidades anunciadas — a forma do record antes delas existirem. */
    public StorageNodeStatus(String nodeId, NodeState state, long seriesCount, long usedBytes,
            long capacityBytes, long reportedAtEpochMs, DistributionMode distributionMode, double weight,
            long reservedBytes) {
        this(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs, distributionMode, weight,
                reservedBytes, Set.of());
    }

    /** Status sem a réplica do catálogo — a forma do record da 8.6.0, antes dela existir. */
    public StorageNodeStatus(String nodeId, NodeState state, long seriesCount, long usedBytes,
            long capacityBytes, long reportedAtEpochMs, DistributionMode distributionMode, double weight,
            long reservedBytes, Set<String> capabilities) {
        this(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs, distributionMode, weight,
                reservedBytes, capabilities, null);
    }

    /** Status sem os campos de manutenção — a forma do record da 8.15 (D32). */
    public StorageNodeStatus(String nodeId, NodeState state, long seriesCount, long usedBytes,
            long capacityBytes, long reportedAtEpochMs, DistributionMode distributionMode, double weight,
            long reservedBytes, Set<String> capabilities, CatalogReplicaStatus catalogReplica,
            long quotaMaxSeries, long quotaMaxBytes, String placementRulesHash) {
        this(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs, distributionMode, weight,
                reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes, placementRulesHash,
                null, null, null);
    }

    /**
     * Status sem o teto de época reportado — a forma do record antes de {@code writerEpochCeiling}: o teto fica
     * nulo.
     */
    public StorageNodeStatus(String nodeId, NodeState state, long seriesCount, long usedBytes,
            long capacityBytes, long reportedAtEpochMs, DistributionMode distributionMode, double weight,
            long reservedBytes, Set<String> capabilities, CatalogReplicaStatus catalogReplica,
            long quotaMaxSeries, long quotaMaxBytes, String placementRulesHash,
            Long maintenanceSinceEpochMs, String maintenanceRequestedBy, String maintenanceReason,
            Long writerEpochVoterSince) {
        this(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs, distributionMode, weight,
                reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes, placementRulesHash,
                maintenanceSinceEpochMs, maintenanceRequestedBy, maintenanceReason, writerEpochVoterSince, null);
    }

    /**
     * Status sem o votante de época — a forma do record da 8.16.0 antes de {@code writerEpochVoterSince}, com os
     * campos de manutenção (D32): o votante de época fica nulo.
     */
    public StorageNodeStatus(String nodeId, NodeState state, long seriesCount, long usedBytes,
            long capacityBytes, long reportedAtEpochMs, DistributionMode distributionMode, double weight,
            long reservedBytes, Set<String> capabilities, CatalogReplicaStatus catalogReplica,
            long quotaMaxSeries, long quotaMaxBytes, String placementRulesHash,
            Long maintenanceSinceEpochMs, String maintenanceRequestedBy, String maintenanceReason) {
        this(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs, distributionMode, weight,
                reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes, placementRulesHash,
                maintenanceSinceEpochMs, maintenanceRequestedBy, maintenanceReason, null, null);
    }

    /** Status sem cota nem hash de regras — a forma do record da 8.7.0, antes deles existirem. */
    public StorageNodeStatus(String nodeId, NodeState state, long seriesCount, long usedBytes,
            long capacityBytes, long reportedAtEpochMs, DistributionMode distributionMode, double weight,
            long reservedBytes, Set<String> capabilities, CatalogReplicaStatus catalogReplica) {
        this(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs, distributionMode, weight,
                reservedBytes, capabilities, catalogReplica, 0L, 0L, null);
    }

    public StorageNodeStatus {
        // Missing fields in the old persistent record are null/zero.
        if (distributionMode == null) { distributionMode = DistributionMode.COUNT; weight = 1; }
        if (!Double.isFinite(weight) || weight <= 0 || reservedBytes < 0) {
            throw new IllegalArgumentException("invalid node weight or reservation");
        }
        if (quotaMaxSeries < 0 || quotaMaxBytes < 0) {
            throw new IllegalArgumentException("quota deve ser >= 0 (0 = sem limite): series=" + quotaMaxSeries
                    + " bytes=" + quotaMaxBytes);
        }
        Objects.requireNonNull(nodeId, "nodeId é obrigatório");
        Objects.requireNonNull(state, "state é obrigatório");
        capabilities = capabilities == null ? Set.of() : Set.copyOf(capabilities);
        if (maintenanceSinceEpochMs == null) {
            // Sem instante não há manutenção: os outros dois campos não podem sobrar sozinhos.
            maintenanceRequestedBy = null;
            maintenanceReason = null;
        }
    }

    /** Cria o status inicial de um nó recém-ingressado no cluster, sem carga ainda reportada. */
    public static StorageNodeStatus active(String nodeId, long now) {
        return new StorageNodeStatus(nodeId, NodeState.ACTIVE, 0L, 0L, 0L, now);
    }

    /**
     * Atualiza a carga reportada, preservando {@code nodeId}, {@code state}, as capacidades, a réplica do
     * catálogo, a cota, o hash de regras e a manutenção.
     */
    public StorageNodeStatus withLoad(long seriesCount, long usedBytes, long capacityBytes, long now) {
        return new StorageNodeStatus(nodeId, state, seriesCount, usedBytes, capacityBytes, now, distributionMode, weight,
                reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes, placementRulesHash,
                maintenanceSinceEpochMs, maintenanceRequestedBy, maintenanceReason, writerEpochVoterSince,
                writerEpochCeiling);
    }

    /**
     * Transiciona o nó para outro {@link NodeState}, preservando a carga reportada, as capacidades, a
     * réplica do catálogo, a cota, o hash de regras e a manutenção.
     */
    public StorageNodeStatus withState(NodeState newState, long now) {
        return new StorageNodeStatus(nodeId, newState, seriesCount, usedBytes, capacityBytes, now, distributionMode,
                weight, reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes, placementRulesHash,
                maintenanceSinceEpochMs, maintenanceRequestedBy, maintenanceReason, writerEpochVoterSince,
                writerEpochCeiling);
    }

    /**
     * Marca ({@code info != null}) ou desmarca ({@code null}, limpando os três campos) a manutenção do nó,
     * preservando o {@code state} e a carga reportada.
     */
    public StorageNodeStatus withMaintenance(MaintenanceInfo info, long now) {
        return new StorageNodeStatus(nodeId, state, seriesCount, usedBytes, capacityBytes, now, distributionMode,
                weight, reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes, placementRulesHash,
                info == null ? null : info.sinceEpochMs(), info == null ? null : info.requestedBy(),
                info == null ? null : info.reason(), writerEpochVoterSince, writerEpochCeiling);
    }

    /** Manutenção marcada pelo operador, montada sob demanda a partir dos campos do JDK; vazio fora dela. */
    public Optional<MaintenanceInfo> maintenance() {
        return maintenanceSinceEpochMs == null ? Optional.empty()
                : Optional.of(new MaintenanceInfo(maintenanceSinceEpochMs, maintenanceRequestedBy, maintenanceReason));
    }

    /** Se o nó está em manutenção — contrato para as specs que dependem dela (não é um valor de {@link NodeState}). */
    public boolean inMaintenance() {
        return maintenanceSinceEpochMs != null;
    }

    /**
     * Se o nó foi admitido como votante do registrador de época (8.16.0): o líder grava
     * {@code writerEpochVoterSince} na admissão, sob o lock do alocador, depois de propagar ao nó o teto lido da
     * maioria. O merge do status preserva o campo; só o {@code forget-node} e o rebaixamento por teto regredido o
     * removem. Um nó admitido pode ter votado, mesmo que hoje não anuncie a capacidade (teto perdido ou
     * corrompido).
     */
    public boolean writerEpochVoter() {
        return writerEpochVoterSince != null;
    }

    /** Cópia com o votante de época {@code since} ({@code null} rebaixa o nó). */
    public StorageNodeStatus withWriterEpochVoterSince(Long since) {
        return new StorageNodeStatus(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs,
                distributionMode, weight, reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes,
                placementRulesHash, maintenanceSinceEpochMs, maintenanceRequestedBy, maintenanceReason, since,
                writerEpochCeiling);
    }

    /** Cópia com o teto de época reportado {@code ceiling}. */
    public StorageNodeStatus withWriterEpochCeiling(Long ceiling) {
        return new StorageNodeStatus(nodeId, state, seriesCount, usedBytes, capacityBytes, reportedAtEpochMs,
                distributionMode, weight, reservedBytes, capabilities, catalogReplica, quotaMaxSeries, quotaMaxBytes,
                placementRulesHash, maintenanceSinceEpochMs, maintenanceRequestedBy, maintenanceReason,
                writerEpochVoterSince, ceiling);
    }

    /**
     * Se {@code effective} séries (as que o nó teria após receber mais uma) ultrapassam a cota de séries;
     * sempre {@code false} sem cota ({@code quotaMaxSeries == 0}).
     */
    public boolean seriesQuotaReached(long effective) {
        return quotaMaxSeries > 0 && effective > quotaMaxSeries;
    }

    /**
     * Se {@code effective} bytes (ocupados + reservados/pendentes + os da série a receber) ultrapassam a
     * cota de bytes; sempre {@code false} sem cota ({@code quotaMaxBytes == 0}).
     */
    public boolean bytesQuotaReached(long effective) {
        return quotaMaxBytes > 0 && effective > quotaMaxBytes;
    }

    /** Se o nó anuncia {@code capability} (ver {@link StorageCapabilities}). */
    public boolean advertises(String capability) {
        return capabilities.contains(capability);
    }

    /** Fração ocupada da capacidade; {@code 0} se a capacidade não é conhecida ({@code capacityBytes <= 0}). */
    public double fillRatio() {
        if (capacityBytes <= 0) {
            return 0.0;
        }
        return (double) usedBytes / (double) capacityBytes;
    }

    /**
     * Indica se o status ainda é considerado válido — dentro de {@code staleAfter} do último
     * relatório. {@code staleAfter} já é o prazo completo (ex.:
     * {@code StorageNodeConfig.nodeStatusStaleAfter()}, tipicamente
     * {@code max(5 × statusReportInterval, 15s)}); esta comparação não multiplica nada por conta
     * própria — a antiga versão (`2 × interval`) descartava um nó legítimo cujo último status visível
     * ao líder já estava "velho" logo após um handoff de liderança (o novo líder só recebe o próximo
     * relatório daquele nó depois de um ciclo inteiro).
     */
    public boolean isFresh(long now, Duration staleAfter) {
        return now - reportedAtEpochMs <= staleAfter.toMillis();
    }
}
