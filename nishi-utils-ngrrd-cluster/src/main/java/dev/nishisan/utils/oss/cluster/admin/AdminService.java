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

package dev.nishisan.utils.oss.cluster.admin;

import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.rebalance.Rebalancer;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import java.time.Clock;
import java.util.Objects;

/**
 * Serviço de administração executado só no líder: transições de estado de um storage node
 * ({@link NodeState#DRAINING}/{@link NodeState#ACTIVE}) atendidas por {@code ngrrd.admin.drain}/
 * {@code ngrrd.admin.activate} e a manutenção ({@code ngrrd.admin.maintenance}), ver
 * {@code AdminRequestHandler}. Todo escritor lê-modifica-grava sob {@code catalog.nodeStatusLock(nodeId)},
 * o mesmo lock do merge de {@code NODE_STATUS_REPORT} (8.16.0).
 *
 * <p>Ambos os métodos são idempotentes (reescrever o mesmo estado não é um erro) e disparam um ciclo
 * imediato do {@link Rebalancer} — {@code drain} para começar a esvaziar o nó, {@code activate} para
 * ele voltar a receber séries. A promoção {@code DRAINING} → {@link NodeState#DRAINED} não acontece
 * aqui: é o {@link Rebalancer} quem a faz, ao final de cada ciclo (inclusive o disparado por este
 * serviço), quando o nó não possui mais séries {@code ACTIVE} nem migração em curso como origem — ver
 * Javadoc de {@code Rebalancer#promoteDrainedNodes}.</p>
 */
public final class AdminService {

    private final CatalogService catalog;
    private final Rebalancer rebalancer;
    private final Clock clock;

    public AdminService(CatalogService catalog, Rebalancer rebalancer, Clock clock) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.rebalancer = Objects.requireNonNull(rebalancer, "rebalancer");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Marca {@code nodeId} como {@link NodeState#DRAINING}: {@code PlacementPolicy} deixa de escolhê-lo
     * para séries novas e o próximo ciclo do {@link Rebalancer} (disparado imediatamente por esta
     * chamada) começa a esvaziá-lo. Idempotente — chamar de novo sobre um nó já {@code DRAINING} (ou
     * {@code DRAINED}) apenas redispara o ciclo, sem erro.
     *
     * @throws IllegalArgumentException se {@code nodeId} não é conhecido pelo catálogo
     * @throws IllegalStateException    se o nó está em manutenção (D11): saia dela antes, com
     *                                  {@code maintenance <nó> --off}
     */
    public StorageNodeStatus drain(String nodeId) {
        return transitionTo(nodeId, NodeState.DRAINING);
    }

    /**
     * Marca {@code nodeId} como {@link NodeState#ACTIVE} novamente — volta a ser candidato a novos
     * placements e o {@link Rebalancer} pode movê-lo séries de volta. Idempotente. Também limpa a
     * manutenção, porque "volta ao normal"; para sair da manutenção sem mexer no {@code state}, use
     * {@link #maintenance}.
     *
     * @throws IllegalArgumentException se {@code nodeId} não é conhecido pelo catálogo
     */
    public StorageNodeStatus activate(String nodeId) {
        return transitionTo(nodeId, NodeState.ACTIVE);
    }

    /**
     * Marca ({@code enable}) ou desmarca o nó em manutenção. O {@code state} nunca muda: um nó
     * {@code DRAINING} em manutenção continua {@code DRAINING} ao sair (M7). Idempotente; marcar um nó já
     * em manutenção preserva o instante original e atualiza quem pediu e o motivo.
     *
     * @param requestedBy quem pediu (gravado em {@link MaintenanceInfo#requestedBy()})
     * @param reason      motivo livre; ignorado ao desmarcar
     * @throws IllegalArgumentException se {@code nodeId} não é conhecido pelo catálogo
     * @throws IllegalStateException    ao marcar um nó que não anuncia {@code node.statusReport}
     */
    public StorageNodeStatus maintenance(String nodeId, boolean enable, String requestedBy, String reason) {
        Objects.requireNonNull(nodeId, "nodeId");
        StorageNodeStatus updated;
        try (var guard = CoordinationLocks.acquire(catalog.nodeStatusLock(nodeId))) {
            StorageNodeStatus current = catalog.nodeStatusLocal(nodeId)
                    .orElseThrow(() -> new IllegalArgumentException("nó desconhecido pelo catálogo: " + nodeId));
            if (enable && !current.advertises(StorageCapabilities.NODE_STATUS_REPORT)) {
                // Fail-closed: um nó anterior à 8.16 republica o status sem os campos de manutenção e
                // apagaria a marca no próximo tick. Desmarcar (--off) segue permitido em qualquer caso.
                throw new IllegalStateException("nó " + nodeId + " sem suporte a manutenção (versão anterior à 8.16)");
            }
            long now = clock.millis();
            MaintenanceInfo info = enable
                    ? new MaintenanceInfo(current.maintenance().map(MaintenanceInfo::sinceEpochMs).orElse(now),
                            requestedBy, reason)
                    : null;
            updated = current.withMaintenance(info, now);
            catalog.putNodeStatus(updated);
            if (enable) {
                rebalancer.expectMaintenance(nodeId);
            } else {
                rebalancer.forgetMaintenance(nodeId);
            }
        }
        // Fora do lock: o ciclo (promoteDrainedNodes) toma o mesmo lock. Sair da manutenção retoma as
        // migrações do nó; entrar nela faz o ciclo seguinte já não o usar.
        rebalancer.triggerNow();
        return updated;
    }

    private StorageNodeStatus transitionTo(String nodeId, NodeState newState) {
        Objects.requireNonNull(nodeId, "nodeId");
        StorageNodeStatus updated;
        try (var guard = CoordinationLocks.acquire(catalog.nodeStatusLock(nodeId))) {
            StorageNodeStatus current = catalog.nodeStatusLocal(nodeId)
                    .orElseThrow(() -> new IllegalArgumentException("nó desconhecido pelo catálogo: " + nodeId));
            if (newState == NodeState.DRAINING && current.inMaintenance()) {
                throw new IllegalStateException("nó " + nodeId + " em manutenção; execute 'maintenance " + nodeId
                        + " --off' antes de drenar");
            }
            updated = current.withState(newState, clock.millis());
            if (newState == NodeState.ACTIVE) {
                updated = updated.withMaintenance(null, clock.millis());
            }
            catalog.putNodeStatus(updated);
            if (newState == NodeState.ACTIVE) {
                rebalancer.forgetMaintenance(nodeId);
            }
        }
        // Best-effort: um ciclo de rebalanceamento pode já estar em curso (triggerNow() devolve 0/0
        // nesse caso) — o ciclo em andamento, ou o próximo agendado, ainda vê o novo estado publicado
        // acima e reage a ele.
        rebalancer.triggerNow();
        return updated;
    }
}
