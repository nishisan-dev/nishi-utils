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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.map.MapReplicationCodec;
import dev.nishisan.utils.ngrid.map.MapReplicationCommand;
import dev.nishisan.utils.ngrid.metrics.NGridMetrics;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.replication.ReplicationResult;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Gravação de um {@link StorageNodeStatus} em {@code ngrrd.nodes} só como líder (8.16.0).
 *
 * <p>{@code CatalogService.putNodeStatus} usa {@code DistributedMap.put}, que, num nó que deixou de liderar,
 * encaminha o status ao líder novo. Para quem lê o status na réplica local, muda um campo e grava o registro inteiro,
 * isso desfaz o que o líder novo gravou depois da leitura (drain, activate, manutenção, {@code forget-node}). Aqui o
 * nó que não lidera recusa a gravação com {@link NotLeaderException}, e nada é encaminhado.</p>
 *
 * <p>Quem chama lê o status e grava sob {@code CatalogView.nodeStatusLock} do nó, como nos outros escritores.</p>
 */
@FunctionalInterface
interface LeaderStatusWriter {

    /**
     * Grava {@code status} no mapa replicado e espera a confirmação até o prazo de replicação do NGrid.
     *
     * @throws NotLeaderException    se este nó não é o líder: antes da gravação, e nada foi gravado, ou enquanto
     *                               esperava a confirmação, e a gravação pode já estar no op-log e ainda valer
     * @throws IllegalStateException se o NGrid recusou a gravação por outro motivo, ou se ela não foi confirmada no
     *                               prazo (pode ainda valer)
     */
    void putNodeStatusAsLeader(StorageNodeStatus status);

    /**
     * Este nó não é o líder: a gravação não foi encaminhada a ninguém, mas também não se sabe se vale. Se a liderança
     * se perdeu durante a espera, ela pode já estar no op-log deste nó e ter chegado a um seguidor.
     */
    final class NotLeaderException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        NotLeaderException(String nodeId, Throwable cause) {
            super("status de " + nodeId + " não confirmado: este nó não é o líder", cause);
        }
    }

    /**
     * Gravação sobre o NGrid de {@code node}: entrega o comando direto à replicação, que só o aceita do líder, e
     * conta a escrita nas mesmas métricas do {@code put} do mapa.
     *
     * <p>O comando vai numa carga só, a serializada. Num mapa por referência, o {@code put} normal entrega ao líder
     * também o objeto original; aqui o líder guarda uma cópia decodificada, o que não muda nada para um record
     * imutável.</p>
     */
    static LeaderStatusWriter of(NGridNode node) {
        Objects.requireNonNull(node, "node");
        String topic = MapClusterService.topicFor(CatalogService.NODES_MAP);
        return status -> {
            byte[] command = MapReplicationCodec.encode(MapReplicationCommand.put(status.nodeId(), status));
            ReplicationManager replication = node.replicationManager();
            try {
                CompletableFuture<ReplicationResult> written = replication.replicate(topic, command);
                recordPut(node);
                awaitWritten(status.nodeId(), written, replication.operationTimeout());
            } catch (RuntimeException e) {
                if (!node.coordinator().isLeader()) {
                    throw new NotLeaderException(status.nodeId(), e);
                }
                throw e;
            }
        };
    }

    private static void recordPut(NGridNode node) {
        NodeId self = node.transport().local().nodeId();
        node.stats().notifyHitCounter(NGridMetrics.ingressWrite(self));
        node.stats().notifyHitCounter(NGridMetrics.writeNode(self));
        node.stats().notifyHitCounter(NGridMetrics.mapPut(CatalogService.NODES_MAP, self));
    }

    private static void awaitWritten(String nodeId, CompletableFuture<ReplicationResult> written, Duration timeout) {
        try {
            written.get(Math.max(1L, timeout.toMillis()), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("gravação do status de " + nodeId + " interrompida", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("gravação do status de " + nodeId + " falhou", e.getCause());
        } catch (TimeoutException e) {
            throw new IllegalStateException("gravação do status de " + nodeId + " não confirmada em " + timeout, e);
        }
    }
}
