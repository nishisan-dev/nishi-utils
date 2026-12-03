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
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.structures.NGridNode;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * O que o storage node usa do hold de tópico do NGrid (8.16.0): os tópicos segurados contra um líder que mostrou não
 * ter nada deles, o handback bloqueado por eles e o comando que aceita a linhagem do líder. Repassa ao operador do
 * ngrrd os mesmos sinais do motor de alertas do core ({@code TOPIC_HELD_AGAINST_LEADER}, {@code TOPIC_HOLD_DIVERGED},
 * {@code HANDBACK_BLOCKED}): os gauges de {@link #holdMetrics()} entram em
 * {@code NodeMetricsSnapshot.lifecycleMetrics()} e na linha {@code NGRRD_NODE_STATUS}. Os três sinais do core são
 * contados como o snapshot operacional do core ({@code NGridNode.holdCounts}); {@link #ACCEPT_PENDING_METRIC} e
 * {@link #BOOTSTRAP_PENDING_METRIC} são só deste módulo.
 *
 * <p>Interface para o teste do {@code AdminRequestHandler} sem um {@link NGridNode}; a implementação de produção é
 * {@link #of(NGridNode)}.</p>
 */
public interface NgridLineagePort {

    /**
     * Gauge: tópicos segurados contra o líder em que ele ainda não produziu ({@code HELD} não ambíguo), com o aceite
     * do operador esperando a instalação ({@code ACCEPT_PENDING}) ou com o bootstrap parado ({@code BOOTSTRAP_PENDING}),
     * como no core.
     */
    String HELD_METRIC = "ngrid.topicsHeldAgainstLeader";
    /** Gauge: tópicos segurados em que o líder já produziu ({@code DIVERGED}): o operador precisa decidir. */
    String DIVERGED_METRIC = "ngrid.topicsHoldDiverged";
    /** Gauge 0/1: o nó preferido não pede o handback porque a líder não tem um tópico que ele tem. */
    String HANDBACK_BLOCKED_METRIC = "ngrid.handbackBlocked";
    /**
     * Gauge: tópicos com o aceite do operador esperando a instalação ({@code ACCEPT_PENDING}): o nó não é elegível a
     * líder até lá. Já contados em {@link #HELD_METRIC}; separados aqui para o operador ver o aceite em curso.
     */
    String ACCEPT_PENDING_METRIC = "ngrid.topicsAcceptPending";
    /**
     * Gauge: tópicos com o bootstrap armado e parado ({@code BOOTSTRAP_PENDING}: armado há mais de 15 s e sem progresso
     * da instalação nos últimos 15 s, por qualquer motivo): o nó não é elegível a líder até a instalação. Já contados em
     * {@link #HELD_METRIC}; separados aqui para o operador ver o bootstrap parado.
     */
    String BOOTSTRAP_PENDING_METRIC = "ngrid.topicsBootstrapPending";

    /** Retrato do tópico neste nó, sem nenhum efeito. */
    TopicView view(String topic);

    /** Fronteira aplicada do tópico neste nó (no líder, o hwm que os seguidores seguem); {@code -1} sem o tópico. */
    long frontier(String topic);

    /** {@code NGridNode.acceptLeaderLineage}: aceita a linhagem do líder para o tópico, se todas as pré-condições batem. */
    ReplicationManager.LineageAcceptResult accept(String topic, NodeId expectedLeader, long expectedLocalPosition,
            String requestedBy);

    /**
     * Os gauges do hold ({@link #HELD_METRIC}, {@link #DIVERGED_METRIC}, {@link #HANDBACK_BLOCKED_METRIC},
     * {@link #ACCEPT_PENDING_METRIC} e {@link #BOOTSTRAP_PENDING_METRIC}).
     */
    Map<String, Long> holdMetrics();

    /**
     * Retrato de um tópico num nó.
     *
     * @param leader          se o nó é o líder do NGrid
     * @param adoptedLeaderId líder adotado pelo nó; {@code null} = nenhum
     * @param topicKnown      se o nó replica o tópico
     * @param localPosition   posição local do tópico (a que {@code acceptLeaderLineage} confere); {@code -1} sem o tópico
     * @param leaderHwmSeen   último hwm do líder visto pelo nó para o tópico; {@code -1} desconhecido
     * @param hold            a marca de hold do tópico; {@code null} sem marca
     * @param handbackBlocked se o handback do nó está bloqueado
     */
    record TopicView(boolean leader, String adoptedLeaderId, boolean topicKnown, long localPosition,
                     long leaderHwmSeen, ReplicationManager.TopicHoldStatus hold, boolean handbackBlocked) {
    }

    /**
     * Gauges do hold a partir dos tópicos segurados e do handback bloqueado, com a mesma contagem do snapshot
     * operacional do core ({@code NGridNode.holdCounts}): {@code DIVERGED} à parte; {@code HELD} não ambíguo,
     * {@code ACCEPT_PENDING} e {@code BOOTSTRAP_PENDING} como segurados; o hold ambíguo (só lotes ociosos com fronteira 0: o líder pode não servir o
     * tópico) fica fora, como nos alertas do core.
     */
    static Map<String, Long> holdMetrics(Collection<ReplicationManager.TopicHoldStatus> holds, boolean handbackBlocked) {
        long held = 0L;
        long diverged = 0L;
        long acceptPending = 0L;
        long bootstrapPending = 0L;
        for (ReplicationManager.TopicHoldStatus hold : holds) {
            if (hold.state() == ReplicationManager.TopicHoldState.DIVERGED) {
                diverged++;
            } else if (!hold.ambiguous()) {
                held++;
                if (hold.state() == ReplicationManager.TopicHoldState.ACCEPT_PENDING) {
                    acceptPending++;
                } else if (hold.state() == ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING) {
                    bootstrapPending++;
                }
            }
        }
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put(HELD_METRIC, held);
        metrics.put(DIVERGED_METRIC, diverged);
        metrics.put(HANDBACK_BLOCKED_METRIC, handbackBlocked ? 1L : 0L);
        metrics.put(ACCEPT_PENDING_METRIC, acceptPending);
        metrics.put(BOOTSTRAP_PENDING_METRIC, bootstrapPending);
        return metrics;
    }

    /** Implementação sobre o {@link ReplicationManager} e o coordenador do nó. */
    static NgridLineagePort of(NGridNode node) {
        Objects.requireNonNull(node, "node");
        return new NgridLineagePort() {
            @Override
            public TopicView view(String topic) {
                ReplicationManager replication = node.replicationManager();
                ReplicationManager.TopicReplicationStatus status =
                        replication.getTopicReplicationStatuses().get(topic);
                ReplicationManager.TopicHoldStatus hold = replication.getTopicHoldStatuses().get(topic);
                // Mesma conta do core (maior entre a fronteira aplicada e o cursor do relay).
                long local = hold != null ? hold.localPosition()
                        : status != null ? Math.max(status.nextExpectedSequence() - 1L, status.streamCursor()) : -1L;
                long leaderHwm = hold != null ? hold.leaderHighWatermark()
                        : status != null ? status.leaderHighWatermark() : -1L;
                String adopted = node.coordinator().leaderInfo().map(info -> info.nodeId().value()).orElse(null);
                return new TopicView(node.coordinator().isLeader(), adopted, status != null, local, leaderHwm, hold,
                        replication.isHandbackBlocked());
            }

            @Override
            public long frontier(String topic) {
                Long frontier = node.replicationManager().appliedFrontiers().byTopic().get(topic);
                return frontier != null ? frontier : -1L;
            }

            @Override
            public ReplicationManager.LineageAcceptResult accept(String topic, NodeId expectedLeader,
                    long expectedLocalPosition, String requestedBy) {
                return node.acceptLeaderLineage(topic, expectedLeader, expectedLocalPosition, requestedBy);
            }

            @Override
            public Map<String, Long> holdMetrics() {
                ReplicationManager replication = node.replicationManager();
                return NgridLineagePort.holdMetrics(replication.getTopicHoldStatuses().values(),
                        replication.isHandbackBlocked());
            }
        };
    }
}
