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

/**
 * Resposta de {@link Commands#ADMIN_NGRID_LINEAGE} (8.16.0): o retrato do tópico no nó alvo, tirado antes de
 * qualquer efeito, e o resultado da aceitação quando o pedido trazia {@code confirm}.
 *
 * <p>{@code status} é {@link SeriesStatus#OK} quando o nó respondeu (inclusive com a aceitação recusada: o motivo
 * está em {@code result}), {@link SeriesStatus#NOT_LEADER} com {@code leaderNodeId} fora do líder e
 * {@link SeriesStatus#ERROR} com {@code message} quando o pedido não chegou ao nó (nó desconhecido do catálogo, nó de
 * versão anterior, nó sem a porta do NGrid). Valores {@code -1} são "desconhecido".</p>
 *
 * @param status              resultado do pedido
 * @param leaderNodeId        líder do cluster que coordenou (ou o conhecido, em {@code NOT_LEADER})
 * @param message             detalhe em {@code ERROR}
 * @param nodeId              nó alvo
 * @param topic               tópico pedido
 * @param nodeIsLeader        se o nó alvo é o líder do NGrid (não há outra linhagem a aceitar)
 * @param adoptedLeaderId     líder adotado pelo nó alvo; {@code null} = nenhum
 * @param topicKnown          se o nó alvo replica o tópico (tem handler para ele)
 * @param holdState           {@code HELD} ou {@code DIVERGED} quando o tópico tem a marca de líder vazio no nó,
 *                            {@code ACCEPT_PENDING} quando o aceite do operador espera a instalação,
 *                            {@code BOOTSTRAP_PENDING} quando o bootstrap está parado há mais de 15 s; {@code null} sem
 *                            marca
 * @param holdLeaderId        líder contra o qual o tópico está segurado; {@code null} sem marca
 * @param localPosition       posição local do tópico no nó (a que o comando confere e descarta)
 * @param localAtMark         posição local quando o hold começou; {@code -1} sem marca
 * @param leaderHwmSeenByNode último hwm do líder visto pelo nó para o tópico
 * @param holdSinceMs         início do hold ({@code HELD}) ou da divergência ({@code DIVERGED}); {@code 0} sem marca
 * @param holdBlocksHandback  se a marca veio do GRANT do handback e bloqueia o handback
 * @param handbackBlocked     se o nó alvo está com o handback bloqueado agora
 * @param leaderTopicFrontier fronteira do tópico no líder do cluster (o hwm que o nó passa a seguir)
 * @param result              nome do {@code LineageAcceptResult} quando o pedido trazia {@code confirm}; {@code null}
 *                            na prévia
 * @param holdAmbiguous       marca {@code HELD} só de lotes ociosos com fronteira 0: o líder pode não servir o tópico,
 *                            e o nó recusa o aceite ({@code AMBIGUOUS_HOLD})
 * @param bootstrapReason     motivo do bootstrap armado do tópico ({@code UNCLEAN}, {@code MISSING_STATE},
 *                            {@code INSTALL_STARTED}, {@code OPERATOR_DISCARD}, {@code YIELD}, {@code HANDBACK},
 *                            {@code FOLLOWER_AHEAD}...); {@code null} sem bootstrap armado
 */
public record AdminLineageResponse(
        SeriesStatus status,
        String leaderNodeId,
        String message,
        String nodeId,
        String topic,
        boolean nodeIsLeader,
        String adoptedLeaderId,
        boolean topicKnown,
        String holdState,
        String holdLeaderId,
        long localPosition,
        long localAtMark,
        long leaderHwmSeenByNode,
        long holdSinceMs,
        boolean holdBlocksHandback,
        boolean handbackBlocked,
        long leaderTopicFrontier,
        String result,
        boolean holdAmbiguous,
        String bootstrapReason) {

    /** Recusa fora do líder, com o líder conhecido como dica. */
    public static AdminLineageResponse notLeader(String leaderNodeId, AdminLineageRequest request) {
        return failure(SeriesStatus.NOT_LEADER, leaderNodeId, request, null);
    }

    /** Pedido que não chegou ao nó alvo, com o motivo. */
    public static AdminLineageResponse error(String leaderNodeId, AdminLineageRequest request, String message) {
        return failure(SeriesStatus.ERROR, leaderNodeId, request, message);
    }

    private static AdminLineageResponse failure(SeriesStatus status, String leaderNodeId, AdminLineageRequest request,
            String message) {
        return new AdminLineageResponse(status, leaderNodeId, message, request.nodeId(), request.topic(), false, null,
                false, null, null, -1L, -1L, -1L, 0L, false, false, -1L, null, false, null);
    }

    /** Cópia com o líder que coordenou o pedido e a fronteira do tópico nele. */
    public AdminLineageResponse coordinatedBy(String leader, long leaderFrontier) {
        return new AdminLineageResponse(status, leader, message, nodeId, topic, nodeIsLeader, adoptedLeaderId,
                topicKnown, holdState, holdLeaderId, localPosition, localAtMark, leaderHwmSeenByNode, holdSinceMs,
                holdBlocksHandback, handbackBlocked, leaderFrontier, result, holdAmbiguous,
                bootstrapReason);
    }
}
