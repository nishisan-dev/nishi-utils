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
 * Pedido de {@link Commands#ADMIN_NGRID_LINEAGE} (8.16.0): retrato do hold de um tópico do NGrid num nó e, com
 * {@code confirm}, a aceitação da linhagem do líder para esse tópico naquele nó, descartando o estado local dele.
 *
 * <p>As três pré-condições vêm do operador e são conferidas pelo próprio nó alvo, que recusa sem efeito se qualquer
 * uma não bate: o tópico, o líder que ele espera que o nó siga e a posição local do tópico que ele viu (o
 * {@code local=} do {@code NGRID_LEADER_MISSING_TOPIC} ou a {@code POSICAO LOCAL} da prévia). Sem {@code confirm}
 * nada é executado.</p>
 *
 * @param nodeId                storage node alvo
 * @param topic                 tópico de replicação do NGrid (por exemplo {@code map:ngrrd.catalog})
 * @param expectedLeader        líder cuja linhagem o operador aceita; tem de ser o líder adotado pelo nó
 * @param expectedLocalPosition posição local do tópico que o operador viu; tem de ser a atual
 * @param requestedBy           quem pediu, para a auditoria; o líder acrescenta o nó de origem do pedido
 * @param confirm               {@code false} = só a prévia; {@code true} = executa
 * @param forwarded             {@code true} quando o pedido já é o encaminhamento do líder ao nó alvo
 */
public record AdminLineageRequest(String nodeId, String topic, String expectedLeader, long expectedLocalPosition,
        String requestedBy, boolean confirm, boolean forwarded) {

    /** Cópia encaminhada pelo líder ao nó alvo, com o solicitante já completado. */
    public AdminLineageRequest forwardedAs(String fullRequestedBy) {
        return new AdminLineageRequest(nodeId, topic, expectedLeader, expectedLocalPosition, fullRequestedBy, confirm,
                true);
    }
}
