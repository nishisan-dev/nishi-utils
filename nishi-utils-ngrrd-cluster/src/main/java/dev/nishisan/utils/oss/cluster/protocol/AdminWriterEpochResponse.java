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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Resposta dos comandos de admin do registrador de época ({@code writer-epoch-init}, {@code -admit},
 * {@code -reset}; 8.16.0).
 *
 * @param status       {@link SeriesStatus#OK}, {@link SeriesStatus#NOT_LEADER} ou {@link SeriesStatus#ERROR}
 * @param leaderNodeId líder que atendeu, ou o conhecido em {@code NOT_LEADER}
 * @param errorCode    causa em {@code ERROR}
 * @param message      detalhe: em {@code ERROR}, a recusa com o comando de saída; em {@code OK}, avisos
 * @param lineage      linhagem vigente depois do comando ({@code init}/{@code admit}); {@code null} no reset
 * @param mv           slot da configuração vigente; {@code 0} no reset
 * @param voters       {@code C_mv}: nó → encarnação; vazio no reset
 * @param nodes        nós afetados: {@code --absent} do init, admitido no admit, nós apagados no reset
 * @param action       resumo: {@code formado}, {@code admitido}, {@code jaMembro}, {@code sync} ou {@code reset}
 */
public record AdminWriterEpochResponse(SeriesStatus status, String leaderNodeId, ErrorCode errorCode, String message,
        WriterEpochLineage lineage, long mv, Map<String, Long> voters, List<String> nodes, String action) {

    public AdminWriterEpochResponse {
        Objects.requireNonNull(status, "status");
        voters = voters == null || voters.isEmpty() ? Map.of() : java.util.Collections.unmodifiableMap(
                new TreeMap<>(voters));
        nodes = List.copyOf(Objects.requireNonNullElse(nodes, List.of()));
    }

    /** Recusa ou erro do líder {@code leaderNodeId}. */
    public static AdminWriterEpochResponse error(String leaderNodeId, ErrorCode errorCode, String message) {
        return new AdminWriterEpochResponse(SeriesStatus.ERROR, leaderNodeId, errorCode, message, null, 0L, Map.of(),
                List.of(), null);
    }

    /** {@code NOT_LEADER} com o líder conhecido. */
    public static AdminWriterEpochResponse notLeader(String leaderNodeId) {
        return new AdminWriterEpochResponse(SeriesStatus.NOT_LEADER, leaderNodeId, null, null, null, 0L, Map.of(),
                List.of(), null);
    }
}
