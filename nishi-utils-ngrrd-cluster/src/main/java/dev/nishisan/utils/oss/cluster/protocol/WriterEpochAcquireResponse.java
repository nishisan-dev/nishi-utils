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

/**
 * Resposta de {@link Commands#WRITER_EPOCH_ACQUIRE} (8.16.0, §3.3.6).
 *
 * <ul>
 *   <li>{@link SeriesStatus#OK}: {@code epoch} é a época alocada, estritamente maior que qualquer valor já
 *       devolvido por uma chamada que terminou antes desta começar;</li>
 *   <li>{@link SeriesStatus#NOT_LEADER}: {@code leaderNodeId} traz o líder conhecido;</li>
 *   <li>{@link SeriesStatus#ERROR}: {@code errorCode} diz se a falha é definitiva
 *       ({@link ErrorCode#UNSUPPORTED_BY_NODE}: votantes abaixo da maioria) ou transitória
 *       ({@link ErrorCode#TIMEOUT}: rodada sem maioria, líder ainda sincronizando {@code ngrrd.nodes}).</li>
 * </ul>
 *
 * @param status       resultado
 * @param leaderNodeId líder que atendeu, ou o conhecido em {@code NOT_LEADER}
 * @param epoch        época alocada ({@code > 0}) em {@code OK}; {@code 0} nos demais
 * @param errorCode    causa em {@code ERROR}; {@code null} nos demais
 * @param message      detalhe em {@code ERROR}
 */
public record WriterEpochAcquireResponse(SeriesStatus status, String leaderNodeId, long epoch, ErrorCode errorCode,
        String message) {

    /** Resposta de sucesso do líder {@code leaderNodeId}. */
    public static WriterEpochAcquireResponse ok(String leaderNodeId, long epoch) {
        return new WriterEpochAcquireResponse(SeriesStatus.OK, leaderNodeId, epoch, null, null);
    }

    /** Resposta de erro do líder {@code leaderNodeId}. */
    public static WriterEpochAcquireResponse error(String leaderNodeId, ErrorCode errorCode, String message) {
        return new WriterEpochAcquireResponse(SeriesStatus.ERROR, leaderNodeId, 0L, errorCode, message);
    }
}
