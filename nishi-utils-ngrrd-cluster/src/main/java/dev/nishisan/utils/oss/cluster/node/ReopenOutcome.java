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

import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;

import java.util.Objects;

/**
 * Desfecho de uma operação sobre o handle com auto-cura ({@code StorageRequestHandler#withSeriesSelfHealing}, D26):
 * o resultado da operação ({@link SeriesStatus#OK}) ou o status a responder no lugar dela, com a dica de dono.
 *
 * <p>Além de {@link SeriesStatus#NOT_OPEN} (série não aberta e sem definição para reabrir), a barreira de dono da
 * reabertura vinda do journal pode recusar com {@link SeriesStatus#WRONG_OWNER} (com o dono que o líder conhece) ou
 * {@link SeriesStatus#MIGRATING} (migração ou exclusão em curso, sem placement ou outra geração no líder). Nunca com
 * {@link SeriesStatus#SERIES_DELETED}: o líder pode estar atrasado, e nada disso prova a exclusão.</p>
 *
 * @param status      {@link SeriesStatus#OK} quando a operação rodou
 * @param ownerNodeId dono a informar ao cliente numa recusa (pode ser nulo)
 * @param message     causa da recusa a mandar ao cliente, ou {@code null}
 * @param value       resultado da operação; só com {@link SeriesStatus#OK}
 * @param <R>         tipo do resultado
 */
record ReopenOutcome<R>(SeriesStatus status, String ownerNodeId, String message, R value) {

    ReopenOutcome {
        Objects.requireNonNull(status, "status");
    }

    static <R> ReopenOutcome<R> ok(R value) {
        return new ReopenOutcome<>(SeriesStatus.OK, null, null, value);
    }

    static <R> ReopenOutcome<R> notOpen() {
        return new ReopenOutcome<>(SeriesStatus.NOT_OPEN, null, null, null);
    }

    static <R> ReopenOutcome<R> refused(SeriesStatus status, String ownerNodeId, String message) {
        return new ReopenOutcome<>(status, ownerNodeId, message, null);
    }

    boolean isOk() {
        return status == SeriesStatus.OK;
    }
}
