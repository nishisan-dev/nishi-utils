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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;

/**
 * Falha da rota terminal pela cerca por escritor ({@link ErrorCode#FENCED} ou {@link ErrorCode#UNSUPPORTED_BY_NODE}),
 * na admissão ou numa barreira, com o epoch em que a rota foi cercada ({@link #fencedEpoch()}). Para o chamador é um
 * {@link NgrrdClusterException} como outro qualquer; o {@link RemoteSeriesHandle} usa o epoch para só se fechar se
 * ainda estiver nele ou abaixo: um handle que já subiu o epoch, com a rota ainda não limpa, recebe a falha mas não
 * fecha.
 */
final class RouteFencedException extends NgrrdClusterException {

    private final long fencedEpoch;

    RouteFencedException(ErrorCode code, String message, long fencedEpoch) {
        super(code, message);
        this.fencedEpoch = fencedEpoch;
    }

    /** Epoch em que a rota foi cercada. */
    long fencedEpoch() {
        return fencedEpoch;
    }
}
