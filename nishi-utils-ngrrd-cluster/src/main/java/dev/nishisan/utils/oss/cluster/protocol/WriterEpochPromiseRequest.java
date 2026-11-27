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
 * Pedido de {@link Commands#WRITER_EPOCH_PROMISE} (8.16.0, §3.3.6): o alocador de época do líder pede ao
 * storage node que reserve o intervalo {@code [rangeStart, rangeEnd]}. O nó aceita só se
 * {@code rangeStart > ceiling}, e nesse caso grava {@code ceiling = rangeEnd} com fsync antes de responder.
 *
 * @param rangeStart primeiro valor do intervalo ({@code >= 1})
 * @param rangeEnd   último valor do intervalo ({@code >= rangeStart})
 */
public record WriterEpochPromiseRequest(long rangeStart, long rangeEnd) {

    public WriterEpochPromiseRequest {
        if (rangeStart < 1 || rangeEnd < rangeStart) {
            throw new IllegalArgumentException("intervalo de época inválido: [" + rangeStart + ", " + rangeEnd + "]");
        }
    }
}
