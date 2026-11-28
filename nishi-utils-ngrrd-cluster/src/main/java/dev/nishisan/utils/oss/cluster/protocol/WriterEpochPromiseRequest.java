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

import java.util.Objects;

/**
 * Pedido de {@link Commands#WRITER_EPOCH_PROMISE} (8.16.0, §3, R2): aceita {@code [rangeStart, rangeEnd]} só num
 * nó utilizável no slot {@code mv} da linhagem e com {@code rangeStart > ceiling}, gravando
 * {@code ceiling = rangeEnd} com fsync antes de responder.
 *
 * @param lineage    linhagem da configuração do líder
 * @param mv         slot da configuração do líder
 * @param rangeStart primeiro valor do intervalo ({@code >= 1})
 * @param rangeEnd   último valor do intervalo ({@code >= rangeStart})
 */
public record WriterEpochPromiseRequest(WriterEpochLineage lineage, long mv, long rangeStart, long rangeEnd) {

    public WriterEpochPromiseRequest {
        Objects.requireNonNull(lineage, "lineage");
        if (mv < 1 || rangeStart < 1 || rangeEnd < rangeStart) {
            throw new IllegalArgumentException("PROMISE inválido: mv=" + mv + " [" + rangeStart + ", " + rangeEnd + "]");
        }
    }
}
