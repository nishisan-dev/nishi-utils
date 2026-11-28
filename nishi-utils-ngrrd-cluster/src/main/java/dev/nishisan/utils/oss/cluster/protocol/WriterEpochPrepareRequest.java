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
 * Pedido de {@link Commands#WRITER_EPOCH_PREPARE} (8.16.0, §3, R3): fase 1 do Paxos do slot {@code slot}, com o
 * ballot no espaço do teto ({@code ballot > ceiling}). No slot 1 (cerca do {@code writer-epoch-init}) leva a
 * encarnação que o {@code init} leu do nó, e o nó recusa se a dele for outra.
 *
 * @param lineage           linhagem
 * @param slot              slot ({@code >= 1})
 * @param ballot            ballot ({@code >= 1})
 * @param targetIncarnation encarnação lida do nó na etapa 0 do {@code init} (slot 1); {@code 0} nos demais slots
 */
public record WriterEpochPrepareRequest(WriterEpochLineage lineage, long slot, long ballot, long targetIncarnation) {

    public WriterEpochPrepareRequest {
        Objects.requireNonNull(lineage, "lineage");
        if (slot < 1 || ballot < 1) {
            throw new IllegalArgumentException("PREPARE inválido: slot=" + slot + " ballot=" + ballot);
        }
    }
}
