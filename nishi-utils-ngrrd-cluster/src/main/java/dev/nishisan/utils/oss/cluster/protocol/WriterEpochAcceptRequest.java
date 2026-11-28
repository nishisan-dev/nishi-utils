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
 * Pedido de {@link Commands#WRITER_EPOCH_ACCEPT} (8.16.0, §3, R4 e R5): fase 2 do Paxos do slot {@code slot}.
 *
 * @param slot   slot ({@code = config.mv()})
 * @param ballot ballot ({@code = config.ballot()})
 * @param config valor proposto
 */
public record WriterEpochAcceptRequest(long slot, long ballot, WriterEpochConfig config) {

    public WriterEpochAcceptRequest {
        Objects.requireNonNull(config, "config");
        if (config.mv() != slot || config.ballot() != ballot) {
            throw new IllegalArgumentException("ACCEPT inconsistente: slot=" + slot + " ballot=" + ballot
                    + " config.mv=" + config.mv() + " config.ballot=" + config.ballot());
        }
    }
}
