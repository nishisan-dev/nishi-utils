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

import java.util.Map;
import java.util.Objects;

/**
 * Configuração de votantes do slot {@code mv} de uma linhagem do registrador de época (8.16.0, §3.3.6).
 *
 * @param lineage     linhagem
 * @param mv          slot ({@code >= 1})
 * @param ballot      ballot com que o valor foi aceito
 * @param voters      {@code C_mv}: nó → encarnação
 * @param priorVoters aceitadores do slot ({@code C_{mv−1}}; no slot 1, o {@code --expect})
 */
public record WriterEpochConfig(WriterEpochLineage lineage, long mv, long ballot, Map<String, Long> voters,
        Map<String, Long> priorVoters) {

    public WriterEpochConfig {
        Objects.requireNonNull(lineage, "lineage");
        if (mv < 1) {
            throw new IllegalArgumentException("slot de configuração deve ser >= 1: " + mv);
        }
        voters = WriterEpochRegister.sorted(voters);
        priorVoters = WriterEpochRegister.sorted(priorVoters);
        if (voters.isEmpty()) {
            throw new IllegalArgumentException("configuração sem votantes");
        }
    }

    /** Maioria de {@code voters}. */
    public int majority() {
        return voters.size() / 2 + 1;
    }
}
