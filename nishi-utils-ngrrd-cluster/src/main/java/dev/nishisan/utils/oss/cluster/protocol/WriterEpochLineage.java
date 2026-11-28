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
 * Linhagem do registrador de época do escritor (8.16.0, §3.3.6): identifica uma formação feita por
 * {@code writer-epoch-init}. {@code ballot} é o ballot do {@code PREPARE} de cerca daquele {@code init} e
 * {@code nonce} é aleatório de 64 bits. Duas linhagens se ordenam pelo {@code ballot} e são iguais só pelo par.
 *
 * @param ballot ballot do {@code PREPARE{1}} que formou a linhagem; {@code 0} em {@link #NONE}
 * @param nonce  aleatório da formação; {@code 0} em {@link #NONE}
 */
public record WriterEpochLineage(long ballot, long nonce) {

    /** Sem linhagem: nó sem configuração ({@code mv = 0}) ou cerca vazia. */
    public static final WriterEpochLineage NONE = new WriterEpochLineage(0L, 0L);

    public WriterEpochLineage {
        if (ballot < 0) {
            throw new IllegalArgumentException("ballot de linhagem negativo: " + ballot);
        }
    }

    /** Se é {@link #NONE}. */
    public boolean none() {
        return ballot == 0L && nonce == 0L;
    }

    /** {@code null} vira {@link #NONE} (campo ausente na leitura). */
    public static WriterEpochLineage orNone(WriterEpochLineage lineage) {
        return lineage == null ? NONE : lineage;
    }

    @Override
    public String toString() {
        return none() ? "-" : ballot + ":" + Long.toHexString(nonce);
    }
}
