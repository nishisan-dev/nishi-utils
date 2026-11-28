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

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/**
 * Estado do registrador de época de um storage node (8.16.0, §3.3.6, §2), como o nó o grava em
 * {@code writer-epoch.state} e o devolve nas respostas.
 *
 * @param incarnation   aleatório criado com o arquivo; fixo enquanto o arquivo vive. Perda do arquivo ou
 *                      {@code reset} geram outro
 * @param lineage       linhagem da configuração do nó; {@link WriterEpochLineage#NONE} sem configuração
 * @param fenceLineage  cerca exclusiva: um nó em {@code mv = 0} cercado só entra na linhagem que o cercou
 * @param ceiling       teto de época; só sobe dentro da encarnação e o {@code reset} o preserva
 * @param mv            slot da configuração do nó; {@code 0} = sem configuração
 * @param ballot        ballot do valor aceito ou instalado no slot {@code mv}
 * @param committed     se o valor do slot {@code mv} é sabidamente escolhido (instalado por {@code SYNC})
 * @param corruptOrigin se o arquivo foi recriado a partir de um ilegível; o {@code writer-epoch-init} recusa o nó
 * @param voters        {@code C_mv}: nó → encarnação
 * @param priorVoters   aceitadores do slot {@code mv} ({@code C_{mv−1}}; no slot 1, o {@code --expect})
 */
public record WriterEpochRegister(long incarnation, WriterEpochLineage lineage, WriterEpochLineage fenceLineage,
        long ceiling, long mv, long ballot, boolean committed, boolean corruptOrigin, Map<String, Long> voters,
        Map<String, Long> priorVoters) {

    public WriterEpochRegister {
        lineage = WriterEpochLineage.orNone(lineage);
        fenceLineage = WriterEpochLineage.orNone(fenceLineage);
        voters = sorted(voters);
        priorVoters = sorted(priorVoters);
    }

    /** Registrador sem configuração ({@code mv = 0}), sem cerca, com {@code ceiling} e a encarnação dados. */
    public static WriterEpochRegister blank(long incarnation, long ceiling, boolean corruptOrigin) {
        return new WriterEpochRegister(incarnation, WriterEpochLineage.NONE, WriterEpochLineage.NONE, ceiling, 0L, 0L,
                false, corruptOrigin, Map.of(), Map.of());
    }

    /** Configuração do slot {@code mv} deste nó ({@code null} em {@code mv = 0}). */
    public WriterEpochConfig config() {
        return mv == 0 ? null : new WriterEpochConfig(lineage, mv, ballot, voters, priorVoters);
    }

    /** Cópia com o teto {@code value}. */
    public WriterEpochRegister withCeiling(long value) {
        return new WriterEpochRegister(incarnation, lineage, fenceLineage, value, mv, ballot, committed, corruptOrigin,
                voters, priorVoters);
    }

    /** Cópia com a cerca {@code fence}. */
    public WriterEpochRegister withFence(WriterEpochLineage fence) {
        return new WriterEpochRegister(incarnation, lineage, fence, ceiling, mv, ballot, committed, corruptOrigin,
                voters, priorVoters);
    }

    /** Cópia com a configuração {@code config}, {@code committed} e o teto {@code value}. */
    public WriterEpochRegister withConfig(WriterEpochConfig config, boolean committed, long value) {
        return new WriterEpochRegister(incarnation, config.lineage(), fenceLineage, value, config.mv(),
                config.ballot(), committed, corruptOrigin, config.voters(), config.priorVoters());
    }

    static Map<String, Long> sorted(Map<String, Long> map) {
        return map == null || map.isEmpty() ? Map.of() : Collections.unmodifiableMap(new TreeMap<>(map));
    }

    @Override
    public String toString() {
        return "reg{inc=" + Long.toHexString(incarnation) + " lin=" + lineage + " cerca=" + fenceLineage + " teto="
                + ceiling + " mv=" + mv + " b=" + ballot + (committed ? " com" : " pend")
                + (corruptOrigin ? " corrompido" : "") + " C=" + voters.keySet() + " P=" + priorVoters.keySet() + "}";
    }
}
