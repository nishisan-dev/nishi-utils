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
 * Pedido de {@link Commands#WRITER_EPOCH_RESET} (8.16.0, §3, R7): apaga o registrador do nó (encarnação nova, sem
 * configuração nem cerca, teto preservado) só se ele ainda está no estado que o comando leu. Um {@code RESET}
 * reentregue ou atrasado não confere e não tem efeito.
 *
 * @param resetId     identificador da execução do comando (só log)
 * @param incarnation encarnação lida
 * @param lineage     linhagem lida
 * @param mv          slot lido
 * @param committed   {@code committed} lido
 * @param ceiling     teto lido
 */
public record WriterEpochResetRequest(String resetId, long incarnation, WriterEpochLineage lineage, long mv,
        boolean committed, long ceiling) {

    public WriterEpochResetRequest {
        lineage = WriterEpochLineage.orNone(lineage);
    }

    /** Pedido que confere com {@code register}, o estado lido pelo comando. */
    public static WriterEpochResetRequest expecting(String resetId, WriterEpochRegister register) {
        return new WriterEpochResetRequest(resetId, register.incarnation(), register.lineage(), register.mv(),
                register.committed(), register.ceiling());
    }
}
