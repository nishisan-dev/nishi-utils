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
 * Pedido de {@link Commands#WRITER_EPOCH_READ} (8.16.0, §3, R1): devolve o registrador do nó. O líder manda a
 * própria linhagem e slot; {@code (NONE, 0)} lê sem esperar linhagem nenhuma.
 *
 * @param lineage linhagem esperada; {@link WriterEpochLineage#NONE} = qualquer
 * @param mv      slot esperado
 */
public record WriterEpochReadRequest(WriterEpochLineage lineage, long mv) {

    public WriterEpochReadRequest {
        lineage = WriterEpochLineage.orNone(lineage);
    }

    /** Leitura sem linhagem: {@code READ{0,0}}. */
    public static final WriterEpochReadRequest ANY = new WriterEpochReadRequest(WriterEpochLineage.NONE, 0L);
}
