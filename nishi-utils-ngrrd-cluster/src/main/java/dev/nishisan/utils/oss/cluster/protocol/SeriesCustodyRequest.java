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
 * Consulta (e, com {@code fenceTag != 0}, cercamento) da custódia de uma série num nó (8.16.0, comando
 * {@code ngrrd.series.custody}, §6.1). O nó responde sob o stripe da série, só com estado local, sem RPC de saída.
 *
 * @param seriesKey    chave da série
 * @param generationId geração da série no nó que pergunta (a do {@code MIGRATING} da migração marcada)
 * @param fenceTag     tag da migração a cercar; {@code 0} = só consulta
 */
public record SeriesCustodyRequest(String seriesKey, String generationId, long fenceTag) {
    public SeriesCustodyRequest {
        Objects.requireNonNull(seriesKey, "seriesKey");
    }
}
