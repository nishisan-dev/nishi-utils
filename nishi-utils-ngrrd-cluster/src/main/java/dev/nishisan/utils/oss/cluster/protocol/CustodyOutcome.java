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

/** Desfecho de {@link SeriesCustodyRequest} (8.16.0, §6.1). */
public enum CustodyOutcome {
    /** Só consulta ({@code fenceTag = 0}). */
    QUERIED,
    /** Custódia válida com {@code inTag == fenceTag} na geração: o nó recebeu a migração. */
    RECEIVED,
    /** O nó não recebeu a migração e a cercou de forma durável: nunca a instalará. */
    NOT_RECEIVED_FENCED,
    /** Estado desconhecido (journal ou store de cercamentos em falha, teto de cercamentos): o chamador não decide. */
    ERROR
}
