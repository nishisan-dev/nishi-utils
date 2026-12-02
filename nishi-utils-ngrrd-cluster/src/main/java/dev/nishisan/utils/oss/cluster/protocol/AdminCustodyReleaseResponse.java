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
 * Resposta da liberação administrativa (8.16.0, §4, D6).
 *
 * @param status      {@code RELEASED}, {@code REFUSED_NEEDS_FORCE}, {@code NOT_MARKED}, {@code CHANGED}, {@code NOT_LEADER}
 *                    ou {@code ERROR}
 * @param message     evidência e motivo, legíveis
 * @param marked      custódia do nó marcado, ou {@code null}
 * @param destination custódia do destino da marca, ou {@code null} se inalcançável
 */
public record AdminCustodyReleaseResponse(String status, String message, SeriesCustodyResponse marked,
        SeriesCustodyResponse destination) {
}
