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
 * Pedido de {@link Commands#ADMIN_MAINTENANCE}: marca ou desmarca um storage node em manutenção. Só o líder
 * atende.
 *
 * @param nodeId storage node alvo
 * @param enable {@code true} marca o nó em manutenção; {@code false} (o {@code --off} da CLI) desmarca. O
 *               {@code NodeState} do nó nunca muda por este comando
 * @param reason motivo livre informado pelo operador; pode ser {@code null}. Ignorado com {@code enable=false}
 */
public record AdminMaintenanceRequest(String nodeId, boolean enable, String reason) {
}
