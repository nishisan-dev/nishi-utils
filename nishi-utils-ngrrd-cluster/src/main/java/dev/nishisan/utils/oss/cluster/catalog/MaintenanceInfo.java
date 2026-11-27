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

package dev.nishisan.utils.oss.cluster.catalog;

/**
 * Manutenção de um storage node marcada pelo operador ({@code ngrrd-admin maintenance <nó>}). Tipo de API,
 * montado sob demanda por {@link StorageNodeStatus#maintenance()}: <strong>não</strong> é persistido nem
 * replicado como tal — o catálogo guarda só os três campos do JDK correspondentes (D30).
 *
 * @param sinceEpochMs instante em que a manutenção foi marcada
 * @param requestedBy  quem marcou (nó que atendeu o pedido); pode ser {@code null}
 * @param reason       motivo informado pelo operador; pode ser {@code null}
 */
public record MaintenanceInfo(long sinceEpochMs, String requestedBy, String reason) {
}
