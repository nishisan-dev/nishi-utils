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

import java.util.List;

/**
 * Pedido ao líder para reconciliar a custódia das séries (8.16.0, {@code ngrrd.custody.reconcile}, §6.3). O líder
 * rederiva tudo: o pedido só aponta as chaves.
 */
public record CustodyReconcileRequest(List<String> seriesKeys) {
    public CustodyReconcileRequest {
        seriesKeys = seriesKeys == null ? List.of() : List.copyOf(seriesKeys);
    }
}
