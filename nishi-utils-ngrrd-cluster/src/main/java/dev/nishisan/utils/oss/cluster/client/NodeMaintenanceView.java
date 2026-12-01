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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;

import java.util.Optional;

/**
 * Como o cliente sabe se um storage node está em manutenção ({@code ngrrd-admin maintenance}, 8.16). O
 * {@link WriteDispatcher} e o {@link RemoteSeriesHandle} só conhecem esta interface: com o nó em manutenção, a escrita
 * fica retida sem WARN e os prazos de {@code checkpoint}/{@code flush}/{@code open} são estendidos até
 * {@code maintenanceTimeout}. A implementação da 8.16 ({@link CatalogNodeMaintenanceView}) lê a réplica local do
 * catálogo; uma versão sem essa réplica no cliente troca só a implementação.
 *
 * <p>Chamada nos caminhos de envio e de espera do cliente: a implementação deve responder rápido e não lançar.</p>
 */
@FunctionalInterface
public interface NodeMaintenanceView {

    /** Nenhum nó em manutenção. */
    NodeMaintenanceView NONE = nodeId -> Optional.empty();

    /** Manutenção marcada em {@code nodeId}, ou vazio se o nó não está em manutenção (ou é desconhecido). */
    Optional<MaintenanceInfo> maintenance(String nodeId);
}
