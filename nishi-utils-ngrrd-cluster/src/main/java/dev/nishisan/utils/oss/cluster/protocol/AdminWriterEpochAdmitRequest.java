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
 * Pedido de {@link Commands#ADMIN_WRITER_EPOCH_ADMIT} (8.16.0): {@code writer-epoch-admit <nó> [--force]}.
 *
 * @param nodeId nó a admitir (novo, com arquivo perdido ou recriado, ou resetado)
 * @param force  dispensa só a pré-checagem de alcançabilidade dos membros, nunca a maioria do {@code decide}
 */
public record AdminWriterEpochAdmitRequest(String nodeId, boolean force) {
}
