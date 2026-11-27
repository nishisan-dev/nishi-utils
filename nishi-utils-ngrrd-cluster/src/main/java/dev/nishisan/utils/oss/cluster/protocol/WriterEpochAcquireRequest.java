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
 * Pedido de {@link Commands#WRITER_EPOCH_ACQUIRE} (8.16.0, §3.3.6): o cliente pede ao líder uma época de
 * escritor nova. Só o líder atende.
 *
 * @param scope nome livre do chamador, só informativo na 8.16 (log em {@code FINE}); o contador é global no
 *              cluster
 */
public record WriterEpochAcquireRequest(String scope) {
}
