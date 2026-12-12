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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Lote de amostras a aplicar num dono, agrupando escritas de uma ou mais séries
 * cujo dono é o mesmo nó.
 *
 * @param writes       amostras do lote; nunca {@code null} (vazio quando ausente)
 * @param writerEpochs epoch do escritor por série (8.16, mapa esparso: séries sem epoch ficam fora). Presente, mesmo
 *                     vazio, em todo lote de um cliente 8.16. <strong>Nulo não é normalizado para vazio</strong>, ao
 *                     contrário de {@code writes}: nulo identifica um cliente 8.15, que recebe {@code ERROR} (e não
 *                     {@link SeriesStatus#FENCED}, que ele não conhece) numa série cercada. Com
 *                     {@code batchWriterEpoch} (8.17), leva só as exceções à época padrão: valor {@code > 0} é a
 *                     época da série, e {@code 0} marca uma série sem época
 * @param batchWriterEpoch época padrão do lote (8.17, forma compacta): vale para toda série fora de
 *                     {@code writerEpochs}. Nulo ou {@code <= 0} = sem padrão; nulo é a forma da 8.16, e um dono 8.16
 *                     ignora o campo. Um pedido com este campo conhece a cerca, mesmo com {@code writerEpochs} nulo
 */
public record WriteBatchRequest(List<SeriesWrite> writes, Map<String, Long> writerEpochs, Long batchWriterEpoch) {

    public WriteBatchRequest {
        writes = List.copyOf(Objects.requireNonNullElse(writes, List.of()));
        // Visão somente leitura, sem copiar: o lote é construído a cada envio e a cópia (Map.copyOf) custava em
        // cada lado do fio. Quem constrói o lote não altera o mapa depois de entregá-lo.
        writerEpochs = writerEpochs == null ? null : Collections.unmodifiableMap(writerEpochs);
    }

    /** Lote na forma da 8.16: época por série em {@code writerEpochs}, sem época padrão. */
    public WriteBatchRequest(List<SeriesWrite> writes, Map<String, Long> writerEpochs) {
        this(writes, writerEpochs, null);
    }

    /** Lote sem {@code writerEpochs} (assinatura da 8.15; o dono o trata como cliente 8.15). */
    public WriteBatchRequest(List<SeriesWrite> writes) {
        this(writes, null, null);
    }
}
