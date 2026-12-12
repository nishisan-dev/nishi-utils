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

import java.util.Map;
import java.util.Objects;

/**
 * Resposta de um {@link WriteBatchRequest}: status por série do lote, já que um
 * lote pode misturar séries com resultados diferentes (uma migrando, outra ok).
 *
 * <p><strong>O lote não é atômico por série:</strong> as amostras de uma mesma
 * série são aplicadas em sequência (na ordem recebida); se uma amostra no meio
 * falhar, as anteriores já aplicadas àquela série permanecem gravadas — o
 * {@code status == ERROR} reporta que o lote não terminou de aplicar por
 * completo, não que nada foi escrito. Não há rollback.</p>
 *
 * @param statusBySeries status de cada série presente no lote; nunca {@code null}
 * @param ownerBySeries  dono atual reportado para séries com {@code WRONG_OWNER}; nunca {@code null}
 * @param errorBySeries  mensagem de erro para séries com {@code status == ERROR}; nunca {@code null}
 * @param writerEpochsHonored eco da cerca por escritor (8.16, D40): {@code TRUE} quando o pedido trouxe
 *                       {@code writerEpochs} (mesmo vazio) e o dono rodou o gate de epoch em todas as séries do lote;
 *                       {@code null} nos outros casos (dono 8.15, dono sem journal de lifecycle, pedido de cliente
 *                       8.15). Vale para o lote inteiro: com ele, um {@code OK} confirma que a série foi escrita sob a
 *                       cerca
 * @param batchWriterEpochHonored eco de leitura da época padrão (8.17, D25): {@code TRUE} quando o pedido trouxe
 *                       {@code batchWriterEpoch} e o dono o leu, com a cerca ligada ou não; {@code null} nos outros
 *                       casos (inclusive dono 8.16, que ignora o campo). Não diz que a cerca está ligada: isso continua
 *                       sendo {@code writerEpochsHonored}
 */
public record WriteBatchResponse(
        Map<String, SeriesStatus> statusBySeries,
        Map<String, String> ownerBySeries,
        Map<String, String> errorBySeries,
        Boolean writerEpochsHonored,
        Boolean batchWriterEpochHonored) {

    public WriteBatchResponse {
        statusBySeries = Map.copyOf(Objects.requireNonNullElse(statusBySeries, Map.of()));
        ownerBySeries = Map.copyOf(Objects.requireNonNullElse(ownerBySeries, Map.of()));
        errorBySeries = Map.copyOf(Objects.requireNonNullElse(errorBySeries, Map.of()));
    }

    /** Resposta sem o eco da cerca por escritor (assinatura da 8.15). */
    public WriteBatchResponse(Map<String, SeriesStatus> statusBySeries, Map<String, String> ownerBySeries,
            Map<String, String> errorBySeries) {
        this(statusBySeries, ownerBySeries, errorBySeries, null, null);
    }

    /** Resposta sem o eco de leitura da época padrão (assinatura da 8.16). */
    public WriteBatchResponse(Map<String, SeriesStatus> statusBySeries, Map<String, String> ownerBySeries,
            Map<String, String> errorBySeries, Boolean writerEpochsHonored) {
        this(statusBySeries, ownerBySeries, errorBySeries, writerEpochsHonored, null);
    }
}
