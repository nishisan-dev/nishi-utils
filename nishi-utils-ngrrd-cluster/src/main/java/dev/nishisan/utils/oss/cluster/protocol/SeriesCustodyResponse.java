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
 * Resposta de {@link SeriesCustodyRequest} (8.16.0, §6.1): a custódia local da série no nó que respondeu.
 *
 * @param epoch          época de custódia do nó
 * @param seq            {@code custodySeq} da entrada da chave; {@code 0} sem entrada
 * @param generationId   geração da entrada do journal, ou {@code null}
 * @param phase          fase da entrada do journal, ou {@code null}
 * @param custodyValid   a entrada tem custódia válida
 * @param inTag          reivindicação de holder ({@code 0} = nenhuma)
 * @param inFrom         origem da reivindicação
 * @param inFromEpoch    época da origem na reivindicação
 * @param prevInTag      {@code inTag} da custódia anterior ao último commit-in
 * @param cededTag       marca "cedida" ({@code 0} = sem marca)
 * @param cededTo        destino da marca
 * @param cededToEpoch   época do destino guardada na marca
 * @param cededToSeq     {@code custodySeq} do destino guardado na marca
 * @param outTag         última migração de saída cortada no nó
 * @param objectPresent  o objeto da série existe no volume
 * @param handleOpen     há handle aberto da série
 * @param outcome        desfecho (consulta, recebido, cercado ou erro)
 * @param message        detalhe legível, ou {@code null}
 */
public record SeriesCustodyResponse(long epoch, long seq, String generationId, String phase, boolean custodyValid,
        long inTag, String inFrom, long inFromEpoch, long prevInTag, long cededTag, String cededTo, long cededToEpoch,
        long cededToSeq, long outTag, boolean objectPresent, boolean handleOpen, CustodyOutcome outcome,
        String message) {

    /** Resposta de erro (estado desconhecido): nunca prova nada. */
    public static SeriesCustodyResponse error(long epoch, String message) {
        return new SeriesCustodyResponse(epoch, 0L, null, null, false, 0L, null, 0L, 0L, 0L, null, 0L, 0L, 0L, false,
                false, CustodyOutcome.ERROR, message);
    }
}
