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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;

/**
 * Cache de rotas do cliente (8.17, §4.2) visto por quem escreve: o {@link WriteDispatcher} consulta a entrada ao ativar
 * uma rota e grava nela o que precisa sobreviver ao despejo. Interno: não faz parte da API pública.
 *
 * <p>As duas operações são seguras para uso concorrente, não fazem I/O e podem ser chamadas sob o lock da rota ou
 * dentro de {@code routes.computeIfPresent}; a implementação não chama de volta o dispatcher.</p>
 */
interface RouteCache {

    /** Entrada da série, ou {@code null} se o cache não a conhece. */
    RouteEntry get(String seriesKey);

    /**
     * Registra a saída da rota de {@code seriesKey} do dispatcher.
     *
     * <ul>
     *   <li>Sem entrada: grava uma entrada {@code ACTIVE} não autoritativa com o dono e a geração da rota.</li>
     *   <li>Entrada {@code ACTIVE} da mesma geração: mantém dono, carimbos e definição, e atualiza a recusa quando
     *       {@code refusalCode} não é {@code null}. Entre duas recusas {@link ErrorCode#FENCED}, fica a de época
     *       maior.</li>
     *   <li>Entrada de outra geração, ou lápide: não muda nada (o cache sabe mais que a rota que saiu).</li>
     * </ul>
     *
     * @param refusalCode  recusa terminal da rota ({@link ErrorCode#FENCED} ou {@link ErrorCode#QUARANTINED});
     *                     {@code null} = nenhuma
     * @param refusalEpoch época da recusa de cerca; {@code 0} quando não há ou não se aplica
     */
    void routeRetired(String seriesKey, String ownerNodeId, String generationId, ErrorCode refusalCode,
            long refusalEpoch);
}
