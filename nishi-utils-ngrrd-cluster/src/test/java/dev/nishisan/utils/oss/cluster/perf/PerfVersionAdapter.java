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

package dev.nishisan.utils.oss.cluster.perf;

import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;

import java.util.Map;

/**
 * Ponto de extensão do que só existe numa das versões comparadas. É o único lugar do harness que precisa mudar
 * quando a 8.16 ganhar a API de cliente com época de escritor (T7); o resto do harness só usa API presente na
 * 8.15.0 e na 8.16.
 *
 * <p>Hoje a 8.16 integrada ainda não tem a API de cliente da T7, então {@link #fencingSupported()} devolve
 * {@code false} e os cenários rodados com {@code -Dngrrd.perf.fencing=on} emitem um resultado
 * {@code status=SKIPPED_FENCING_API_PENDING} em vez de medir. Para completar depois da T7:</p>
 * <ol>
 *   <li>fazer {@link #fencingSupported()} devolver {@code true};</li>
 *   <li>em {@link #open}, quando {@code fenced} for verdadeiro, abrir com as opções que carregam a época
 *       ({@code WriterOptions}), e não com {@code client.open(yaml, tags)};</li>
 *   <li>em {@link #advanceEpoch}, forçar a troca de época que o cenário de rajada de OPEN simula (a troca que o
 *       rebalance de partições provoca), antes de a rajada começar.</li>
 * </ol>
 * <p>Na 8.15.0 o mesmo arquivo é usado sem alteração: lá, {@code fenced=false} é o único modo.</p>
 */
final class PerfVersionAdapter {

    private PerfVersionAdapter() {
    }

    /** Indica se esta árvore sabe abrir séries com fencing (época de escritor). */
    static boolean fencingSupported() {
        return false;
    }

    /** Abre uma série; {@code fenced} só é aceito quando {@link #fencingSupported()} for verdadeiro. */
    static NgrrdHandle open(NgrrdClusterClient client, String yaml, Map<String, String> tags, boolean fenced) {
        if (fenced) {
            throw new UnsupportedOperationException("fencing de cliente (T7) ainda não existe nesta árvore");
        }
        return client.open(yaml, tags);
    }

    /**
     * Troca a época do escritor antes da rajada de OPEN. Sem a API da T7 não há o que trocar: devolve
     * {@code false} para o resultado registrar que a rajada rodou sem época nova (equivale à da 8.15.0).
     */
    static boolean advanceEpoch(NgrrdClusterClient client) {
        return false;
    }
}
