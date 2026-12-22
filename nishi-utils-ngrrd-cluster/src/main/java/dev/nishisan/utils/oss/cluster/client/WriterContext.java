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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;

/**
 * Contexto de escrita ligado a uma rota do {@link WriteDispatcher} (8.17, §3.3): quem admite amostras numa série
 * e precisa ser avisado dos eventos da rota. {@link RemoteSeriesHandle} implementa o contexto da própria série;
 * o escritor direto ({@code DirectSeriesWriter}) implementa um só para todas as séries dele.
 *
 * <p>A rota guarda os contextos que a usam ({@code SeriesRoute.holders}) e chama o contexto, e não mais o cache de
 * handles, na reabertura, na falha terminal e na troca de dono. Interno: não faz parte da API pública.</p>
 */
interface WriterContext {

    /** {@code false} depois de {@code close()} ou {@code release}: a admissão nova é recusada com {@code CLOSED}. */
    boolean admissible();

    /** Epoch do escritor lido na admissão da amostra; {@code 0} = sem cerca. */
    long writerEpoch();

    /** {@code true} para handle (preso à geração do OPEN); {@code false} para a escrita direta. */
    boolean pinsGeneration();

    /**
     * {@code true} se {@code owner} é o dono do último {@code OPEN} aceito deste contexto, na geração a que ele está
     * preso, ou o último que confirmou a cerca depois dele ({@link #onOwnerConfirmed}). Recriar a rota nesse dono não
     * confere capacidade: vale o mesmo que na rota que não saiu do mapa, em que o eco de cada lote é a prova da cerca.
     * Sem default: {@code false} fixo é seguro, mas tem o custo descrito em {@link #onOwnerConfirmed}. Chamado a cada
     * lote confirmado, precisa ser barato.
     */
    boolean openedOn(String owner);

    /**
     * Reabre a série no dono atual ({@code OPEN} por hash, §6). Devolve {@code true} se reabriu; {@code false} se este
     * contexto não reabre a chave (por exemplo, um handle somente leitura).
     */
    boolean reopen(String seriesKey);

    /**
     * Falha terminal da série ({@code SERIES_DELETED}, {@code QUARANTINED}, {@code FENCED},
     * {@code UNSUPPORTED_BY_NODE}) na geração {@code generation}. Com {@code fencedEpoch > 0}, a falha é de cerca
     * decidida sob essa época: só vale para o contexto de época menor ou igual a ela.
     */
    void onTerminal(String seriesKey, String generation, NgrrdClusterException failure, long fencedEpoch);

    /**
     * {@code owner} confirmou que honra a cerca por escritor: a conferência da capacidade ao recriar a rota o encontrou
     * anunciando {@code write.fencing}, ou ele, dono da rota naquele momento, ecoou a cerca de um lote. A confirmação de
     * um redirecionamento vem em {@link #onOwnerChanged}, não aqui. Nunca é chamado quando a conferência não foi feita ou
     * ficou desconhecida. Fora de qualquer lock do dispatcher, e só enquanto {@link #openedOn} é {@code false} para o
     * dono.
     *
     * <p><strong>Pode chegar atrasada</strong>: nada impede que a série tenha trocado de dono, até com a confirmação do
     * novo, entre o eco e esta chamada. Quem lembra o dono confirmado só pode gravar {@code owner} se ele ainda for o
     * dono atual da chave no contexto, e a comparação e a gravação têm de ser uma operação atômica em relação a
     * {@link #onOwnerChanged} e a qualquer outra troca de dono do contexto; comparar e depois gravar deixa a confirmação
     * velha apagar a do dono atual. Um contexto de muitas chaves guarda dono e confirmação juntos, por chave e geração,
     * e aplica a regra em cada chave. Se a série voltou a {@code owner}, a confirmação atrasada vale: ele a deu.</p>
     *
     * <p>Quem não o implementa (e não lembra o dono em {@link #openedOn}) paga uma conferência a cada rota recriada com
     * época, que lê o líder quando não há outra do mesmo nó nos últimos
     * {@value WriteDispatcher#FENCING_CHECK_TTL_MS} ms; e um status velho no líder pode recusar a escrita mesmo depois de
     * o dono ter ecoado a cerca.</p>
     */
    default void onOwnerConfirmed(String seriesKey, String generation, String owner) { }

    /**
     * O dono da série na geração {@code generation} passou a ser {@code owner}. Fora de qualquer lock do dispatcher, uma
     * chamada por vez para cada rota e sempre na ordem das trocas; trocas intermediárias podem ser omitidas. As
     * admissões da série esperam o retorno: não pode bloquear nem escrever nela.
     *
     * @param fencingConfirmed {@code true} se a cerca de {@code owner} já está confirmada, pela conferência do
     *                         redirecionamento ou pelo eco de um lote: vale como {@link #onOwnerConfirmed}, e quem
     *                         lembra o dono confirmado muda os dois de uma vez, sem passar por um estado com o dono
     *                         novo ainda não confirmado. {@code false} se não conferiu ou ficou desconhecido: muda só
     *                         o dono, e o confirmado anterior segue lembrado
     * @param supersededOwner  {@code null} no primeiro aviso. Senão, o dono mudou de novo durante o aviso de
     *                         {@code supersededOwner}, e este o substitui. Não vale, numa comparação atômica com a
     *                         gravação, se o contexto está em outro dono (nem {@code supersededOwner} nem
     *                         {@code owner}) por um {@code OPEN} aceito ou uma confirmação da cerca: fica nele. Um dono
     *                         que veio só de uma dica cede ao do aviso
     */
    void onOwnerChanged(String seriesKey, String generation, String owner, boolean fencingConfirmed,
            String supersededOwner);
}
