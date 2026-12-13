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

    /** O dono da série na geração {@code generation} passou a ser {@code owner}. */
    void onOwnerChanged(String seriesKey, String generation, String owner);
}
