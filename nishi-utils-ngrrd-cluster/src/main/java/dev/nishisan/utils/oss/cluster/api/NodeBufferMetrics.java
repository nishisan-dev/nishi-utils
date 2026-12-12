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

package dev.nishisan.utils.oss.cluster.api;

/**
 * Métricas do buffer de escrita de um nó de destino do cliente, expostas em
 * {@link ClientMetricsSnapshot#bufferByNode()}.
 *
 * @param bufferSamples                amostras atualmente no buffer em memória do nó
 * @param bufferEstimatedBytes         estimativa de bytes do buffer ({@code bufferSamples} ×
 *                                     {@link BufferLimit#ESTIMATED_BYTES_PER_SAMPLE})
 * @param bufferCapacitySamples        capacidade efetiva do buffer, em amostras (com limite por tempo, o último
 *                                     valor calculado, congelado durante backoff)
 * @param bufferOfferedRate            média móvel (10 s), em amostras por segundo, das tentativas de admissão do nó
 * @param spillSamples                 amostras no spill do nó (política {@code SPILL}), em disco e nos blocos ainda em
 *                                     memória
 * @param spillBytes                   bytes vivos do spill em disco (gravados menos consumidos; o uso físico, que inclui
 *                                     o desperdício antes da compactação, pode ser maior)
 * @param spillActive                  {@code true} com o nó em {@code SPILLING}
 * @param spillFullEpisodes            episódios em que o spill ficou cheio e o nó voltou a se comportar como {@code BLOCK}
 * @param spillPausedSeries            séries pausadas por terem amostras no spill de outro nó
 * @param spillBytesPerSample          média móvel dos bytes por amostra do codec do spill: medida nos blocos gravados
 *                                     e, sem spill, num lote de saída codificado a cada minuto só para medir
 * @param spillEffectiveMaxBytes       teto efetivo do spill do nó, em bytes
 * @param spillProjectedCoverageSeconds segundos de taxa ofertada que o espaço restante do spill ainda cobre pela regra
 *                                     de admissão do teto (cada amostra ocupa o disco e reserva a cópia da
 *                                     compactação, com o registro do NQueue de cada bloco)
 * @param bufferBlockedNanos           tempo acumulado, em nanossegundos, que chamadores de {@code write} esperaram
 *                                     espaço neste buffer
 * @param bufferRateFrozenWindows      janelas de medição da taxa ofertada descartadas, desde a conexão, por o nó
 *                                     estar em backoff de transporte; cresce enquanto a taxa e a capacidade por
 *                                     tempo estão congeladas, e para de crescer quando o nó volta
 * @param spillRotations               rotações do spill (regravação do spill parado para entregar séries
 *                                     redirecionadas a outro dono)
 * @param spillFailed                  {@code true} depois de uma falha de I/O (ou defeito) no spill do nó: o disco
 *                                     deixa de ser usado e o nó fica em {@code BLOCK} até o restart do cliente
 * @param spillRotationDeferred        episódios em que a rotação do spill do nó era desejada e não começou por falta
 *                                     de reserva em disco (as séries redirecionadas seguem pausadas até o
 *                                     reabastecimento normal)
 * @param spillPausedPrefixes          séries com o prefixo pausado neste nó como destino, à espera do spill de outro
 *                                     nó ({@code spillPausedSeries} conta, no nó do spill, as séries dele que têm
 *                                     outro dono)
 */
public record NodeBufferMetrics(
        long bufferSamples,
        long bufferEstimatedBytes,
        long bufferCapacitySamples,
        double bufferOfferedRate,
        long spillSamples,
        long spillBytes,
        boolean spillActive,
        long spillFullEpisodes,
        long spillPausedSeries,
        double spillBytesPerSample,
        long spillEffectiveMaxBytes,
        double spillProjectedCoverageSeconds,
        long bufferBlockedNanos,
        long bufferRateFrozenWindows,
        long spillRotations,
        boolean spillFailed,
        long spillRotationDeferred,
        long spillPausedPrefixes) {
}
