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

import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;

import java.util.Map;
import java.util.Objects;

/**
 * Snapshot das métricas mínimas do {@link NgrrdClusterClient} num instante:
 * contadores acumulados do {@code WriteDispatcher} e o tamanho atual dos
 * buffers de escrita por nó.
 *
 * @param samplesEnqueued total de amostras enfileiradas desde a conexão
 * @param samplesSent     total de amostras confirmadas ({@code OK}) por um dono
 * @param samplesFailed   total de amostras descartadas ({@code ERROR} do dono, ou
 *                        pendências que não couberam no prazo de {@code close()})
 * @param batchesSent     total de lotes {@code WRITE_BATCH} efetivamente enviados
 * @param retriesByStatus retentativas observadas, agrupadas pelo {@link SeriesStatus} que as motivou
 * @param bufferedSamples amostras atualmente no buffer de cada nó de destino, por {@code nodeId}
 * @param openHandles     quantidade de {@code NgrrdHandle} abertos neste cliente
 * @param rpcLatency      <strong>obsoleto desde a 8.15.0</strong>, use {@code rpcLatencyByCommand}: latência
 *                        de toda chamada RPC síncrona feita por este cliente, agregada num único histograma
 *                        (não quebrada por comando); continua preenchido na 8.15.x e sai na 9.0
 * @param placeCount      total de chamadas {@code ngrrd.place} feitas por este cliente
 * @param ownerLookups    consultas ao líder feitas pelo buffer de escrita para desempatar dicas de dono
 *                        ({@code WRONG_OWNER}) contraditórias
 * @param redirectCycles  dicas de {@code WRONG_OWNER} classificadas como contraditórias (ciclo entre nós,
 *                        nó apontando a si mesmo, divergência do dono confirmado ou excesso de saltos)
 * @param rpcLatencyByCommand latência das chamadas RPC por comando (ex.: {@code ngrrd.place},
 *                        {@code ngrrd.writeBatch}), cada uma com {@code recentMaxMicros}; comandos além do
 *                        teto de 64 entradas são agregados em {@code "other"}
 * @param routes          rotas de escrita no buffer agora (gauge): uma por série com handle gravável aberto ou
 *                        com escrita ainda sem desfecho
 * @param routesRemoved   rotas de escrita removidas desde a conexão, por ficarem sem handle e ociosas
 * @param internedDefinitions definições (YAML) internadas pelo cliente agora (gauge)
 * @param bufferByNode    métricas do buffer de escrita por nó de destino, por {@code nodeId} (ver
 *                        {@link NodeBufferMetrics}); vazio na assinatura anterior à 8.16.0
 * @param maintenanceHeldNodes nós de destino com a escrita retida por manutenção agora (gauge
 *                        {@code maintenance.heldNodes}): da primeira falha de transporte com o nó em manutenção até o
 *                        primeiro envio com sucesso; {@code 0} na assinatura anterior à 8.16.0
 * @param maintenanceExtendedOperations operações ({@code checkpoint}, {@code flush}, {@code open}) cujo prazo foi
 *                        estendido até {@code maintenanceTimeout} por o dono estar em manutenção, desde a conexão
 *                        ({@code maintenance.extendedOperations}); {@code 0} na assinatura anterior à 8.16.0
 * @param fenced          amostras que terminaram com {@code FENCED} (cerca por escritor), recusadas pelo dono ou
 *                        falhadas no cliente sem envio, desde a conexão ({@code fenced}); {@code 0} na assinatura
 *                        anterior à 8.16.0
 * @param fencingDrainedOnReopen amostras do epoch anterior enviadas pela drenagem de um {@code open} que subiu o
 *                        epoch de um handle aberto, desde a conexão ({@code fencing.drainedOnReopen})
 * @param unfencedSeries  séries com {@link WriterOptions} cujo dono não confirmou a cerca na última reabertura ou no
 *                        último lote (gauge {@code writerEpoch.unfencedSeries}, ver
 *                        {@link NgrrdClusterConfig#requireFencing()})
 * @param routeMetrics    métricas das rotas de escrita, do cache de rotas e do cache de handles (ver
 *                        {@link RouteMetrics}); tudo em zero na assinatura anterior à 8.17.0
 */
public record ClientMetricsSnapshot(
        long samplesEnqueued,
        long samplesSent,
        long samplesFailed,
        long batchesSent,
        Map<SeriesStatus, Long> retriesByStatus,
        Map<String, Long> bufferedSamples,
        int openHandles,
        @Deprecated(since = "8.15.0") LatencySnapshot rpcLatency,
        long placeCount,
        long ownerLookups,
        long redirectCycles,
        Map<String, LatencySnapshot> rpcLatencyByCommand,
        int routes,
        long routesRemoved,
        int internedDefinitions,
        Map<String, NodeBufferMetrics> bufferByNode,
        int maintenanceHeldNodes,
        long maintenanceExtendedOperations,
        long fenced,
        long fencingDrainedOnReopen,
        int unfencedSeries,
        RouteMetrics routeMetrics) {

    public ClientMetricsSnapshot {
        retriesByStatus = Map.copyOf(Objects.requireNonNullElse(retriesByStatus, Map.of()));
        bufferedSamples = Map.copyOf(Objects.requireNonNullElse(bufferedSamples, Map.of()));
        rpcLatency = Objects.requireNonNullElse(rpcLatency, LatencySnapshot.EMPTY);
        rpcLatencyByCommand = Map.copyOf(Objects.requireNonNullElse(rpcLatencyByCommand, Map.of()));
        bufferByNode = Map.copyOf(Objects.requireNonNullElse(bufferByNode, Map.of()));
        routeMetrics = Objects.requireNonNullElse(routeMetrics, RouteMetrics.NONE);
    }

    /** Compatibilidade com a assinatura da 8.16.0: sem as métricas de rotas e do cache de handles. */
    public ClientMetricsSnapshot(long samplesEnqueued, long samplesSent, long samplesFailed, long batchesSent,
            Map<SeriesStatus, Long> retriesByStatus, Map<String, Long> bufferedSamples, int openHandles,
            LatencySnapshot rpcLatency, long placeCount, long ownerLookups, long redirectCycles,
            Map<String, LatencySnapshot> rpcLatencyByCommand, int routes, long routesRemoved,
            int internedDefinitions, Map<String, NodeBufferMetrics> bufferByNode, int maintenanceHeldNodes,
            long maintenanceExtendedOperations, long fenced, long fencingDrainedOnReopen, int unfencedSeries) {
        this(samplesEnqueued, samplesSent, samplesFailed, batchesSent, retriesByStatus, bufferedSamples, openHandles,
                rpcLatency, placeCount, ownerLookups, redirectCycles, rpcLatencyByCommand, routes, routesRemoved,
                internedDefinitions, bufferByNode, maintenanceHeldNodes, maintenanceExtendedOperations, fenced,
                fencingDrainedOnReopen, unfencedSeries, RouteMetrics.NONE);
    }

    /** Compatibilidade com a assinatura da 8.15.0: sem as métricas do buffer por nó nem as de manutenção. */
    public ClientMetricsSnapshot(long samplesEnqueued, long samplesSent, long samplesFailed, long batchesSent,
            Map<SeriesStatus, Long> retriesByStatus, Map<String, Long> bufferedSamples, int openHandles,
            LatencySnapshot rpcLatency, long placeCount, long ownerLookups, long redirectCycles,
            Map<String, LatencySnapshot> rpcLatencyByCommand, int routes, long routesRemoved,
            int internedDefinitions) {
        this(samplesEnqueued, samplesSent, samplesFailed, batchesSent, retriesByStatus, bufferedSamples, openHandles,
                rpcLatency, placeCount, ownerLookups, redirectCycles, rpcLatencyByCommand, routes, routesRemoved,
                internedDefinitions, Map.of(), 0, 0L, 0L, 0L, 0);
    }

    /** Compatibilidade com a assinatura anterior à 8.15.0: sem latência por comando. */
    public ClientMetricsSnapshot(long samplesEnqueued, long samplesSent, long samplesFailed, long batchesSent,
            Map<SeriesStatus, Long> retriesByStatus, Map<String, Long> bufferedSamples, int openHandles,
            LatencySnapshot rpcLatency, long placeCount, long ownerLookups, long redirectCycles) {
        this(samplesEnqueued, samplesSent, samplesFailed, batchesSent, retriesByStatus, bufferedSamples, openHandles,
                rpcLatency, placeCount, ownerLookups, redirectCycles, Map.of(), 0, 0L, 0, Map.of(), 0, 0L, 0L, 0L, 0);
    }

    /** Compatibilidade com a assinatura anterior à 8.7.0: {@code ownerLookups} e {@code redirectCycles} zerados. */
    public ClientMetricsSnapshot(long samplesEnqueued, long samplesSent, long samplesFailed, long batchesSent,
            Map<SeriesStatus, Long> retriesByStatus, Map<String, Long> bufferedSamples, int openHandles,
            LatencySnapshot rpcLatency, long placeCount) {
        this(samplesEnqueued, samplesSent, samplesFailed, batchesSent, retriesByStatus, bufferedSamples, openHandles,
                rpcLatency, placeCount, 0L, 0L, Map.of(), 0, 0L, 0, Map.of(), 0, 0L, 0L, 0L, 0);
    }
}
