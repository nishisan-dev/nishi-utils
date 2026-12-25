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
 * Métricas das rotas de escrita, do cache de rotas e do cache de handles do cliente, expostas em
 * {@link ClientMetricsSnapshot#routeMetrics()}. Os contadores acumulam desde a conexão; os gauges valem no instante do
 * snapshot.
 *
 * <p>Os contadores da escrita direta (sem handle) ficam em zero enquanto o cliente não a oferece: {@code cacheHits},
 * {@code cacheMisses}, {@code lookupBatches}, {@code lookupKeys}, {@code created}, {@code unreportedFailures} e
 * {@code directWriteSamples}. Zero neles não descreve a escrita feita por handles.</p>
 *
 * @param active              rotas de escrita ativas agora (gauge {@code routes.active}); o mesmo valor de
 *                            {@link ClientMetricsSnapshot#routes()}
 * @param cached              entradas no cache de rotas agora, inclusive as marcas de geração apagada (gauge
 *                            {@code routes.cached})
 * @param cacheHits           resoluções de rota da escrita direta atendidas pelo cache ({@code routes.cacheHits})
 * @param cacheMisses         resoluções de rota da escrita direta que o cache não atendeu ({@code routes.cacheMisses})
 * @param evicted             entradas despejadas do cache de rotas pelo teto {@code client.routes.maxEntries}
 *                            ({@code routes.evicted})
 * @param activeEvicted       rotas ativas despejadas por ociosidade ({@code client.routes.activeIdleTtl}) ou pelo teto
 *                            {@code client.routes.maxActive} ({@code routes.activeEvicted}); fazem parte de
 *                            {@link ClientMetricsSnapshot#routesRemoved()}
 * @param lookupBatches       consultas em lote ao líder para resolver rotas da escrita direta
 *                            ({@code routes.lookupBatches})
 * @param lookupKeys          séries consultadas nesses lotes ({@code routes.lookupKeys})
 * @param created             séries criadas pela resolução da escrita direta ({@code routes.created})
 * @param unreportedFailures  séries com falha da escrita direta ainda não coletada por uma marca (gauge
 *                            {@code routes.unreportedFailures}), limitadas por
 *                            {@code client.routes.maxUnreportedFailures}
 * @param handlesWeak         handles que o cache alcança só por referência fraca agora (gauge {@code handles.weak});
 *                            {@code 0} sem {@code client.handles.maxOpen} nem {@code client.handles.idleTtl}.
 *                            {@link ClientMetricsSnapshot#openHandles()} conta estes também: os que o cache segura são
 *                            a diferença
 * @param handlesCollected    handles que a aplicação largou sem fechar e o coletor de lixo recolheu
 *                            ({@code handles.collected}); a série não recebe {@code CLOSE} e fecha pela ociosidade do nó
 * @param definitionsResent   {@code OPEN} só com o hash da definição que o nó não conhecia, reenviados com o YAML
 *                            ({@code definitions.resent})
 * @param directWriteSamples  amostras admitidas pela escrita direta ({@code directWrite.samples})
 * @param batchEpochFallbacks lotes com a época do escritor na forma compacta reenviados na forma por amostra, por falta
 *                            de confirmação do nó ({@code writerEpoch.batchEpochFallbacks})
 * @since 8.17.0
 */
public record RouteMetrics(
        int active,
        int cached,
        long cacheHits,
        long cacheMisses,
        long evicted,
        long activeEvicted,
        long lookupBatches,
        long lookupKeys,
        long created,
        int unreportedFailures,
        int handlesWeak,
        long handlesCollected,
        long definitionsResent,
        long directWriteSamples,
        long batchEpochFallbacks) {

    /** Tudo em zero: as assinaturas de {@link ClientMetricsSnapshot} anteriores à 8.17.0. */
    static final RouteMetrics NONE = new RouteMetrics(0, 0, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0, 0, 0L, 0L, 0L, 0L);
}
