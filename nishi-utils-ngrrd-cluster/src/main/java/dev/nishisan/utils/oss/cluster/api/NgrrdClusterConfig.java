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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import dev.nishisan.utils.oss.cluster.config.NgrrdYamlSupport;
import dev.nishisan.utils.oss.cluster.metrics.NgrrdClusterMetricsListener;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/**
 * Configuração imutável de um {@link NgrrdClusterClient}: parâmetros de
 * membership do {@code NGridNode} subjacente (sem volume, papel
 * cliente/inelegível a líder) e das políticas de batching/retry do
 * {@code WriteDispatcher}. Construída via {@link #builder()}; a validação
 * acontece no construtor compacto, ou seja, em {@link Builder#build()}.
 *
 * @param clientId                  identificador do cliente no cluster NGrid
 * @param host                      endereço de bind do transporte
 * @param port                      porta de bind; {@code 0} = porta efêmera
 * @param seed                      endereço {@code host:port} de um nó semente para autodiscovery; {@code null} = nenhum
 * @param peers                     endereços {@code host:port} de peers explícitos; nunca {@code null} (vazio quando ausente)
 * @param dataDir                   diretório de dados do NGrid; {@code null} = criado como diretório
 *                                  temporário por {@code connect()}, e apagado no {@code close()} do cliente
 * @param batchMaxSamples           tamanho máximo de um lote de escrita por nó antes do flush automático
 * @param batchMaxDelay             tempo máximo de espera antes do flush automático de um nó com pendências
 * @param maxBufferedPerNode        limite do buffer de escrita de cada nó de destino, em amostras, bytes ou
 *                                  tempo (ver {@link BufferLimit}); padrão {@code Samples(100000)}. O acessor
 *                                  {@link #maxBufferedSamplesPerNode()}, da assinatura anterior, continua
 *                                  existindo e está obsoleto
 * @param bufferFullPolicy          política aplicada quando o buffer de um nó atinge a capacidade
 * @param requestTimeout            prazo de espera por resposta a um RPC síncrono do cluster
 * @param retryTimeout              prazo total de retentativa das operações síncronas (abertura, reabertura,
 *                                  {@code flush}/{@code checkpoint}/leitura de um handle, consultas ao líder)
 *                                  antes de desistir. <strong>Não</strong> limita as escritas já admitidas no
 *                                  buffer do {@code WriteDispatcher}: elas retentam ({@code MIGRATING},
 *                                  {@code NOT_OPEN}, {@code WRONG_OWNER}, falha de transporte) até uma resposta
 *                                  final do cluster ou o {@code close()} do cliente — com um storage node fora,
 *                                  ficam no buffer até ele voltar
 * @param retryBackoffMin           backoff mínimo entre retentativas
 * @param retryBackoffMax           teto do backoff exponencial entre retentativas
 * @param leaderWaitTimeout         prazo de espera por um líder eleito (conexão e resolução de placement)
 * @param closeTimeout              orçamento TOTAL (não por handle) para {@code close()} drenar os
 *                                  buffers de escrita antes de desistir; handles que não couberem no
 *                                  prazo fecham sem flush, e a amostra descartada é logada em ERROR
 * @param catalogLookupBatchSize    número máximo de chaves por chamada de {@code ngrrd.catalog.lookup}/
 *                                  {@code ngrrd.series.exists.batch} ao líder — lotes maiores são
 *                                  paginados em chamadas sequenciais (ver {@code NgrrdClusterClient#exists}/
 *                                  {@code #find})
 * @param metricsListener           integração opcional de métricas (ver {@link NgrrdClusterMetricsListener});
 *                                  {@code null} = nenhuma
 * @param writeFailureReporting     como falhas de escrita chegam ao chamador (ver {@link WriteFailureReporting});
 *                                  default {@link WriteFailureReporting#BARRIER}
 * @param reopenParallelism         threads do pool de reabertura de séries ({@code NOT_OPEN}) do cliente;
 *                                  padrão {@value #DEFAULT_REOPEN_PARALLELISM}. Reaberturas em massa (restart de
 *                                  um nó com muitas séries) escalam com este valor: a referência medida é de
 *                                  ~880 mil reaberturas em ~7 min com o padrão
 * @param spillMaxBytesPerNode      teto em disco do spill de cada nó com {@link BufferFullPolicy#SPILL}, em bytes;
 *                                  {@value #SPILL_MAX_BYTES_AUTO} = {@code auto}: derivado da taxa ofertada do nó, do
 *                                  prazo de manutenção e dos bytes por amostra medidos, entre 1 GiB e 25% do disco de
 *                                  {@code dataDir}. O teto vale sobre o uso físico mais a reserva da compactação
 * @param spillMaxBytesTotal        teto da soma dos spills, em bytes; {@value #SPILL_MAX_BYTES_AUTO} = {@code auto}:
 *                                  50% do disco de {@code dataDir}
 * @param maintenanceTimeout        prazo de {@code checkpoint}/{@code flush}/{@code open} com o dono da série em
 *                                  manutenção ({@code ngrrd-admin maintenance}): a operação espera até
 *                                  {@code início + max(retryTimeout, maintenanceTimeout)} e o estouro é
 *                                  {@code TIMEOUT}. Sem manutenção não tem efeito; leituras e o fechamento nunca são
 *                                  estendidos. Também é o prazo que o teto {@code auto} do spill deve cobrir. Padrão
 *                                  {@link #DEFAULT_MAINTENANCE_TIMEOUT}
 * @param requireFencing            cerca por escritor exigida também nos caminhos automáticos (8.16.0, D40): com
 *                                  {@code true}, uma reabertura automática ou um {@code WRITE_BATCH} cujo dono não
 *                                  confirma a cerca de uma série aberta com {@link WriterOptions} torna a série
 *                                  terminal com {@link ErrorCode#UNSUPPORTED_BY_NODE}; com {@code false} (padrão), a
 *                                  série segue não cercada, com {@code WARNING NGRRD_WRITER_UNFENCED} e a métrica
 *                                  {@code unfencedSeries}. O {@code open} com {@code WriterOptions} é estrito nos dois
 *                                  casos
 * @param routesMaxEntries          teto do cache de rotas do cliente, em entradas ({@code client.routes.maxEntries});
 *                                  padrão {@value #DEFAULT_ROUTES_MAX_ENTRIES}; mínimo 1
 * @param routesMaxActive           teto de rotas ativas quiescentes ({@code client.routes.maxActive}); sem valor
 *                                  explícito vale {@code min(1048576, routesMaxEntries / 2)} (ao menos 1); nunca maior
 *                                  que {@code routesMaxEntries}
 * @param routesActiveIdleTtl       ociosidade que despeja uma rota quiescente ({@code client.routes.activeIdleTtl});
 *                                  padrão {@link #DEFAULT_ROUTES_ACTIVE_IDLE_TTL}; deve ser &gt; 0
 * @param routesLookupLinger        espera para agrupar resoluções de rota num só {@code ngrrd.catalog.lookup}
 *                                  ({@code client.routes.lookupLinger}); padrão {@link #DEFAULT_ROUTES_LOOKUP_LINGER};
 *                                  {@link Duration#ZERO} desliga a espera; nunca negativo
 * @param routesMaxUnreportedFailures teto de rotas com falha ainda não coletada por uma marca
 *                                  ({@code client.routes.maxUnreportedFailures}); padrão
 *                                  {@value #DEFAULT_ROUTES_MAX_UNREPORTED_FAILURES}; mínimo 1
 * @param handlesMaxOpen            teto do cache de handles ({@code client.handles.maxOpen}); {@code 0} (padrão) =
 *                                  sem teto
 * @param handlesIdleTtl            ociosidade do cache de handles ({@code client.handles.idleTtl});
 *                                  {@link Duration#ZERO} (padrão) = desligado; nunca negativo
 * @param checkpointAllTimeout      prazo do checkpoint global por nó ({@code client.checkpointAllTimeout}); padrão
 *                                  {@link #DEFAULT_CHECKPOINT_ALL_TIMEOUT}; deve ser &gt; 0
 */
public record NgrrdClusterConfig(
        String clientId,
        String host,
        int port,
        String seed,
        List<String> peers,
        Path dataDir,
        int batchMaxSamples,
        Duration batchMaxDelay,
        BufferLimit maxBufferedPerNode,
        BufferFullPolicy bufferFullPolicy,
        Duration requestTimeout,
        Duration retryTimeout,
        Duration retryBackoffMin,
        Duration retryBackoffMax,
        Duration leaderWaitTimeout,
        Duration closeTimeout,
        int catalogLookupBatchSize,
        NgrrdClusterMetricsListener metricsListener,
        WriteFailureReporting writeFailureReporting,
        int reopenParallelism,
        long spillMaxBytesPerNode,
        long spillMaxBytesTotal,
        Duration maintenanceTimeout,
        boolean requireFencing,
        int routesMaxEntries,
        int routesMaxActive,
        Duration routesActiveIdleTtl,
        Duration routesLookupLinger,
        int routesMaxUnreportedFailures,
        int handlesMaxOpen,
        Duration handlesIdleTtl,
        Duration checkpointAllTimeout) {

    /** Padrão de {@code client.routes.maxEntries} (QL6, 8.17). */
    public static final int DEFAULT_ROUTES_MAX_ENTRIES = 2_097_152;

    /** Teto do padrão derivado de {@code client.routes.maxActive}: {@code min(este valor, maxEntries / 2)}. */
    public static final int DEFAULT_ROUTES_MAX_ACTIVE_CEILING = 1_048_576;

    /** Padrão de {@code client.routes.activeIdleTtl}. */
    public static final Duration DEFAULT_ROUTES_ACTIVE_IDLE_TTL = Duration.ofSeconds(30);

    /** Padrão de {@code client.routes.lookupLinger}. */
    public static final Duration DEFAULT_ROUTES_LOOKUP_LINGER = Duration.ofMillis(1);

    /** Padrão de {@code client.routes.maxUnreportedFailures}. */
    public static final int DEFAULT_ROUTES_MAX_UNREPORTED_FAILURES = 100_000;

    /** Padrão de {@code client.checkpointAllTimeout}. */
    public static final Duration DEFAULT_CHECKPOINT_ALL_TIMEOUT = Duration.ofMinutes(5);

    /** Menor {@code catalogLookupBatchSize} aceito. */
    public static final int MIN_CATALOG_LOOKUP_BATCH_SIZE = 1;

    /** Maior {@code catalogLookupBatchSize} aceito — mesmo teto de {@code CatalogLookupRequest#MAX_KEYS}. */
    public static final int MAX_CATALOG_LOOKUP_BATCH_SIZE = 10_000;

    /** Padrão de {@code reopenParallelism}, o tamanho fixo do pool de reabertura anterior à 8.16.0. */
    public static final int DEFAULT_REOPEN_PARALLELISM = 4;

    /** Valor de {@code spillMaxBytesPerNode}/{@code spillMaxBytesTotal} que pede o teto derivado ({@code auto}). */
    public static final long SPILL_MAX_BYTES_AUTO = 0L;

    /**
     * Padrão de {@code maintenanceTimeout}: 15 min. Referência medida em produção: uma parada graciosa de nó com
     * carga leve leva ~4 min.
     */
    public static final Duration DEFAULT_MAINTENANCE_TIMEOUT = Duration.ofMinutes(15);

    /** Capacidade padrão do buffer por nó, em amostras. */
    public static final long DEFAULT_MAX_BUFFERED_SAMPLES_PER_NODE = 100_000L;

    /**
     * Padrão de {@code client.routes.maxActive} para um {@code routesMaxEntries}: metade dele, até
     * {@value #DEFAULT_ROUTES_MAX_ACTIVE_CEILING} (e ao menos 1). Diminuir só o cache não quebra a subida.
     */
    public static int defaultRoutesMaxActive(int routesMaxEntries) {
        return Math.max(1, Math.min(DEFAULT_ROUTES_MAX_ACTIVE_CEILING, routesMaxEntries / 2));
    }

    /**
     * Compatibilidade com a assinatura da 8.16.0 (sem as chaves de rota efêmera da 8.17): as chaves
     * {@code client.routes.*}, {@code client.handles.*} e {@code client.checkpointAllTimeout} ficam nos padrões.
     */
    public NgrrdClusterConfig(String clientId, String host, int port, String seed, List<String> peers,
            Path dataDir, int batchMaxSamples, Duration batchMaxDelay, BufferLimit maxBufferedPerNode,
            BufferFullPolicy bufferFullPolicy, Duration requestTimeout, Duration retryTimeout,
            Duration retryBackoffMin, Duration retryBackoffMax, Duration leaderWaitTimeout, Duration closeTimeout,
            int catalogLookupBatchSize, NgrrdClusterMetricsListener metricsListener,
            WriteFailureReporting writeFailureReporting, int reopenParallelism, long spillMaxBytesPerNode,
            long spillMaxBytesTotal, Duration maintenanceTimeout, boolean requireFencing) {
        this(clientId, host, port, seed, peers, dataDir, batchMaxSamples, batchMaxDelay, maxBufferedPerNode,
                bufferFullPolicy, requestTimeout, retryTimeout, retryBackoffMin, retryBackoffMax, leaderWaitTimeout,
                closeTimeout, catalogLookupBatchSize, metricsListener, writeFailureReporting, reopenParallelism,
                spillMaxBytesPerNode, spillMaxBytesTotal, maintenanceTimeout, requireFencing,
                DEFAULT_ROUTES_MAX_ENTRIES, defaultRoutesMaxActive(DEFAULT_ROUTES_MAX_ENTRIES),
                DEFAULT_ROUTES_ACTIVE_IDLE_TTL, DEFAULT_ROUTES_LOOKUP_LINGER, DEFAULT_ROUTES_MAX_UNREPORTED_FAILURES,
                0, Duration.ZERO, DEFAULT_CHECKPOINT_ALL_TIMEOUT);
    }

    /**
     * Compatibilidade com a assinatura anterior à 8.16.0: o limite do buffer é só em amostras
     * ({@link BufferLimit.Samples}), {@code reopenParallelism} fica no padrão
     * ({@value #DEFAULT_REOPEN_PARALLELISM}), os tetos do spill ficam em {@code auto}, {@code maintenanceTimeout}
     * fica no padrão ({@link #DEFAULT_MAINTENANCE_TIMEOUT}) e {@code requireFencing} fica {@code false}.
     */
    public NgrrdClusterConfig(String clientId, String host, int port, String seed, List<String> peers,
            Path dataDir, int batchMaxSamples, Duration batchMaxDelay, long maxBufferedSamplesPerNode,
            BufferFullPolicy bufferFullPolicy, Duration requestTimeout, Duration retryTimeout,
            Duration retryBackoffMin, Duration retryBackoffMax, Duration leaderWaitTimeout, Duration closeTimeout,
            int catalogLookupBatchSize, NgrrdClusterMetricsListener metricsListener,
            WriteFailureReporting writeFailureReporting) {
        this(clientId, host, port, seed, peers, dataDir, batchMaxSamples, batchMaxDelay,
                legacySamples(maxBufferedSamplesPerNode), bufferFullPolicy, requestTimeout, retryTimeout,
                retryBackoffMin, retryBackoffMax, leaderWaitTimeout, closeTimeout, catalogLookupBatchSize,
                metricsListener, writeFailureReporting, DEFAULT_REOPEN_PARALLELISM, SPILL_MAX_BYTES_AUTO,
                SPILL_MAX_BYTES_AUTO, DEFAULT_MAINTENANCE_TIMEOUT, false);
    }


    private static BufferLimit legacySamples(long maxBufferedSamplesPerNode) {
        if (maxBufferedSamplesPerNode <= 0) {
            throw new IllegalArgumentException("maxBufferedSamplesPerNode deve ser > 0: " + maxBufferedSamplesPerNode);
        }
        return new BufferLimit.Samples(maxBufferedSamplesPerNode);
    }

    public NgrrdClusterConfig {
        Objects.requireNonNull(clientId, "clientId é obrigatório");
        if (clientId.isBlank()) {
            throw new IllegalArgumentException("clientId não pode ser vazio");
        }
        Objects.requireNonNull(host, "host é obrigatório");
        if (port < 0) {
            throw new IllegalArgumentException("port deve ser >= 0 (0 = efêmera): " + port);
        }
        peers = List.copyOf(Objects.requireNonNullElse(peers, List.of()));
        if ((seed == null || seed.isBlank()) && peers.isEmpty()) {
            throw new IllegalArgumentException("ao menos um de seed/peers é obrigatório");
        }
        if (batchMaxSamples <= 0) {
            throw new IllegalArgumentException("batchMaxSamples deve ser > 0: " + batchMaxSamples);
        }
        Objects.requireNonNull(batchMaxDelay, "batchMaxDelay é obrigatório");
        if (batchMaxDelay.isNegative() || batchMaxDelay.isZero()) {
            throw new IllegalArgumentException("batchMaxDelay deve ser > 0");
        }
        Objects.requireNonNull(maxBufferedPerNode, "maxBufferedPerNode é obrigatório");
        Objects.requireNonNull(bufferFullPolicy, "bufferFullPolicy é obrigatório");
        Objects.requireNonNull(requestTimeout, "requestTimeout é obrigatório");
        if (requestTimeout.isNegative() || requestTimeout.isZero()) {
            throw new IllegalArgumentException("requestTimeout deve ser > 0");
        }
        Objects.requireNonNull(retryTimeout, "retryTimeout é obrigatório");
        if (retryTimeout.isNegative() || retryTimeout.isZero()) {
            throw new IllegalArgumentException("retryTimeout deve ser > 0");
        }
        Objects.requireNonNull(retryBackoffMin, "retryBackoffMin é obrigatório");
        if (retryBackoffMin.isNegative() || retryBackoffMin.isZero()) {
            throw new IllegalArgumentException("retryBackoffMin deve ser > 0");
        }
        Objects.requireNonNull(retryBackoffMax, "retryBackoffMax é obrigatório");
        if (retryBackoffMax.compareTo(retryBackoffMin) < 0) {
            throw new IllegalArgumentException("retryBackoffMax deve ser >= retryBackoffMin");
        }
        Objects.requireNonNull(leaderWaitTimeout, "leaderWaitTimeout é obrigatório");
        if (leaderWaitTimeout.isNegative() || leaderWaitTimeout.isZero()) {
            throw new IllegalArgumentException("leaderWaitTimeout deve ser > 0");
        }
        Objects.requireNonNull(closeTimeout, "closeTimeout é obrigatório");
        if (closeTimeout.isNegative() || closeTimeout.isZero()) {
            throw new IllegalArgumentException("closeTimeout deve ser > 0");
        }
        if (catalogLookupBatchSize < MIN_CATALOG_LOOKUP_BATCH_SIZE
                || catalogLookupBatchSize > MAX_CATALOG_LOOKUP_BATCH_SIZE) {
            throw new IllegalArgumentException("catalogLookupBatchSize deve estar entre "
                    + MIN_CATALOG_LOOKUP_BATCH_SIZE + " e " + MAX_CATALOG_LOOKUP_BATCH_SIZE + ": "
                    + catalogLookupBatchSize);
        }
        Objects.requireNonNull(writeFailureReporting, "writeFailureReporting é obrigatório");
        if (reopenParallelism < 1) {
            throw new IllegalArgumentException("reopenParallelism deve ser >= 1: " + reopenParallelism);
        }
        if (spillMaxBytesPerNode < 0) {
            throw new IllegalArgumentException("spillMaxBytesPerNode deve ser >= 0 (0 = auto): " + spillMaxBytesPerNode);
        }
        if (spillMaxBytesTotal < 0) {
            throw new IllegalArgumentException("spillMaxBytesTotal deve ser >= 0 (0 = auto): " + spillMaxBytesTotal);
        }
        Objects.requireNonNull(maintenanceTimeout, "maintenanceTimeout é obrigatório");
        if (maintenanceTimeout.isNegative() || maintenanceTimeout.isZero()) {
            throw new IllegalArgumentException("maintenanceTimeout deve ser > 0");
        }
        if (bufferFullPolicy == BufferFullPolicy.SPILL && dataDir == null) {
            throw new IllegalArgumentException("bufferFullPolicy=SPILL exige dataDir explícito: o spill grava em "
                    + "<dataDir>/spill/ e não usa diretório temporário");
        }
        if (routesMaxEntries < 1) {
            throw new IllegalArgumentException("client.routes.maxEntries deve ser >= 1: " + routesMaxEntries);
        }
        if (routesMaxActive < 1) {
            throw new IllegalArgumentException("client.routes.maxActive deve ser >= 1: " + routesMaxActive);
        }
        if (routesMaxActive > routesMaxEntries) {
            throw new IllegalArgumentException("client.routes.maxActive (" + routesMaxActive
                    + ") não pode ser maior que client.routes.maxEntries (" + routesMaxEntries + ")");
        }
        Objects.requireNonNull(routesActiveIdleTtl, "client.routes.activeIdleTtl é obrigatório");
        if (routesActiveIdleTtl.isNegative() || routesActiveIdleTtl.isZero()) {
            throw new IllegalArgumentException("client.routes.activeIdleTtl deve ser > 0: " + routesActiveIdleTtl);
        }
        Objects.requireNonNull(routesLookupLinger, "client.routes.lookupLinger é obrigatório");
        if (routesLookupLinger.isNegative()) {
            throw new IllegalArgumentException("client.routes.lookupLinger deve ser >= 0: " + routesLookupLinger);
        }
        if (routesMaxUnreportedFailures < 1) {
            throw new IllegalArgumentException("client.routes.maxUnreportedFailures deve ser >= 1: "
                    + routesMaxUnreportedFailures);
        }
        if (handlesMaxOpen < 0) {
            throw new IllegalArgumentException("client.handles.maxOpen deve ser >= 0 (0 = sem teto): "
                    + handlesMaxOpen);
        }
        Objects.requireNonNull(handlesIdleTtl, "client.handles.idleTtl é obrigatório");
        if (handlesIdleTtl.isNegative()) {
            throw new IllegalArgumentException("client.handles.idleTtl deve ser >= 0 (0 = desligado): "
                    + handlesIdleTtl);
        }
        Objects.requireNonNull(checkpointAllTimeout, "client.checkpointAllTimeout é obrigatório");
        if (checkpointAllTimeout.isNegative() || checkpointAllTimeout.isZero()) {
            throw new IllegalArgumentException("client.checkpointAllTimeout deve ser > 0: " + checkpointAllTimeout);
        }
    }

    /**
     * Capacidade do buffer por nó em amostras, na semântica anterior à 8.16.0: {@code max} com
     * {@link BufferLimit.Samples}, {@code max / 64} com {@link BufferLimit.Bytes} (piso de 1) e o piso de
     * {@value BufferLimit#MIN_TIME_CAPACITY_SAMPLES} amostras com {@link BufferLimit.Duration}, cuja capacidade
     * real depende da taxa medida em execução.
     *
     * @deprecated use {@link #maxBufferedPerNode()}, que não perde a unidade do limite
     */
    @Deprecated(since = "8.16.0")
    public long maxBufferedSamplesPerNode() {
        return switch (maxBufferedPerNode) {
            case BufferLimit.Samples samples -> samples.max();
            case BufferLimit.Bytes bytes -> Math.max(1L, bytes.max() / BufferLimit.ESTIMATED_BYTES_PER_SAMPLE);
            case BufferLimit.Duration ignored -> BufferLimit.MIN_TIME_CAPACITY_SAMPLES;
        };
    }

    /** Política aplicada quando o buffer de escrita de um nó atinge a capacidade configurada. */
    public enum BufferFullPolicy {
        /** Bloqueia o chamador de {@code write} até que o flush libere espaço. */
        BLOCK,
        /** Lança {@link NgrrdClusterException} com {@link ErrorCode#BUFFER_FULL} imediatamente. */
        FAIL,
        /**
         * Transborda para disco, em {@code <dataDir>/spill/<nó>/}, numa thread própria por nó: com a memória do nó
         * cheia, toda admissão nova do nó vai para o fim do spill (mantendo a ordem por série), e os blocos voltam
         * para a memória quando ela cai abaixo de 50%. O spill é efêmero (apagado na subida e no {@code close()}) e
         * exige {@code dataDir} explícito. Atingido o teto em disco ({@code spillMaxBytesPerNode},
         * {@code spillMaxBytesTotal}), o nó se comporta como {@link #BLOCK} até o spill ter espaço de novo. Depois de
         * uma falha de I/O no spill, o nó fica em {@link #BLOCK} até o restart do cliente (métrica
         * {@code spillFailed}). Recomendada para paradas longas de um nó, como manutenção.
         */
        SPILL
    }

    /**
     * Como as falhas finais de escrita (status diferente de {@code OK} para uma amostra já admitida no buffer)
     * chegam ao chamador.
     */
    public enum WriteFailureReporting {
        /**
         * Comportamento histórico: a falha fica registrada na série, e toda barreira que a cubra
         * ({@code flushAll}, {@code flush}/{@code checkpoint} do handle) lança exceção, para sempre, até o
         * restart do cliente. {@link NgrrdClusterClient#mark()} é recusado.
         */
        BARRIER,
        /**
         * Falhas de escrita são reportadas <strong>somente</strong> pelas marcas
         * ({@link NgrrdClusterClient#mark()}, {@link WriteMarkResult}); cada falha é reportada uma única vez.
         * As barreiras apenas esperam a conclusão das escritas e não lançam exceção por falha de escrita.
         * Série removida ou em quarentena continua sinalizada nas operações por série
         * ({@code write}/{@code flush}/{@code checkpoint} do handle), com {@link ErrorCode#SERIES_DELETED}
         * ou {@link ErrorCode#QUARANTINED}.
         */
        MARKS
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Carrega a configuração de um cliente do cluster ngrrd a partir de um arquivo YAML, com
     * interpolação {@code ${VAR}}/{@code ${VAR:default}} via {@code envResolver} (tipicamente
     * {@code System::getenv}). Ver a seção 3 da spec do M4 para o esquema completo esperado.
     *
     * @throws java.io.UncheckedIOException se o arquivo não puder ser lido
     * @throws IllegalArgumentException      se o YAML for inválido ou algum campo obrigatório estiver ausente
     */
    public static NgrrdClusterConfig fromYaml(Path path, Function<String, String> envResolver) throws IOException {
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(envResolver, "envResolver");
        String raw = Files.readString(path, StandardCharsets.UTF_8);
        return fromYaml(raw, envResolver);
    }

    /** Como {@link #fromYaml(Path, Function)}, mas a partir do texto YAML já em memória. */
    public static NgrrdClusterConfig fromYaml(String yaml, Function<String, String> envResolver) {
        Objects.requireNonNull(yaml, "yaml");
        Objects.requireNonNull(envResolver, "envResolver");
        String interpolated = NgrrdYamlSupport.interpolate(yaml, envResolver);
        YamlModel model;
        try {
            model = NgrrdYamlSupport.mapper().readValue(interpolated, YamlModel.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(
                    "YAML de configuração do cliente ngrrd inválido: " + e.getOriginalMessage(), e);
        }
        return model.toConfig();
    }

    // ---------------------------------------------------------------- YAML DTOs (fromYaml)

    private static final java.util.regex.Pattern SAMPLES_PATTERN = java.util.regex.Pattern.compile("\\d+");
    /** Inteiro com sufixo que termina em {@code b}/{@code B} (ex.: {@code 5MiB}, {@code 5MB}): é tamanho, válido ou não. */
    private static final java.util.regex.Pattern SIZE_LIKE_PATTERN =
            java.util.regex.Pattern.compile("\\d+(\\.\\d+)?\\s*[kKmMgGtT]?i?[bB]");
    /**
     * Sufixo de tamanho sem {@code B} (ex.: {@code 256M}, {@code 1G}, {@code 1Mi}), ambíguo com tempo. Só o
     * {@code m} minúsculo isolado é duração (minuto, como em {@code 5m}); {@code K}, {@code M}, {@code G},
     * {@code T}, {@code k}, {@code g}, {@code t} e qualquer sufixo com {@code i} sem {@code B} são recusados.
     */
    private static final java.util.regex.Pattern AMBIGUOUS_SIZE_PATTERN =
            java.util.regex.Pattern.compile("(\\d+(?:\\.\\d+)?)\\s*(?:([KMGTkgt])|([kKmMgGtT])i)");

    @JsonIgnoreProperties(ignoreUnknown = true)
    private static final class YamlModel {
        public ClientSection client;

        NgrrdClusterConfig toConfig() {
            if (client == null) {
                throw new IllegalArgumentException("seção 'client' é obrigatória");
            }
            if (client.id == null || client.id.isBlank()) {
                throw new IllegalArgumentException("client.id é obrigatório");
            }
            if (client.host == null || client.host.isBlank()) {
                throw new IllegalArgumentException("client.host é obrigatório");
            }
            Builder builder = builder().clientId(client.id).host(client.host);
            if (client.port != null) {
                builder.port(client.port);
            }
            if (client.dataDir != null && !client.dataDir.isBlank()) {
                builder.dataDir(Path.of(client.dataDir));
            }
            if (client.seed != null && !client.seed.isBlank()) {
                builder.seed(client.seed);
            }
            if (client.peers != null) {
                builder.peers(client.peers);
            }
            if (client.batchMaxSamples != null) {
                builder.batchMaxSamples(client.batchMaxSamples);
            }
            applyDuration(client.batchMaxDelay, "client.batchMaxDelay", builder::batchMaxDelay);
            if (client.maxBufferedSamplesPerNode != null && client.maxBufferedPerNode != null
                    && !client.maxBufferedPerNode.isBlank()) {
                throw new IllegalArgumentException("client.maxBufferedPerNode e client.maxBufferedSamplesPerNode "
                        + "são mutuamente exclusivos; use só client.maxBufferedPerNode");
            }
            if (client.maxBufferedSamplesPerNode != null) {
                builder.maxBufferedSamplesPerNode(client.maxBufferedSamplesPerNode);
            }
            if (client.maxBufferedPerNode != null && !client.maxBufferedPerNode.isBlank()) {
                builder.maxBufferedPerNode(parseBufferLimit(client.maxBufferedPerNode, "client.maxBufferedPerNode"));
            }
            if (client.reopenParallelism != null) {
                builder.reopenParallelism(client.reopenParallelism);
            }
            if (client.bufferFullPolicy != null && !client.bufferFullPolicy.isBlank()) {
                builder.bufferFullPolicy(BufferFullPolicy.valueOf(
                        client.bufferFullPolicy.trim().toUpperCase(java.util.Locale.ROOT)));
            }
            applyDuration(client.requestTimeout, "client.requestTimeout", builder::requestTimeout);
            applyDuration(client.retryTimeout, "client.retryTimeout", builder::retryTimeout);
            applyDuration(client.closeTimeout, "client.closeTimeout", builder::closeTimeout);
            applyDuration(client.leaderWaitTimeout, "client.leaderWaitTimeout", builder::leaderWaitTimeout);
            applyDuration(client.maintenanceTimeout, "client.maintenanceTimeout", builder::maintenanceTimeout);
            if (client.requireFencing != null) {
                builder.requireFencing(client.requireFencing);
            }
            if (client.catalogLookupBatchSize != null) {
                builder.catalogLookupBatchSize(client.catalogLookupBatchSize);
            }
            if (client.spill != null) {
                applySpillBytes(client.spill.maxBytesPerNode, "client.spill.maxBytesPerNode",
                        builder::spillMaxBytesPerNode);
                applySpillBytes(client.spill.maxBytesTotal, "client.spill.maxBytesTotal",
                        builder::spillMaxBytesTotal);
            }
            applyDuration(client.checkpointAllTimeout, "client.checkpointAllTimeout", builder::checkpointAllTimeout);
            if (client.routes != null) {
                if (client.routes.maxEntries != null) {
                    builder.routesMaxEntries(client.routes.maxEntries);
                }
                if (client.routes.maxActive != null) {
                    builder.routesMaxActive(client.routes.maxActive);
                }
                applyDuration(client.routes.activeIdleTtl, "client.routes.activeIdleTtl",
                        builder::routesActiveIdleTtl);
                applyDuration(client.routes.lookupLinger, "client.routes.lookupLinger", builder::routesLookupLinger);
                if (client.routes.maxUnreportedFailures != null) {
                    builder.routesMaxUnreportedFailures(client.routes.maxUnreportedFailures);
                }
            }
            if (client.handles != null) {
                if (client.handles.maxOpen != null) {
                    builder.handlesMaxOpen(client.handles.maxOpen);
                }
                applyDuration(client.handles.idleTtl, "client.handles.idleTtl", builder::handlesIdleTtl);
            }
            if (client.writeFailureReporting != null && !client.writeFailureReporting.isBlank()) {
                builder.writeFailureReporting(WriteFailureReporting.valueOf(
                        client.writeFailureReporting.trim().toUpperCase(java.util.Locale.ROOT)));
            }
            return builder.build();
        }

        /**
         * Interpreta {@code client.maxBufferedPerNode}: inteiro puro = amostras; inteiro com unidade de
         * tamanho ({@code B}, {@code KiB}...) = bytes; qualquer outra coisa é uma duração ({@code 60s}).
         * Sufixos de tamanho sem {@code B} ({@code 256M}, {@code 1Mi}) são recusados por ambiguidade com tempo;
         * só {@code m} minúsculo isolado é minuto.
         */
        private static BufferLimit parseBufferLimit(String raw, String fieldName) {
            String trimmed = raw.trim();
            if (SAMPLES_PATTERN.matcher(trimmed).matches()) {
                try {
                    return new BufferLimit.Samples(Long.parseLong(trimmed));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException(fieldName + ": valor fora do intervalo: '" + raw + "'", e);
                }
            }
            java.util.regex.Matcher ambiguous = AMBIGUOUS_SIZE_PATTERN.matcher(trimmed);
            if (ambiguous.matches()) {
                String letter = (ambiguous.group(2) != null ? ambiguous.group(2) : ambiguous.group(3))
                        .toUpperCase(java.util.Locale.ROOT);
                throw new IllegalArgumentException(fieldName + ": unidade ambígua em '" + trimmed + "': use "
                        + ambiguous.group(1) + letter + "iB (tamanhos usam unidades binárias KiB/MiB/GiB/TiB; "
                        + "m minúsculo = minuto só em durações)");
            }
            if (SIZE_LIKE_PATTERN.matcher(trimmed).matches()) {
                return new BufferLimit.Bytes(NgrrdYamlSupport.bytes(trimmed, fieldName));
            }
            return new BufferLimit.Duration(NgrrdYamlSupport.duration(trimmed, fieldName));
        }

        /** {@code auto} (qualquer caixa) ou um tamanho binário ({@code 4GiB}); ausente mantém o padrão. */
        private static void applySpillBytes(String raw, String fieldName, java.util.function.LongConsumer setter) {
            if (raw == null || raw.isBlank()) {
                return;
            }
            String trimmed = raw.trim();
            if (trimmed.equalsIgnoreCase("auto")) {
                setter.accept(SPILL_MAX_BYTES_AUTO);
                return;
            }
            long bytes = NgrrdYamlSupport.bytes(trimmed, fieldName);
            if (bytes <= 0) {
                throw new IllegalArgumentException(fieldName + " deve ser 'auto' ou um tamanho > 0: '" + raw + "'");
            }
            setter.accept(bytes);
        }

        private static void applyDuration(String raw, String fieldName, java.util.function.Consumer<Duration> setter) {
            Duration parsed = NgrrdYamlSupport.duration(raw, fieldName);
            if (parsed != null) {
                setter.accept(parsed);
            }
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private static final class ClientSection {
        public String id;
        public String host;
        public Integer port;
        public String dataDir;
        public String seed;
        public List<String> peers;
        public Integer batchMaxSamples;
        public String batchMaxDelay;
        public Long maxBufferedSamplesPerNode;
        public String maxBufferedPerNode;
        public Integer reopenParallelism;
        public String bufferFullPolicy;
        public String requestTimeout;
        public String retryTimeout;
        public String closeTimeout;
        public String leaderWaitTimeout;
        public String maintenanceTimeout;
        public Boolean requireFencing;
        public Integer catalogLookupBatchSize;
        public String writeFailureReporting;
        public SpillSection spill;
        public String checkpointAllTimeout;
        public RoutesSection routes;
        public HandlesSection handles;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private static final class RoutesSection {
        public Integer maxEntries;
        public Integer maxActive;
        public String activeIdleTtl;
        public String lookupLinger;
        public Integer maxUnreportedFailures;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private static final class HandlesSection {
        public Integer maxOpen;
        public String idleTtl;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private static final class SpillSection {
        public String maxBytesPerNode;
        public String maxBytesTotal;
    }

    private static String defaultClientId() {
        return "ngrrd-client-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /** Builder fluente de {@link NgrrdClusterConfig}. */
    public static final class Builder {

        private String clientId = defaultClientId();
        private String host = "127.0.0.1";
        private int port = 0;
        private String seed;
        private List<String> peers = List.of();
        private Path dataDir;
        private int batchMaxSamples = 500;
        private Duration batchMaxDelay = Duration.ofMillis(200);
        private BufferLimit maxBufferedPerNode = new BufferLimit.Samples(DEFAULT_MAX_BUFFERED_SAMPLES_PER_NODE);
        private BufferFullPolicy bufferFullPolicy = BufferFullPolicy.BLOCK;
        private Duration requestTimeout = Duration.ofSeconds(20);
        private Duration retryTimeout = Duration.ofMinutes(5);
        private Duration retryBackoffMin = Duration.ofMillis(100);
        private Duration retryBackoffMax = Duration.ofSeconds(2);
        private Duration leaderWaitTimeout = Duration.ofSeconds(30);
        private Duration closeTimeout = Duration.ofSeconds(30);
        private int catalogLookupBatchSize = 2_000;
        private NgrrdClusterMetricsListener metricsListener;
        private WriteFailureReporting writeFailureReporting = WriteFailureReporting.BARRIER;
        private int reopenParallelism = DEFAULT_REOPEN_PARALLELISM;
        private long spillMaxBytesPerNode = SPILL_MAX_BYTES_AUTO;
        private long spillMaxBytesTotal = SPILL_MAX_BYTES_AUTO;
        private Duration maintenanceTimeout = DEFAULT_MAINTENANCE_TIMEOUT;
        private boolean requireFencing;
        private int routesMaxEntries = DEFAULT_ROUTES_MAX_ENTRIES;
        /** {@code null} = não configurado: deriva de {@link #routesMaxEntries} no {@link #build()}. */
        private Integer routesMaxActive;
        private Duration routesActiveIdleTtl = DEFAULT_ROUTES_ACTIVE_IDLE_TTL;
        private Duration routesLookupLinger = DEFAULT_ROUTES_LOOKUP_LINGER;
        private int routesMaxUnreportedFailures = DEFAULT_ROUTES_MAX_UNREPORTED_FAILURES;
        private int handlesMaxOpen;
        private Duration handlesIdleTtl = Duration.ZERO;
        private Duration checkpointAllTimeout = DEFAULT_CHECKPOINT_ALL_TIMEOUT;

        private Builder() {
        }

        public Builder clientId(String clientId) {
            this.clientId = clientId;
            return this;
        }

        public Builder host(String host) {
            this.host = host;
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder seed(String seed) {
            this.seed = seed;
            return this;
        }

        public Builder peers(List<String> peers) {
            this.peers = peers;
            return this;
        }

        public Builder peers(String... peers) {
            this.peers = List.of(peers);
            return this;
        }

        public Builder dataDir(Path dataDir) {
            this.dataDir = dataDir;
            return this;
        }

        public Builder batchMaxSamples(int batchMaxSamples) {
            this.batchMaxSamples = batchMaxSamples;
            return this;
        }

        public Builder batchMaxDelay(Duration batchMaxDelay) {
            this.batchMaxDelay = batchMaxDelay;
            return this;
        }

        /**
         * Capacidade do buffer por nó em amostras; equivale a {@code maxBufferedPerNode(new Samples(n))}.
         *
         * @throws IllegalArgumentException se {@code maxBufferedSamplesPerNode <= 0}
         * @deprecated use {@link #maxBufferedPerNode(BufferLimit)}
         */
        @Deprecated(since = "8.16.0")
        public Builder maxBufferedSamplesPerNode(long maxBufferedSamplesPerNode) {
            this.maxBufferedPerNode = legacySamples(maxBufferedSamplesPerNode);
            return this;
        }

        /** Limite do buffer por nó em amostras, bytes ou tempo; padrão {@code Samples(100000)}. */
        public Builder maxBufferedPerNode(BufferLimit maxBufferedPerNode) {
            this.maxBufferedPerNode = maxBufferedPerNode;
            return this;
        }

        /** Tamanho do pool de reabertura de séries; padrão {@value #DEFAULT_REOPEN_PARALLELISM}, mínimo 1. */
        public Builder reopenParallelism(int reopenParallelism) {
            this.reopenParallelism = reopenParallelism;
            return this;
        }

        public Builder bufferFullPolicy(BufferFullPolicy bufferFullPolicy) {
            this.bufferFullPolicy = bufferFullPolicy;
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
            return this;
        }

        public Builder retryTimeout(Duration retryTimeout) {
            this.retryTimeout = retryTimeout;
            return this;
        }

        public Builder retryBackoffMin(Duration retryBackoffMin) {
            this.retryBackoffMin = retryBackoffMin;
            return this;
        }

        public Builder retryBackoffMax(Duration retryBackoffMax) {
            this.retryBackoffMax = retryBackoffMax;
            return this;
        }

        public Builder leaderWaitTimeout(Duration leaderWaitTimeout) {
            this.leaderWaitTimeout = leaderWaitTimeout;
            return this;
        }

        /** Orçamento TOTAL de {@code close()} (compartilhado entre todos os handles), não por handle. */
        public Builder closeTimeout(Duration closeTimeout) {
            this.closeTimeout = closeTimeout;
            return this;
        }

        /**
         * Tamanho de página de {@code ngrrd.catalog.lookup}/{@code ngrrd.series.exists.batch}; default
         * 2000, válido entre {@link #MIN_CATALOG_LOOKUP_BATCH_SIZE} e {@link #MAX_CATALOG_LOOKUP_BATCH_SIZE}.
         */
        public Builder catalogLookupBatchSize(int catalogLookupBatchSize) {
            this.catalogLookupBatchSize = catalogLookupBatchSize;
            return this;
        }

        /** Integração opcional de métricas; {@code null} (default) = nenhuma. */
        public Builder metricsListener(NgrrdClusterMetricsListener metricsListener) {
            this.metricsListener = metricsListener;
            return this;
        }

        /** Como falhas de escrita chegam ao chamador; default {@link WriteFailureReporting#BARRIER}. */
        public Builder writeFailureReporting(WriteFailureReporting writeFailureReporting) {
            this.writeFailureReporting = writeFailureReporting;
            return this;
        }

        /** Teto em disco do spill de cada nó, em bytes; {@value #SPILL_MAX_BYTES_AUTO} (padrão) = {@code auto}. */
        public Builder spillMaxBytesPerNode(long spillMaxBytesPerNode) {
            this.spillMaxBytesPerNode = spillMaxBytesPerNode;
            return this;
        }

        /** Teto da soma dos spills, em bytes; {@value #SPILL_MAX_BYTES_AUTO} (padrão) = {@code auto}. */
        public Builder spillMaxBytesTotal(long spillMaxBytesTotal) {
            this.spillMaxBytesTotal = spillMaxBytesTotal;
            return this;
        }

        /**
         * Prazo de {@code checkpoint}/{@code flush}/{@code open} com o dono da série em manutenção; padrão
         * {@link #DEFAULT_MAINTENANCE_TIMEOUT}.
         */
        public Builder maintenanceTimeout(Duration maintenanceTimeout) {
            this.maintenanceTimeout = maintenanceTimeout;
            return this;
        }

        /**
         * Exige a confirmação da cerca por escritor também na reabertura automática e no envio (D40); padrão
         * {@code false}. Ver o componente {@code requireFencing}.
         */
        public Builder requireFencing(boolean requireFencing) {
            this.requireFencing = requireFencing;
            return this;
        }

        /** Teto do cache de rotas, em entradas; padrão {@value #DEFAULT_ROUTES_MAX_ENTRIES}, mínimo 1. */
        public Builder routesMaxEntries(int routesMaxEntries) {
            this.routesMaxEntries = routesMaxEntries;
            return this;
        }

        /**
         * Teto de rotas ativas quiescentes; sem chamada, vale {@code min(1048576, routesMaxEntries / 2)}. Com valor
         * explícito, {@code build()} recusa um teto maior que {@code routesMaxEntries}.
         */
        public Builder routesMaxActive(int routesMaxActive) {
            this.routesMaxActive = routesMaxActive;
            return this;
        }

        /** Ociosidade que despeja uma rota quiescente; padrão 30 s, deve ser &gt; 0. */
        public Builder routesActiveIdleTtl(Duration routesActiveIdleTtl) {
            this.routesActiveIdleTtl = routesActiveIdleTtl;
            return this;
        }

        /** Espera para agrupar resoluções de rota; padrão 1 ms, {@link Duration#ZERO} desliga a espera. */
        public Builder routesLookupLinger(Duration routesLookupLinger) {
            this.routesLookupLinger = routesLookupLinger;
            return this;
        }

        /** Teto de rotas com falha não coletada; padrão {@value #DEFAULT_ROUTES_MAX_UNREPORTED_FAILURES}, mínimo 1. */
        public Builder routesMaxUnreportedFailures(int routesMaxUnreportedFailures) {
            this.routesMaxUnreportedFailures = routesMaxUnreportedFailures;
            return this;
        }

        /** Teto do cache de handles; {@code 0} (padrão) = sem teto. */
        public Builder handlesMaxOpen(int handlesMaxOpen) {
            this.handlesMaxOpen = handlesMaxOpen;
            return this;
        }

        /** Ociosidade do cache de handles; {@link Duration#ZERO} (padrão) = desligado. */
        public Builder handlesIdleTtl(Duration handlesIdleTtl) {
            this.handlesIdleTtl = handlesIdleTtl;
            return this;
        }

        /** Prazo do checkpoint global por nó; padrão 5 min, deve ser &gt; 0. */
        public Builder checkpointAllTimeout(Duration checkpointAllTimeout) {
            this.checkpointAllTimeout = checkpointAllTimeout;
            return this;
        }

        public NgrrdClusterConfig build() {
            return new NgrrdClusterConfig(clientId, host, port, seed, peers, dataDir, batchMaxSamples,
                    batchMaxDelay, maxBufferedPerNode, bufferFullPolicy, requestTimeout, retryTimeout,
                    retryBackoffMin, retryBackoffMax, leaderWaitTimeout, closeTimeout, catalogLookupBatchSize,
                    metricsListener, writeFailureReporting, reopenParallelism, spillMaxBytesPerNode,
                    spillMaxBytesTotal, maintenanceTimeout, requireFencing, routesMaxEntries,
                    routesMaxActive != null ? routesMaxActive : defaultRoutesMaxActive(routesMaxEntries),
                    routesActiveIdleTtl, routesLookupLinger, routesMaxUnreportedFailures, handlesMaxOpen,
                    handlesIdleTtl, checkpointAllTimeout);
        }
    }
}
