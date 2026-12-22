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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.cluster.coordination.LeadershipListener;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.metrics.BlobVolumeSummary;
import dev.nishisan.utils.oss.cluster.metrics.NgrrdClusterMetricsListener;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationExecutor;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.metrics.BlobVolumeMetrics;
import dev.nishisan.utils.oss.metrics.BlobVolumeStats;

import java.time.Clock;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Publica periodicamente o {@link StorageNodeStatus} deste nó no catálogo, a
 * partir de {@link BlobVolume#stats()}, e agenda {@link SeriesHandleRegistry#closeIdle()}
 * no mesmo tick. Preserva {@link NodeState#DRAINING}/{@link NodeState#DRAINED}
 * já registrados (não reescreve para {@link NodeState#ACTIVE} um nó em
 * drenagem — decisão do {@code AdminService}, fora deste marco).
 *
 * <p>Implementa {@link LeadershipListener} para reportar imediatamente assim que
 * este nó percebe uma troca de líder — o líder novo só teria a visão deste nó
 * pelo próximo tick regular (até {@code interval} de distância) sem isso, o
 * que é exatamente a janela que fazia {@code LeastLoadedPlacementPolicy}
 * descartar nós legítimos por status "velho" logo após um handoff (achado
 * F2 do Debugger). Falha ao publicar não espera o próximo tick: retenta com
 * backoff curto (200 ms → 2 s).</p>
 *
 * <p>M2: a cada tick, também monta um {@link NodeMetricsSnapshot} completo (via
 * {@link #metricsSnapshot()} — reaproveitado tanto aqui quanto por
 * {@code ngrrd.admin.metrics} para uma consulta pontual), loga a linha de marcador
 * {@code NGRRD_NODE_STATUS} (padrão de log marker do projeto — Docker ITs futuros podem
 * depender dela, não renomear) e, se configurado, notifica
 * {@link NgrrdClusterMetricsListener#onNodeMetrics}.</p>
 *
 * <p>M4 (achado MÉDIO-B do Refuter): a publicação em si (leitura forte + {@code putNodeStatus}) roda
 * num executor <strong>próprio</strong> de thread única ({@code ngrrd-status-publisher}), separado do
 * {@link #scheduler} de manutenção que segue cuidando de {@code closeIdle}/
 * {@code healStuckMigrations}/métricas a cada {@code interval} — sem essa separação, um
 * {@code catalog.putNodeStatus} preso (ver limitação abaixo) travaria também a manutenção. A flag
 * {@link #publishing} garante que nenhuma publicação sobreponha outra em curso. <b>Limitação
 * pré-existente do core, fora do controle deste módulo:</b> {@code DistributedMap.put} (usado por
 * {@code putNodeStatus}) pode bloquear a thread chamadora por até {@code 5 × requestTimeout} quando não
 * há líder eleito — é exatamente esse risco que justifica o executor dedicado.</p>
 *
 * <p>Fechamento: o tick grava em disco (fecha handles ociosos, no volume, e autocura migrações, no volume e no journal de
 * lifecycle), então o {@link #scheduler} não é interrompido ({@link StagedClose}); isso inclui o listener de métricas do
 * cliente, que roda nele. Depois do sinal, o tick para na próxima checagem e nenhum status novo é publicado. Só a
 * publicação, que não abre canal do volume nem do journal de lifecycle, é interrompida ao passar do limite.</p>
 *
 * <p><b>Risco que resta:</b> no nó líder a publicação grava o status em processo, e essa gravação passa pelo op-log do
 * NGrid ({@code ResendLog}), que usa um {@code FileChannel}. Uma interrupção que chegue nesse ponto, depois dos 5 s, pode
 * fechar o canal do segmento em uso do tópico {@code ngrrd.nodes}. Daí em diante as gravações nesse tópico falham
 * ({@code RELAY_STREAM op-log append failed}) e o conteúdo do segmento deixa de ser servido aos outros nós, até o op-log
 * trocar de segmento ou o nó subir de novo. Os outros tópicos, entre eles o catálogo de séries, têm arquivos próprios. O
 * risco sai quando o op-log deixar de usar um canal que a interrupção fecha.</p>
 */
public final class NodeStatusReporter implements StagedClose, LeadershipListener {

    private static final Logger LOGGER = Logger.getLogger(NodeStatusReporter.class.getName());
    private static final long RETRY_BACKOFF_MIN_MS = 200L;
    private static final long RETRY_BACKOFF_MAX_MS = 2_000L;
    /**
     * M3 — teto de tentativas por rodada de publicação. Ver {@link #reportGeneration} para o porquê
     * de o valor ser baixo: esgotado o teto, a rodada desiste e o próximo tick periódico
     * (a cada {@code interval}) tenta de novo, em vez de manter uma cadeia de retentativas viva.
     */
    private static final int MAX_REPORT_ATTEMPTS = 3;
    /** Limite da espera pelo tick em curso no {@link #closeWithin(CloseBudget)}. */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);
    /** Espera pela publicação em curso antes de interrompê-la; fora do prazo comum do fechamento. */
    private static final Duration PUBLISHER_CLOSE_TIMEOUT = Duration.ofSeconds(5);
    /** M3: prazo após o qual entradas terminais de {@link MigrationExecutor} são varridas a cada tick. */
    private static final Duration MIGRATION_STATE_TTL = Duration.ofMinutes(10);
    /**
     * BAIXO-F do Refuter (M4): placeholder devolvido por {@link #metricsSnapshot()} quando
     * {@code volume.stats()} falha (tipicamente o volume já fechado, numa corrida com o shutdown do
     * nó) — nunca propaga a falha como SEVERE por essa causa, já esperada durante um close().
     */
    private static final BlobVolumeStats EMPTY_VOLUME_STATS =
            new BlobVolumeStats(0, new long[0], new long[0], new long[0], new double[0], 0, 0L, 0L);

    private final CatalogView catalog;
    private final BlobVolume volume;
    private final SeriesHandleRegistry registry;
    private final String nodeId;
    private final long capacityBytes;
    private dev.nishisan.utils.oss.cluster.placement.DistributionMode distributionMode =
            dev.nishisan.utils.oss.cluster.placement.DistributionMode.COUNT;
    private double weight = 1;
    /** Sets the distribution configuration published with every node status. */
    public void distribution(dev.nishisan.utils.oss.cluster.placement.DistributionMode mode, double weight) {
        this.distributionMode = mode;
        this.weight = weight;
    }
    private volatile long quotaMaxSeries;
    private volatile long quotaMaxBytes;
    private volatile String placementRulesHash;

    /**
     * Cota dura deste nó ({@code ngrrd.quota.maxSeries}/{@code maxBytes}, issue #167 item 3), publicada em
     * todo status; {@code 0} = sem limite.
     */
    public void quota(long maxSeries, long maxBytes) {
        this.quotaMaxSeries = maxSeries;
        this.quotaMaxBytes = maxBytes;
    }

    /**
     * Fingerprint das regras de placement carregadas por este nó ({@code PlacementRules#fingerprint()}),
     * publicado em todo status para o líder e a CLI detectarem divergência; {@code null} = sem regras.
     */
    public void placementRulesHash(String hash) {
        this.placementRulesHash = hash;
    }

    /**
     * Fonte do estado da réplica local do catálogo publicado em {@link StorageNodeStatus#catalogReplica()}
     * (issue #177); {@code null} = não configurada (o campo sai {@code null}).
     */
    private volatile Supplier<CatalogReplicaStatus> catalogReplication;

    /** Canal até o líder para o {@code NODE_STATUS_REPORT}; {@code null} = só o caminho antigo (testes). */
    private volatile ClusterRpc leaderRpc;

    /**
     * Liga o envio do status medido ao líder ({@code ngrrd.node.statusReport}), que o mescla ao catálogo
     * preservando {@code state} e manutenção. Sem isto, ou com um líder que não anuncia
     * {@link StorageCapabilities#NODE_STATUS_REPORT}, o reporter usa o caminho antigo (leitura forte + put).
     */
    public void leaderReporting(ClusterRpc rpc) {
        this.leaderRpc = rpc;
    }

    /**
     * Configura a fonte do estado da réplica local do catálogo publicado a cada status e logado no
     * {@code NGRRD_NODE_STATUS} ({@code catalogLag=}). Uma falha do supplier nunca impede a publicação:
     * o status sai com o campo {@code null}.
     */
    public void catalogReplication(Supplier<CatalogReplicaStatus> supplier) {
        this.catalogReplication = supplier;
    }

    /**
     * Métricas do checkpoint local ({@code localCheckpoint.*}, 8.14.0) mescladas em
     * {@link NodeMetricsSnapshot#lifecycleMetrics()}; {@code null} = checkpoint local desligado
     * ({@link LocalCheckpointer#disabledMetrics}).
     */
    private volatile Supplier<Map<String, Long>> localCheckpointMetrics;
    private volatile BlobVolumeMetrics volumeMetrics;
    /** Faixa de fill sobre a capacidade declarada; só acessada pela thread do tick (publishMetrics). */
    private final VolumeFillBands fillBands = new VolumeFillBands();

    /**
     * Capacidades que dependem da configuração ou do estado do nó, somadas a {@link StorageCapabilities#ALL} a cada
     * status (8.16.0: {@code series.definition.persisted} com a persistência de definições ligada, e
     * {@code writer.epoch.provider} e {@code writer.epoch.stateCorrupt}, só informativas); {@code null} = nenhuma.
     */
    private volatile Supplier<Set<String>> dynamicCapabilities;
    /** Métricas do registrador de época ({@code writerEpoch.*}, 8.16.0); {@code null} = não configurado. */
    private volatile Supplier<Map<String, Long>> writerEpochMetrics;
    /** Teto de época reportado ao líder (8.16.0, só informativo); {@code null} = não configurado. */
    private volatile Supplier<Long> writerEpochCeiling;

    /**
     * Gauges do hold de tópico do NGrid (8.16.0, {@link NgridLineagePort#holdMetrics()}), mesclados em
     * {@code lifecycleMetrics} e logados no {@code NGRRD_NODE_STATUS}; {@code null} = não configurado (zeros na linha).
     */
    private volatile Supplier<Map<String, Long>> ngridHoldMetrics;

    /** Configura a fonte dos gauges do hold de tópico do NGrid (ver {@link #ngridHoldMetrics}). */
    public void ngridHoldMetrics(Supplier<Map<String, Long>> supplier) {
        this.ngridHoldMetrics = supplier;
    }

    /** Configura a fonte do teto de época enviado em cada status (só informativo). */
    public void writerEpochCeiling(Supplier<Long> supplier) {
        this.writerEpochCeiling = supplier;
    }

    /** Configura as capacidades dinâmicas (ver {@link #dynamicCapabilities}). */
    public void dynamicCapabilities(Supplier<Set<String>> supplier) {
        this.dynamicCapabilities = supplier;
    }

    /** Configura a fonte das métricas do registrador de época, mescladas em {@code lifecycleMetrics}. */
    public void writerEpochMetrics(Supplier<Map<String, Long>> supplier) {
        this.writerEpochMetrics = supplier;
    }

    /** Métricas da custódia da migração ({@code custody.*}, 8.16.0), no mesmo mapa do lifecycle. */
    public void custodyMetrics(Supplier<Map<String, Long>> supplier) {
        this.custodyMetrics = supplier;
    }

    private volatile Supplier<Map<String, Long>> custodyMetrics;

    private Long currentWriterEpochCeiling() {
        Supplier<Long> supplier = writerEpochCeiling;
        return supplier != null ? supplier.get() : null;
    }

    /** {@link StorageCapabilities#ALL} mais as capacidades dinâmicas do momento. */
    private Set<String> currentCapabilities() {
        Supplier<Set<String>> supplier = dynamicCapabilities;
        Set<String> extra = supplier != null ? supplier.get() : Set.of();
        if (extra == null || extra.isEmpty()) {
            return StorageCapabilities.ALL;
        }
        Set<String> all = new HashSet<>(StorageCapabilities.ALL);
        all.addAll(extra);
        return Set.copyOf(all);
    }

    /** Configura a fonte das métricas do checkpoint local; {@code null} volta ao "desligado". */
    public void localCheckpointMetrics(Supplier<Map<String, Long>> supplier) {
        this.localCheckpointMetrics = supplier;
    }
    private final Duration interval;
    private final Clock clock;
    private final Supplier<StorageRequestHandler.StorageHandlerMetrics> handlerMetricsSupplier;
    private final BooleanSupplier leaderSupplier;
    private final NgrrdClusterMetricsListener metricsListener;
    /** {@code null} nos testes que não montam o executor de migração (M3) — métricas ficam 0/0. */
    private final MigrationExecutor migrationExecutor;
    /**
     * Prazo usado por {@link MigrationExecutor#healStuckMigrations} a cada tick — mesmo
     * {@code migrationTimeout} de {@code StorageNodeConfig}/{@code MigrationCoordinator}; irrelevante
     * quando {@link #migrationExecutor} é {@code null}.
     */
    private final Duration migrationTimeout;
    /** {@code null} nos testes que não montam o reconciliador local (M4) — métricas de reconciliação ficam 0. */
    private final LocalReconciler localReconciler;
    private final ScheduledExecutorService scheduler;
    /** MÉDIO-B: publicação (leitura forte + put) isolada num executor próprio — ver Javadoc da classe. */
    private final ScheduledExecutorService publisherExecutor;

    /** Parada sinalizada ({@link #signalClose()}): conferida entre as etapas do tick e antes de cada publicação. */
    private volatile boolean closed;
    /** Se a espera do {@link #closeWithin(CloseBudget)} já foi feita. */
    private volatile boolean closeAwaited;
    private volatile ScheduledFuture<?> task;
    /** Retentativa de publicação em voo (backoff), separada de {@link #task} — o tick periódico continua existindo. */
    private volatile ScheduledFuture<?> pendingRetry;
    /** Garante que nenhuma publicação sobreponha outra em curso (ver Javadoc da classe). */
    private final AtomicBoolean publishing = new AtomicBoolean(false);

    /**
     * Geração da rodada de publicação corrente. Cada tick periódico e cada {@link #onLeaderChanged}
     * incrementam este contador e carregam a geração resultante pela cadeia de retentativas; uma
     * retentativa cuja geração ficou para trás simplesmente desiste.
     *
     * <p>Defeito que isto corrige (M3, causa raiz da não convergência da malha de 3 nós): antes,
     * cada tick que falhava iniciava uma cadeia de retentativas <em>própria</em> e <em>ilimitada</em>
     * (200 ms → 2 s, para sempre), e {@link #onLeaderChanged} iniciava mais uma. Numa troca de líder
     * as publicações falham em todos os nós, então as cadeias se acumulavam — dezenas delas, cada uma
     * republicando a cada 2 s. Cada publicação é um {@code DistributedMap.put} roteado ao líder
     * adotado localmente; quando esse nó responde "não sou o líder", o core registra a recusa e
     * reavalia a liderança (escape de impasse D9 do {@code ClusterCoordinator}), o que troca o líder,
     * o que dispara {@link #onLeaderChanged} em todos os nós, o que cria mais cadeias — realimentação
     * positiva que impedia a malha de assentar. Medido por A/B com 3 nós: NGrid puro e NGrid com os
     * mapas do catálogo declarados convergem em ≤ 3,6 s; com uma publicação de status a cada 2 s por
     * nó (sem retentativa) os piores casos vão a 12-15 s; com as cadeias acumuladas, passava de 150 s
     * sem convergir.</p>
     */
    private final AtomicLong reportGeneration = new AtomicLong();

    /**
     * Taxa de {@code samples/s} do log marker é calculada ENTRE ticks — só {@link #tick()} (sempre
     * a mesma thread única do {@link #scheduler}) lê/escreve estes dois campos, então não precisam
     * de sincronização própria.
     */
    private long lastSamplesWritten = -1L;
    private long lastSamplesAtEpochMs;

    public NodeStatusReporter(CatalogView catalog, BlobVolume volume, SeriesHandleRegistry registry,
            String nodeId, long capacityBytes, Duration interval, Clock clock,
            Supplier<StorageRequestHandler.StorageHandlerMetrics> handlerMetricsSupplier,
            BooleanSupplier leaderSupplier, NgrrdClusterMetricsListener metricsListener) {
        // migrationTimeout não importa aqui: sem migrationExecutor, healStuckMigrations nunca roda.
        this(catalog, volume, registry, nodeId, capacityBytes, interval, clock, handlerMetricsSupplier,
                leaderSupplier, metricsListener, null, MIGRATION_STATE_TTL, null);
    }

    public NodeStatusReporter(CatalogView catalog, BlobVolume volume, SeriesHandleRegistry registry,
            String nodeId, long capacityBytes, Duration interval, Clock clock,
            Supplier<StorageRequestHandler.StorageHandlerMetrics> handlerMetricsSupplier,
            BooleanSupplier leaderSupplier, NgrrdClusterMetricsListener metricsListener,
            MigrationExecutor migrationExecutor, Duration migrationTimeout) {
        this(catalog, volume, registry, nodeId, capacityBytes, interval, clock, handlerMetricsSupplier,
                leaderSupplier, metricsListener, migrationExecutor, migrationTimeout, null);
    }

    public NodeStatusReporter(CatalogView catalog, BlobVolume volume, SeriesHandleRegistry registry,
            String nodeId, long capacityBytes, Duration interval, Clock clock,
            Supplier<StorageRequestHandler.StorageHandlerMetrics> handlerMetricsSupplier,
            BooleanSupplier leaderSupplier, NgrrdClusterMetricsListener metricsListener,
            MigrationExecutor migrationExecutor, Duration migrationTimeout, LocalReconciler localReconciler) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.volume = Objects.requireNonNull(volume, "volume");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.capacityBytes = capacityBytes;
        this.interval = Objects.requireNonNull(interval, "interval");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.handlerMetricsSupplier = Objects.requireNonNull(handlerMetricsSupplier, "handlerMetricsSupplier");
        this.leaderSupplier = Objects.requireNonNull(leaderSupplier, "leaderSupplier");
        this.metricsListener = metricsListener;
        this.migrationExecutor = migrationExecutor;
        this.migrationTimeout = Objects.requireNonNull(migrationTimeout, "migrationTimeout");
        this.localReconciler = localReconciler;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "ngrrd-status-reporter");
            thread.setDaemon(true);
            return thread;
        });
        this.publisherExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "ngrrd-status-publisher");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** Agenda o primeiro reporte imediatamente e os seguintes a cada {@code interval}. */
    public void start() {
        task = scheduler.scheduleWithFixedDelay(this::tick, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * m5: captura {@link Throwable}, não só {@link RuntimeException} — um
     * {@code ScheduledExecutorService} para de agendar novas execuções de uma
     * tarefa periódica se ela escapar com qualquer exceção não capturada
     * (inclusive um {@link Error}), então uma falha aqui não pode derrubar o
     * scheduler silenciosamente.
     */
    private void tick() {
        if (closed) {
            return;
        }
        triggerPublish(reportGeneration.incrementAndGet());
        try {
            registry.closeIdle(() -> closed);
        } catch (Throwable e) {
            LOGGER.log(Level.SEVERE, "Falha ao fechar handles ociosos do nó " + nodeId, e);
        }
        if (migrationExecutor != null && !closed) {
            try {
                migrationExecutor.expireReservations(migrationTimeout);
                migrationExecutor.sweepExpiredStates(MIGRATION_STATE_TTL);
            } catch (Throwable e) {
                LOGGER.log(Level.SEVERE, "Falha ao varrer migrações expiradas do nó " + nodeId, e);
            }
        }
        if (migrationExecutor != null && !closed) {
            try {
                migrationExecutor.healStuckMigrations(migrationTimeout);
            } catch (Throwable e) {
                LOGGER.log(Level.SEVERE, "Falha ao autocurar migrações presas do nó " + nodeId, e);
            }
        }
        if (closed) {
            return;
        }
        try {
            publishMetrics();
        } catch (Throwable e) {
            LOGGER.log(Level.SEVERE, "Falha ao publicar métricas do nó " + nodeId, e);
        }
    }

    /**
     * Monta o {@link NodeMetricsSnapshot}, loga a linha {@code NGRRD_NODE_STATUS} e notifica
     * {@link #metricsListener}, se configurado.
     */
    private void publishMetrics() {
        NodeMetricsSnapshot snapshot = metricsSnapshot();
        double samplesPerSecond = computeSamplesPerSecond(snapshot.samplesWritten(), snapshot.capturedAtEpochMs());
        LOGGER.info(statusLine(snapshot, samplesPerSecond));
        logFillBandChange(snapshot.blobStats());
        if (metricsListener != null) {
            metricsListener.onNodeMetrics(snapshot);
        }
    }

    /**
     * A linha {@code NGRRD_NODE_STATUS} do snapshot. Campos novos entram só no fim (8.16.0: {@code ngridHeld=},
     * {@code ngridHoldDiverged=}, {@code ngridHandbackBlocked=}, {@code ngridAcceptPending=} e
     * {@code ngridBootstrapPending=}, os gauges do hold de tópico do NGrid). Visível ao pacote para teste.
     */
    String statusLine(NodeMetricsSnapshot snapshot, double samplesPerSecond) {
        return String.format(Locale.ROOT,
                "NGRRD_NODE_STATUS nodeId=%s leader=%s series=%d usedBytes=%d openHandles=%d samples/s=%.1f "
                        + "writeBatchP99us=%d checkpointP99us=%d readP99us=%d leaderConfirmations=%d "
                        + "leaderConfirmationP99us=%d catalogLag=%s redirectConfirmations=%d redirectOverrides=%d "
                        + "redirectConfirmationFailures=%d redirectCacheHits=%d lcEnabled=%d lcDirty=%d lcCycles=%d "
                        + "lcLastCycleMs=%d lcLastCycleSeries=%d lcCheckpointed=%d lcSkippedBusy=%d lcFailures=%d "
                        + "lcOverruns=%d lcQwP99=%d lcForceP99=%d fillDeclared=%.3f ngridHeld=%d ngridHoldDiverged=%d "
                        + "ngridHandbackBlocked=%d ngridAcceptPending=%d ngridBootstrapPending=%d",
                snapshot.nodeId(), snapshot.leader(), snapshot.seriesCount(), snapshot.usedBytes(),
                snapshot.openHandles(), samplesPerSecond, snapshot.writeBatchLatency().p99Micros(),
                snapshot.checkpointLatency().p99Micros(), snapshot.readLatency().p99Micros(),
                snapshot.leaderConfirmations(), snapshot.leaderConfirmationLatency().p99Micros(),
                CatalogReplicaStatus.describeLag(safeCatalogReplica()), snapshot.redirectConfirmations(),
                snapshot.redirectOverrides(), snapshot.redirectConfirmationFailures(), snapshot.redirectCacheHits(),
                localCheckpointMetric(snapshot, "enabled"), localCheckpointMetric(snapshot, "dirtySeries"),
                localCheckpointMetric(snapshot, "cycles"), localCheckpointMetric(snapshot, "lastCycleMs"),
                localCheckpointMetric(snapshot, "lastCycleSeries"), localCheckpointMetric(snapshot, "checkpointed"),
                localCheckpointMetric(snapshot, "skippedBusy"), localCheckpointMetric(snapshot, "failures"),
                localCheckpointMetric(snapshot, "overruns"), localCheckpointMetric(snapshot, "queueWaitMsP99"),
                localCheckpointMetric(snapshot, "forceMsP99"), snapshot.blobStats().fillOfDeclaredCapacity(),
                lifecycleMetric(snapshot, NgridLineagePort.HELD_METRIC),
                lifecycleMetric(snapshot, NgridLineagePort.DIVERGED_METRIC),
                lifecycleMetric(snapshot, NgridLineagePort.HANDBACK_BLOCKED_METRIC),
                lifecycleMetric(snapshot, NgridLineagePort.ACCEPT_PENDING_METRIC),
                lifecycleMetric(snapshot, NgridLineagePort.BOOTSTRAP_PENDING_METRIC));
    }

    /**
     * Emite {@code NGRRD_VOLUME_FILL} só quando a faixa de fill sobre a capacidade declarada muda. Capacidade
     * declarada {@code 0} (snapshot degradado ou nó sem declaração) é "desconhecido" e não conta como descida.
     * Visível ao pacote para teste.
     */
    void logFillBandChange(BlobVolumeSummary blob) {
        if (blob.declaredCapacityBytes() <= 0L) {
            return;
        }
        double fill = blob.fillOfDeclaredCapacity();
        VolumeFillBands.Band previous = fillBands.current();
        VolumeFillBands.Band band = fillBands.update(fill);
        if (band == previous) {
            return;
        }
        LOGGER.log(band == VolumeFillBands.Band.NORMAL ? Level.INFO : Level.WARNING, String.format(Locale.ROOT,
                "NGRRD_VOLUME_FILL nodeId=%s level=%s previous=%s fill=%.3f declaredCapacityBytes=%d "
                        + "reservedBytes=%d", nodeId, band, previous, fill, blob.declaredCapacityBytes(),
                blob.reservedBytes()));
    }

    /**
     * Amostras/s entre este tick e o anterior — primeiro tick sempre devolve {@code 0.0} (não há
     * "anterior" ainda para comparar). Só chamado por {@link #tick()}, sempre na mesma thread única
     * do {@link #scheduler}, então {@link #lastSamplesWritten}/{@link #lastSamplesAtEpochMs} não
     * precisam de sincronização própria.
     */
    private double computeSamplesPerSecond(long samplesWritten, long nowEpochMs) {
        if (lastSamplesWritten < 0) {
            lastSamplesWritten = samplesWritten;
            lastSamplesAtEpochMs = nowEpochMs;
            return 0.0;
        }
        long elapsedMs = nowEpochMs - lastSamplesAtEpochMs;
        double rate = elapsedMs > 0 ? (samplesWritten - lastSamplesWritten) * 1_000.0 / elapsedMs : 0.0;
        lastSamplesWritten = samplesWritten;
        lastSamplesAtEpochMs = nowEpochMs;
        return Math.max(0.0, rate);
    }

    /**
     * Snapshot completo das métricas operacionais deste nó, montado sob demanda — usado tanto pelo
     * tick periódico quanto por uma consulta pontual de {@code ngrrd.admin.metrics}. Não depende do
     * catálogo replicado {@code ngrrd.nodes} (que pode estar levemente atrasado): lê
     * {@link BlobVolume#stats()} e o {@link SeriesHandleRegistry} diretamente, a mesma fonte usada
     * por {@link #report()}.
     */
    public NodeMetricsSnapshot metricsSnapshot() {
        BlobVolumeStats stats = safeVolumeStats();
        StorageRequestHandler.StorageHandlerMetrics handlerMetrics = handlerMetricsSupplier.get();
        MigrationExecutor.ExecutorMetrics migrationMetrics = migrationExecutor != null
                ? migrationExecutor.metricsSnapshot()
                : new MigrationExecutor.ExecutorMetrics(0L, 0L);
        LocalReconciler.ReconcileReport reconcileReport = localReconciler != null
                ? localReconciler.lastReport()
                : LocalReconciler.ReconcileReport.EMPTY;
        return new NodeMetricsSnapshot(
                nodeId,
                clock.millis(),
                leaderSupplier.getAsBoolean(),
                stats.catalogEntryCount(),
                sum(stats.shardUsedBytes()),
                capacityBytes,
                registry.openCount(),
                handlerMetrics.writeBatches(),
                handlerMetrics.samplesWritten(),
                handlerMetrics.samplesFailed(),
                handlerMetrics.checkpoints(),
                handlerMetrics.flushes(),
                handlerMetrics.reads(),
                handlerMetrics.writeBatchLatency(),
                handlerMetrics.checkpointLatency(),
                handlerMetrics.readLatency(),
                handlerMetrics.errorsByStatus(),
                BlobVolumeSummary.from(stats),
                migrationMetrics.migrationsIn(),
                migrationMetrics.migrationsOut(),
                reconcileReport.adopted(),
                reconcileReport.orphansDeleted(),
                reconcileReport.unplaced(),
                reconcileReport.missing(),
                reconcileReport.durationMs(),
                handlerMetrics.leaderConfirmations(),
                handlerMetrics.leaderConfirmationLatency(),
                handlerMetrics.redirectConfirmations(),
                handlerMetrics.redirectOverrides(),
                handlerMetrics.redirectConfirmationFailures(),
                handlerMetrics.redirectCacheHits()).withLifecycleMetrics(lifecycleMetrics());
    }

    /** Métricas do lifecycle das séries e do checkpoint local, num mapa só. */
    private Map<String, Long> lifecycleMetrics() {
        Map<String, Long> merged = new LinkedHashMap<>();
        merged.putAll(registry.handleMetrics());
        if (registry.lifecycle() != null) {
            merged.putAll(registry.lifecycle().metrics());
        }
        merged.putAll(volumeMetrics());
        Supplier<Map<String, Long>> checkpointMetrics = localCheckpointMetrics;
        merged.putAll(checkpointMetrics != null ? checkpointMetrics.get() : LocalCheckpointer.disabledMetrics(registry));
        Supplier<Map<String, Long>> epochMetrics = writerEpochMetrics;
        if (epochMetrics != null) {
            merged.putAll(epochMetrics.get());
        }
        Supplier<Map<String, Long>> custody = custodyMetrics;
        if (custody != null) {
            merged.putAll(custody.get());
        }
        Supplier<Map<String, Long>> holdMetrics = ngridHoldMetrics;
        if (holdMetrics != null) {
            merged.putAll(holdMetrics.get());
        }
        return merged;
    }

    /**
     * Métricas de volume que não vêm de {@code BlobVolume.stats()}: o crescimento de shard medido pelo
     * {@link BlobVolumeMetrics} registrado no volume. Chaves {@code volume.shardGrows} e
     * {@code volume.shardGrowMs{Total,Max,Last}} (nanossegundos acumulados convertidos para ms).
     */
    private Map<String, Long> volumeMetrics() {
        BlobVolumeMetrics metrics = volumeMetrics;
        if (metrics == null) {
            return Map.of();
        }
        Map<String, Long> result = new LinkedHashMap<>();
        result.put("volume.shardGrows", metrics.shardGrowCount());
        result.put("volume.shardGrowMsTotal", TimeUnit.NANOSECONDS.toMillis(metrics.shardGrowNanosTotal()));
        result.put("volume.shardGrowMsMax", TimeUnit.NANOSECONDS.toMillis(metrics.shardGrowNanosMax()));
        result.put("volume.shardGrowMsLast", TimeUnit.NANOSECONDS.toMillis(metrics.lastShardGrowNanos()));
        return result;
    }

    /** Registra as métricas de volume do nó (crescimento de shard), expostas em {@code lifecycleMetrics}. */
    public void volumeMetrics(BlobVolumeMetrics metrics) {
        this.volumeMetrics = metrics;
    }

    private static long localCheckpointMetric(NodeMetricsSnapshot snapshot, String name) {
        return lifecycleMetric(snapshot, "localCheckpoint." + name);
    }

    private static long lifecycleMetric(NodeMetricsSnapshot snapshot, String key) {
        return snapshot.lifecycleMetrics().getOrDefault(key, 0L);
    }

    /**
     * Publica o status; em falha, reagenda uma nova tentativa com backoff curto
     * (200 ms → 2 s, dobrando a cada tentativa) em vez de esperar o próximo
     * tick regular — uma falha de publicação não deve deixar o líder sem um
     * status fresco deste nó por até {@code interval} inteiro.
     *
     * <p>A rodada desiste ao atingir {@value #MAX_REPORT_ATTEMPTS} tentativas, e qualquer tentativa
     * de uma geração superada por um tick (ou troca de líder) mais recente sai sem publicar: no
     * máximo UMA cadeia de retentativas fica viva por vez. Ver {@link #reportGeneration} para a
     * realimentação positiva que isso corrige.</p>
     */
    private void reportWithRetry(int attempt, long generation) {
        if (closed) {
            return;
        }
        if (generation != reportGeneration.get()) {
            // Superada por um tick periódico ou uma troca de líder mais recente: aquela rodada
            // publica o status mais novo, republicar o antigo aqui só somaria pressão no líder.
            return;
        }
        try {
            report();
        } catch (Throwable e) {
            if (attempt >= MAX_REPORT_ATTEMPTS) {
                // MÉDIO-B do Refuter: sem líder eleito é um estado transitório esperado (bootstrap,
                // handoff, partição curta) — FINE, não WARNING; o próximo tick periódico tenta de novo
                // com um status mais fresco.
                LOGGER.log(Level.FINE, () -> "Status do nó " + nodeId + " não publicado após "
                        + attempt + " tentativas (" + e + "); nova tentativa no próximo tick");
                return;
            }
            long backoffMs = Math.min(RETRY_BACKOFF_MIN_MS << Math.min(attempt - 1, 4), RETRY_BACKOFF_MAX_MS);
            LOGGER.log(Level.FINE, "Falha ao reportar status do nó " + nodeId + " (tentativa " + attempt
                    + "); retentando em " + backoffMs + " ms", e);
            try {
                pendingRetry = publisherExecutor.schedule(() -> reportWithRetry(attempt + 1, generation),
                        backoffMs, TimeUnit.MILLISECONDS);
            } catch (RuntimeException scheduleFailure) {
                LOGGER.log(Level.FINE, "Não foi possível reagendar o reporte de status do nó " + nodeId
                        + " após falha; executor de publicação provavelmente já foi encerrado", scheduleFailure);
            }
        }
    }

    /**
     * Dispara (assincronamente, no {@link #publisherExecutor}) uma rodada de publicação para
     * {@code generation} — usado tanto pelo tick periódico quanto por {@link #onLeaderChanged}.
     * Best-effort: se o executor já estiver encerrado (nó fechando), a exceção é apenas logada.
     */
    private void triggerPublish(long generation) {
        if (closed) {
            return;
        }
        try {
            publisherExecutor.execute(() -> reportWithRetry(1, generation));
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Publicação de status ignorada (executor encerrado?) no nó " + nodeId, e);
        }
    }

    /**
     * Reporta imediatamente ao perceber uma troca de líder — sem esperar o próximo tick regular.
     */
    @Override
    public void onLeaderChanged(NodeId newLeader) {
        triggerPublish(reportGeneration.incrementAndGet());
    }

    /**
     * MÉDIO-3 do M4 (achado do Refuter): o estado ({@code ACTIVE}/{@code DRAINING}/{@code DRAINED})
     * publicado aqui vem SEMPRE de uma leitura FORTE ({@link CatalogView#nodeStatusStrong}, round-trip
     * ao líder) — nunca da réplica local (eventual, pode estar atrasada logo após um restart ou uma
     * transição de estado feita pelo {@code AdminService} noutro nó) nem de um {@code orElse(ACTIVE)}
     * sobre ela.
     *
     * <p>MÉDIO-B do Refuter: uma falha na leitura forte (tipicamente sem líder eleito) agora
     * <b>propaga</b> — não é mais capturada aqui — para que {@link #reportWithRetry} acione o backoff
     * de {@value #MAX_REPORT_ATTEMPTS} tentativas (e um {@link #onLeaderChanged} disparado logo em
     * seguida continue funcionando normalmente, gerando uma nova rodada independente via
     * {@link #reportGeneration}). Só desiste de vez (log FINE) depois de esgotar as tentativas; o
     * próximo tick regular tenta de novo. {@link #publishing} garante que nenhuma publicação (desta
     * rodada ou de uma retentativa) sobreponha outra ainda em curso.</p>
     */
    private void report() {
        if (!publishing.compareAndSet(false, true)) {
            LOGGER.log(Level.FINE, "Publicação de status do nó " + nodeId + " já em andamento — pulando esta chamada");
            return;
        }
        try {
            long now = clock.millis();
            BlobVolumeStats stats = volume.stats();
            long seriesCount = stats.catalogEntryCount();
            long usedBytes = sum(stats.shardUsedBytes());
            StorageNodeStatus measured = new StorageNodeStatus(nodeId, NodeState.ACTIVE, seriesCount, usedBytes,
                    capacityBytes, now, distributionMode, weight, volume.storage().reservedBytes(),
                    currentCapabilities(), safeCatalogReplica(), quotaMaxSeries, quotaMaxBytes, placementRulesHash)
                    .withWriterEpochCeiling(currentWriterEpochCeiling());
            if (reportToLeader(measured)) {
                return;
            }
            // Caminho antigo (líder sem node.statusReport, ainda 8.15 no meio do rolling): leitura forte +
            // put herdando o que pertence ao admin — state E manutenção. Nesta janela a corrida com o admin
            // continua possível; ela se fecha quando o líder passa para a 8.16.
            Optional<StorageNodeStatus> strong = catalog.nodeStatusStrong(nodeId);
            // Vazio de verdade (nó nunca reportou nada, nem no líder) é o único caso legítimo de
            // assumir ACTIVE por omissão — não é "a réplica", é a confirmação forte de que não há
            // histórico algum.
            catalog.putNodeStatus(NodeStatusReport.from(measured).mergeInto(strong));
        } finally {
            publishing.set(false);
        }
    }

    /**
     * Envia ao líder o {@code NODE_STATUS_REPORT} com os campos medidos, para ele mesclar sob o lock do nó
     * (8.16.0, §4.3.2). Devolve {@code false} — e o chamador cai no caminho antigo — quando o envio não está
     * configurado ({@link #leaderReporting}), não há líder conhecido ou o líder não anuncia
     * {@link StorageCapabilities#NODE_STATUS_REPORT} na réplica local de {@code ngrrd.nodes} (líder 8.15 ou
     * status dele ainda não visto). Uma recusa do líder (catch-up de {@code ngrrd.nodes}, troca de líder)
     * <b>propaga</b> para o backoff de {@link #reportWithRetry}.
     */
    private boolean reportToLeader(StorageNodeStatus measured) {
        ClusterRpc rpc = leaderRpc;
        if (rpc == null) {
            return false;
        }
        Optional<NodeId> leader = rpc.leaderId();
        if (leader.isEmpty() || !catalog.nodeStatusLocal(leader.get().value())
                .map(status -> status.advertises(StorageCapabilities.NODE_STATUS_REPORT)).orElse(false)) {
            return false;
        }
        AdminNodeStatusResponse response = rpc.call(leader.get(), Commands.NODE_STATUS_REPORT,
                NodeStatusReport.from(measured), AdminNodeStatusResponse.class);
        if (response.status() != SeriesStatus.OK) {
            throw new IllegalStateException("ngrrd.node.statusReport respondeu " + response.status()
                    + (response.message() != null ? " (" + response.message() + ")" : ""));
        }
        return true;
    }

    /**
     * BAIXO-F do Refuter: {@code volume.stats()}, mas tolera um volume já fechado (corrida com o
     * shutdown do nó) sem propagar — a chamada normal já não deveria acontecer nessa janela (
     * {@code NgrrdStorageNode.close()} para este reporter ANTES de fechar o volume), mas uma consulta
     * pontual de {@code ngrrd.admin.metrics} recebida bem no meio do close ainda pode cair aqui.
     */
    private BlobVolumeStats safeVolumeStats() {
        try {
            return volume.stats();
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Falha ao ler estatísticas do volume do nó " + nodeId
                    + " (provavelmente já fechado) — snapshot de métricas degradado", e);
            return emptyVolumeStats();
        }
    }

    /** Placeholder degradado preservando o modo de escrita configurado (campo imutável do storage, lido sem I/O). */
    private BlobVolumeStats emptyVolumeStats() {
        try {
            return new BlobVolumeStats(0, new long[0], new long[0], new long[0], new double[0], 0, 0L, 0L,
                    volume.storage().writeMode(), 0L);
        } catch (RuntimeException e) {
            return EMPTY_VOLUME_STATS;
        }
    }

    /**
     * Estado atual da réplica do catálogo, ou {@code null} sem supplier configurado ou se ele falhar (log
     * FINE) — a publicação do status nunca depende dele.
     */
    private CatalogReplicaStatus safeCatalogReplica() {
        Supplier<CatalogReplicaStatus> supplier = catalogReplication;
        if (supplier == null) {
            return null;
        }
        try {
            return supplier.get();
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Falha ao ler o estado da réplica do catálogo do nó " + nodeId
                    + " — status publicado sem o campo", e);
            return null;
        }
    }

    private static long sum(long[] values) {
        long total = 0L;
        for (long value : values) {
            total += value;
        }
        return total;
    }

    @Override
    public void signalClose() {
        if (closed) {
            return;
        }
        closed = true;
        ScheduledFuture<?> current = task;
        if (current != null) {
            current.cancel(false);
        }
        ScheduledFuture<?> retry = pendingRetry;
        if (retry != null) {
            retry.cancel(false);
        }
        scheduler.shutdown();
        publisherExecutor.shutdown();
    }

    /**
     * Espera o tick em curso, sem interrompê-lo, dentro de {@code budget}; depois, até {@link #PUBLISHER_CLOSE_TIMEOUT}
     * próprios, a publicação em curso, que pode estar presa em {@code catalog.putNodeStatus} sem líder (ver Javadoc da
     * classe) e só então é interrompida. Com este nó líder, essa interrupção pode fechar o canal do op-log do NGrid (ver
     * "Risco que resta" no Javadoc da classe). Roda antes de o nó fechar o volume.
     */
    @Override
    public void closeWithin(CloseBudget budget) {
        if (closeAwaited) {
            return;
        }
        closeAwaited = true;
        signalClose();
        budget.await(scheduler, CLOSE_TIMEOUT, LOGGER, "Relatório de status do nó " + nodeId);
        if (!awaitPublisher()) {
            LOGGER.log(Level.WARNING, "Executor de publicação de status do nó " + nodeId + " não parou em "
                    + PUBLISHER_CLOSE_TIMEOUT.toSeconds() + "s de forma graciosa — forçando");
            publisherExecutor.shutdownNow();
        }
    }

    /**
     * Espera a publicação em curso até o limite. Uma interrupção de quem fecha não encurta a espera; a flag volta ligada na
     * saída.
     */
    private boolean awaitPublisher() {
        long deadline = System.nanoTime() + PUBLISHER_CLOSE_TIMEOUT.toNanos();
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    return publisherExecutor.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void close() {
        closeWithin(new CloseBudget(CLOSE_TIMEOUT));
    }
}
