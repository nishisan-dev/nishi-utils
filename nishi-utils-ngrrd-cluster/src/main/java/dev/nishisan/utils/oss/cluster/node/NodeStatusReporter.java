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
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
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

import java.io.Closeable;
import java.time.Clock;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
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
 * <p>Desde a 8.16.0 o nó envia ao líder só o que mede, e o líder mescla. Este nó só regrava o registro inteiro com um
 * líder 8.15 ou recém-atualizado, até o primeiro relatório dele ({@link #publish}); um nó 8.15 o regrava com qualquer
 * líder. Sem líder conhecido, nada é gravado: o relatório falha e é repetido. Um nó que não consegue relatar por mais
 * de alguns intervalos avisa no log ({@link StatusReportStallLog}).</p>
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
 * {@code putNodeStatus}) e a leitura forte podem bloquear a thread chamadora por até {@code 5 × requestTimeout}
 * quando o líder some no meio da chamada — é exatamente esse risco que justifica o executor dedicado.</p>
 */
public final class NodeStatusReporter implements Closeable, LeadershipListener {

    private static final Logger LOGGER = Logger.getLogger(NodeStatusReporter.class.getName());
    private static final long RETRY_BACKOFF_MIN_MS = 200L;
    private static final long RETRY_BACKOFF_MAX_MS = 2_000L;
    /**
     * M3 — teto de tentativas por rodada de publicação. Ver {@link #reportGeneration} para o porquê
     * de o valor ser baixo: esgotado o teto, a rodada desiste e o próximo tick periódico
     * (a cada {@code interval}) tenta de novo, em vez de manter uma cadeia de retentativas viva.
     */
    private static final int MAX_REPORT_ATTEMPTS = 3;
    /**
     * Prazo do relatório a um líder sem status no catálogo: um líder 8.15 ignora o comando, sem resposta. Curto para a
     * tentativa seguinte já achar o status que ele grava ao subir.
     */
    private static final Duration UNREGISTERED_LEADER_TIMEOUT = Duration.ofSeconds(2);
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

    /** Canal até o líder para o {@code NODE_STATUS_REPORT}; {@code null} = só o caminho antigo (só em testes). */
    private volatile ClusterRpc leaderRpc;

    /**
     * Liga o envio do status medido ao líder ({@code ngrrd.node.statusReport}), que o mescla ao catálogo
     * preservando {@code state} e manutenção. Ver em {@link #publish} quando o caminho antigo (leitura forte + put)
     * ainda é usado.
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

    /** Verificação do líder feita a cada tick ({@link EmptyNodesMapWarning}, 8.16.0); {@code null} = nenhuma. */
    private volatile Runnable leaderCheck;

    /** Configura a verificação do líder feita a cada tick (ver {@link #leaderCheck}). */
    void leaderCheck(Runnable check) {
        this.leaderCheck = check;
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
    /** Aviso de relatório parado; só acessado pela thread do {@link #publisherExecutor}. */
    private final StatusReportStallLog stallLog;
    /**
     * O último relatório a um líder que anunciava a mescla ficou sem resposta: a tentativa seguinte pergunta ao líder.
     * Só a thread de publicação o usa.
     */
    private boolean leaderSilent;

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
        this.stallLog = new StatusReportStallLog(nodeId, interval, System::nanoTime);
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
        triggerPublish(reportGeneration.incrementAndGet());
        Runnable check = leaderCheck;
        if (check != null) {
            try {
                check.run();
            } catch (Throwable e) {
                LOGGER.log(Level.SEVERE, "Falha ao verificar o mapa de nós do líder " + nodeId, e);
            }
        }
        try {
            registry.closeIdle();
        } catch (Throwable e) {
            LOGGER.log(Level.SEVERE, "Falha ao fechar handles ociosos do nó " + nodeId, e);
        }
        if (migrationExecutor != null) {
            try {
                migrationExecutor.expireReservations(migrationTimeout);
                migrationExecutor.sweepExpiredStates(MIGRATION_STATE_TTL);
            } catch (Throwable e) {
                LOGGER.log(Level.SEVERE, "Falha ao varrer migrações expiradas do nó " + nodeId, e);
            }
            try {
                migrationExecutor.healStuckMigrations(migrationTimeout);
            } catch (Throwable e) {
                LOGGER.log(Level.SEVERE, "Falha ao autocurar migrações presas do nó " + nodeId, e);
            }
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
     * <p>A rodada desiste ao atingir {@value #MAX_REPORT_ATTEMPTS} tentativas, salvo enquanto nenhum relatório
     * deste processo foi aceito: um nó ainda não admitido repete até ser, sem esperar o próximo tick
     * ({@link #retryDelayMs}). Qualquer tentativa de uma geração superada por um tick (ou troca de líder) mais
     * recente sai sem publicar: no máximo UMA cadeia de retentativas fica viva por vez. Ver
     * {@link #reportGeneration} para a realimentação positiva que isso corrige.</p>
     */
    private void reportWithRetry(int attempt, long generation) {
        if (generation != reportGeneration.get()) {
            // Superada por um tick periódico ou uma troca de líder mais recente: aquela rodada
            // publica o status mais novo, republicar o antigo aqui só somaria pressão no líder.
            return;
        }
        try {
            if (report()) {
                stallLog.accepted();
            }
        } catch (Throwable e) {
            stallLog.failed(e);
            OptionalLong delay = retryDelayMs(attempt, stallLog.everAccepted());
            if (delay.isEmpty()) {
                // MÉDIO-B do Refuter: sem líder eleito é um estado transitório esperado (bootstrap,
                // handoff, partição curta) — FINE, não WARNING; o próximo tick periódico tenta de novo
                // com um status mais fresco. Se durar, quem avisa é o StatusReportStallLog.
                LOGGER.log(Level.FINE, () -> "Status do nó " + nodeId + " não publicado após "
                        + attempt + " tentativas (" + e + "); nova tentativa no próximo tick");
                return;
            }
            long backoffMs = delay.getAsLong();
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
     * Espera antes da tentativa seguinte à de número {@code attempt} (200 ms, dobrando até 2 s); vazio = a rodada
     * desiste e o próximo tick recomeça. Antes do primeiro relatório aceito a rodada não desiste: a admissão do nó não
     * fica à espera do {@code interval}. Continua a haver uma só cadeia viva (ver {@link #reportGeneration}), e sem
     * líder conhecido a tentativa não sai do nó. Visível ao pacote para teste.
     */
    static OptionalLong retryDelayMs(int attempt, boolean everAccepted) {
        if (everAccepted && attempt >= MAX_REPORT_ATTEMPTS) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(Math.min(RETRY_BACKOFF_MIN_MS << Math.min(attempt - 1, 4), RETRY_BACKOFF_MAX_MS));
    }

    /**
     * Dispara (assincronamente, no {@link #publisherExecutor}) uma rodada de publicação para
     * {@code generation} — usado tanto pelo tick periódico quanto por {@link #onLeaderChanged}.
     * Best-effort: se o executor já estiver encerrado (nó fechando), a exceção é apenas logada.
     */
    private void triggerPublish(long generation) {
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
     * Mede o nó e publica o status ({@link #publish}). O estado ({@code ACTIVE}/{@code DRAINING}/{@code DRAINED}) e a
     * manutenção nunca vêm da réplica local deste nó, que pode estar atrasada logo após um restart ou uma transição
     * feita pelo {@code AdminService} noutro nó: quem os preserva é o líder, na mescla, ou, com um líder 8.15, a
     * leitura FORTE ({@link CatalogView#nodeStatusStrong}, round-trip ao líder).
     *
     * <p>MÉDIO-B do Refuter: uma falha (tipicamente sem líder eleito) <b>propaga</b>, para que
     * {@link #reportWithRetry} acione o backoff (e um {@link #onLeaderChanged} disparado logo em seguida continue
     * funcionando normalmente, gerando uma nova rodada independente via {@link #reportGeneration}).
     * {@link #publishing} garante que nenhuma publicação (desta rodada ou de uma retentativa) sobreponha outra ainda
     * em curso.</p>
     *
     * @return {@code false} se outra publicação estava em curso e esta não foi feita
     */
    private boolean report() {
        if (!publishing.compareAndSet(false, true)) {
            LOGGER.log(Level.FINE, "Publicação de status do nó " + nodeId + " já em andamento — pulando esta chamada");
            return false;
        }
        try {
            long now = clock.millis();
            BlobVolumeStats stats = volume.stats();
            long seriesCount = stats.catalogEntryCount();
            long usedBytes = sum(stats.shardUsedBytes());
            publish(new StorageNodeStatus(nodeId, NodeState.ACTIVE, seriesCount, usedBytes,
                    capacityBytes, now, distributionMode, weight, volume.storage().reservedBytes(),
                    currentCapabilities(), safeCatalogReplica(), quotaMaxSeries, quotaMaxBytes, placementRulesHash)
                    .withWriterEpochCeiling(currentWriterEpochCeiling()));
            return true;
        } finally {
            publishing.set(false);
        }
    }

    /** O que se sabe do líder quanto ao {@link StorageCapabilities#NODE_STATUS_REPORT}. */
    private enum LeaderSupport {
        /** Mescla o relatório: é este nó, ou o status dele anuncia a capacidade. */
        MERGES,
        /** O status dele não anuncia a capacidade: líder 8.15. */
        LEGACY,
        /** Sem status nem no catálogo do próprio líder: ainda não se registrou. */
        UNREGISTERED
    }

    /**
     * Escolhe como publicar {@code measured} (8.16.0):
     *
     * <ul>
     *   <li>sem líder conhecido: falha, sem gravar nada. Ler e regravar o registro inteiro nessa janela desfaria um
     *       drain ou uma manutenção que o líder novo ainda não aplicou;</li>
     *   <li>este nó é o líder, ou o líder anuncia {@code NODE_STATUS_REPORT}: envia só os campos medidos, e o líder
     *       os mescla sob o lock do nó. No próprio líder o despacho é local, com a mesma mescla;</li>
     *   <li>líder sem status no catálogo: envia o mesmo comando, com prazo curto. Um líder 8.16 responde mesmo antes
     *       de se registrar. Um 8.15 ignora o comando, e o silêncio não basta para tratá-lo como 8.15: o relatório
     *       falha e é repetido, até o status que ele grava ao subir aparecer;</li>
     *   <li>líder cujo status não anuncia a capacidade (8.15, no meio do rolling): caminho antigo, leitura forte e put
     *       do registro inteiro, herdando {@code state} e manutenção. Só aqui a corrida com o admin continua possível.
     *       Um líder que acabou de passar para a 8.16 cai neste caso até o primeiro relatório dele mesmo.</li>
     * </ul>
     *
     * <p>Uma recusa do líder (catch-up de {@code ngrrd.nodes}, troca de líder) <b>propaga</b> para o backoff de
     * {@link #reportWithRetry}.</p>
     */
    private void publish(StorageNodeStatus measured) {
        ClusterRpc rpc = leaderRpc;
        if (rpc == null) {
            republishWholeStatus(measured);
            return;
        }
        NodeId leader = rpc.leaderId().orElseThrow(() -> new IllegalStateException("sem líder conhecido"));
        switch (leaderSupport(rpc, leader)) {
            case MERGES -> requireAccepted(reportToMergingLeader(rpc, leader, measured));
            case UNREGISTERED -> requireAccepted(reportToUnregisteredLeader(rpc, leader, measured));
            case LEGACY -> republishWholeStatus(measured);
        }
    }

    /**
     * A réplica local só serve para confirmar que o líder mescla; sem essa confirmação, a resposta vem do próprio líder
     * (leitura forte). Assim, uma réplica local atrasada ou segurada não deixa o nó sem registro nem o prende ao
     * caminho antigo. O mesmo vale depois de um relatório sem resposta: o líder pode ter voltado à 8.15 sem que a
     * réplica local mostre.
     */
    private LeaderSupport leaderSupport(ClusterRpc rpc, NodeId leader) {
        if (leader.equals(rpc.localId()) || !leaderSilent && catalog.nodeStatusLocal(leader.value())
                .map(NodeStatusReporter::mergesReports).orElse(false)) {
            return LeaderSupport.MERGES;
        }
        return catalog.nodeStatusStrong(leader.value())
                .map(status -> mergesReports(status) ? LeaderSupport.MERGES : LeaderSupport.LEGACY)
                .orElse(LeaderSupport.UNREGISTERED);
    }

    private static boolean mergesReports(StorageNodeStatus leaderStatus) {
        return leaderStatus.advertises(StorageCapabilities.NODE_STATUS_REPORT);
    }

    private AdminNodeStatusResponse reportToMergingLeader(ClusterRpc rpc, NodeId leader, StorageNodeStatus measured) {
        try {
            AdminNodeStatusResponse response = rpc.call(leader, Commands.NODE_STATUS_REPORT,
                    NodeStatusReport.from(measured), AdminNodeStatusResponse.class);
            leaderSilent = false;
            return response;
        } catch (NgrrdClusterException e) {
            leaderSilent = e.code() == ErrorCode.TIMEOUT;
            throw e;
        }
    }

    private static AdminNodeStatusResponse reportToUnregisteredLeader(ClusterRpc rpc, NodeId leader,
            StorageNodeStatus measured) {
        try {
            return rpc.call(leader, Commands.NODE_STATUS_REPORT, NodeStatusReport.from(measured),
                    AdminNodeStatusResponse.class, UNREGISTERED_LEADER_TIMEOUT);
        } catch (NgrrdClusterException e) {
            if (e.code() == ErrorCode.TIMEOUT) {
                throw new IllegalStateException("líder " + leader.value() + " sem status no catálogo e sem resposta ao"
                        + " relatório", e);
            }
            throw e;
        }
    }

    private static void requireAccepted(AdminNodeStatusResponse response) {
        if (response.status() != SeriesStatus.OK) {
            throw new IllegalStateException("ngrrd.node.statusReport respondeu " + response.status()
                    + (response.message() != null ? " (" + response.message() + ")" : ""));
        }
    }

    /** Caminho antigo: leitura forte + put do registro inteiro, herdando o que pertence ao admin. */
    private void republishWholeStatus(StorageNodeStatus measured) {
        // Vazio de verdade (nó nunca reportou nada, nem no líder) é o único caso legítimo de assumir ACTIVE por
        // omissão — não é "a réplica", é a confirmação forte de que não há histórico algum.
        Optional<StorageNodeStatus> strong = catalog.nodeStatusStrong(nodeId);
        catalog.putNodeStatus(NodeStatusReport.from(measured).mergeInto(strong));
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
    public void close() {
        ScheduledFuture<?> current = task;
        if (current != null) {
            current.cancel(false);
        }
        ScheduledFuture<?> retry = pendingRetry;
        if (retry != null) {
            retry.cancel(false);
        }
        // (Refuter r2, BAIXO) shutdown() graciosa, não shutdownNow(): um tick em andamento nesta thread
        // pode estar no meio de uma operação de I/O sobre o BlobVolume (ex.: registry.closeIdle() ou
        // publishMetrics() tocando um FileChannel) — interrompê-la à força fecha esse canal por baixo
        // (ClosedByInterruptException) e loga SEVERE, mesmo o volume ainda sendo perfeitamente válido
        // (NgrrdStorageNode.close() chama isto ANTES de fechar o volume, de propósito — ver seu
        // Javadoc). Esperar o tick terminar sozinho evita o barulho; só recorre a shutdownNow() como
        // último caso, se a espera graciosa estourar o prazo.
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.log(Level.WARNING, "Scheduler do status reporter do nó " + nodeId + " não parou em 5s "
                        + "de forma graciosa — forçando");
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // MÉDIO-B: o executor de publicação é encerrado separadamente — pode estar bloqueado dentro de
        // catalog.putNodeStatus (ver Javadoc da classe: até 5×requestTimeout sem líder, limitação do
        // core) mais tempo do que o scheduler de manutenção jamais ficaria; mesmo protocolo gracioso
        // antes de forçar.
        publisherExecutor.shutdown();
        try {
            if (!publisherExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.log(Level.WARNING, "Executor de publicação de status do nó " + nodeId + " não parou em 5s "
                        + "de forma graciosa — forçando");
                publisherExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
