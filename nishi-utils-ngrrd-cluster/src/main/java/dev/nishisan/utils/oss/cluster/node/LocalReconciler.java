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
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReconcileResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsResponse;
import dev.nishisan.utils.oss.cluster.rpc.CancellableRpc;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Reconciles the local volume with authoritative placements. Unplaced data is quarantined
 * and preserved until an explicit administrator action. It never automatically adopts it.
 * Stale migration copies require a confirmed live owner, a grace interval and two cycles
 * before collection. Open handles and local migrations are preserved.
 */
public final class LocalReconciler implements StagedClose, LeadershipListener {

    private static final Logger LOGGER = Logger.getLogger(LocalReconciler.class.getName());

    /** Teto de adoções (chamadas {@code PLACE}) por ciclo — seção 2 da spec do M4. */

    private static final int STABLE_TICKS_REQUIRED = 2;
    private static final Duration STABLE_POLL_INTERVAL = Duration.ofMillis(200L);
    private static final Duration STABLE_AWAIT_TIMEOUT = Duration.ofSeconds(30L);
    /** Teto da espera do {@link #close()} pelo ciclo em curso. */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5L);
    /** MÉDIO-7: chave sintética usada só para confirmar que uma leitura FORTE ao líder é possível. */
    private static final String STABLE_PROBE_KEY = "__ngrrd_reconciler_probe__";
    /**
     * Idade a partir da qual uma cópia marcada retida pela guarda de entrega (§5.8, A4.1) entra no alerta periódico
     * {@code NGRRD_CUSTODY_COPY_RETAINED_STALE}.
     */
    public static final Duration RETAINED_STALE_AFTER = Duration.ofHours(1);
    /** Intervalo mínimo entre dois alertas {@code NGRRD_CUSTODY_COPY_RETAINED_STALE} do nó. */
    public static final Duration RETAINED_STALE_LOG_INTERVAL = Duration.ofMinutes(10);
    /** Quantas séries de exemplo o alerta periódico cita. */
    private static final int RETAINED_STALE_SAMPLES = 5;

    /** Cópia marcada retida pela guarda de entrega: a marca que a reteve e desde quando. */
    private record RetainedCopy(long cededTag, long sinceMs) {
    }

    /** Resultado de um ciclo de reconciliação — ver Javadoc da classe. */
    public record ReconcileReport(int adopted, int orphansDeleted, int unplaced, int missing, long durationMs,
            int forgottenPruned) {

        static final ReconcileReport EMPTY = new ReconcileReport(0, 0, 0, 0, 0L, 0);

        /** Assinatura anterior à 8.6.0, sem {@code forgottenPruned} (zerado). */
        public ReconcileReport(int adopted, int orphansDeleted, int unplaced, int missing, long durationMs) {
            this(adopted, orphansDeleted, unplaced, missing, durationMs, 0);
        }
    }

    private final BlobVolume volume;
    private final CatalogView catalog;
    private final CancellableRpc rpc;
    private final SeriesHandleRegistry registry;
    private final String self;
    private final String seriesObjectPrefix;
    private final Duration orphanGrace;
    private final Duration reconcileInterval;
    private final BooleanSupplier leaderSupplier;
    private final Clock clock;
    private final ScheduledExecutorService scheduler;

    private final AtomicBoolean running = new AtomicBoolean(false);
    /** ALTO-1(d): nenhum ciclo apaga nada antes do segundo — protege o primeiro reporte após um restart. */
    private volatile boolean firstCycleDone = false;
    /** Unplaced objects stay exempt; explicit adoption clears this after the durable state becomes ACTIVE. */
    private final Set<String> unplacedExempt = ConcurrentHashMap.newKeySet();
    private volatile ReconcileReport lastReport = ReconcileReport.EMPTY;
    private volatile ScheduledFuture<?> periodicTask;
    /**
     * Ligado por {@link #close()}: {@link #awaitCatalogStable} sai na hora (MÉDIO-C) e o ciclo em curso para antes da
     * próxima gravação (quarentena no journal, exclusão no volume).
     */
    private volatile boolean closed = false;
    /** Aberto por {@link #close()}: acorda a espera de {@link #awaitCatalogStable} sem interromper a thread. */
    private final CountDownLatch closing = new CountDownLatch(1);
    /** Se a espera do {@link #closeWithin(CloseBudget)} já foi feita. */
    private volatile boolean closeAwaited;
    private volatile Duration closeTimeout = CLOSE_TIMEOUT;
    /** Trabalho da custódia (8.16.0): resolvedor da marca e limpeza de cópias com reivindicação; pode ser nulo. */
    private volatile CustodyWorker custodyWorker;
    /** Cópias marcadas que a guarda de entrega (§5.8) reteve; gauge {@code custody.retainedMarkedCopies}. */
    private final Map<String, RetainedCopy> retainedMarked = new ConcurrentHashMap<>();
    /** Último alerta {@code NGRRD_CUSTODY_COPY_RETAINED_STALE}; {@code -1} = nenhum ainda. */
    private volatile long retainedStaleLoggedAtMs = -1L;
    /** Prazo de cada prova de entrega ({@code SERIES_CUSTODY}) da guarda: {@code placementInspectTimeout} do nó. */
    private volatile Duration custodyProofTimeout = Duration.ofSeconds(2);

    /** Liga o trabalho da custódia (8.16.0). */
    public void custodyWorker(CustodyWorker worker) {
        this.custodyWorker = worker;
    }

    /**
     * Prazo de cada prova de entrega da guarda ({@code placementInspectTimeout}, como as demais inspeções): a prova
     * roda num laço sequencial sobre as séries do volume, e um dono lento não pode segurar o ciclo pelo
     * {@code requestTimeout} inteiro a cada cópia marcada.
     */
    public void custodyProofTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) throw new IllegalArgumentException("timeout deve ser > 0");
        this.custodyProofTimeout = timeout;
    }

    public LocalReconciler(BlobVolume volume, CatalogView catalog, ClusterRpc rpc, SeriesHandleRegistry registry,
            String self, String seriesObjectPrefix, Duration orphanGrace, Duration reconcileInterval,
            BooleanSupplier leaderSupplier, Clock clock) {
        this.volume = Objects.requireNonNull(volume, "volume");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.rpc = new CancellableRpc(rpc);
        this.registry = Objects.requireNonNull(registry, "registry");
        this.self = Objects.requireNonNull(self, "self");
        this.seriesObjectPrefix = Objects.requireNonNull(seriesObjectPrefix, "seriesObjectPrefix");
        this.orphanGrace = Objects.requireNonNull(orphanGrace, "orphanGrace");
        this.reconcileInterval = Objects.requireNonNull(reconcileInterval, "reconcileInterval");
        this.leaderSupplier = Objects.requireNonNull(leaderSupplier, "leaderSupplier");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "ngrrd-local-reconciler");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** Snapshot do último ciclo concluído (para {@code NodeMetricsSnapshot}). */
    public ReconcileReport lastReport() {
        return lastReport;
    }

    /** Agenda a primeira reconciliação (após a convergência do catálogo) e as seguintes a cada {@code reconcileInterval}. */
    public void start() {
        scheduler.execute(() -> {
            awaitCatalogStable();
            // MÉDIO-C: se close() já rodou enquanto isto esperava em awaitCatalogStable, não continua —
            // nem para um ciclo inicial, nem tentando agendar no scheduler já encerrado (o que só
            // produziria um RejectedExecutionException sem função nenhuma).
            if (closed) {
                return;
            }
            runOnceSafely();
            if (closed) {
                return;
            }
            try {
                periodicTask = scheduler.scheduleWithFixedDelay(this::runOnceSafely, reconcileInterval.toMillis(),
                        reconcileInterval.toMillis(), TimeUnit.MILLISECONDS);
            } catch (RuntimeException e) {
                LOGGER.log(Level.FINE, "Não foi possível agendar o ciclo periódico do reconciliador do nó "
                        + self + " (fechado?)", e);
            }
        });
    }

    @Override
    public void onLeaderChanged(NodeId newLeader) {
        if (!closed && leaderSupplier.getAsBoolean()) {
            scheduler.execute(this::runOnceSafely);
        }
    }

    private void runOnceSafely() {
        // m4: nunca deixa uma tarefa periódica/disparada por evento escapar com Throwable não tratado
        // (mesmo padrão de NodeStatusReporter#tick / MigrationCoordinator#onLeaderChanged).
        if (closed || !running.compareAndSet(false, true)) {
            return;
        }
        try {
            lastReport = reconcileOnce();
        } catch (Throwable t) {
            LOGGER.log(Level.SEVERE, "Falha inesperada num ciclo de reconciliação local", t);
        } finally {
            running.set(false);
        }
    }

    /**
     * Executa um ciclo de reconciliação síncrono e devolve o relatório — método público principal para
     * testes; a agenda de produção passa por {@link #start()}. Marca o fim do "primeiro ciclo" (ALTO-1
     * d) incondicionalmente ao retornar, mesmo se este ciclo não apagou nada por outro motivo.
     */
    public ReconcileReport reconcileOnce() {
        long startedAt = clock.millis();
        boolean allowDelete = firstCycleDone;
        int adopted = 0; // Kept in the public report for compatibility; adoption is administrative.
        int orphansDeleted = 0;
        int unplaced = 0;
        int missing = 0;

        Map<String, SeriesPlacement> placements = catalog.placementsLocal();
        List<String> seriesKeys = seriesKeysInVolume();
        for (String seriesKey : seriesKeys) {
            if (closed) {
                break;
            }
            if (registry.isMigrating(seriesKey)) {
                // Preserve local migrations; unplaced open handles are still quarantined below.
                continue;
            }
            SeriesPlacement placement = placements.get(seriesKey);
            if (placement == null) {
                // A lost/restored catalog must never turn surviving data into automatic deletion.
                // Failure of the strong read leaves the object untouched and unknown.
                try {
                    Optional<SeriesPlacement> strong = catalog.placementStrong(seriesKey);
                    if (closed) {
                        break;
                    }
                    if (strong.isEmpty()) {
                        unplaced++;
                        unplacedExempt.add(seriesKey);
                        if (registry.lifecycle() != null) registry.lifecycle().inspect(seriesKey);
                        else LOGGER.warning("NGRRD_SERIES_QUARANTINED série=" + seriesKey + " nó=" + self
                                + " ação='ngrrd-admin reconcile " + self + " --adopt'");
                        continue;
                    }
                    placement = strong.get();
                } catch (RuntimeException e) {
                    LOGGER.log(Level.FINE, "Unknown placement; preserving " + seriesKey, e);
                    continue;
                }
            }
            if (registry.lifecycle() != null) {
                var state = registry.lifecycle().journal().get(seriesKey);
                if (state != null && state.phase() == SeriesLifecycleJournal.Phase.ACTIVE
                        && !state.generationId().equals(placement.generationId())) {
                    try { registry.lifecycle().inspect(seriesKey); }
                    catch (RuntimeException unknown) { continue; }
                    state = registry.lifecycle().journal().get(seriesKey);
                }
                if (state != null && state.phase() == SeriesLifecycleJournal.Phase.ACTIVE) unplacedExempt.remove(seriesKey);
            }
            if (registry.isOpen(seriesKey) || placement.deletion() != null
                    || (registry.lifecycle() != null && registry.lifecycle().journal().get(seriesKey) != null
                    && registry.lifecycle().journal().get(seriesKey).phase() == SeriesLifecycleJournal.Phase.QUARANTINED)) continue;
            if (placement.state() == PlacementState.MIGRATING) {
                // Origem ou destino de uma migração em curso — o coordenador resolve, nada a fazer aqui.
                continue;
            }
            SeriesLifecycleJournal.Entry custodyEntry = registry.lifecycle() == null ? null
                    : registry.lifecycle().journal().get(seriesKey);
            if (placement.isOwnedBy(self)) {
                // ACTIVE em self: já correto. Com marca "cedida" (§5.8), o resolvedor decide.
                if (SeriesLifecycleService.custodyBlocks(custodyEntry)) requestResolution(seriesKey);
                continue;
            }
            if (holdsClaim(custodyEntry)) {
                // N4 (§5.8): cópia com reivindicação de custódia e o forte noutro dono nunca é apagada aqui. A limpeza
                // exige a prova da origem, e o líder confere a cadeia.
                CustodyWorker worker = custodyWorker;
                if (worker != null) worker.claimCleanup(seriesKey, custodyEntry.custody().inTag());
                requestLeaderReconcile(seriesKey);
                continue;
            }
            // Candidata a órfã (ACTIVE noutro dono, segundo a visão em lote do início do ciclo).
            if (unplacedExempt.contains(seriesKey)) {
                continue;
            }
            if (!allowDelete) {
                // First cycle never collects migration remnants.
                continue;
            }
            // ALTO-1(b): revalida com leitura FORTE, não a visão em lote já obsoleta por definição (o
            // ciclo pode levar tempo, e o próprio ato de reconciliar não pode confiar em cache próprio).
            Optional<SeriesPlacement> strongOpt = safePlacementStrong(seriesKey);
            if (strongOpt.isEmpty()) {
                continue;
            }
            SeriesPlacement strong = strongOpt.get();
            if (strong.state() != PlacementState.ACTIVE || strong.isOwnedBy(self)) {
                // Divergiu da visão em lote (já não é mais uma órfã, ou voltou a ser nossa) — não apaga.
                continue;
            }
            long ageMs = clock.millis() - strong.updatedAtEpochMs();
            if (ageMs <= orphanGrace.toMillis()) {
                continue;
            }
            // ALTO-1(c): só apaga se o dono forte confirmar que de fato possui o objeto.
            if (!confirmExistsAtOwner(strong.ownerNodeId(), seriesKey)) {
                continue;
            }
            // A4.1 (§5.8): com marca, só apaga com a prova de entrega no dono forte, que tem de ser o cededTo. O
            // catálogo forte pode ter regredido (líder novo atrasado), e a cópia marcada pode ser a única atual.
            long markTag = custodyEntry != null && custodyEntry.marked() ? custodyEntry.custody().cededTag() : 0L;
            if (markTag != 0L) {
                String missingProof = missingDeliveryProof(strong, seriesKey, custodyEntry);
                if (missingProof != null) {
                    retainMarkedCopy(seriesKey, strong, custodyEntry.custody(), missingProof);
                    continue;
                }
            }
            if (!deleteOrphanUnderStripe(seriesKey, strong, markTag)) {
                continue;
            }
            retainedMarked.remove(seriesKey);
            orphansDeleted++;
            LOGGER.log(Level.INFO, "NGRRD_RECONCILE_ORPHAN_DELETED série=" + seriesKey + " dono=" + strong.ownerNodeId());
        }

        if (closed) {
            // Fechamento no meio do ciclo: relatório parcial, sem as etapas seguintes nem o fim do primeiro ciclo.
            return new ReconcileReport(adopted, orphansDeleted, unplaced, missing, clock.millis() - startedAt);
        }

        // Catálogo ACTIVE em self, mas ausente do volume: nunca inventa dados, só loga e conta.
        for (Map.Entry<String, SeriesPlacement> entry : placements.entrySet()) {
            SeriesPlacement placement = entry.getValue();
            if (placement.state() == PlacementState.ACTIVE && placement.isOwnedBy(self)
                    && !volume.storage().exists(objectKey(entry.getKey()))) {
                missing++;
                if (registry.lifecycle() != null && SeriesLifecycleService.custodyBlocks(
                        registry.lifecycle().journal().get(entry.getKey()))) {
                    requestResolution(entry.getKey()); // marca sem objeto com ACTIVE(self): o líder faz o reflip
                }
                LOGGER.log(Level.SEVERE, "MISSING_SERIES série=" + entry.getKey() + " — ACTIVE no catálogo local "
                        + "mas ausente do volume");
            }
        }

        // Issue #174: marcas de esquecida de séries cuja réplica local já mostra outro dono não protegem
        // mais nada (ver SeriesHandleRegistry#pruneForgotten) — sem placement local não há sinal de
        // convergência e a marca fica. Lê a réplica na hora, não o snapshot do início do ciclo: uma série
        // que saiu deste nó durante um ciclo longo não pode perder a marca por uma foto anterior.
        int forgottenPruned = registry.pruneForgotten(seriesKey -> catalog.placementLocal(seriesKey)
                .filter(placement -> !placement.isOwnedBy(self))
                .isPresent());

        pruneRetainedMarked();
        alertStaleRetainedMarked();

        firstCycleDone = true;
        long durationMs = clock.millis() - startedAt;
        ReconcileReport report = new ReconcileReport(adopted, orphansDeleted, unplaced, missing, durationMs,
                forgottenPruned);
        LOGGER.log(Level.INFO, () -> "NGRRD_RECONCILE nodeId=" + self + " adopted=" + report.adopted()
                + " orphansDeleted=" + report.orphansDeleted() + " unplaced=" + report.unplaced()
                + " missing=" + report.missing() + " forgottenPruned=" + report.forgottenPruned()
                + " durationMs=" + report.durationMs());
        return report;
    }

    /**
     * E4 (8.16.0, §5.8): o delete da cópia órfã roda sob o stripe da chave. Sob o stripe, reconfere o placement forte
     * (leitura do mapa do líder, que não toma stripe), a custódia (com marca, só com {@code ACTIVE(outro)}; com
     * reivindicação sem marca, nunca), {@code isOpen} e {@code isMigrating}, e sobe o {@code writeCount} da chave, o
     * que restaura a premissa da I7 para o resolvedor. Equivale a {@link #deleteOrphanUnderStripe(String,
     * SeriesPlacement, long)} sem marca esperada.
     *
     * @return {@code true} se apagou
     */
    boolean deleteOrphanUnderStripe(String seriesKey, SeriesPlacement expected) {
        return deleteOrphanUnderStripe(seriesKey, expected, 0L);
    }

    /**
     * Como {@link #deleteOrphanUnderStripe(String, SeriesPlacement)}, e reconfere sob o stripe que a marca local é a
     * mesma da prova de entrega feita fora dele ({@code expectedMark}; {@code 0} = sem marca). Marca trocada, liberada
     * ou criada depois da prova não apaga: o próximo ciclo decide sobre o estado novo.
     *
     * @return {@code true} se apagou
     */
    boolean deleteOrphanUnderStripe(String seriesKey, SeriesPlacement expected, long expectedMark) {
        try (var guard = CoordinationLocks.acquire(registry.operationLock(seriesKey))) {
            Optional<SeriesPlacement> strong = safePlacementStrong(seriesKey);
            if (closed || strong.isEmpty() || strong.get().state() != PlacementState.ACTIVE || strong.get().isOwnedBy(self)
                    || strong.get().deletion() != null || !strong.get().ownerNodeId().equals(expected.ownerNodeId())
                    || !strong.get().generationId().equals(expected.generationId())) {
                return false;
            }
            if (registry.isOpen(seriesKey) || registry.isMigrating(seriesKey)) {
                return false;
            }
            SeriesLifecycleJournal.Entry entry = registry.lifecycle() == null ? null
                    : registry.lifecycle().journal().get(seriesKey);
            if (holdsClaim(entry)) {
                return false;
            }
            long markNow = entry != null && entry.marked() ? entry.custody().cededTag() : 0L;
            if (markNow != expectedMark) {
                return false;
            }
            volume.storage().delete(objectKey(seriesKey));
            registry.recordObjectWrite(seriesKey);
            return true;
        }
    }

    /**
     * Prova de entrega da cópia marcada (A4.1, §5.8), fora do stripe: o dono forte é o {@code cededTo} da marca e
     * responde {@code SERIES_CUSTODY} (consulta, {@code fenceTag = 0}) com custódia válida na mesma geração, com o
     * objeto presente e com a reivindicação da marca ({@code inTag == cededTag}) ou com ela no nível anterior e outra
     * reivindicação por cima ({@code prevInTag == cededTag} e {@code inTag != 0}). Falha de RPC nunca prova nada.
     *
     * @return {@code null} com a prova completa; senão o motivo da falta, para o log
     */
    private String missingDeliveryProof(SeriesPlacement strong, String seriesKey, SeriesLifecycleJournal.Entry entry) {
        SeriesLifecycleJournal.Custody mark = entry.custody();
        if (!strong.ownerNodeId().equals(mark.cededTo())) {
            return "donoDiferenteDoCededTo";
        }
        SeriesCustodyResponse response;
        try {
            response = rpc.call(NodeId.of(strong.ownerNodeId()), Commands.SERIES_CUSTODY,
                    new SeriesCustodyRequest(seriesKey, entry.generationId(), 0L), SeriesCustodyResponse.class,
                    custodyProofTimeout);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "SERIES_CUSTODY falhou para " + seriesKey + " em " + strong.ownerNodeId()
                    + " — cópia marcada mantida", e);
            return "custódiaInalcançável";
        }
        if (response == null || !response.custodyValid()) {
            return "custódiaInválida";
        }
        if (!Objects.equals(entry.generationId(), response.generationId())) {
            return "geraçãoDiferente";
        }
        if (!response.objectPresent()) {
            return "semObjeto";
        }
        boolean claimed = response.inTag() == mark.cededTag()
                || (response.prevInTag() == mark.cededTag() && response.inTag() != 0L);
        return claimed ? null : "semReivindicaçãoDaMarca";
    }

    /** Registra a cópia marcada retida; loga {@code NGRRD_CUSTODY_COPY_RETAINED} só na entrada (ou com marca nova). */
    private void retainMarkedCopy(String seriesKey, SeriesPlacement strong, SeriesLifecycleJournal.Custody mark,
            String reason) {
        RetainedCopy previous = retainedMarked.get(seriesKey);
        if (previous != null && previous.cededTag() == mark.cededTag()) {
            LOGGER.log(Level.FINE, () -> "Cópia marcada de " + seriesKey + " segue retida: " + reason);
            return;
        }
        retainedMarked.put(seriesKey, new RetainedCopy(mark.cededTag(), clock.millis()));
        LOGGER.warning("NGRRD_CUSTODY_COPY_RETAINED série=" + seriesKey + " nó=" + self + " dono="
                + strong.ownerNodeId() + " tag=" + mark.cededTag() + " cededTo=" + mark.cededTo() + " motivo=" + reason
                + " ação='cópia marcada mantida sem prova de entrega no dono forte'");
    }

    /**
     * Tira do gauge as cópias que já não estão retidas pela guarda: objeto fora do volume, marca liberada ou trocada, ou
     * série de volta a este nó (aí é o resolvedor que decide, e {@code custody.stuck} conta).
     */
    private void pruneRetainedMarked() {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        for (Map.Entry<String, RetainedCopy> retained : retainedMarked.entrySet()) {
            String seriesKey = retained.getKey();
            SeriesLifecycleJournal.Entry entry = lifecycle == null ? null : lifecycle.journal().get(seriesKey);
            boolean sameMark = entry != null && entry.marked()
                    && entry.custody().cededTag() == retained.getValue().cededTag();
            boolean ownedHere = catalog.placementLocal(seriesKey).filter(p -> p.isOwnedBy(self)).isPresent();
            if (!sameMark || ownedHere || !volume.storage().exists(objectKey(seriesKey))) {
                retainedMarked.remove(seriesKey, retained.getValue());
            }
        }
    }

    /**
     * Alerta periódico e limitado por taxa (um por {@link #RETAINED_STALE_LOG_INTERVAL} no nó) das cópias marcadas
     * retidas há mais de {@link #RETAINED_STALE_AFTER}. A saída é o {@code ngrrd-admin custody <nó> --release
     * <série>}, antes de qualquer {@code reconcile --adopt}/{@code --purge-orphans}.
     */
    private void alertStaleRetainedMarked() {
        long now = clock.millis();
        long last = retainedStaleLoggedAtMs;
        if (last >= 0L && now - last < RETAINED_STALE_LOG_INTERVAL.toMillis()) {
            return;
        }
        int stale = 0;
        long oldestMs = 0L;
        List<String> samples = new ArrayList<>();
        for (Map.Entry<String, RetainedCopy> retained : retainedMarked.entrySet()) {
            long ageMs = now - retained.getValue().sinceMs();
            if (ageMs <= RETAINED_STALE_AFTER.toMillis()) {
                continue;
            }
            stale++;
            oldestMs = Math.max(oldestMs, ageMs);
            if (samples.size() < RETAINED_STALE_SAMPLES) {
                samples.add(retained.getKey());
            }
        }
        if (stale == 0) {
            return;
        }
        retainedStaleLoggedAtMs = now;
        LOGGER.warning("NGRRD_CUSTODY_COPY_RETAINED_STALE nó=" + self + " séries=" + stale + " idadeMaxMs=" + oldestMs
                + " exemplos=" + samples + " ação='conferir a cadeia e liberar com ngrrd-admin custody " + self
                + " --release <série> antes de reconcile --adopt/--purge-orphans'");
    }

    /** Métricas de custódia do reconciliador: {@code custody.retainedMarkedCopies}. */
    public Map<String, Long> custodyMetrics() {
        return Map.of("custody.retainedMarkedCopies", (long) retainedMarked.size());
    }

    /** Reivindicação de holder sem marca: a cópia só sai com prova positiva (N4). */
    private static boolean holdsClaim(SeriesLifecycleJournal.Entry entry) {
        return entry != null && entry.custodyValid() && !entry.marked() && entry.custody().inTag() != 0L;
    }

    private void requestResolution(String seriesKey) {
        if (registry.lifecycle() != null) registry.lifecycle().requestCustodyResolution(seriesKey);
    }

    private void requestLeaderReconcile(String seriesKey) {
        Optional<NodeId> leader = rpc.leaderId();
        if (leader.isEmpty()) return;
        try {
            CustodyReconcileResponse ignored = rpc.call(leader.get(), Commands.CUSTODY_RECONCILE,
                    new CustodyReconcileRequest(List.of(seriesKey)), CustodyReconcileResponse.class);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Falha ao pedir a reconciliação de custódia de " + seriesKey + " ao líder", e);
        }
    }

    /** {@link CatalogView#placementStrong}, mas nunca lança — falha vira {@link Optional#empty()} (não apaga). */
    private Optional<SeriesPlacement> safePlacementStrong(String seriesKey) {
        try {
            return catalog.placementStrong(seriesKey);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "placementStrong falhou para " + seriesKey + " — não apagando por precaução", e);
            return Optional.empty();
        }
    }

    /**
     * ALTO-1(c): pergunta a {@code ownerNodeId} (o dono forte) se ele possui fisicamente o objeto da
     * série. Qualquer falha/timeout do RPC devolve {@code false} — "não confirmado" nunca autoriza apagar.
     */
    private boolean confirmExistsAtOwner(String ownerNodeId, String seriesKey) {
        try {
            SeriesExistsResponse response = rpc.call(NodeId.of(ownerNodeId), Commands.SERIES_EXISTS,
                    new SeriesExistsRequest(seriesKey), SeriesExistsResponse.class);
            return response.exists();
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "SERIES_EXISTS falhou para " + seriesKey + " em " + ownerNodeId
                    + " — não apagando por precaução (timeout/indisponibilidade)", e);
            return false;
        }
    }

    /** Chaves de série presentes no volume, decodificadas pela convenção de {@link #seriesObjectPrefix}. */
    private List<String> seriesKeysInVolume() {
        return volume.storage().list(SeriesObjectKeys.prefixWithSlash(seriesObjectPrefix)).stream()
                .map(objectKey -> SeriesObjectKeys.seriesKeyOf(objectKey, seriesObjectPrefix))
                .flatMap(Optional::stream)
                .toList();
    }

    private String objectKey(String seriesKey) {
        return SeriesObjectKeys.objectKey(seriesObjectPrefix, seriesKey);
    }

    private void awaitCatalogStable() {
        long deadline = clock.millis() + STABLE_AWAIT_TIMEOUT.toMillis();
        int stableTicks = 0;
        int lastSize = -1;
        while (!closed && clock.millis() < deadline) {
            boolean leaderPresent = rpc.leaderId().isPresent();
            boolean strongOk = leaderPresent && strongProbeSucceeds();
            int size = catalog.placementsLocal().size();
            if (leaderPresent && strongOk && size == lastSize) {
                stableTicks++;
                if (stableTicks >= STABLE_TICKS_REQUIRED) {
                    return;
                }
            } else if (leaderPresent && strongOk) {
                lastSize = size;
                stableTicks = 1;
            } else {
                lastSize = -1;
                stableTicks = 0;
            }
            pause(STABLE_POLL_INTERVAL);
        }
    }

    private boolean strongProbeSucceeds() {
        try {
            catalog.placementStrong(STABLE_PROBE_KEY);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** Espera {@code duration}, ou menos se o reconciliador fechar. */
    private void pause(Duration duration) {
        try {
            closing.await(Math.max(1L, duration.toMillis()), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Encerra sem interromper gravação. O ciclo grava na própria thread: a quarentena vai ao journal de lifecycle e a
     * exclusão de uma órfã ao WAL do volume, e uma interrupção ali (ou pendente quando a gravação começa) fecha o canal para
     * o nó inteiro. Por isso não há {@code shutdownNow()}: sinaliza a parada, conferida antes de cada série e de cada
     * exclusão, acorda a pausa de {@link #awaitCatalogStable} (MÉDIO-C: não espera o {@link #STABLE_AWAIT_TIMEOUT}
     * inteiro) e a espera por outro nó ({@link CancellableRpc}). Uma leitura forte do catálogo já em curso não é
     * cancelada: sem líder, ela segura o ciclo até o próprio timeout. A inspeção que já leu o catálogo ainda grava a
     * quarentena depois do sinal, com o journal aberto, ou falha sem efeito se ele já fechou. O {@link #close()} espera o
     * ciclo em curso até {@link #CLOSE_TIMEOUT}; um ciclo que passe do limite sai na próxima checagem.
     */
    @Override
    public void signalClose() {
        if (closed) {
            return;
        }
        closed = true;
        closing.countDown();
        rpc.cancel();
        ScheduledFuture<?> task = periodicTask;
        if (task != null) {
            task.cancel(false);
        }
        scheduler.shutdown();
    }

    @Override
    public void closeWithin(CloseBudget budget) {
        if (closeAwaited) {
            return;
        }
        closeAwaited = true;
        signalClose();
        budget.await(scheduler, closeTimeout, LOGGER, "Reconciliador local do nó " + self);
    }

    @Override
    public void close() {
        closeWithin(new CloseBudget(closeTimeout));
    }

    /** Gancho de teste: teto da espera do {@link #close()}. */
    void closeTimeoutForTests(Duration timeout) {
        this.closeTimeout = Objects.requireNonNull(timeout, "timeout");
    }
}
