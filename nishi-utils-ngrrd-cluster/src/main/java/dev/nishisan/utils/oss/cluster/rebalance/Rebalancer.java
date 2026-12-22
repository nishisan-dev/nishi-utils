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

package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.LeadershipListener;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.PlacementRequestHandler;
import dev.nishisan.utils.oss.cluster.placement.DestinationEligibility;
import dev.nishisan.utils.oss.cluster.placement.PlacementRules;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator.MigrationResult;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import java.io.Closeable;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Dispara ciclos de rebalanceamento no líder: por agendamento
 * ({@code rebalanceInterval}, só enquanto líder), por mudança de membership
 * (com debounce) e por {@code ngrrd.admin.rebalance}. Cada ciclo monta o plano com
 * {@link RebalancePlanner} sobre a visão local do catálogo e submete os
 * movimentos ao {@link MigrationCoordinator}, que já respeita
 * {@code maxConcurrentMigrations} internamente.
 */
public final class Rebalancer implements LeadershipListener, ClusterCoordinator.MembershipListener, Closeable {

    private static final Logger LOGGER = Logger.getLogger(Rebalancer.class.getName());
    private static final Duration MEMBERSHIP_DEBOUNCE = Duration.ofSeconds(5);

    private final CatalogService catalog;
    private final PlacementRequestHandler.LeaderView leaderView;
    private final MigrationCoordinator coordinator;
    private final RebalanceSettings settings;
    private final boolean rebalanceEnabled;
    private final Duration rebalanceInterval;
    private final Duration migrationTimeout;
    private final Clock clock;
    /** Regras de placement deste líder ({@code ngrrd.placement.rules}, issue #167 item 3); nunca {@code null}. */
    private final PlacementRules placementRules;
    private final ScheduledExecutorService scheduler;

    private final AtomicBoolean running = new AtomicBoolean(false);
    /**
     * Exclusões de destino do ciclo anterior (nó → motivo): {@code NGRRD_REBALANCE_DEST_EXCLUDED} sai em
     * INFO só quando o conjunto muda — um nó que segue atrasado repetiria a mesma linha a cada ciclo.
     */
    private volatile Map<String, String> lastExcludedDestinations = Map.of();
    /**
     * Catch-up de {@code ngrrd.nodes} (8.16.0, §4.3.2): a promoção a {@code DRAINED} grava status e só roda
     * com a réplica do líder em dia. Padrão: sempre pronto (testes).
     */
    private volatile BooleanSupplier nodesCaughtUp = () -> true;
    private volatile ScheduledFuture<?> intervalTask;
    private volatile ScheduledFuture<?> debounceTask;

    public Rebalancer(CatalogService catalog, PlacementRequestHandler.LeaderView leaderView,
            MigrationCoordinator coordinator, RebalanceSettings settings, boolean rebalanceEnabled,
            Duration rebalanceInterval, Duration migrationTimeout, Clock clock) {
        this(catalog, leaderView, coordinator, settings, rebalanceEnabled, rebalanceInterval, migrationTimeout, clock,
                PlacementRules.NONE);
    }

    /**
     * @param placementRules regras de placement deste nó ({@code ngrrd.placement.rules}, issue #167 item 3),
     *                       aplicadas ao planejar quando ele é o líder; {@code null} = nenhuma
     */
    public Rebalancer(CatalogService catalog, PlacementRequestHandler.LeaderView leaderView,
            MigrationCoordinator coordinator, RebalanceSettings settings, boolean rebalanceEnabled,
            Duration rebalanceInterval, Duration migrationTimeout, Clock clock, PlacementRules placementRules) {
        this.placementRules = Objects.requireNonNullElse(placementRules, PlacementRules.NONE);
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.leaderView = Objects.requireNonNull(leaderView, "leaderView");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.rebalanceEnabled = rebalanceEnabled;
        this.rebalanceInterval = Objects.requireNonNull(rebalanceInterval, "rebalanceInterval");
        this.migrationTimeout = Objects.requireNonNull(migrationTimeout, "migrationTimeout");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "ngrrd-rebalancer");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Nós que este líder viu em manutenção, para sinalizar a marca perdida por rollback do nó para a 8.15
     * (o reporter antigo republica o status sem os campos de manutenção e a apaga). <b>Memória local ao
     * líder</b>: numa troca de líder a sinalização pode se perder (o novo líder só passa a vigiar o que vê
     * em manutenção a partir do primeiro ciclo dele).
     */
    private final Set<String> maintained = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** O admin marcou {@code nodeId} em manutenção neste líder: passa a vigiar a marca. */
    public void expectMaintenance(String nodeId) {
        maintained.add(nodeId);
    }

    /** {@code --off}/{@code activate} feitos por este líder: a marca sumir é legítimo, não há o que sinalizar. */
    public void forgetMaintenance(String nodeId) {
        maintained.remove(nodeId);
    }

    /**
     * Emite {@code NGRRD_MAINTENANCE_LOST} (WARN, uma vez) quando um nó vigiado perde a marca sem
     * {@code --off}/{@code activate} deste líder e não anuncia {@code node.statusReport} — o nó voltou para
     * uma versão sem suporte a manutenção. Nó removido do catálogo sai da vigilância em silêncio.
     */
    private void detectLostMaintenance(Collection<StorageNodeStatus> nodes) {
        Map<String, StorageNodeStatus> byId = new java.util.HashMap<>();
        nodes.forEach(node -> byId.put(node.nodeId(), node));
        byId.values().stream().filter(StorageNodeStatus::inMaintenance).forEach(n -> maintained.add(n.nodeId()));
        for (String nodeId : List.copyOf(maintained)) {
            StorageNodeStatus status = byId.get(nodeId);
            if (status != null && status.inMaintenance()) {
                continue;
            }
            if (maintained.remove(nodeId) && status != null
                    && !status.advertises(StorageCapabilities.NODE_STATUS_REPORT)) {
                LOGGER.warning("NGRRD_MAINTENANCE_LOST nó=" + nodeId + " motivo=versão sem suporte a manutenção");
            }
        }
    }

    /** Configura a fonte do catch-up de {@code ngrrd.nodes} do líder. */
    public void nodesCatchUp(BooleanSupplier nodesCaughtUp) {
        this.nodesCaughtUp = Objects.requireNonNull(nodesCaughtUp, "nodesCaughtUp");
    }

    @Override
    public void onLeaderChanged(NodeId newLeader) {
        if (leaderView.isLeader()) {
            if (rebalanceEnabled) {
                startSchedule();
            }
        } else {
            cancelSchedule();
        }
    }

    @Override
    public void onMembershipChanged() {
        if (!rebalanceEnabled || !leaderView.isLeader()) {
            return;
        }
        ScheduledFuture<?> previous = debounceTask;
        if (previous != null) {
            previous.cancel(false);
        }
        try {
            debounceTask = scheduler.schedule(this::runCycleIfNotRunning, MEMBERSHIP_DEBOUNCE.toMillis(),
                    TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Não foi possível agendar o rebalanceamento por mudança de membership "
                    + "(scheduler provavelmente encerrado)", e);
        }
    }

    private void startSchedule() {
        if (intervalTask != null) {
            return;
        }
        intervalTask = scheduler.scheduleWithFixedDelay(this::runCycleIfNotRunning, rebalanceInterval.toMillis(),
                rebalanceInterval.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void cancelSchedule() {
        ScheduledFuture<?> current = intervalTask;
        if (current != null) {
            current.cancel(false);
            intervalTask = null;
        }
    }

    /**
     * Resultado síncrono de um disparo imediato ({@code ngrrd.admin.rebalance}).
     *
     * @param planned              movimentos planejados
     * @param started              movimentos submetidos ao {@link MigrationCoordinator}
     * @param excludedDestinations nós excluídos como destino neste ciclo por causa da réplica do catálogo
     *                             (issue #177), com o motivo ({@link CatalogLagGate}); nunca {@code null}
     */
    public record TriggerResult(int planned, int started, Map<String, String> excludedDestinations) {

        public TriggerResult {
            excludedDestinations = Map.copyOf(Objects.requireNonNullElse(excludedDestinations, Map.of()));
        }

        /** Resultado sem exclusões de destino. */
        public TriggerResult(int planned, int started) {
            this(planned, started, Map.of());
        }
    }

    /**
     * Plano de um ciclo e os destinos que ficaram de fora dele.
     *
     * @param moves                movimentos, na ordem de submissão
     * @param excludedDestinations nó → motivo da exclusão como destino
     */
    private record CyclePlan(List<Move> moves, Map<String, String> excludedDestinations) {
    }

    /**
     * Dispara um ciclo imediatamente, independente de {@code rebalanceEnabled} — usado por
     * {@code ngrrd.admin.rebalance}. Planeja e submete de forma síncrona, mas NÃO bloqueia esperando as
     * migrações completarem — {@code ngrrd.admin.rebalance} responde "planned/started" na hora; se um
     * ciclo já está em andamento, não planeja um novo (devolve 0/0).
     *
     * <p>Achado dos MÉDIOS do Refuter: {@code running} marcava "em andamento" só até o laço de {@code
     * submit} terminar — no instante seguinte já liberava, enquanto as migrações submetidas ainda
     * corriam em segundo plano. Um ciclo agendado (ou outro {@code ngrrd.admin.rebalance}) podia então
     * montar um plano NOVO por cima de migrações ainda em curso, no mesmo ou em nós adjacentes.
     * {@code running} agora só volta a {@code false} quando o ciclo termina de verdade — todas as
     * migrações resolvidas, ou {@code migrationTimeout} esgotado — sem bloquear esta chamada: a espera é
     * feita via {@link CompletableFuture#allOf} com {@link CompletableFuture#orTimeout}, cujo callback
     * roda na thread que completar o último future (do pool {@code ngrrd-migration-coord}), não numa
     * thread dedicada parada à toa.</p>
     */
    public TriggerResult triggerNow() {
        if (!running.compareAndSet(false, true)) {
            return new TriggerResult(0, 0);
        }
        // (Refuter r2, BAIXO) try/finally cobrindo TUDO que pode lançar antes de running virar
        // responsabilidade do allOf/orTimeout assíncrono: buildPlan() (leitura do catálogo) e
        // coordinator.migrate() (pode lançar RejectedExecutionException se o pool de migração já foi
        // fechado, ex.: node.close() correndo ao mesmo tempo). Sem isto, uma exceção aqui deixava
        // running=true para sempre, travando todo ciclo futuro (agendado ou outro
        // ngrrd.admin.rebalance) — pior que o defeito original.
        try {
            CyclePlan cyclePlan = buildPlan();
            List<Move> plan = cyclePlan.moves();
            if (plan.isEmpty()) {
                // Nada para mover agora — ainda assim pode haver um nó DRAINING já vazio (ex.: um
                // segundo drain() sobre um nó que só tinha séries MIGRATING da vez anterior) esperando
                // a promoção a DRAINED; ver Javadoc de promoteDrainedNodes().
                promoteDrainedNodes();
                running.set(false);
                return new TriggerResult(0, 0, cyclePlan.excludedDestinations());
            }
            List<CompletableFuture<MigrationResult>> futures = plan.stream()
                    // Ao contrário de runCycle() (ciclo agendado, que loga um resumo agregado ao esperar
                    // os futures), aqui cada movimento loga o próprio desfecho assim que resolve — sem
                    // isso, um SKIPPED/FAILED silencioso (ex.: perda de liderança bem no início de
                    // runMigration, que não loga nada por si só) ficava invisível até o cliente perceber
                    // o sintoma bem mais tarde (ex.: imagem nunca apagada na origem).
                    .map(move -> coordinator.migrate(move.seriesKey(), move.src(), move.dst())
                            .whenComplete((result, error) -> logMoveOutcome(move, result, error)))
                    .toList();
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .orTimeout(migrationTimeout.toMillis(), TimeUnit.MILLISECONDS)
                    .whenComplete((ignoredValue, ignoredError) -> {
                        promoteDrainedNodes();
                        running.set(false);
                    });
            return new TriggerResult(plan.size(), plan.size(), cyclePlan.excludedDestinations());
        } catch (RuntimeException e) {
            running.set(false);
            throw e;
        }
    }

    private void logMoveOutcome(Move move, MigrationResult result, Throwable error) {
        if (error != null) {
            LOGGER.log(Level.WARNING, "NGRRD_REBALANCE_MOVE série=" + move.seriesKey() + " " + move.src() + "->"
                    + move.dst() + " falhou com exceção não tratada", error);
            return;
        }
        switch (result.outcome()) {
            case COMPLETED -> LOGGER.log(Level.FINE, "NGRRD_REBALANCE_MOVE série=" + move.seriesKey() + " "
                    + move.src() + "->" + move.dst() + " COMPLETED em " + result.durationMs() + "ms");
            case SKIPPED, FAILED -> LOGGER.log(Level.WARNING, "NGRRD_REBALANCE_MOVE série=" + move.seriesKey() + " "
                    + move.src() + "->" + move.dst() + " " + result.outcome() + ": " + result.reason());
        }
    }

    private void runCycleIfNotRunning() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        try {
            runCycle();
        } catch (RuntimeException e) {
            if (e instanceof RejectedExecutionException && coordinator.isClosed()) {
                LOGGER.log(Level.FINE, "Ciclo de rebalanceamento abandonado: o nó está fechando", e);
            } else {
                LOGGER.log(Level.SEVERE, "Falha inesperada num ciclo de rebalanceamento", e);
            }
        } finally {
            running.set(false);
        }
    }

    private void runCycle() {
        if (!leaderView.isLeader()) {
            return;
        }
        List<Move> plan = buildPlan().moves();
        if (plan.isEmpty()) {
            promoteDrainedNodes();
            return;
        }
        List<CompletableFuture<MigrationResult>> futures = plan.stream()
                .map(move -> coordinator.migrate(move.seriesKey(), move.src(), move.dst()))
                .toList();

        long deadline = clock.millis() + migrationTimeout.toMillis();
        int completed = 0;
        int failed = 0;
        int skipped = 0;
        for (CompletableFuture<MigrationResult> future : futures) {
            long remainingMs = Math.max(0L, deadline - clock.millis());
            try {
                MigrationResult result = future.get(remainingMs, TimeUnit.MILLISECONDS);
                switch (result.outcome()) {
                    case COMPLETED -> completed++;
                    case SKIPPED -> skipped++;
                    case FAILED -> failed++;
                }
            } catch (TimeoutException | InterruptedException | ExecutionException e) {
                failed++;
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        LOGGER.info("NGRRD_REBALANCE moves=" + plan.size() + " completed=" + completed + " failed=" + failed
                + " skipped=" + skipped);
        promoteDrainedNodes();
    }

    /**
     * Promove {@link NodeState#DRAINING} → {@link NodeState#DRAINED} todo nó que não possui mais
     * nenhuma série {@link PlacementState#ACTIVE} local ({@code seriesByOwnerLocal()} vazio para ele) e
     * não é origem de nenhuma migração ativamente conduzida pelo {@link MigrationCoordinator}
     * ({@link MigrationCoordinator#activeSourceNodeIds()} — não mais uma varredura direta do catálogo,
     * ver achado MÉDIO-4 do Refuter: um placement {@code MIGRATING} solto, já resolvido por outro líder
     * mas ainda não convergido no catálogo local, não deveria bloquear a promoção) — chamado ao final de
     * todo ciclo (agendado ou {@link #triggerNow()}), inclusive quando o plano do ciclo veio vazio (seção
     * 1 da spec do M4: um nó já sem séries só precisa desta verificação, sem nenhum movimento a fazer).
     * Best-effort: uma falha ao gravar (ex.: liderança perdida entre a leitura e a escrita) só é logada —
     * o próximo ciclo tenta de novo. Com o coordenador em fechamento nada é promovido: a condução parada deixa a série
     * {@code MIGRATING} no nó, e quem decide é o próximo líder. Um nó promovido com registro {@code MIGRATING} parado gera
     * um aviso ({@link #warnStrandedMigrations}).
     */
    private void promoteDrainedNodes() {
        if (!leaderView.isLeader() || !nodesCaughtUp.getAsBoolean()) {
            return;
        }
        Map<String, List<String>> seriesByOwner = catalog.seriesByOwnerLocal();
        // MÉDIO-4 (achado do Refuter): fonte de verdade sobre "migração em curso" passa a ser o
        // MigrationCoordinator (activeMigrationIds, o que ele está de fato conduzindo agora), não uma
        // varredura do catálogo — um placement MIGRATING solto (ex.: de uma migração já resolvida por
        // outro líder, catálogo ainda não convergiu) não deveria mais bloquear a promoção a DRAINED.
        Set<String> migratingSources = coordinator.activeSourceNodeIds();
        // Nesta ordem: no fechamento o coordenador liga a parada antes de qualquer condução sair, e só então o id dela deixa
        // o conjunto lido acima. Se um id faltou ali por causa do fechamento, a parada já é visível aqui; parada ainda não
        // visível significa que nenhum faltou por esse motivo.
        if (coordinator.isClosed()) {
            return;
        }
        long now = clock.millis();
        for (StorageNodeStatus status : catalog.nodesLocal()) {
            if (status.state() != NodeState.DRAINING) {
                continue;
            }
            boolean hasOwnedSeries = !seriesByOwner.getOrDefault(status.nodeId(), List.of()).isEmpty();
            if (hasOwnedSeries || migratingSources.contains(status.nodeId())) {
                continue;
            }
            boolean promoted = false;
            try (var guard = CoordinationLocks.acquire(catalog.nodeStatusLock(status.nodeId()))) {
                // Relê sob o lock do nó: entre a varredura acima e aqui o admin pode ter feito activate
                // (reverteria) ou marcado manutenção (seria apagada). Só promove quem segue DRAINING, e
                // preserva a manutenção (withState copia os campos).
                Optional<StorageNodeStatus> fresh = catalog.nodeStatusLocal(status.nodeId())
                        .filter(current -> current.state() == NodeState.DRAINING);
                if (fresh.isEmpty()) {
                    continue;
                }
                if (coordinator.isClosed()) {
                    return; // o nó começou a fechar enquanto esta thread esperava o lock: a decisão fica para o próximo líder
                }
                catalog.putNodeStatus(fresh.get().withState(NodeState.DRAINED, now));
                promoted = true;
                LOGGER.info("NGRRD_NODE_DRAINED nodeId=" + status.nodeId());
            } catch (RuntimeException e) {
                LOGGER.log(Level.FINE, "Falha ao promover " + status.nodeId() + " para DRAINED "
                        + "(o próximo ciclo tenta de novo)", e);
            }
            if (promoted) {
                warnStrandedMigrations(status.nodeId());
            }
        }
    }

    /**
     * Avisa que o nó recém-promovido ainda é dono de séries {@code MIGRATING} que ninguém conduz: {@code DRAINED} não basta
     * para desligá-lo, a cópia dele pode ser a única. Roda uma vez por promoção, porque só um nó {@code DRAINING} chega
     * até aqui. Só informa: uma falha ao ler o catálogo não desfaz nem interrompe as promoções.
     *
     * <p>Chamado depois de soltar o lock de status do nó: a leitura copia o catálogo de séries inteiro, e sob o lock ela
     * seguraria o relatório de status e os comandos de admin que dividem a mesma faixa.</p>
     */
    private void warnStrandedMigrations(String nodeId) {
        try {
            OutboundMigrations stranded = OutboundMigrations.of(catalog.placementsLocal(), nodeId);
            if (!stranded.isEmpty()) {
                LOGGER.warning("NGRRD_NODE_DRAINED_MIGRATING nodeId=" + nodeId + " series=" + stranded.count()
                        + " exemplo=" + stranded.exampleSeries() + " destino=" + stranded.exampleTarget()
                        + ": o nó foi promovido a DRAINED, mas ainda é dono de série(s) em MIGRATING que este líder não"
                        + " conduz. Não o desligue nem apague os dados dele. Se o líder mudou há menos de 1 min, aguarde e"
                        + " confira SERIES no status: a série pode voltar para este nó, já DRAINED, e então é preciso"
                        + " refazer o drain. Se não, siga \"Migração parada em MIGRATING\" no guia de operação");
            }
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Não foi possível conferir se " + nodeId
                    + ", promovido a DRAINED, ainda é dono de série em MIGRATING", e);
        }
    }

    /** Séries de nós {@code DRAINING} bloqueadas pela custódia no último ciclo ({@code drain.blockedByCustody}). */
    private volatile long drainBlockedByCustody;

    /** Gauge {@code drain.blockedByCustody} do último ciclo. */
    public long drainBlockedByCustody() {
        return drainBlockedByCustody;
    }

    /**
     * Conta as séries de nós em drain que a custódia bloqueia e avisa ({@code NGRRD_DRAIN_BLOCKED_CUSTODY}): sem isso, um
     * drain que nunca termina não teria alerta (F10).
     */
    private void reportDrainBlockedByCustody(Collection<StorageNodeStatus> nodes, Map<String, List<String>> seriesByOwner,
            Set<String> custodyBlocked) {
        if (custodyBlocked.isEmpty()) {
            drainBlockedByCustody = 0L;
            return;
        }
        long blocked = 0L;
        Map<String, Long> byNode = new TreeMap<>();
        for (StorageNodeStatus node : nodes) {
            if (node.state() != NodeState.DRAINING) continue;
            long count = seriesByOwner.getOrDefault(node.nodeId(), List.of()).stream().filter(custodyBlocked::contains)
                    .count();
            if (count > 0) {
                byNode.put(node.nodeId(), count);
                blocked += count;
            }
        }
        drainBlockedByCustody = blocked;
        if (blocked > 0) {
            LOGGER.warning("NGRRD_DRAIN_BLOCKED_CUSTODY series=" + blocked + " nodes=" + byNode
                    + " ação='ver NGRRD_CUSTODY_* e ngrrd-admin custody'");
        }
    }

    /**
     * Monta o plano do ciclo sobre a visão local do líder — usado pelo ciclo agendado, pelo disparo por
     * membership e por {@link #triggerNow()}. Destinos com a réplica do catálogo atrasada
     * ({@link CatalogLagGate}, limite {@link RebalanceSettings#maxDestinationCatalogLag()}) ficam de fora e
     * são logados em {@code NGRRD_REBALANCE_DEST_EXCLUDED} (INFO quando o conjunto muda, FINE quando se
     * repete).
     */
    private CyclePlan buildPlan() {
        Collection<StorageNodeStatus> nodes = catalog.nodesLocal();
        detectLostMaintenance(nodes);
        Map<String, List<String>> seriesByOwner = catalog.seriesByOwnerLocal();
        Set<String> reachable = leaderView.reachableNodeIds();
        // 8.16.0 (§5.4): chaves bloqueadas pela custódia (marca na origem ou backoff) saem do plano como as MIGRATING.
        Set<String> custodyBlocked = coordinator.custodyBlockedKeys();
        Set<String> migratingKeys = catalog.placementsLocal().entrySet().stream()
                .filter(entry -> entry.getValue().state() == PlacementState.MIGRATING
                        || custodyBlocked.contains(entry.getKey()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
        reportDrainBlockedByCustody(nodes, seriesByOwner, custodyBlocked);
        Pending pending = pendingFromCatalog(nodes);
        Map<String, String> excluded = excludedDestinations(nodes, reachable, pending);
        return new CyclePlan(planMoves(nodes, seriesByOwner, reachable, migratingKeys, excluded.keySet(), pending),
                excluded);
    }

    /**
     * Uma passada por {@code placementsLocal()} para tudo que o ciclo precisa: tamanhos confirmados, bytes e
     * séries pendentes por nó (alocações/migrações ainda não refletidas no status) e o {@code definitionName}
     * conhecido de cada série (issue #167, item 3). {@code sizes} só é preenchido com o rastreio de geometria
     * ligado; os demais mapas valem sempre.
     */
    private record Pending(Map<String, Long> sizes, Map<String, Long> bytesByNode, Map<String, Long> seriesByNode,
            Map<String, String> definitionNameBySeries) {
    }

    private Pending pendingFromCatalog(Collection<StorageNodeStatus> nodes) {
        boolean tracking = catalog.geometryTrackingEnabled();
        Map<String, Long> sizes = new java.util.HashMap<>();
        Map<String, Long> pendingBytes = new java.util.HashMap<>();
        Map<String, Long> pendingSeries = new java.util.HashMap<>();
        Map<String, String> definitionNames = new java.util.HashMap<>();
        Map<String, Long> reported = new java.util.HashMap<>();
        nodes.forEach(n -> reported.put(n.nodeId(), n.reportedAtEpochMs()));
        catalog.placementsLocal().forEach((key, placement) -> {
            if (placement.definitionName() != null) { definitionNames.put(key, placement.definitionName()); }
            String target = placement.targetNodeId() != null ? placement.targetNodeId() : placement.ownerNodeId();
            if (placement.targetNodeId() != null) { pendingSeries.merge(target, 1L, Long::sum); }
            if (!tracking) { return; }
            var geometry = catalog.geometryLocal(placement.geometryId());
            if (placement.geometryConfirmed()) { geometry.ifPresent(g -> sizes.put(key, g.regionBytes())); }
            if (placement.targetNodeId() != null || !placement.geometryConfirmed()
                    || placement.updatedAtEpochMs() >= reported.getOrDefault(target, 0L)) {
                geometry.ifPresent(g -> pendingBytes.merge(target, g.regionBytes(), Math::addExact));
            }
        });
        return new Pending(sizes, pendingBytes, pendingSeries, definitionNames);
    }

    /**
     * Destinos candidatos ({@code ACTIVE} e alcançáveis) excluídos pela réplica do catálogo (issue #177) ou
     * pela própria cota dura ({@code quota_series}/{@code quota_bytes}, issue #167 item 3 — motivo de nó,
     * independente da série), em ordem de {@code nodeId}. O próprio líder nunca é excluído pela réplica: a
     * dele é a fonte, mesmo que o último status que publicou seja de antes de assumir; a cota vale para ele
     * como para qualquer outro.
     */
    private Map<String, String> excludedDestinations(Collection<StorageNodeStatus> nodes, Set<String> reachable,
            Pending pending) {
        Optional<String> leaderId = leaderView.leaderId();
        Map<String, String> excluded = new TreeMap<>();
        for (StorageNodeStatus node : nodes) {
            if (node.state() != NodeState.ACTIVE || !reachable.contains(node.nodeId())) {
                continue;
            }
            if (node.inMaintenance()) {
                // Nem origem nem destino (§4.3.4): fica visível ao operador como destino excluído.
                excluded.put(node.nodeId(), DestinationEligibility.maintenanceReason(node).orElse("maintenance"));
                continue;
            }
            Optional<String> reason = leaderId.map(node.nodeId()::equals).orElse(false) ? Optional.empty()
                    : CatalogLagGate.exclusionReason(node, settings.maxDestinationCatalogLag());
            if (reason.isEmpty()) {
                reason = DestinationEligibility.quotaReason(node,
                        pending.seriesByNode().getOrDefault(node.nodeId(), 0L),
                        pending.bytesByNode().getOrDefault(node.nodeId(), 0L), 0L);
            }
            reason.ifPresent(r -> excluded.put(node.nodeId(), r));
        }
        if (!excluded.isEmpty()) {
            Level level = excluded.equals(lastExcludedDestinations) ? Level.FINE : Level.INFO;
            LOGGER.log(level, "NGRRD_REBALANCE_DEST_EXCLUDED nodes=" + excluded.entrySet().stream()
                    .map(entry -> entry.getKey() + "(" + entry.getValue() + ")")
                    .collect(Collectors.joining(",")));
        }
        lastExcludedDestinations = Map.copyOf(excluded);
        return excluded;
    }

    private List<Move> planMoves(Collection<StorageNodeStatus> nodes, Map<String, List<String>> seriesByOwner,
            Set<String> reachable, Set<String> migratingKeys, Set<String> excludedDestinations, Pending pending) {
        Map<String, Long> sizes;
        Map<String, Long> pendingBytes;
        if (catalog.geometryTrackingEnabled()) {
            sizes = pending.sizes();
            pendingBytes = pending.bytesByNode();
        } else {
            // Sem rastreio de geometria: tamanho desconhecido (0) para toda série — só destinos sem
            // capacidade declarada podem recebê-la (mesma semântica da sobrecarga legada do planejador).
            sizes = new java.util.HashMap<>();
            seriesByOwner.values().forEach(keys -> keys.forEach(key -> sizes.put(key, 0L)));
            pendingBytes = Map.of();
        }
        RebalancePlanner.Plan plan = RebalancePlanner.plan(nodes, seriesByOwner, reachable, migratingKeys, settings,
                sizes, pendingBytes, pending.seriesByNode(), excludedDestinations, placementRules,
                pending.definitionNameBySeries());
        List<StorageNodeStatus> drainingWithSeries = nodes.stream().filter(n -> n.state() == NodeState.DRAINING
                && !seriesByOwner.getOrDefault(n.nodeId(), List.of()).isEmpty()).toList();
        if (plan.moves().isEmpty() && !drainingWithSeries.isEmpty()
                && drainingWithSeries.stream().allMatch(StorageNodeStatus::inMaintenance)) {
            // Pausa deliberada do operador, não um bloqueio: sem INFO a cada ciclo.
            LOGGER.log(Level.FINE, "NGRRD_DRAIN_PENDING reason=em manutenção (drain pausado) nodes="
                    + drainingWithSeries.stream().map(StorageNodeStatus::nodeId).collect(Collectors.joining(",")));
        } else if (plan.moves().isEmpty() && !drainingWithSeries.isEmpty()) {
            LOGGER.info("NGRRD_DRAIN_PENDING reason=no_admissible_destination_or_confirmed_geometry_or_quota_or_rules"
                    + " rulesSkipped=" + plan.rulesSkipped());
        }
        return plan.moves();
    }

    @Override
    public void close() {
        cancelSchedule();
        ScheduledFuture<?> pendingDebounce = debounceTask;
        if (pendingDebounce != null) {
            pendingDebounce.cancel(false);
        }
        scheduler.shutdownNow();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.log(Level.WARNING, "Scheduler do Rebalancer não parou em 5s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
