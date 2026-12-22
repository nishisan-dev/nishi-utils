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

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.admin.AdminService;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.placement.PlacementRules;
import dev.nishisan.utils.oss.cluster.protocol.AdminForgetResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminMaintenanceRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminRebalanceResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochAdmitRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochInitRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochResetRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusView;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.OutboundMigrations;
import dev.nishisan.utils.oss.cluster.rebalance.Rebalancer;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import dev.nishisan.utils.oss.cluster.rpc.RequestHandlerSupport;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.Collectors;

/**
 * Atende {@link Commands#ADMIN_STATUS} (só líder) e {@link Commands#ADMIN_METRICS} (qualquer nó).
 *
 * <p>{@code ADMIN_STATUS}: fora do líder, responde {@link SeriesStatus#NOT_LEADER} com o
 * {@code leaderNodeId} conhecido (mesmo padrão de {@code PlacementRequestHandler}/{@code PlaceResponse}).
 * No líder, monta {@link AdminStatusResponse} a partir da visão local (eventual) do catálogo —
 * {@link PlacementRequestHandler.LeaderView#reachableNodeIds()} decide quem entra marcado
 * {@code reachable=true}.</p>
 *
 * <p>{@code ADMIN_METRICS}: {@code nodeId} nulo ou igual a este nó devolve o
 * {@link NodeMetricsSnapshot} local; um {@code nodeId} de outro nó é encaminhado por
 * {@link ClusterRpc#call} — no máximo um salto: {@link AdminNodeRequest#forwarded()} marcado
 * impede um segundo encaminhamento em cadeia, mesmo que o catálogo local deste nó intermediário
 * esteja desatualizado sobre quem é o dono verdadeiro do {@code nodeId} pedido.</p>
 *
 * <p>{@code ADMIN_DRAIN}/{@code ADMIN_ACTIVATE}: só o líder responde, mesmo padrão
 * {@code NOT_LEADER}/{@code leaderNodeId} de {@code ADMIN_STATUS}/{@code ADMIN_REBALANCE}; delega a
 * transição em si a {@link AdminService}, que já dispara um ciclo do {@link Rebalancer}. Um
 * {@code nodeId} desconhecido do catálogo responde {@link SeriesStatus#ERROR}.</p>
 *
 * <p>{@code ADMIN_MAINTENANCE} e {@code NODE_STATUS_REPORT} (8.16.0): só o líder responde. Os dois, junto com
 * {@code drain}/{@code activate}/{@code forget}, só são atendidos depois do catch-up de {@code ngrrd.nodes}
 * ({@link #nodesCatchUp}) e gravam o {@link StorageNodeStatus} sob {@code catalog.nodeStatusLock(nodeId)}.
 * {@code NODE_STATUS_REPORT} mescla os campos medidos pelo nó preservando {@code state} e manutenção, que
 * pertencem ao admin.</p>
 *
 * <p>{@code ADMIN_FORGET} (revisão #178, B9; desde a 8.8.0): sem {@link AdminNodeRequest#forwarded()},
 * só o líder responde — recusa ({@code ERROR}) se o nó ainda é o próprio líder, ainda está alcançável ou
 * ainda tem séries/migrações de entrada no catálogo (drene antes); senão propaga a ordem, com
 * {@code forwarded=true}, a cada storage alcançável do catálogo, esquece o peer localmente
 * ({@code NGridNode.decommissionPeer}) e remove o nó do catálogo. Com {@code forwarded=true}, qualquer nó
 * apenas esquece o peer no seu {@code Transport}. Sem um {@code peerDecommissioner} configurado, responde
 * {@code ERROR}.</p>
 *
 * <p>Registrador de época do escritor (8.16.0, §3.3.6): com o {@link WriterEpochAllocator} ligado, o {@code forget}
 * roda sob o lock do alocador e, se o alvo é membro da configuração de votantes {@code C_s}, decide
 * {@code C_s ∖ {alvo}} antes de qualquer efeito; se a decisão falha, responde {@code ERROR} com "teto de época não
 * propagado" e nada é removido. Os comandos {@code ngrrd.admin.writerEpoch.init}/{@code .admit}/{@code .reset} (só o
 * líder, depois do catch-up de {@code ngrrd.nodes}) formam, admitem e apagam registradores, e o status do admin traz
 * os membros reencarnados à espera de {@code writer-epoch-admit}.</p>
 *
 * <p>{@code ADMIN_NGRID_LINEAGE} (8.16.0): sem {@link AdminLineageRequest#forwarded()}, só o líder responde; ele
 * completa o solicitante com o nó de origem, encaminha o pedido ao nó alvo (que tem de anunciar
 * {@link StorageCapabilities#NGRID_LINEAGE} no catálogo) e acrescenta a fronteira do tópico no próprio líder. Com
 * {@code forwarded}, só o nó alvo responde (outro nó recusa com {@code ERROR}): devolve o retrato do tópico e, só
 * com {@code confirm}, chama {@code acceptLeaderLineage}, registrando {@code NGRRD_NGRID_LINEAGE} em WARNING com a
 * origem do pedido. Sem a porta do NGrid
 * ({@link #ngridLineage}), responde {@code ERROR}.</p>
 */
public final class AdminRequestHandler extends RequestHandlerSupport {

    private static final java.util.logging.Logger LOGGER =
            java.util.logging.Logger.getLogger(AdminRequestHandler.class.getName());

    private final NodeId self;
    private final PlacementRequestHandler.LeaderView leaderView;
    private final CatalogService catalog;
    private final Supplier<NodeMetricsSnapshot> localMetricsSupplier;
    private final ClusterRpc rpc;
    private final Rebalancer rebalancer;
    private final AdminService adminService;
    private final MigrationCoordinator migrationCoordinator;
    /** Regras de placement deste nó (issue #167, item 3), reportadas em {@code ngrrd.admin.status} quando líder. */
    private final PlacementRules placementRules;
    /** Esquece um peer votante no transporte deste nó ({@code ngrrd.admin.forget}); {@code null} = não suportado. */
    private final Predicate<String> peerDecommissioner;
    /**
     * Se a réplica local de {@code ngrrd.nodes} já alcançou o que os peers anunciam (8.16.0, §4.3.2). O
     * líder só atende {@code NODE_STATUS_REPORT}, os comandos de admin que gravam status e o
     * {@code forget} depois do catch-up: um líder recém-eleito com a réplica atrasada mesclaria sobre um
     * status velho e apagaria um {@code state}/manutenção já gravado. Padrão: sempre pronto (testes).
     */
    private volatile BooleanSupplier nodesCaughtUp = () -> true;
    /** Alocador de época do escritor deste nó (8.16.0); {@code null} = sem registrador (testes). */
    private volatile WriterEpochAllocator writerEpochAllocator;
    /** Espera máxima pelo lock do alocador (uma rodada em curso). */
    private volatile Duration writerEpochLockWait = Duration.ofSeconds(10);
    /** Hold de tópico do NGrid deste nó (8.16.0); {@code null} = {@code ngrrd.admin.ngridLineage} responde ERROR. */
    private volatile NgridLineagePort ngridLineage;

    public AdminRequestHandler(Transport transport, NodeId self, PlacementRequestHandler.LeaderView leaderView,
            CatalogService catalog, Supplier<NodeMetricsSnapshot> localMetricsSupplier, ClusterRpc rpc,
            Rebalancer rebalancer, AdminService adminService, MigrationCoordinator migrationCoordinator) {
        this(transport, self, leaderView, catalog, localMetricsSupplier, rpc, rebalancer, adminService,
                migrationCoordinator, PlacementRules.NONE);
    }

    /**
     * @param placementRules regras de placement deste nó ({@code ngrrd.placement.rules}, issue #167 item 3),
     *                       cujo fingerprint e contagem saem em {@code ngrrd.admin.status}; {@code null} = nenhuma
     */
    public AdminRequestHandler(Transport transport, NodeId self, PlacementRequestHandler.LeaderView leaderView,
            CatalogService catalog, Supplier<NodeMetricsSnapshot> localMetricsSupplier, ClusterRpc rpc,
            Rebalancer rebalancer, AdminService adminService, MigrationCoordinator migrationCoordinator,
            PlacementRules placementRules) {
        this(transport, self, leaderView, catalog, localMetricsSupplier, rpc, rebalancer, adminService,
                migrationCoordinator, placementRules, null);
    }

    /**
     * @param peerDecommissioner esquece o peer votante {@code nodeId} no transporte deste nó
     *                           ({@code NGridNode.decommissionPeer}, revisão #178 B9), devolvendo se ele era
     *                           conhecido; {@code null} = {@code ngrrd.admin.forget} responde {@code ERROR}
     * @since 8.8.0
     */
    public AdminRequestHandler(Transport transport, NodeId self, PlacementRequestHandler.LeaderView leaderView,
            CatalogService catalog, Supplier<NodeMetricsSnapshot> localMetricsSupplier, ClusterRpc rpc,
            Rebalancer rebalancer, AdminService adminService, MigrationCoordinator migrationCoordinator,
            PlacementRules placementRules, Predicate<String> peerDecommissioner) {
        super(transport, Set.of(Commands.ADMIN_STATUS, Commands.ADMIN_METRICS, Commands.ADMIN_REBALANCE,
                Commands.ADMIN_DRAIN, Commands.ADMIN_ACTIVATE, Commands.ADMIN_FORGET, Commands.ADMIN_MAINTENANCE,
                Commands.NODE_STATUS_REPORT, Commands.ADMIN_WRITER_EPOCH_INIT, Commands.ADMIN_WRITER_EPOCH_ADMIT,
                Commands.ADMIN_WRITER_EPOCH_RESET, Commands.ADMIN_NGRID_LINEAGE));
        this.placementRules = Objects.requireNonNullElse(placementRules, PlacementRules.NONE);
        this.peerDecommissioner = peerDecommissioner;
        this.self = Objects.requireNonNull(self, "self");
        this.leaderView = Objects.requireNonNull(leaderView, "leaderView");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.localMetricsSupplier = Objects.requireNonNull(localMetricsSupplier, "localMetricsSupplier");
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.rebalancer = Objects.requireNonNull(rebalancer, "rebalancer");
        this.adminService = Objects.requireNonNull(adminService, "adminService");
        this.migrationCoordinator = Objects.requireNonNull(migrationCoordinator, "migrationCoordinator");
    }

    /**
     * Liga o alocador de época do escritor: o {@code forget} passa a decidir a configuração de votantes sem o alvo
     * antes de tirá-lo do catálogo, e os comandos {@code writer-epoch-*} passam a ser atendidos.
     *
     * @param lockWait espera máxima pelo lock do alocador antes de recusar o comando
     */
    public void writerEpochAllocator(WriterEpochAllocator allocator, Duration lockWait) {
        this.writerEpochAllocator = allocator;
        this.writerEpochLockWait = Objects.requireNonNull(lockWait, "lockWait");
    }

    /** Liga {@code ngrrd.admin.ngridLineage} à porta do NGrid deste nó (8.16.0). */
    public void ngridLineage(NgridLineagePort port) {
        this.ngridLineage = Objects.requireNonNull(port, "port");
    }

    /** Configura a fonte do catch-up de {@code ngrrd.nodes} do líder (ver {@link #nodesCaughtUp}). */
    public void nodesCatchUp(BooleanSupplier nodesCaughtUp) {
        this.nodesCaughtUp = Objects.requireNonNull(nodesCaughtUp, "nodesCaughtUp");
    }

    @Override
    protected Object handle(String command, Object body, NodeId source) {
        return switch (command) {
            case Commands.ADMIN_STATUS -> handleStatus();
            case Commands.ADMIN_METRICS -> handleMetrics((AdminNodeRequest) body);
            case Commands.ADMIN_REBALANCE -> handleRebalance();
            case Commands.ADMIN_DRAIN -> handleDrain((AdminNodeRequest) body);
            case Commands.ADMIN_ACTIVATE -> handleActivate((AdminNodeRequest) body);
            case Commands.ADMIN_FORGET -> handleForget((AdminNodeRequest) body);
            case Commands.ADMIN_MAINTENANCE -> handleMaintenance((AdminMaintenanceRequest) body, source);
            case Commands.NODE_STATUS_REPORT -> handleStatusReport((NodeStatusReport) body);
            case Commands.ADMIN_WRITER_EPOCH_INIT -> handleWriterEpochInit((AdminWriterEpochInitRequest) body);
            case Commands.ADMIN_WRITER_EPOCH_ADMIT -> handleWriterEpochAdmit((AdminWriterEpochAdmitRequest) body);
            case Commands.ADMIN_WRITER_EPOCH_RESET -> handleWriterEpochReset((AdminWriterEpochResetRequest) body);
            case Commands.ADMIN_NGRID_LINEAGE -> handleNgridLineage((AdminLineageRequest) body, source);
            default -> throw new IllegalArgumentException("Comando não suportado por AdminRequestHandler: " + command);
        };
    }

    private AdminNodeStatusResponse handleDrain(AdminNodeRequest request) {
        return handleTransition(request, adminService::drain);
    }

    private AdminNodeStatusResponse handleActivate(AdminNodeRequest request) {
        return handleTransition(request, adminService::activate);
    }

    private AdminNodeStatusResponse handleTransition(AdminNodeRequest request,
            Function<String, StorageNodeStatus> transition) {
        if (!leaderView.isLeader()) {
            return new AdminNodeStatusResponse(SeriesStatus.NOT_LEADER, leaderView.leaderId().orElse(null), null, null);
        }
        if (!nodesCaughtUp.getAsBoolean()) {
            return nodesCatchUpInProgress();
        }
        try {
            StorageNodeStatus updated = transition.apply(request.nodeId());
            return new AdminNodeStatusResponse(SeriesStatus.OK, self.value(), updated, null);
        } catch (RuntimeException e) {
            return new AdminNodeStatusResponse(SeriesStatus.ERROR, self.value(), null, e.getMessage());
        }
    }

    private AdminNodeStatusResponse handleMaintenance(AdminMaintenanceRequest request, NodeId source) {
        if (!leaderView.isLeader()) {
            return new AdminNodeStatusResponse(SeriesStatus.NOT_LEADER, leaderView.leaderId().orElse(null), null, null);
        }
        if (!nodesCaughtUp.getAsBoolean()) {
            return nodesCatchUpInProgress();
        }
        try {
            StorageNodeStatus updated = adminService.maintenance(request.nodeId(), request.enable(),
                    source != null ? source.value() : null, request.reason());
            return new AdminNodeStatusResponse(SeriesStatus.OK, self.value(), updated, null);
        } catch (RuntimeException e) {
            return new AdminNodeStatusResponse(SeriesStatus.ERROR, self.value(), null, e.getMessage());
        }
    }

    /**
     * {@link Commands#NODE_STATUS_REPORT}: mescla os campos medidos pelo nó ao status do catálogo, sob o
     * lock do nó, preservando {@code state} e manutenção (M8). Lê da réplica local, que no líder é a
     * autoritativa depois do catch-up.
     */
    private AdminNodeStatusResponse handleStatusReport(NodeStatusReport report) {
        if (!leaderView.isLeader()) {
            return new AdminNodeStatusResponse(SeriesStatus.NOT_LEADER, leaderView.leaderId().orElse(null), null, null);
        }
        if (!nodesCaughtUp.getAsBoolean()) {
            return nodesCatchUpInProgress();
        }
        try (var guard = CoordinationLocks.acquire(catalog.nodeStatusLock(report.nodeId()))) {
            StorageNodeStatus merged = report.mergeInto(catalog.nodeStatusLocal(report.nodeId()));
            catalog.putNodeStatus(merged);
            return new AdminNodeStatusResponse(SeriesStatus.OK, self.value(), merged, null);
        } catch (RuntimeException e) {
            return new AdminNodeStatusResponse(SeriesStatus.ERROR, self.value(), null, e.getMessage());
        }
    }

    /** Intervalo mínimo entre dois WARN de recusa por catch-up. */
    static final long CATCH_UP_LOG_INTERVAL_MS = 60_000L;
    private final java.util.concurrent.atomic.AtomicLong catchUpRefused = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong catchUpLastLogNanos = new java.util.concurrent.atomic.AtomicLong();
    private volatile boolean catchUpLogged;

    /** Conta a recusa e emite {@code NGRRD_NODES_CATCHUP_PENDING} em WARN, no máximo uma vez a cada 60 s. */
    private void noteCatchUpRefusal() {
        catchUpRefused.incrementAndGet();
        long now = System.nanoTime();
        long last = catchUpLastLogNanos.get();
        if ((catchUpLogged && now - last < CATCH_UP_LOG_INTERVAL_MS * 1_000_000L)
                || !catchUpLastLogNanos.compareAndSet(last, now)) {
            return;
        }
        catchUpLogged = true;
        LOGGER.warning("NGRRD_NODES_CATCHUP_PENDING recusados=" + catchUpRefused.getAndSet(0) + " lider=" + self.value());
    }

    private AdminNodeStatusResponse nodesCatchUpInProgress() {
        noteCatchUpRefusal();
        return new AdminNodeStatusResponse(SeriesStatus.ERROR, self.value(), null,
                "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
    }

    private AdminForgetResponse handleForget(AdminNodeRequest request) {
        String target = request != null ? request.nodeId() : null;
        if (target == null || target.isBlank()) {
            return AdminForgetResponse.of(SeriesStatus.ERROR, null, target, "nodeId é obrigatório");
        }
        if (peerDecommissioner == null) {
            return AdminForgetResponse.of(SeriesStatus.ERROR, null, target,
                    "ngrrd.admin.forget não suportado por " + self.value());
        }
        if (request.forwarded()) {
            // Ordem propagada pelo líder: só o transporte local. "Já desconhecido" também é sucesso.
            peerDecommissioner.test(target);
            return new AdminForgetResponse(SeriesStatus.OK, null, target, List.of(self.value()), List.of(), null);
        }
        if (!leaderView.isLeader()) {
            return AdminForgetResponse.of(SeriesStatus.NOT_LEADER, leaderView.leaderId().orElse(null), target, null);
        }
        if (!nodesCaughtUp.getAsBoolean()) {
            noteCatchUpRefusal();
            return AdminForgetResponse.of(SeriesStatus.ERROR, self.value(), target,
                    "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
        }
        if (target.equals(self.value())) {
            return AdminForgetResponse.of(SeriesStatus.ERROR, self.value(), target,
                    "o líder não esquece a si mesmo; pare este nó e repita o comando a partir de outro");
        }
        if (leaderView.reachableNodeIds().contains(target)) {
            return AdminForgetResponse.of(SeriesStatus.ERROR, self.value(), target,
                    "nó ainda alcançável; pare o processo (drenado) antes de esquecê-lo");
        }
        // Lido antes do catálogo: uma condução que termine entre as duas leituras só muda a orientação, não a recusa.
        boolean driving = migrationCoordinator.activeSourceNodeIds().contains(target);
        Map<String, SeriesPlacement> placements = catalog.placementsLocal();
        long owned = catalog.seriesByOwnerLocal().getOrDefault(target, List.of()).size();
        long inbound = placements.values().stream()
                .filter(placement -> target.equals(placement.targetNodeId())).count();
        OutboundMigrations outbound = OutboundMigrations.of(placements, target);
        if (owned > 0 || inbound > 0 || !outbound.isEmpty()) {
            // Só um registro MIGRATING tem destino. Basta um com destino neste líder para o reinício dele ser arriscado.
            boolean leaderIsDestination = placements.values().stream()
                    .anyMatch(placement -> placement.isOwnedBy(target) && self.value().equals(placement.targetNodeId()));
            return AdminForgetResponse.of(SeriesStatus.ERROR, self.value(), target,
                    forgetRefusal(owned, inbound, outbound, driving, leaderIsDestination));
        }
        WriterEpochAllocator allocator = writerEpochAllocator;
        if (allocator == null) {
            return forgetAndRemove(target);
        }
        // §4.6: alvo membro de C_s sai por decide(s+1, C_s, C_s \ {alvo}) sob o lock do alocador, antes de qualquer
        // efeito; fora de C_s, ou sem registrador inicializado, só o catálogo.
        try {
            return allocator.forget(target, request.assumeUninitialized(), () -> forgetAndRemove(target),
                    writerEpochLockWait, writerEpochBudget());
        } catch (NgrrdClusterException e) {
            return AdminForgetResponse.of(SeriesStatus.ERROR, self.value(), target,
                    "teto de época não propagado: " + e.getMessage());
        }
    }

    /**
     * Texto da recusa de {@link #handleForget} para um nó que o catálogo ainda cita. Uma série {@code MIGRATING} dele
     * não aparece em {@code owned}, que só conta as {@code ACTIVE}, e esquecer o nó deixaria o registro apontando para um
     * dono que não existe. Se este líder não a conduz, nada no cluster a resolve até um nó assumir a liderança.
     *
     * <p>Cada motivo leva à própria saída: drenar só serve para série {@code ACTIVE}, e só com o nó no ar; uma migração de
     * entrada não sai com o drain. Um nó que não volta mais e ainda é dono de série {@code ACTIVE} não tem saída por
     * comando, e o texto diz isso em vez de mandar repetir.</p>
     *
     * <p>Com a origem perdida e a migração parada, quem assume a liderança pergunta ao destino e, sem resposta, devolve a
     * série à origem morta. Por isso o texto só manda reiniciar o líder se o destino é outro nó, no ar. Se o destino é o
     * próprio líder ({@code leaderIsDestination}), o reinício derrubaria quem precisa responder.</p>
     */
    private String forgetRefusal(long owned, long inbound, OutboundMigrations outbound, boolean driving,
            boolean leaderIsDestination) {
        StringBuilder text = new StringBuilder();
        if (owned > 0 || inbound > 0) {
            text.append("nó ainda tem ").append(owned).append(" série(s) e ").append(inbound)
                    .append(" migração(ões) de entrada no catálogo.");
        }
        if (owned > 0) {
            text.append(" Suba-o de novo, drene-o (ngrrd.admin.drain) e aguarde DRAINED com SERIES 0 antes de pará-lo e")
                    .append(" repetir.");
        }
        if (inbound > 0) {
            text.append(" Drenar não tira a migração de entrada: se o líder a conduz, ela termina sozinha; se a recusa")
                    .append(" continuar, reinicie o líder (guia de operação, \"Migração parada em MIGRATING\").");
        }
        boolean stranded = !outbound.isEmpty() && !driving;
        if (!outbound.isEmpty()) {
            text.append(text.isEmpty() ? "nó ainda é dono de " : " Além disso, o nó ainda é dono de ")
                    .append(outbound.describe());
            if (driving) {
                text.append(": o líder está conduzindo migração de saída dele; aguarde e repita o comando.");
            } else {
                text.append(" que o líder ").append(self.value())
                        .append(" não está conduzindo; não apague os dados do nó. Se o líder mudou há menos de 1 min,")
                        .append(" aguarde e repita. Se o nó ainda pode voltar, suba-o de novo, reinicie o líder atual,")
                        .append(" refaça o drain e só então pare o nó e repita (guia de operação, \"Migração parada em")
                        .append(" MIGRATING\").");
            }
        }
        if (stranded && leaderIsDestination) {
            text.append(" Se o nó não volta mais, não reinicie o líder: ele é o destino da migração e pode ter a única cópia,")
                    .append(" e o reinício pode devolver a série ao nó perdido. Não há procedimento testado para esse caso.");
        } else if (stranded) {
            text.append(" Se o nó não volta mais, reinicie só o líder, e só com o destino em REACHABLE=true: se o destino")
                    .append(" confirmar a cópia, a série passa para ele; senão volta para este nó.");
        }
        if (owned > 0 || stranded) {
            text.append(" Nesta versão não há comando que esqueça um nó perdido que ainda é dono de série ACTIVE, e repetir")
                    .append(" não resolve (guia de operação, \"Nó que não volta mais\").");
        }
        return text.toString();
    }

    /** Propaga o esquecimento aos storages alcançáveis, esquece o peer localmente e tira o nó do catálogo. */
    private AdminForgetResponse forgetAndRemove(String target) {
        List<String> forgottenOn = new ArrayList<>();
        List<String> failedOn = new ArrayList<>();
        Set<String> reachable = leaderView.reachableNodeIds();
        for (StorageNodeStatus status : catalog.nodesLocal()) {
            String peer = status.nodeId();
            if (peer.equals(target) || peer.equals(self.value())) {
                continue;
            }
            if (!reachable.contains(peer)) {
                failedOn.add(peer);
                continue;
            }
            try {
                AdminForgetResponse response = rpc.call(NodeId.of(peer), Commands.ADMIN_FORGET,
                        new AdminNodeRequest(target, true), AdminForgetResponse.class);
                if (response != null && response.status() == SeriesStatus.OK) {
                    forgottenOn.add(peer);
                } else {
                    failedOn.add(peer);
                }
            } catch (RuntimeException e) {
                failedOn.add(peer);
            }
        }
        peerDecommissioner.test(target);
        forgottenOn.add(self.value());
        try (var guard = CoordinationLocks.acquire(catalog.nodeStatusLock(target))) {
            catalog.removeNodeStatus(target);
        }
        return new AdminForgetResponse(SeriesStatus.OK, self.value(), target, forgottenOn, failedOn,
                failedOn.isEmpty() ? null : "repita o comando quando voltarem: " + String.join(", ", failedOn));
    }

    /**
     * Prazo total de um comando do registrador de época no líder (espera do lock e todas as ondas): 90% do
     * {@code requestTimeout} do líder, para que a recusa da etapa em que parou chegue antes de o cliente desistir (o
     * cliente espera no máximo o próprio {@code requestTimeout}, que por padrão é igual ao do líder). Sem esse prazo,
     * um {@code init} com nó lento somaria a espera do lock e quatro ondas.
     */
    Duration writerEpochBudget() {
        return writerEpochLockWait.multipliedBy(9).dividedBy(10);
    }

    /** Recusa comum dos comandos {@code writer-epoch-*}: fora do líder, sem catch-up ou sem registrador. */
    private AdminWriterEpochResponse writerEpochPrecheck() {
        if (!leaderView.isLeader()) {
            return AdminWriterEpochResponse.notLeader(leaderView.leaderId().orElse(null));
        }
        if (!nodesCaughtUp.getAsBoolean()) {
            noteCatchUpRefusal();
            return AdminWriterEpochResponse.error(self.value(), ErrorCode.TIMEOUT,
                    "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
        }
        if (writerEpochAllocator == null) {
            return AdminWriterEpochResponse.error(self.value(), ErrorCode.UNSUPPORTED_BY_NODE,
                    "registrador de época não suportado por " + self.value());
        }
        return null;
    }

    private AdminWriterEpochResponse writerEpochFailure(RuntimeException e) {
        if (e instanceof NgrrdClusterException cluster) {
            return AdminWriterEpochResponse.error(self.value(), cluster.code(), cluster.getMessage());
        }
        if (e instanceof IllegalArgumentException) {
            return AdminWriterEpochResponse.error(self.value(), ErrorCode.UNSUPPORTED_BY_NODE, e.getMessage());
        }
        LOGGER.log(Level.WARNING, "Falha num comando do registrador de época", e);
        return AdminWriterEpochResponse.error(self.value(), ErrorCode.REMOTE_ERROR, String.valueOf(e.getMessage()));
    }

    private AdminWriterEpochResponse configResponse(WriterEpochConfig config, List<String> nodes, String action,
            String message) {
        return new AdminWriterEpochResponse(SeriesStatus.OK, self.value(), null, message, config.lineage(),
                config.mv(), config.voters(), nodes, action);
    }

    private AdminWriterEpochResponse handleWriterEpochInit(AdminWriterEpochInitRequest request) {
        AdminWriterEpochResponse refused = writerEpochPrecheck();
        if (refused != null) {
            return refused;
        }
        try {
            WriterEpochLeader.InitResult result = writerEpochAllocator.init(new TreeSet<>(request.expect()),
                    new TreeSet<>(request.absent()), writerEpochLockWait, writerEpochBudget());
            return configResponse(result.config(), List.copyOf(new TreeSet<>(result.absent())), "formado",
                    result.floorOnly() ? "nenhum teto anterior preservado: só o piso de tempo protege contra épocas"
                            + " emitidas antes" : null);
        } catch (RuntimeException e) {
            return writerEpochFailure(e);
        }
    }

    private AdminWriterEpochResponse handleWriterEpochAdmit(AdminWriterEpochAdmitRequest request) {
        AdminWriterEpochResponse refused = writerEpochPrecheck();
        if (refused != null) {
            return refused;
        }
        if (request == null || request.nodeId() == null || request.nodeId().isBlank()) {
            return AdminWriterEpochResponse.error(self.value(), ErrorCode.UNSUPPORTED_BY_NODE, "nodeId é obrigatório");
        }
        try {
            WriterEpochLeader.AdmitResult result = writerEpochAllocator.admit(request.nodeId(), request.force(),
                    writerEpochLockWait, writerEpochBudget());
            return configResponse(result.config(), List.of(result.node()), result.action(), null);
        } catch (RuntimeException e) {
            return writerEpochFailure(e);
        }
    }

    private AdminWriterEpochResponse handleWriterEpochReset(AdminWriterEpochResetRequest request) {
        AdminWriterEpochResponse refused = writerEpochPrecheck();
        if (refused != null) {
            return refused;
        }
        try {
            WriterEpochLeader.ResetResult result = writerEpochAllocator.reset(new TreeSet<>(request.expect()),
                    UUID.randomUUID().toString(), writerEpochLockWait, writerEpochBudget());
            return new AdminWriterEpochResponse(SeriesStatus.OK, self.value(), null, null, null, 0L, Map.of(),
                    result.reset(), "reset");
        } catch (RuntimeException e) {
            return writerEpochFailure(e);
        }
    }

    private AdminRebalanceResponse handleRebalance() {
        if (!leaderView.isLeader()) {
            return new AdminRebalanceResponse(SeriesStatus.NOT_LEADER, leaderView.leaderId().orElse(null), 0, 0);
        }
        Rebalancer.TriggerResult result = rebalancer.triggerNow();
        return new AdminRebalanceResponse(SeriesStatus.OK, self.value(), result.planned(), result.started(),
                result.excludedDestinations());
    }

    private AdminStatusResponse handleStatus() {
        if (!leaderView.isLeader()) {
            return new AdminStatusResponse(SeriesStatus.NOT_LEADER, leaderView.leaderId().orElse(null),
                    List.of(), 0, Map.of());
        }
        Collection<StorageNodeStatus> nodes = catalog.nodesLocal();
        Set<String> reachable = leaderView.reachableNodeIds();
        List<NodeStatusView> views = nodes.stream()
                .map(status -> new NodeStatusView(status, reachable.contains(status.nodeId())))
                .toList();
        Map<String, Long> seriesCountByNode = catalog.seriesByOwnerLocal().entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> (long) entry.getValue().size()));
        return new AdminStatusResponse(SeriesStatus.OK, self.value(), views,
                migrationCoordinator.activeMigrationCount(), seriesCountByNode,
                catalog.placementsLocal().values().stream().filter(p -> !p.geometryConfirmed()).count(),
                placementRules.fingerprint(), placementRules.size(),
                writerEpochAllocator != null ? writerEpochAllocator.pendingAdmit() : List.of());
    }

    /**
     * {@code ngrrd.admin.ngridLineage} (8.16.0): no líder, encaminha ao nó alvo e acrescenta a fronteira do tópico no
     * líder; no nó alvo ({@code forwarded}), retrato do tópico e, com {@code confirm}, a aceitação. Uma falha do
     * encaminhamento sobe como erro do comando ({@code RequestHandlerSupport}).
     */
    private AdminLineageResponse handleNgridLineage(AdminLineageRequest request, NodeId source) {
        NgridLineagePort port = ngridLineage;
        if (port == null) {
            return AdminLineageResponse.error(self.value(), request, "porta do NGrid não configurada em " + self.value());
        }
        if (request.forwarded()) {
            if (!self.value().equals(request.nodeId())) {
                // Um encaminhamento só vale no nó alvo: este nó nunca aceita a linhagem pedida para outro.
                return AdminLineageResponse.error(self.value(), request, "pedido encaminhado para "
                        + request.nodeId() + " chegou a " + self.value() + "; nada foi feito");
            }
            return lineageOnThisNode(port, request, source);
        }
        if (!leaderView.isLeader()) {
            return AdminLineageResponse.notLeader(leaderView.leaderId().orElse(null), request);
        }
        String requester = request.requestedBy() == null || request.requestedBy().isBlank()
                ? "desconhecido" : request.requestedBy();
        AdminLineageRequest forward = request.forwardedAs(requester + " via " + source.value());
        long leaderFrontier = port.frontier(request.topic());
        if (self.value().equals(request.nodeId())) {
            return lineageOnThisNode(port, forward, source).coordinatedBy(self.value(), leaderFrontier);
        }
        Optional<StorageNodeStatus> target = catalog.nodeStatusLocal(request.nodeId());
        if (target.isEmpty()) {
            return AdminLineageResponse.error(self.value(), request, "nó desconhecido do catálogo: " + request.nodeId());
        }
        if (!target.get().advertises(StorageCapabilities.NGRID_LINEAGE)) {
            return AdminLineageResponse.error(self.value(), request, request.nodeId() + " não anuncia "
                    + StorageCapabilities.NGRID_LINEAGE + " (versão anterior à 8.16.0)");
        }
        AdminLineageResponse response = rpc.call(NodeId.of(request.nodeId()), Commands.ADMIN_NGRID_LINEAGE, forward,
                AdminLineageResponse.class);
        return response.coordinatedBy(self.value(), leaderFrontier);
    }

    /**
     * Retrato do tópico neste nó, tirado antes de qualquer efeito, e a aceitação só com {@code confirm}; {@code source}
     * é o nó de onde o pedido chegou (o líder, ou o cliente quando o alvo é o próprio líder), para a auditoria.
     */
    private AdminLineageResponse lineageOnThisNode(NgridLineagePort port, AdminLineageRequest request, NodeId source) {
        NgridLineagePort.TopicView view = port.view(request.topic());
        String result = null;
        if (request.confirm()) {
            NodeId expectedLeader = request.expectedLeader() == null ? null : NodeId.of(request.expectedLeader());
            result = port.accept(request.topic(), expectedLeader, request.expectedLocalPosition(),
                    request.requestedBy()).name();
            String outcome = result;
            LOGGER.warning(() -> "NGRRD_NGRID_LINEAGE nodeId=" + self.value() + " topic=" + request.topic()
                    + " expectedLeader=" + request.expectedLeader() + " expectedLocal="
                    + request.expectedLocalPosition() + " result=" + outcome + " requestedBy=" + request.requestedBy()
                    + " source=" + source.value());
        }
        var hold = view.hold();
        return new AdminLineageResponse(SeriesStatus.OK, null, null, self.value(), request.topic(), view.leader(),
                view.adoptedLeaderId(), view.topicKnown(), hold == null ? null : hold.state().name(),
                hold == null ? null : hold.leaderId(), view.localPosition(), hold == null ? -1L : hold.localAtMark(),
                view.leaderHwmSeen(), hold == null ? 0L : hold.sinceMs(), hold != null && hold.blocksHandback(),
                view.handbackBlocked(), -1L, result, hold != null && hold.ambiguous(),
                hold == null ? null : hold.bootstrapReason());
    }

    private NodeMetricsSnapshot handleMetrics(AdminNodeRequest request) {
        String targetNodeId = request != null ? request.nodeId() : null;
        if (targetNodeId == null || targetNodeId.equals(self.value())) {
            return localMetricsSupplier.get();
        }
        boolean alreadyForwarded = request.forwarded();
        if (alreadyForwarded) {
            throw new IllegalStateException("ngrrd.admin.metrics já encaminhado uma vez; "
                    + self.value() + " não encadeia para " + targetNodeId);
        }
        return rpc.call(NodeId.of(targetNodeId), Commands.ADMIN_METRICS,
                new AdminNodeRequest(targetNodeId, true), NodeMetricsSnapshot.class);
    }
}
