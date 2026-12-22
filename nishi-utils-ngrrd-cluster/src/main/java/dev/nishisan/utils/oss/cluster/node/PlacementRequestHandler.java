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

import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.LeadershipListener;
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.placement.DestinationEligibility;
import dev.nishisan.utils.oss.cluster.placement.PlacementContext;
import dev.nishisan.utils.oss.cluster.placement.PlacementPolicy;
import dev.nishisan.utils.oss.cluster.placement.PlacementRules;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupRequest;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.PlaceRequest;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.rpc.RequestHandlerSupport;

import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Atende, apenas no líder, os comandos {@link Commands#PLACE} e {@link Commands#CATALOG_LOOKUP}.
 *
 * <p>{@link Commands#PLACE} cria (ou confirma, idempotentemente) o placement de uma série nova via
 * {@link PlacementPolicy}, serializando a admissão de novos placements para contabilizar pendências
 * antes da decisão seguinte. O lock de cada série no catálogo também coordena mudanças de geometria e
 * migrações, evitando atualizações concorrentes do mesmo registro.</p>
 *
 * <p>{@link Commands#CATALOG_LOOKUP} é leitura pura — confirma em lote, no líder, o placement de
 * séries que a réplica local do cliente não tinha (miss) — e por isso não disputa o
 * {@code admissionLock} do {@code PLACE}.</p>
 */
public final class PlacementRequestHandler extends RequestHandlerSupport implements LeadershipListener {

    /**
     * Visão do líder e da malha consumida por este handler — isola a
     * dependência de {@code ClusterCoordinator}/{@code Transport} (classes
     * finais/complexas de montar em teste) para permitir um fake.
     */
    public interface LeaderView {
        boolean isLeader();

        Optional<String> leaderId();

        Set<String> reachableNodeIds();
    }

    /**
     * Gate de criação de série nova: consulta os storages antes de o líder posicionar uma série que
     * não está no catálogo. Chamado SEM nenhum lock deste handler (pode bloquear até o prazo de
     * inspeção configurado) e só para pedidos sem adoção explícita.
     */
    @FunctionalInterface
    public interface CreationGate {
        /** Veredito do gate para {@code seriesKey}; nunca {@code null}. */
        CreationGateResult inspect(String seriesKey);
    }

    /**
     * Veredito do {@link CreationGate}.
     *
     * @param status             {@code null} quando a criação está liberada; senão
     *                           {@link SeriesStatus#QUARANTINED}, {@link SeriesStatus#MIGRATING} (remoção em
     *                           curso) ou {@link SeriesStatus#PLACEMENT_UNAVAILABLE}
     * @param unavailableNodeIds participantes inalcançáveis ou sem resposta, em ordem crescente — não vazia
     *                           só com {@link SeriesStatus#PLACEMENT_UNAVAILABLE}
     */
    public record CreationGateResult(SeriesStatus status, List<String> unavailableNodeIds) {

        /** Criação liberada. */
        public static final CreationGateResult OPEN = new CreationGateResult(null, List.of());

        public CreationGateResult {
            unavailableNodeIds = unavailableNodeIds == null ? List.of() : List.copyOf(unavailableNodeIds);
            if (status != null && status != SeriesStatus.QUARANTINED && status != SeriesStatus.MIGRATING
                    && status != SeriesStatus.PLACEMENT_UNAVAILABLE) {
                throw new IllegalArgumentException("status de gate inválido: " + status);
            }
            if ((status == SeriesStatus.PLACEMENT_UNAVAILABLE) == unavailableNodeIds.isEmpty()) {
                throw new IllegalArgumentException("unavailableNodeIds só (e sempre) com PLACEMENT_UNAVAILABLE: "
                        + status + " " + unavailableNodeIds);
            }
        }

        /** Criação bloqueada por dados existentes ({@code QUARANTINED}) ou remoção em curso ({@code MIGRATING}). */
        public static CreationGateResult blocked(SeriesStatus status) {
            return new CreationGateResult(Objects.requireNonNull(status, "status"), List.of());
        }

        /** Participantes inalcançáveis ou sem resposta: o líder não pode garantir a ausência de dados. */
        public static CreationGateResult unavailable(List<String> unavailableNodeIds) {
            return new CreationGateResult(SeriesStatus.PLACEMENT_UNAVAILABLE, unavailableNodeIds);
        }

        /** Indica se a criação está liberada. */
        public boolean open() {
            return status == null;
        }
    }

    private volatile CreationGate creationGate = key -> CreationGateResult.OPEN;

    /** Instala o gate de criação de série nova (default: sempre liberado). */
    public void creationGate(CreationGate gate) {
        creationGate = Objects.requireNonNull(gate, "gate");
    }
    private final CatalogView catalog;
    private final LeaderView leaderView;
    private final BooleanSupplier leaderSyncing;
    private final PlacementPolicy policy;
    private final Duration nodeStatusStaleAfter;
    private final Duration placementGraceAfterLeadership;
    private final Clock clock;
    /** Regras de placement deste líder ({@code ngrrd.placement.rules}, issue #167 item 3); nunca {@code null}. */
    private final PlacementRules placementRules;

    private volatile boolean needsAdmissionRebuild = true;
    private final java.util.concurrent.locks.ReentrantLock admissionLock = new java.util.concurrent.locks.ReentrantLock();
    private final ConcurrentMap<String, PendingCounter> pendingByNode = new ConcurrentHashMap<>();
    /**
     * Instante em que este nó percebeu ter assumido a liderança pela última vez — {@code 0}
     * (epoch) enquanto não visto nenhuma vez, para tratar como "fora da janela de graça" por
     * default; {@link Long#MAX_VALUE} depois de um callback de perda (ou ausência) de liderança,
     * para que tudo fique "dentro da janela" até o callback da próxima posse
     * ({@code clock.millis() - Long.MAX_VALUE} é negativo, sem overflow, pois {@code clock.millis()}
     * nunca é negativo). Deliberadamente NÃO {@link Long#MIN_VALUE} como valor inicial:
     * {@code clock.millis() - Long.MIN_VALUE} estoura o {@code long} (o resultado matematicamente
     * correto excede {@link Long#MAX_VALUE}) e <em>wrap-around</em> vira um número NEGATIVO — menor
     * que qualquer {@code placementGraceAfterLeadership} positivo — fazendo {@code handlePlace}
     * enxergar "dentro da janela de graça" para sempre, mesmo décadas depois de qualquer liderança
     * real (bug pego pelos testes existentes de {@code PlacementRequestHandlerTest}, que nunca chamam
     * {@code onLeaderChanged}). {@code 0} evita o overflow: {@code clock.millis()} de qualquer relógio
     * real (ou fake baseado numa data real) é sempre muitas ordens de grandeza maior que a janela de
     * graça, então o subtraendo nunca é confundido com "recém-eleito". Só {@link #onLeaderChanged}
     * escreve; {@link #handlePlace} e {@link #handleCatalogLookup} só leem — não precisa de lock
     * próprio, um valor um pouco atrasado só alarga/encolhe a janela por uma chamada, nunca quebra a
     * invariante de segurança (seção 0 da spec do M3).
     */
    private volatile long becameLeaderAtMs = 0L;

    /**
     * @param leaderSyncing indica se a réplica deste nó, mesmo já líder, ainda está em catch-up de um
     *                      mandato anterior ({@code ReplicationManager#isLeaderSyncing()}) — enquanto
     *                      verdadeiro, um miss de {@link Commands#CATALOG_LOOKUP} não é definitivo
     */
    public PlacementRequestHandler(Transport transport, CatalogService catalog, LeaderView leaderView,
            BooleanSupplier leaderSyncing, PlacementPolicy policy, Duration nodeStatusStaleAfter, Clock clock) {
        this(transport, catalog, leaderView, leaderSyncing, policy, nodeStatusStaleAfter, Duration.ofSeconds(3),
                clock);
    }

    /**
     * @param leaderSyncing indica se a réplica deste nó, mesmo já líder, ainda está em catch-up de um
     *                      mandato anterior ({@code ReplicationManager#isLeaderSyncing()}) — enquanto
     *                      verdadeiro, um miss de {@link Commands#CATALOG_LOOKUP} não é definitivo
     */
    public PlacementRequestHandler(Transport transport, CatalogService catalog, LeaderView leaderView,
            BooleanSupplier leaderSyncing, PlacementPolicy policy, Duration nodeStatusStaleAfter,
            Duration placementGraceAfterLeadership, Clock clock) {
        this(transport, (CatalogView) catalog, leaderView, leaderSyncing, policy, nodeStatusStaleAfter,
                placementGraceAfterLeadership, clock, PlacementRules.NONE);
    }

    /**
     * @param leaderSyncing  indica se a réplica deste nó, mesmo já líder, ainda está em catch-up de um
     *                       mandato anterior ({@code ReplicationManager#isLeaderSyncing()})
     * @param placementRules regras de placement deste nó ({@code ngrrd.placement.rules}, issue #167 item 3),
     *                       aplicadas quando ele é o líder; {@code null} = nenhuma
     */
    public PlacementRequestHandler(Transport transport, CatalogService catalog, LeaderView leaderView,
            BooleanSupplier leaderSyncing, PlacementPolicy policy, Duration nodeStatusStaleAfter,
            Duration placementGraceAfterLeadership, Clock clock, PlacementRules placementRules) {
        this(transport, (CatalogView) catalog, leaderView, leaderSyncing, policy, nodeStatusStaleAfter,
                placementGraceAfterLeadership, clock, placementRules);
    }

    /**
     * Construtor de teste: recebe {@link CatalogView} diretamente (fake), sem passar por
     * {@link CatalogService}/{@code DistributedMap} reais.
     */
    PlacementRequestHandler(Transport transport, CatalogView catalog, LeaderView leaderView,
            BooleanSupplier leaderSyncing, PlacementPolicy policy, Duration nodeStatusStaleAfter,
            Duration placementGraceAfterLeadership, Clock clock) {
        this(transport, catalog, leaderView, leaderSyncing, policy, nodeStatusStaleAfter,
                placementGraceAfterLeadership, clock, PlacementRules.NONE);
    }

    /** Construtor de teste com regras de placement (ver acima). */
    PlacementRequestHandler(Transport transport, CatalogView catalog, LeaderView leaderView,
            BooleanSupplier leaderSyncing, PlacementPolicy policy, Duration nodeStatusStaleAfter,
            Duration placementGraceAfterLeadership, Clock clock, PlacementRules placementRules) {
        super(transport, Set.of(Commands.PLACE, Commands.CATALOG_LOOKUP));
        this.placementRules = Objects.requireNonNullElse(placementRules, PlacementRules.NONE);
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.leaderView = Objects.requireNonNull(leaderView, "leaderView");
        this.leaderSyncing = Objects.requireNonNull(leaderSyncing, "leaderSyncing");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.nodeStatusStaleAfter = Objects.requireNonNull(nodeStatusStaleAfter, "nodeStatusStaleAfter");
        this.placementGraceAfterLeadership =
                Objects.requireNonNull(placementGraceAfterLeadership, "placementGraceAfterLeadership");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** {@link LeaderView} de produção, sobre o {@code ClusterCoordinator}/{@code Transport} reais do nó. */
    public static LeaderView fromCoordinator(ClusterCoordinator coordinator, Transport transport) {
        Objects.requireNonNull(coordinator, "coordinator");
        Objects.requireNonNull(transport, "transport");
        return new LeaderView() {
            @Override
            public boolean isLeader() {
                return coordinator.isLeader();
            }

            @Override
            public Optional<String> leaderId() {
                return coordinator.leaderInfo().map(info -> info.nodeId().value());
            }

            @Override
            public Set<String> reachableNodeIds() {
                return coordinator.activeMembers().stream()
                        .map(NodeInfo::nodeId)
                        .filter(transport::isReachable)
                        .map(NodeId::value)
                        .collect(Collectors.toUnmodifiableSet());
            }
        };
    }

    @Override
    protected Object handle(String command, Object body, NodeId source) {
        if (Commands.CATALOG_LOOKUP.equals(command)) {
            // Leitura pura: não disputa o admissionLock do PLACE.
            return handleCatalogLookup((CatalogLookupRequest) body);
        }
        return handlePlace((PlaceRequest) body);
    }

    @Override
    public void onLeaderChanged(NodeId newLeader) {
        if (leaderView.isLeader()) {
            // Seção 0 do M3: marca o início da janela de graça — enquanto ela não passa, handlePlace
            // recusa criar placements NOVOS e handleCatalogLookup recusa responder miss (ambos com
            // NOT_LEADER, o cliente retenta), dando tempo da réplica local do catálogo convergir.
            // Placements JÁ existentes continuam respondidos normalmente (não passam por esta janela).
            // Gravado ANTES de qualquer trabalho pesado: o coordenador troca o líder antes de chamar
            // os listeners, então isLeader() já é true enquanto este método roda — se a marca viesse
            // depois da recontagem abaixo (cópia do catálogo inteiro), um CATALOG_LOOKUP nesse meio
            // tempo veria a marca antiga (ou 0), acharia a janela expirada e responderia um miss como
            // "não existe" definitivo.
            becameLeaderAtMs = clock.millis();
            // Assumiu a liderança agora (ou de novo): reconstrói pendingByNode a partir do catálogo
            // local em vez de começar do zero. Sem isso, um handoff logo após uma rajada de PLACEs
            // feitos pelo líder anterior faz o novo líder enxergar seriesCount desatualizado (ainda
            // não refletido no próximo StorageNodeStatus) E pending=0 para todo mundo — a rajada
            // inteira decidiria pelo mesmo "menos carregado" aparente, concentrando tudo num nó só
            // (achado F2 do Debugger).
            recomputePendingFromCatalog();
        } else {
            // Perdeu (ou nunca teve) a liderança: os placements pendentes desde o último reporte de
            // status não valem mais para as decisões deste nó — zera para não carregar contagem
            // obsoleta caso ele volte a ser líder mais tarde.
            needsAdmissionRebuild = true;
            pendingByNode.clear();
            // O coordenador troca o líder (e persiste a época, com I/O síncrono) ANTES de chamar os
            // listeners: se este nó voltar a ser líder, há um intervalo em que isLeader() já é true e
            // o callback de posse ainda não rodou. Long.MAX_VALUE deixa "agora - becameLeaderAtMs"
            // negativo (sem overflow: clock.millis() >= 0), ou seja, dentro da janela de graça —
            // PLACE de série nova e miss de CATALOG_LOOKUP respondem NOT_LEADER até a posse ser vista.
            becameLeaderAtMs = Long.MAX_VALUE;
            // Reconferência: este callback pode ter lido "não líder" concorrendo com a posse (ex.: o
            // seed do boot e o callback do coordenador) — sem isto, um líder real ficaria preso em
            // NOT_LEADER até a próxima troca de liderança.
            if (leaderView.isLeader()) {
                becameLeaderAtMs = clock.millis();
            }
        }
    }

    /**
     * Reconta, a partir do catálogo local, quantas séries {@code ACTIVE} de cada dono foram colocadas
     * DEPOIS do último {@code reportedAtEpochMs} conhecido daquele dono — exatamente o que
     * {@link PendingCounter} rastreia incrementalmente durante o mandato, mas partindo do estado real
     * em vez de zero.
     */
    private void recomputePendingFromCatalog() {
        Map<String, StorageNodeStatus> statusByNode = catalog.nodesLocal().stream()
                .collect(Collectors.toMap(StorageNodeStatus::nodeId, status -> status, (a, b) -> a));
        Map<String, Long> countByOwner = new HashMap<>();
        for (SeriesPlacement placement : catalog.placementsLocal().values()) {
            if (placement.state() != PlacementState.ACTIVE) {
                continue;
            }
            StorageNodeStatus ownerStatus = statusByNode.get(placement.ownerNodeId());
            long reportedAt = ownerStatus != null ? ownerStatus.reportedAtEpochMs() : Long.MIN_VALUE;
            if (placement.createdAtEpochMs() > reportedAt) {
                countByOwner.merge(placement.ownerNodeId(), 1L, Long::sum);
            }
        }

        needsAdmissionRebuild = true;
        pendingByNode.clear();
        for (Map.Entry<String, Long> entry : countByOwner.entrySet()) {
            StorageNodeStatus ownerStatus = statusByNode.get(entry.getKey());
            long reportedAt = ownerStatus != null ? ownerStatus.reportedAtEpochMs() : clock.millis();
            PendingCounter counter = new PendingCounter();
            for (long i = 0; i < entry.getValue(); i++) {
                counter.increment(reportedAt);
            }
            pendingByNode.put(entry.getKey(), counter);
        }
    }

    /**
     * Atende {@link Commands#PLACE} em até duas fases sob os locks de admissão ({@code admissionLock} e o
     * stripe da série), com o {@link CreationGate} rodando ENTRE elas, sem lock nenhum.
     *
     * <p>Por que é seguro soltar os locks durante o gate: as mutações do líder que interessam ao gate
     * (PLACE, adoção, remoção, migração) exigem um placement presente ou o criam. A segunda fase readquire
     * os locks e repete a pré-checagem (liderança, placement, janela de graça): se um placement apareceu
     * nesse meio-tempo, segue o caminho de placement existente ({@code OK}, ou {@code MIGRATING} com
     * remoção em curso) e nunca grava um segundo. "Ausente antes, ausente depois" só acontece com uma
     * remoção já finalizada — o placement só sai do catálogo depois que todos os participantes aplicaram
     * a remoção —, e criar depois dela é legítimo. O lock de stripe nunca protegeu o estado remoto dos
     * storages (ex.: a quarentena feita pelo reconciliador), que é exatamente o que o gate inspeciona.
     * Em troca, um storage lento na inspeção não segura mais o PLACE das outras séries do mesmo stripe
     * nem a admissão do líder inteiro.</p>
     *
     * <p>A adoção explícita ({@link PlaceRequest#explicitAdoption()}) não passa pelo gate e roda numa fase
     * só, como antes.</p>
     */
    /** Detecção de chave com barra na borda (Q2, 8.16.0). */
    private volatile SeriesKeyAudit seriesKeyAudit = new SeriesKeyAudit(java.time.Clock.systemUTC());

    /** Usa o auditor de chaves compartilhado pelo nó (OPEN e PLACE contam no mesmo {@code seriesKey.slashEdge}). */
    public void seriesKeyAudit(SeriesKeyAudit audit) {
        this.seriesKeyAudit = java.util.Objects.requireNonNull(audit, "audit");
    }

    private PlaceResponse handlePlace(PlaceRequest request) {
        if (!leaderView.isLeader()) {
            return notLeaderResponse();
        }
        seriesKeyAudit.check(request.seriesKey(), "PLACE");
        CreationGateResult gate = CreationGateResult.OPEN;
        if (!request.explicitAdoption()) {
            PlaceResponse decided = underAdmission(request.seriesKey(), () -> precheck(request));
            if (decided != null) {
                return decided;
            }
            gate = Objects.requireNonNull(creationGate.inspect(request.seriesKey()), "veredito do gate");
        }
        CreationGateResult verdict = gate;
        return underAdmission(request.seriesKey(), () -> {
            // Revalida tudo o que a primeira fase viu: o gate rodou sem lock.
            PlaceResponse decided = precheck(request);
            if (decided != null) {
                return decided;
            }
            if (!verdict.open()) {
                return gateRefusal(request, verdict);
            }
            return placeNew(request);
        });
    }

    /**
     * Executa {@code action} sob o {@code admissionLock} (uma decisão de admissão por vez, o que também
     * serializa a contagem de pendências entre séries) e o lock de stripe da série, nessa ordem.
     */
    private PlaceResponse underAdmission(String seriesKey, Supplier<PlaceResponse> action) {
        admissionLock.lock();
        try (var guard = CoordinationLocks.acquire(catalog.placementLock(seriesKey))) {
            return action.get();
        } finally {
            admissionLock.unlock();
        }
    }

    /**
     * Pré-checagem de um {@code PLACE}, feita sob os locks de {@link #underAdmission}: devolve a resposta
     * quando já há decisão (não líder, placement existente, janela de graça) ou {@code null} quando a série
     * é nova e pode seguir para a criação.
     */
    private PlaceResponse precheck(PlaceRequest request) {
        // m4: a liderança pode ter mudado entre a checagem anterior e a aquisição do lock de stripe.
        if (!leaderView.isLeader()) {
            return notLeaderResponse();
        }
        Optional<SeriesPlacement> alreadyPlaced = catalog.placementStrong(request.seriesKey());
        if (alreadyPlaced.isPresent()) {
            if (alreadyPlaced.get().deletion() != null) {
                // Reserva vista pelo líder: entra já no índice de recuperação, sem esperar a reconstrução.
                catalog.notePendingDeletion(request.seriesKey());
                return new PlaceResponse(SeriesStatus.MIGRATING, alreadyPlaced.get(), "series deletion in progress",
                        null);
            }
            return new PlaceResponse(SeriesStatus.OK, backfillDefinitionName(request, alreadyPlaced.get()), null,
                    null);
        }

        // Seção 0 do M3: a série não está no catálogo (nem na leitura STRONG, que já foi ao
        // líder). Antes de decidir criar uma série NOVA, garante que não estamos ainda na janela
        // de sincronização logo após assumir a liderança — é exatamente essa janela que permitia
        // ao líder "não achar" uma série que na verdade já existe (réplica local do catálogo ainda
        // convergindo) e criar uma cópia vazia noutro nó.
        if (clock.millis() - becameLeaderAtMs < placementGraceAfterLeadership.toMillis()) {
            return notLeaderResponse();
        }
        return null;
    }

    /**
     * Resposta a um gate fechado. {@code PLACEMENT_UNAVAILABLE} só vai como status para quem anuncia
     * {@link PlaceRequest#acceptsPlacementUnavailable()}; para um cliente anterior à 8.10.0 vira erro de
     * aplicação (exceção convertida em resposta de falha pelo {@code RequestHandlerSupport}) cuja mensagem
     * cita {@code ngrrd.series.inspect} e os nós — o formato que esses clientes já discriminam.
     */
    private PlaceResponse gateRefusal(PlaceRequest request, CreationGateResult verdict) {
        if (verdict.status() != SeriesStatus.PLACEMENT_UNAVAILABLE) {
            return new PlaceResponse(verdict.status(), null,
                    "series=" + request.seriesKey() + "; inspect ngrrd-admin reconcile <node> --adopt", null);
        }
        String message = "series=" + request.seriesKey() + "; " + Commands.SERIES_INSPECT
                + " sem resposta de " + verdict.unavailableNodeIds()
                + "; criação de série nova suspensa até os participantes responderem";
        if (!request.acceptsPlacementUnavailable()) {
            throw new NgrrdClusterException(ErrorCode.PLACEMENT_UNAVAILABLE, message, verdict.unavailableNodeIds());
        }
        return new PlaceResponse(SeriesStatus.PLACEMENT_UNAVAILABLE, null, message, null,
                verdict.unavailableNodeIds());
    }

    /** Causa e onde olhar quando não há candidato porque o líder não conhece nenhum storage node (8.16.0). */
    private String emptyNodesMapHint() {
        String leaderId = leaderView.leaderId().orElse("desconhecido");
        return ": o mapa de nós (ngrrd.nodes) do líder " + leaderId + " está vazio. Num cluster novo isso passa com o"
                + " primeiro relatório dos nós; se persistir, procure " + EmptyNodesMapWarning.MARKER + " no log do líder "
                + leaderId;
    }

    /** Escolhe o dono e grava o placement de uma série nova; chamado sob os locks de {@link #underAdmission}. */
    private PlaceResponse placeNew(PlaceRequest request) {
        if (needsAdmissionRebuild) {
            catalog.resetAdmissionTracking();
            needsAdmissionRebuild = false;
        }
        Collection<StorageNodeStatus> nodes = catalog.nodesLocal();
        Set<String> reachable = leaderView.reachableNodeIds();
        long now = clock.millis();
        // Issue #167 (item 3): as regras são uniformes por configuração; um nó alcançável com um
        // fingerprint diferente do deste líder gera um WARNING (uma vez por mudança), nunca descarte.
        DestinationEligibility.warnIfRulesDiverge(placementRules,
                nodes.stream().filter(node -> reachable.contains(node.nodeId())).toList());
        PlacementContext ctx = new PlacementContext(nodes, reachable,
                snapshotPending(nodes), now, nodeStatusStaleAfter, request.preferredOwnerNodeId(),
                request.geometry() == null ? 0 : request.geometry().regionBytes(), catalog.pendingBytesByNode(),
                request.seriesKey(), request.definitionName(), placementRules, request.explicitAdoption());

        Optional<String> chosen = policy.choose(ctx);
        if (chosen.isEmpty()) {
            return new PlaceResponse(SeriesStatus.NO_STORAGE_NODE_AVAILABLE, null,
                    "nenhum storage node candidato disponível para a série " + request.seriesKey()
                            + (nodes.isEmpty() ? emptyNodesMapHint() : ""), null);
        }

        // m4: re-checa de novo, o mais perto possível da escrita — decidir o placement (leitura do
        // catálogo + policy.choose) pode levar um tempo perceptível; se a liderança já mudou nesse
        // meio tempo, não grava (evita dois nós escreverem placements divergentes para a mesma série).
        if (!leaderView.isLeader()) {
            return notLeaderResponse();
        }

        SeriesPlacement placement = SeriesPlacement.active(chosen.get(), now)
                .withDefinitionName(request.definitionName(), now);
        if (request.geometry() != null) {
            catalog.putGeometry(request.geometry());
            placement = placement.withGeometry(request.geometry().id(), false, now);
        }
        try {
            catalog.putPlacement(request.seriesKey(), placement);
        } catch (RuntimeException e) {
            // Seção 0 do M3: cobre, entre outras, LeaderSyncingException (o ReplicationManager do
            // core recusa a escrita porque este líder ainda está em catch-up de um mandato
            // anterior) — qualquer falha aqui significa que NADA foi gravado, então não há
            // placement órfão a desfazer. NOT_LEADER (não ERROR): o cliente já sabe retentar.
            return notLeaderResponse();
        }
        recordPending(chosen.get(), nodes);
        return new PlaceResponse(SeriesStatus.OK, placement, null, null);
    }

    /**
     * Issue #167 (item 3): preenchimento oportunista do {@code definitionName} de um placement legado
     * ({@code ACTIVE}, sem nome) quando o {@code PLACE} do cliente traz o nome — sob o mesmo lock de
     * stripe já adquirido por {@link #handlePlace}. Não reescreve um placement já nomeado, nem um em
     * migração (a transição de conclusão/aborto o reescreveria por cima). Uma falha ao gravar não
     * atrapalha o {@code PLACE}: responde o placement como estava. Não há backfill em lote — só o
     * próximo {@code PLACE} de cada série (limitação documentada).
     */
    private SeriesPlacement backfillDefinitionName(PlaceRequest request, SeriesPlacement current) {
        String name = request.definitionName();
        if (name == null || name.isBlank() || current.definitionName() != null
                || current.state() != PlacementState.ACTIVE || !leaderView.isLeader()) {
            return current;
        }
        SeriesPlacement named = current.withDefinitionName(name, clock.millis());
        try {
            catalog.putPlacement(request.seriesKey(), named);
            return named;
        } catch (RuntimeException e) {
            return current;
        }
    }

    /**
     * B2 (achado do Refuter): {@code leaderNodeId} carrega quem, na visão de {@link #leaderView}, é
     * o líder atual — {@code null} se nem este nó sabe. O cliente ({@code PlacementResolver}) usa
     * esse valor para ir direto ao líder indicado na próxima tentativa, em vez de reconsultar
     * {@code ClusterRpc#leaderId()}.
     */
    private PlaceResponse notLeaderResponse() {
        String leaderId = leaderView.leaderId().orElse(null);
        return new PlaceResponse(SeriesStatus.NOT_LEADER, null,
                "este nó não é o líder atual", leaderId);
    }

    /**
     * Atende {@link Commands#CATALOG_LOOKUP}: confirma em lote, no líder, o placement de séries que a
     * réplica local do cliente não tinha (miss). Nunca cria placement — um miss aqui só pode virar
     * "não existe" definitivo do lado do cliente quando esta resposta é {@link SeriesStatus#OK} e a
     * chave está ausente de {@link CatalogLookupResponse#found()}. Havendo miss, responde
     * {@link SeriesStatus#NOT_LEADER} (com o hint do líder) enquanto a janela de graça pós-liderança não
     * passou ou enquanto a réplica deste líder ainda sincroniza — o cliente retenta.
     */
    private CatalogLookupResponse handleCatalogLookup(CatalogLookupRequest request) {
        if (!leaderView.isLeader()) {
            return CatalogLookupResponse.notLeader(leaderView.leaderId().orElse(null));
        }
        if (request.seriesKeys().size() > CatalogLookupRequest.MAX_KEYS) {
            return CatalogLookupResponse.error("lote de " + request.seriesKeys().size()
                    + " chaves excede o máximo de " + CatalogLookupRequest.MAX_KEYS);
        }

        Map<String, SeriesPlacement> found = new HashMap<>();
        boolean anyMiss = false;
        for (String key : request.seriesKeys()) {
            // Checagem barata a cada chave: se a liderança caiu no meio do lote, sai imediatamente em
            // vez de continuar gastando um round-trip de placementStrong por chave restante (pode ser
            // um RPC ao "novo" líder) só para a rechecagem final abaixo descartar tudo de qualquer jeito.
            if (!leaderView.isLeader()) {
                return CatalogLookupResponse.notLeader(leaderView.leaderId().orElse(null));
            }
            Optional<SeriesPlacement> placement = catalog.placementStrong(key);
            if (placement.isPresent()) {
                found.put(key, placement.get());
            } else {
                anyMiss = true;
            }
        }

        // Mesma janela de graça do PLACE (seção 0 do M3): a réplica do líder recém-eleito pode não
        // ter convergido ainda; um miss dentro dessa janela não pode virar "não existe" definitivo.
        // Idem enquanto a réplica deste líder ainda está em catch-up de um mandato anterior — o
        // PLACE já é protegido nesse estado pela recusa da escrita (LeaderSyncingException), mas
        // esta consulta é só leitura e precisa da checagem explícita.
        if (anyMiss && (clock.millis() - becameLeaderAtMs < placementGraceAfterLeadership.toMillis()
                || leaderSyncing.getAsBoolean())) {
            return CatalogLookupResponse.notLeader(leaderView.leaderId().orElse(null));
        }
        if (!leaderView.isLeader()) {
            // Perdeu a liderança durante a consulta.
            return CatalogLookupResponse.notLeader(leaderView.leaderId().orElse(null));
        }
        return CatalogLookupResponse.ok(found);
    }

    private Map<String, Long> snapshotPending(Collection<StorageNodeStatus> nodes) {
        Map<String, Long> pending = new HashMap<>(catalog.pendingMigrationSeriesByNode());
        for (StorageNodeStatus node : nodes) {
            PendingCounter counter = pendingByNode.get(node.nodeId());
            if (counter == null) {
                continue;
            }
            long count = counter.peek(node.reportedAtEpochMs());
            if (count > 0) {
                pending.merge(node.nodeId(), count, Long::sum);
            }
        }
        return pending;
    }

    private void recordPending(String nodeId, Collection<StorageNodeStatus> nodes) {
        long reportedAt = nodes.stream()
                .filter(node -> node.nodeId().equals(nodeId))
                .findFirst()
                .map(StorageNodeStatus::reportedAtEpochMs)
                .orElseGet(clock::millis);
        pendingByNode.computeIfAbsent(nodeId, ignored -> new PendingCounter()).increment(reportedAt);
    }

    /**
     * Contador de placements pendentes de um nó desde o último
     * {@code reportedAtEpochMs} observado. Zera sozinho quando percebe que o
     * relatório de status avançou — sem isso, uma rajada de placements
     * continuaria contando pendências já refletidas no {@code seriesCount}
     * reportado.
     */
    private static final class PendingCounter {
        private long reportedAtSeen = Long.MIN_VALUE;
        private long count;

        synchronized long peek(long reportedAtEpochMs) {
            resetIfAdvanced(reportedAtEpochMs);
            return count;
        }

        synchronized long increment(long reportedAtEpochMs) {
            resetIfAdvanced(reportedAtEpochMs);
            return ++count;
        }

        private void resetIfAdvanced(long reportedAtEpochMs) {
            if (reportedAtEpochMs != reportedAtSeen) {
                reportedAtSeen = reportedAtEpochMs;
                count = 0L;
            }
        }
    }
}
