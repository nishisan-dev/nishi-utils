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
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireResponse;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochSyncRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote.Outcome;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.RequestHandlerSupport;

import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Registrador de época do escritor num storage node (8.16.0, §3.3.6).
 *
 * <ul>
 *   <li>{@link Commands#WRITER_EPOCH_PROMISE}, {@link Commands#WRITER_EPOCH_READ} e
 *       {@link Commands#WRITER_EPOCH_SYNC}: qualquer nó, sobre o teto local ({@link WriterEpochState});</li>
 *   <li>{@link Commands#WRITER_EPOCH_ACQUIRE}: só o líder, pelo {@link WriterEpochAllocator}. Fora do líder
 *       responde {@link SeriesStatus#NOT_LEADER} com o líder conhecido.</li>
 * </ul>
 *
 * <p><b>Bootstrap.</b> Um nó sem teto válido (arquivo ausente ou ilegível) não vota nem anuncia
 * {@code writer.epoch.provider}. Uma tarefa periódica lê o teto dos pares e grava o máximo com fsync quando:</p>
 * <ol>
 *   <li><b>maioria durável:</b> pares <b>admitidos</b> pelo líder com teto válido em número de pelo menos
 *       {@code min(⌊|V|/2⌋+1, |V|-1)} responderam. Qualquer maioria que aceitou um intervalo intersecta esse conjunto num nó que ainda o
 *       guarda; ou</li>
 *   <li><b>visão completa ({@code mode=fresh}):</b> todos os pares de {@code V} responderam e nenhum nó de
 *       {@code V}, o próprio incluído, tem teto ilegível ({@code CORRUPT}). Pares sem arquivo e pares com teto
 *       válido podem se misturar; o nó adota o maior teto válido. É o que inicializa um cluster novo ou
 *       recém-atualizado da 8.15, em que nenhum nó tem arquivo. Um teto ilegível prova que o nó já votou e que
 *       o valor dele se perdeu: com ele em {@code V}, só a maioria durável pode reparar, e nunca de volta a 0.</li>
 * </ol>
 * <p>O nó com teto ilegível que não reúne a maioria durável anuncia
 * {@link StorageCapabilities#WRITER_EPOCH_STATE_CORRUPT} no status, para que o líder e o cliente expliquem o
 * {@code UNSUPPORTED_BY_NODE} ("teto de época corrompido, sem pares para bootstrap").</p>
 * <p>O bootstrap só roda com líder conhecido, com {@code ngrrd.nodes} em dia e com o próprio nó já registrado
 * na réplica local. {@code V} é a união dos registrados, dos storage nodes ativos na malha e do próprio nó.</p>
 */
public final class WriterEpochRequestHandler extends RequestHandlerSupport implements LeadershipListener, AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochRequestHandler.class.getName());

    /** Intervalo entre tentativas de bootstrap. */
    static final Duration BOOTSTRAP_INTERVAL = Duration.ofSeconds(1);

    /** Visão de membros do nó para o bootstrap. */
    public interface BootstrapView {
        /** Storage nodes registrados na réplica local de {@code ngrrd.nodes}. */
        Set<String> registered();

        /** Storage nodes ativos na malha (sem clientes). */
        Set<String> activeStorageMembers();

        /** Se a réplica local de {@code ngrrd.nodes} já alcançou os peers. */
        boolean caughtUp();

        /** Se há um líder eleito conhecido. */
        boolean leaderKnown();

        /**
         * Se {@code nodeId} foi admitido como votante pelo líder ({@code writerEpochVoterSince} em
         * {@code ngrrd.nodes}): só tetos de admitidos contam para o quórum de leitura do bootstrap.
         */
        default boolean admitted(String nodeId) {
            return true;
        }
    }

    private final NodeId self;
    private final WriterEpochState state;
    private final WriterEpochAllocator allocator;
    private final PlacementRequestHandler.LeaderView leaderView;
    private final BootstrapView bootstrapView;
    private final Duration requestTimeout;
    private final RpcPeers peers;
    private final ExecutorService fanOutExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private volatile ScheduledExecutorService bootstrapScheduler;
    /** Se o teto local foi reparado por bootstrap neste processo (anuncia {@code writer.epoch.repaired}). */
    private volatile boolean repairedByBootstrap;

    /**
     * @param transport      transporte do nó
     * @param self           este nó
     * @param state          teto local
     * @param rpc            pedidos aos pares
     * @param leaderView     liderança
     * @param membership     {@code V} e votantes do alocador (só usado como líder)
     * @param bootstrapView  visão de membros do bootstrap
     * @param requestTimeout prazo de cada onda de pedidos aos pares
     */
    public WriterEpochRequestHandler(Transport transport, NodeId self, WriterEpochState state, ClusterRpc rpc,
            PlacementRequestHandler.LeaderView leaderView, WriterEpochAllocator.Membership membership,
            BootstrapView bootstrapView, Duration requestTimeout) {
        super(transport, Set.of(Commands.WRITER_EPOCH_PROMISE, Commands.WRITER_EPOCH_READ,
                Commands.WRITER_EPOCH_SYNC, Commands.WRITER_EPOCH_ACQUIRE));
        this.self = Objects.requireNonNull(self, "self");
        this.state = Objects.requireNonNull(state, "state");
        this.leaderView = Objects.requireNonNull(leaderView, "leaderView");
        this.bootstrapView = Objects.requireNonNull(bootstrapView, "bootstrapView");
        this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
        this.peers = new RpcPeers(Objects.requireNonNull(rpc, "rpc"));
        this.allocator = new WriterEpochAllocator(peers, Objects.requireNonNull(membership, "membership"),
                java.time.Clock.systemUTC(), requestTimeout);
    }

    /**
     * Monta o registrador de um storage node a partir do catálogo e da malha: {@code V} são os registrados em
     * {@code ngrrd.nodes}; votam os que anunciam {@code writer.epoch.provider} (o próprio nó, pelo teto local).
     *
     * @param storageRole papel dos storage nodes na malha, para separá-los dos clientes no bootstrap
     */
    static WriterEpochRequestHandler forNode(NGridNode node, CatalogService catalog, WriterEpochState state,
            ClusterRpc rpc, PlacementRequestHandler.LeaderView leaderView, BooleanSupplier nodesCaughtUp,
            Duration requestTimeout, String storageRole) {
        NodeId self = node.transport().local().nodeId();
        WriterEpochAllocator.Membership membership = membership(catalog, self, state, nodesCaughtUp,
                leaderView::reachableNodeIds);
        BootstrapView bootstrapView = new BootstrapView() {
            @Override
            public Set<String> registered() {
                return membership.registered();
            }

            @Override
            public Set<String> activeStorageMembers() {
                return node.coordinator().activeMembers().stream()
                        .filter(info -> info.roles().contains(storageRole))
                        .map(info -> info.nodeId().value())
                        .collect(Collectors.toUnmodifiableSet());
            }

            @Override
            public boolean caughtUp() {
                return nodesCaughtUp.getAsBoolean();
            }

            @Override
            public boolean leaderKnown() {
                return rpc.leaderId().isPresent();
            }

            @Override
            public boolean admitted(String nodeId) {
                return membership.everVoted(nodeId);
            }
        };
        return new WriterEpochRequestHandler(node.transport(), self, state, rpc, leaderView, membership,
                bootstrapView, requestTimeout);
    }

    /**
     * {@code V} e votantes lidos da réplica local de {@code ngrrd.nodes}. Vota o nó <b>admitido</b> pelo líder
     * ({@code writerEpochVoterSince}) que anuncia {@code writer.epoch.provider} (o próprio nó, com o teto local
     * pronto); anunciar a capacidade sozinho não basta. "Admitido" vale para todos os nós, o líder incluído. É
     * candidato à admissão o nó que anuncia a capacidade e ainda não foi admitido; é pendente o nó desta versão
     * registrado e não admitido, sem teto corrompido.
     */
    static WriterEpochAllocator.Membership membership(CatalogService catalog, NodeId self, WriterEpochState state,
            BooleanSupplier nodesCaughtUp) {
        return membership(catalog, self, state, nodesCaughtUp, null);
    }

    /**
     * Como {@link #membership(CatalogService, NodeId, WriterEpochState, BooleanSupplier)}, com a malha alcançável
     * vista pelo líder ({@code null} = todos alcançáveis); o próprio nó é sempre alcançável.
     */
    static WriterEpochAllocator.Membership membership(CatalogService catalog, NodeId self, WriterEpochState state,
            BooleanSupplier nodesCaughtUp, Supplier<Set<String>> reachableNodes) {
        return new WriterEpochAllocator.Membership() {
            @Override
            public boolean reachable(String nodeId) {
                return reachableNodes == null || nodeId.equals(self.value())
                        || reachableNodes.get().contains(nodeId);
            }

            @Override
            public Set<String> registered() {
                return catalog.nodesLocal().stream()
                        .map(StorageNodeStatus::nodeId)
                        .collect(Collectors.toUnmodifiableSet());
            }

            /** Anuncia o provider no catálogo; o próprio nó, também com o teto local pronto. */
            private boolean provider(String nodeId) {
                boolean advertised = catalog.nodeStatusLocal(nodeId)
                        .map(status -> status.advertises(StorageCapabilities.WRITER_EPOCH_PROVIDER))
                        .orElse(false);
                return nodeId.equals(self.value()) ? advertised && state.isReady() : advertised;
            }

            @Override
            public boolean votes(String nodeId) {
                return everVoted(nodeId) && provider(nodeId);
            }

            @Override
            public boolean everVoted(String nodeId) {
                return catalog.nodeStatusLocal(nodeId).map(StorageNodeStatus::writerEpochVoter).orElse(false);
            }

            @Override
            public boolean candidate(String nodeId) {
                return !everVoted(nodeId) && provider(nodeId);
            }

            @Override
            public boolean bootstrapPending(String nodeId) {
                if (everVoted(nodeId) || corrupt(nodeId)) {
                    return false;
                }
                if (nodeId.equals(self.value())) {
                    return true;
                }
                return catalog.nodeStatusLocal(nodeId)
                        .map(status -> status.advertises(StorageCapabilities.WRITER_EPOCH_ACQUIRE))
                        .orElse(false);
            }

            @Override
            public boolean corrupt(String nodeId) {
                if (nodeId.equals(self.value())) {
                    return state.kind() == WriterEpochState.Kind.CORRUPT;
                }
                return catalog.nodeStatusLocal(nodeId)
                        .map(status -> status.advertises(StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT))
                        .orElse(false);
            }

            @Override
            public boolean reportedIssued(String nodeId) {
                if (nodeId.equals(self.value()) && state.isReady() && state.ceiling() > 0) {
                    return true;
                }
                return catalog.nodeStatusLocal(nodeId)
                        .map(status -> status.writerEpochCeiling() != null && status.writerEpochCeiling() > 0)
                        .orElse(false);
            }

            @Override
            public boolean caughtUp() {
                return nodesCaughtUp.getAsBoolean();
            }
        };
    }

    /** Alocador deste nó (atende {@code ACQUIRE} quando líder). */
    public WriterEpochAllocator allocator() {
        return allocator;
    }

    /** Teto local deste nó. */
    public WriterEpochState state() {
        return state;
    }

    /** Pedidos aos pares, com os ganchos de teste aplicados. */
    WriterEpochAllocator.Peers peers() {
        return peers;
    }

    /** Instala ganchos de teste no alocador e nos pedidos aos pares deste nó ({@code null} volta ao padrão). */
    void hooks(WriterEpochAllocator.Hooks hooks) {
        allocator.hooks(hooks);
    }

    /**
     * Capacidades dinâmicas: {@code writer.epoch.provider} só com teto válido, mais o marcador
     * {@code writer.epoch.repaired} se o teto veio de um bootstrap neste processo; com teto ilegível ainda não
     * reparado, o marcador {@code writer.epoch.stateCorrupt}.
     */
    public Set<String> capabilities() {
        return switch (state.kind()) {
            case READY -> repairedByBootstrap
                    ? Set.of(StorageCapabilities.WRITER_EPOCH_PROVIDER, StorageCapabilities.WRITER_EPOCH_REPAIRED)
                    : Set.of(StorageCapabilities.WRITER_EPOCH_PROVIDER);
            case CORRUPT -> Set.of(StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT);
            case ABSENT -> Set.of();
        };
    }

    /** Teto de época reportado no status do nó: o teto durável, ou {@code null} sem teto válido. */
    public Long reportedCeiling() {
        return state.isReady() ? state.ceiling() : null;
    }

    /** Métricas do registrador ({@code writerEpoch.ceiling}, {@code writerEpoch.ready}) e do alocador. */
    public Map<String, Long> metrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("writerEpoch.ceiling", state.ceiling());
        metrics.put("writerEpoch.ready", state.isReady() ? 1L : 0L);
        metrics.putAll(allocator.metrics());
        return metrics;
    }

    /** Inicia o bootstrap periódico, se o teto local ainda não é válido. */
    public void start() {
        if (state.isReady()) {
            return;
        }
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "ngrrd-writer-epoch-bootstrap");
            thread.setDaemon(true);
            return thread;
        });
        bootstrapScheduler = scheduler;
        // Primeira tentativa só depois de um intervalo: antes disso não há líder nem registro próprio na réplica.
        scheduler.scheduleWithFixedDelay(this::bootstrapTick, BOOTSTRAP_INTERVAL.toMillis(),
                BOOTSTRAP_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void bootstrapTick() {
        try {
            if (tryBootstrap()) {
                ScheduledExecutorService scheduler = bootstrapScheduler;
                if (scheduler != null) {
                    scheduler.shutdown();
                }
            }
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha no bootstrap do teto de época de " + self.value(), e);
        }
    }

    /**
     * Uma tentativa de bootstrap (ver o Javadoc da classe).
     *
     * @return se o teto local é válido ao fim da chamada
     */
    boolean tryBootstrap() {
        if (state.isReady()) {
            return true;
        }
        if (!bootstrapView.leaderKnown() || !bootstrapView.caughtUp()) {
            return false;
        }
        Set<String> registered = bootstrapView.registered();
        if (!registered.contains(self.value())) {
            return false;
        }
        Set<String> view = new TreeSet<>(registered);
        view.addAll(bootstrapView.activeStorageMembers());
        view.add(self.value());
        List<String> others = view.stream().filter(node -> !node.equals(self.value())).toList();
        int n = view.size();
        int majority = n / 2 + 1;
        Map<String, WriterEpochVote> votes = WriterEpochAllocator.fanOut(fanOutExecutor, others, peers::read,
                requestTimeout, Integer.MAX_VALUE, vote -> true);
        long max = 0L;
        int ready = 0;
        for (Map.Entry<String, WriterEpochVote> entry : votes.entrySet()) {
            if (entry.getValue().outcome() == Outcome.OK) {
                max = Math.max(max, entry.getValue().ceiling());
                // Só o teto de um votante admitido conta para o quórum: um nó READY que voltou com um volume
                // antigo (esquecido ou restaurado) responde, mas ainda não foi admitido pelo líder.
                if (bootstrapView.admitted(entry.getKey())) {
                    ready++;
                }
            }
        }
        boolean anyCorrupt = state.kind() == WriterEpochState.Kind.CORRUPT
                || votes.values().stream().anyMatch(vote -> vote.outcome() == Outcome.CORRUPT);
        boolean quorum = n >= 2 && ready >= Math.min(majority, n - 1);
        boolean fresh = votes.size() == others.size() && !anyCorrupt;
        if (!quorum && !fresh) {
            LOGGER.fine("NGRRD_WRITER_EPOCH_BOOTSTRAP_PENDING node=" + self.value() + " state=" + state.kind()
                    + " peersRead=" + votes.size() + " validPeers=" + ready + " corrupt=" + anyCorrupt + " view=" + n);
            return false;
        }
        WriterEpochState.Kind before = state.kind();
        try {
            if (state.bootstrap(max)) {
                repairedByBootstrap = true;
                LOGGER.info("NGRRD_WRITER_EPOCH_BOOTSTRAP mode=" + (quorum ? "quorum" : "fresh") + " node="
                        + self.value() + " peersRead=" + votes.size() + " validPeers=" + ready + " view=" + n
                        + " ceiling=" + max + " before=" + before);
            }
        } catch (IOException e) {
            LOGGER.log(Level.SEVERE, "NGRRD_WRITER_EPOCH_STATE_WRITE_FAILED bootstrap no=" + self.value(), e);
            return false;
        }
        return state.isReady();
    }

    @Override
    public void onLeaderChanged(NodeId newLeader) {
        allocator.onLeadershipChanged();
    }

    @Override
    protected Object handle(String command, Object body, NodeId source) {
        return switch (command) {
            case Commands.WRITER_EPOCH_PROMISE -> {
                WriterEpochPromiseRequest request = (WriterEpochPromiseRequest) body;
                yield state.promise(request.rangeStart(), request.rangeEnd());
            }
            case Commands.WRITER_EPOCH_READ -> state.read();
            case Commands.WRITER_EPOCH_SYNC -> state.sync(((WriterEpochSyncRequest) body).value());
            case Commands.WRITER_EPOCH_ACQUIRE -> handleAcquire((WriterEpochAcquireRequest) body, source);
            default -> throw new IllegalArgumentException("Comando não suportado por WriterEpochRequestHandler: "
                    + command);
        };
    }

    private WriterEpochAcquireResponse handleAcquire(WriterEpochAcquireRequest request, NodeId source) {
        if (!leaderView.isLeader()) {
            return new WriterEpochAcquireResponse(SeriesStatus.NOT_LEADER, leaderView.leaderId().orElse(null), 0L,
                    null, null);
        }
        String scope = request != null ? request.scope() : null;
        if (LOGGER.isLoggable(Level.FINE)) {
            LOGGER.fine("NGRRD_WRITER_EPOCH_ACQUIRE scope=" + scope + " origem="
                    + (source != null ? source.value() : "-"));
        }
        try {
            return WriterEpochAcquireResponse.ok(self.value(), allocator.acquire(scope, requestTimeout));
        } catch (NgrrdClusterException e) {
            return WriterEpochAcquireResponse.error(self.value(), e.code(), e.getMessage());
        }
    }

    @Override
    public void close() {
        ScheduledExecutorService scheduler = bootstrapScheduler;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        fanOutExecutor.shutdownNow();
        allocator.close();
    }

    /** Pedidos aos pares por {@link ClusterRpc}; o próprio nó é atendido direto pelo teto local. */
    private final class RpcPeers implements WriterEpochAllocator.Peers {

        private final ClusterRpc rpc;

        RpcPeers(ClusterRpc rpc) {
            this.rpc = rpc;
        }

        @Override
        public WriterEpochVote promise(String nodeId, long rangeStart, long rangeEnd, Duration timeout) {
            return call(nodeId, Commands.WRITER_EPOCH_PROMISE, new WriterEpochPromiseRequest(rangeStart, rangeEnd),
                    timeout, () -> state.promise(rangeStart, rangeEnd));
        }

        @Override
        public WriterEpochVote read(String nodeId, Duration timeout) {
            return call(nodeId, Commands.WRITER_EPOCH_READ, null, timeout, state::read);
        }

        @Override
        public WriterEpochVote sync(String nodeId, long value, Duration timeout) {
            return call(nodeId, Commands.WRITER_EPOCH_SYNC, new WriterEpochSyncRequest(value), timeout,
                    () -> state.sync(value));
        }

        private WriterEpochVote call(String nodeId, String command, Object body, Duration timeout,
                Supplier<WriterEpochVote> local) {
            allocator.hooks().beforePeerCall(command, nodeId);
            if (nodeId.equals(self.value())) {
                return local.get();
            }
            WriterEpochVote vote = rpc.call(NodeId.of(nodeId), command, body, WriterEpochVote.class, timeout);
            if (vote == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "resposta vazia de " + nodeId + " a " + command);
            }
            return vote;
        }
    }
}
