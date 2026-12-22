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
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcceptRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireResponse;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochResetRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochSyncRequest;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import dev.nishisan.utils.oss.cluster.rpc.RequestHandlerSupport;

import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Registrador de época do escritor num storage node (8.16.0, §3.3.6, desenho T14 rev. 2.2).
 *
 * <ul>
 *   <li>Comandos entre nós ({@link Commands#WRITER_EPOCH_NODE_COMMANDS}, prefixo {@code v2}): qualquer nó, sobre o
 *       registrador local ({@link WriterEpochState}, regras R1–R7);</li>
 *   <li>{@link Commands#WRITER_EPOCH_ACQUIRE}: só o líder, pelo {@link WriterEpochAllocator}. Fora do líder responde
 *       {@link SeriesStatus#NOT_LEADER} com o líder conhecido.</li>
 * </ul>
 *
 * <p>Não há bootstrap no nó: a formação, a admissão e o reset são comandos explícitos do operador
 * ({@code writer-epoch-init}, {@code writer-epoch-admit}, {@code writer-epoch-reset}), atendidos pelo líder. O
 * catálogo {@code ngrrd.nodes} é só espelho e nunca decide quórum.</p>
 */
public final class WriterEpochRequestHandler extends RequestHandlerSupport implements LeadershipListener,
        AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochRequestHandler.class.getName());
    /** Intervalo mínimo entre duas gravações do espelho de votantes. */
    static final Duration MIRROR_MIN_INTERVAL = Duration.ofSeconds(1);

    /** Ganchos de teste dos pedidos aos pares; nenhum faz nada por padrão. Não é API estável. */
    interface PeerHooks {
        /** Chamado antes de cada pedido a um peer; lançar simula a falta de resposta (partição). */
        default void beforePeerCall(String command, String nodeId) {
        }
    }

    static final PeerHooks NO_PEER_HOOKS = new PeerHooks() {
    };

    private final NodeId self;
    private final WriterEpochState state;
    private final WriterEpochAllocator allocator;
    private final WriterEpochLeader.Environment environment;
    private final ClusterRpc rpc;
    private final PlacementRequestHandler.LeaderView leaderView;
    private final Duration requestTimeout;
    private final ExecutorService fanOutExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private volatile PeerHooks peerHooks = NO_PEER_HOOKS;

    /**
     * @param transport      transporte do nó
     * @param self           este nó
     * @param state          registrador local
     * @param rpc            pedidos aos pares
     * @param leaderView     liderança e alcançabilidade
     * @param environment    dados externos do líder (catálogo, malha, espelho, relógio); as ondas são deste handler
     * @param requestTimeout prazo de cada onda de pedidos aos pares
     */
    WriterEpochRequestHandler(Transport transport, NodeId self, WriterEpochState state, ClusterRpc rpc,
            PlacementRequestHandler.LeaderView leaderView, WriterEpochLeader.Environment environment,
            Duration requestTimeout) {
        super(transport, union(Commands.WRITER_EPOCH_NODE_COMMANDS, Set.of(Commands.WRITER_EPOCH_ACQUIRE)));
        this.self = Objects.requireNonNull(self, "self");
        this.state = Objects.requireNonNull(state, "state");
        this.leaderView = Objects.requireNonNull(leaderView, "leaderView");
        this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
        if (requestTimeout.isNegative() || requestTimeout.isZero()) {
            throw new IllegalArgumentException("requestTimeout deve ser > 0");
        }
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.environment = Objects.requireNonNull(environment, "environment");
        this.allocator = new WriterEpochAllocator(new WriterEpochLeader(new RpcWaves(rpc), environment, Set.of()));
    }

    private static Set<String> union(Set<String> a, Set<String> b) {
        Set<String> all = new HashSet<>(a);
        all.addAll(b);
        return Set.copyOf(all);
    }

    /**
     * Monta o registrador de um storage node a partir do catálogo e da malha.
     *
     * @param storageRole papel dos storage nodes na malha, para separá-los dos clientes
     */
    static WriterEpochRequestHandler forNode(NGridNode node, CatalogService catalog, WriterEpochState state,
            ClusterRpc rpc, PlacementRequestHandler.LeaderView leaderView, BooleanSupplier nodesCaughtUp,
            Duration requestTimeout, String storageRole) {
        NodeId self = node.transport().local().nodeId();
        Supplier<Set<String>> mesh = () -> node.coordinator().activeMembers().stream()
                .filter(info -> info.roles().contains(storageRole))
                .map(info -> info.nodeId().value())
                .collect(Collectors.toUnmodifiableSet());
        return new WriterEpochRequestHandler(node.transport(), self, state, rpc, leaderView,
                environment(self.value(), catalog, LeaderStatusWriter.of(node), mesh, leaderView, nodesCaughtUp,
                        Clock.systemUTC(), requestTimeout),
                requestTimeout);
    }

    /**
     * Ambiente de produção do líder: catálogo local, malha, espelho em {@code ngrrd.nodes} e relógio do sistema.
     *
     * <p><b>Espelho e troca de líder.</b> A marca é gravada por {@code statusWriter}, só como líder: se a liderança
     * muda depois da leitura do status, a gravação é recusada em vez de seguir para o líder novo, e o que o operador
     * fez nele (drain, activate, manutenção, {@code writer-epoch-reset}, {@code forget-node}) fica como está. A
     * gravação assíncrona recusada é descartada: o líder reafirma o espelho na alocação seguinte. A limpeza do reset
     * recusada deixa a marca no catálogo e sai em WARNING; o operador repete o {@code writer-epoch-reset} no líder
     * atual, antes do {@code init}, só com nós alcançáveis no {@code --expect} (um inalcançável é recusado ali, e a
     * marca dele sai nesse mesmo reset).</p>
     *
     * <p>Fica de fora o líder deposto que ainda não sabe que foi deposto: enquanto o NGrid dele aceita gravações, a
     * marca entra na réplica dele, e o destino dela é o de qualquer escrita aceita nesse intervalo. O espelho não
     * decide voto: nenhuma época errada é concedida.</p>
     *
     * @param statusWriter grava as marcas de votante, só como líder
     */
    static WriterEpochLeader.Environment environment(String self, CatalogView catalog,
            LeaderStatusWriter statusWriter, Supplier<Set<String>> mesh,
            PlacementRequestHandler.LeaderView leaderView, BooleanSupplier nodesCaughtUp, Clock clock,
            Duration requestTimeout) {
        ThreadFactory mirrorThreads = Thread.ofVirtual().name("ngrrd-writer-epoch-mirror")
                .factory();
        return environment(self, catalog, statusWriter, mesh, leaderView, nodesCaughtUp, clock, requestTimeout,
                command -> mirrorThreads.newThread(command).start());
    }

    /** Como o anterior, com o executor das gravações do espelho escolhido por quem chama (testes). */
    static WriterEpochLeader.Environment environment(String self, CatalogView catalog,
            LeaderStatusWriter statusWriter, Supplier<Set<String>> mesh,
            PlacementRequestHandler.LeaderView leaderView, BooleanSupplier nodesCaughtUp, Clock clock,
            Duration requestTimeout, Executor mirrorExecutor) {
        SecureRandom random = new SecureRandom();
        return new WriterEpochLeader.Environment() {
            // A gravação do espelho pode esperar o prazo de replicação: fora do lock do alocador e da alocação.
            private final WriterEpochMirrorWriter mirrorWriter = new WriterEpochMirrorWriter(this::writeMirror,
                    mirrorExecutor, MIRROR_MIN_INTERVAL);

            /**
             * Grava as marcas de {@code voters}, nó a nó; depois do fechamento ou da perda da liderança, não começa
             * a do nó seguinte.
             */
            private void writeMirror(Map<String, Long> voters) {
                for (StorageNodeStatus status : catalog.nodesLocal()) {
                    mark(status.nodeId(), voters.containsKey(status.nodeId()),
                            () -> mirrorWriter.closed() || !leaderView.isLeader(), Level.FINE);
                }
            }

            /**
             * Grava ou limpa a marca de votante sob o lock do nó, salvo se {@code cancelled}; sem divergência na
             * réplica local, não toma o lock. Relê o status sob o lock e muda só a marca; um nó que saiu do catálogo
             * não é gravado. A falha, inclusive a recusa por este nó não liderar mais, vai para o log em
             * {@code failureLevel}.
             */
            private void mark(String node, boolean voter, BooleanSupplier cancelled, Level failureLevel) {
                if (cancelled.getAsBoolean() || catalog.nodeStatusLocal(node)
                        .map(status -> status.writerEpochVoter() == voter).orElse(true)) {
                    return;
                }
                try (var guard = CoordinationLocks.acquire(catalog.nodeStatusLock(node))) {
                    catalog.nodeStatusLocal(node)
                            .filter(status -> status.writerEpochVoter() != voter && !cancelled.getAsBoolean())
                            .ifPresent(status -> statusWriter.putNodeStatusAsLeader(
                                    status.withWriterEpochVoterSince(voter ? clock.millis() : null)));
                } catch (RuntimeException e) {
                    LOGGER.log(failureLevel, "Espelho do votante de época não confirmado para " + node
                            + (e instanceof LeaderStatusWriter.NotLeaderException ? ": este nó não é mais o líder" : "")
                            + (voter ? "" : "; a marca de votante pode continuar no catálogo"), e);
                }
            }

            @Override
            public String self() {
                return self;
            }

            @Override
            public Set<String> catalogNodes() {
                return catalog.nodesLocal().stream().map(StorageNodeStatus::nodeId)
                        .collect(Collectors.toUnmodifiableSet());
            }

            @Override
            public Set<String> meshStorageNodes() {
                return mesh.get();
            }

            @Override
            public boolean reachable(String node) {
                return node.equals(self) || leaderView.reachableNodeIds().contains(node);
            }

            @Override
            public boolean supportsRegister(String node) {
                return node.equals(self) || catalog.nodeStatusLocal(node)
                        .map(status -> status.advertises(StorageCapabilities.WRITER_EPOCH_ACQUIRE)).orElse(false);
            }

            @Override
            public boolean mirrorVoter(String node) {
                return catalog.nodeStatusLocal(node).map(StorageNodeStatus::writerEpochVoter).orElse(false);
            }

            @Override
            public boolean mirrorHistory() {
                return catalog.nodesLocal().stream()
                        .anyMatch(status -> status.writerEpochCeiling() != null && status.writerEpochCeiling() > 0);
            }

            /** Assíncrono, com fusão de pedidos e intervalo mínimo: nunca bloqueia a alocação. */
            @Override
            public void mirror(Map<String, Long> voters) {
                mirrorWriter.request(voters);
            }

            /**
             * Síncrono (comando de reset): descarta a gravação pendente e limpa as marcas. Funciona também depois do
             * fechamento, como fim de um reset que já apagou os registradores. O reset não falha por causa da marca
             * que não saiu, por isso ela vai para o log como aviso: nenhuma alocação a corrige depois.
             */
            @Override
            public void clearMirror(Collection<String> nodes) {
                mirrorWriter.clear(() -> nodes.forEach(node -> mark(node, false, () -> false, Level.WARNING)));
            }

            @Override
            public void closeMirror() {
                mirrorWriter.close();
            }

            @Override
            public boolean caughtUp() {
                return nodesCaughtUp.getAsBoolean();
            }

            @Override
            public long nowMillis() {
                return clock.millis();
            }

            @Override
            public long jitter() {
                return ThreadLocalRandom.current().nextLong(1_000L);
            }

            @Override
            public long nonce() {
                long value;
                do {
                    value = random.nextLong();
                } while (value == 0L);
                return value;
            }

            @Override
            public void backoff(long deadlineNanos) {
                long bound = Math.max(1L, requestTimeout.toMillis() / 4);
                if (deadlineNanos > 0L) {
                    bound = Math.min(bound, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
                }
                if (bound <= 0L) {
                    return;
                }
                try {
                    Thread.sleep(ThreadLocalRandom.current().nextLong(bound));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void backoff() {
                long bound = Math.max(1L, requestTimeout.toMillis() / 4);
                try {
                    Thread.sleep(ThreadLocalRandom.current().nextLong(bound));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
    }

    /** Alocador deste nó (atende {@code ACQUIRE} e os comandos de admin quando líder). */
    public WriterEpochAllocator allocator() {
        return allocator;
    }

    /**
     * Alocador avulso sobre as ondas deste nó, com {@code environment} dado: um segundo líder simultâneo nos testes
     * de cluster (o registrador não confia na liderança do NGrid). Quem chama fecha o alocador.
     */
    WriterEpochAllocator detachedAllocator(WriterEpochLeader.Environment environment) {
        return new WriterEpochAllocator(new WriterEpochLeader(new RpcWaves(rpc), environment, Set.of()));
    }

    /** Registrador local deste nó. */
    public WriterEpochState state() {
        return state;
    }

    /** Instala ganchos de teste nos pedidos aos pares ({@code null} volta ao padrão). */
    void peerHooks(PeerHooks hooks) {
        this.peerHooks = hooks != null ? hooks : NO_PEER_HOOKS;
    }

    /**
     * Capacidades dinâmicas, só informativas: {@code writer.epoch.provider} quando o nó é membro utilizável da
     * própria configuração instalada ({@code usable} em {@code C_s}, com a encarnação listada); o marcador
     * {@code writer.epoch.stateCorrupt} enquanto o registrador tiver {@code corruptOrigin}.
     */
    public Set<String> capabilities() {
        if (state.failed()) {
            return Set.of();
        }
        WriterEpochRegister register = state.register();
        Set<String> capabilities = new HashSet<>();
        if (register.committed() && Objects.equals(register.voters().get(self.value()), register.incarnation())) {
            capabilities.add(StorageCapabilities.WRITER_EPOCH_PROVIDER);
        }
        if (register.corruptOrigin()) {
            capabilities.add(StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT);
        }
        return Set.copyOf(capabilities);
    }

    /** Teto de época reportado no status do nó (só informativo); {@code null} com o registrador em falha. */
    public Long reportedCeiling() {
        return state.failed() ? null : state.ceiling();
    }

    /** Métricas do registrador local ({@code writerEpoch.ceiling}, {@code .mv}, {@code .usable}, {@code .failed}) e do alocador. */
    public Map<String, Long> metrics() {
        WriterEpochRegister register = state.register();
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("writerEpoch.ceiling", register.ceiling());
        metrics.put("writerEpoch.mv", register.mv());
        metrics.put("writerEpoch.usable", capabilities().contains(StorageCapabilities.WRITER_EPOCH_PROVIDER) ? 1L : 0L);
        metrics.put("writerEpoch.failed", state.failed() ? 1L : 0L);
        metrics.putAll(allocator.metrics());
        return metrics;
    }

    @Override
    public void onLeaderChanged(NodeId newLeader) {
        allocator.onLeadershipChanged();
    }

    @Override
    protected Object handle(String command, Object body, NodeId source) {
        if (Commands.WRITER_EPOCH_ACQUIRE.equals(command)) {
            return handleAcquire((WriterEpochAcquireRequest) body, source);
        }
        return dispatch(command, body);
    }

    /** Aplica um comando do registrador ao estado local. */
    WriterEpochReply dispatch(String command, Object body) {
        return switch (command) {
            case Commands.WRITER_EPOCH_READ -> state.read((WriterEpochReadRequest) body);
            case Commands.WRITER_EPOCH_PROMISE -> state.promise((WriterEpochPromiseRequest) body);
            case Commands.WRITER_EPOCH_PREPARE -> state.prepare((WriterEpochPrepareRequest) body);
            case Commands.WRITER_EPOCH_ACCEPT -> state.accept((WriterEpochAcceptRequest) body);
            case Commands.WRITER_EPOCH_SYNC -> state.sync((WriterEpochSyncRequest) body);
            case Commands.WRITER_EPOCH_RESET -> state.reset((WriterEpochResetRequest) body);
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
        fanOutExecutor.shutdownNow();
        allocator.close();
        environment.closeMirror();
    }

    /**
     * Ondas de produção: cada pedido em paralelo por {@link ClusterRpc} (o próprio nó é atendido direto pelo estado
     * local), com prazo {@code requestTimeout} por onda. Resposta que chega depois do prazo é descartada.
     */
    private final class RpcWaves implements WriterEpochLeader.Waves {

        private final ClusterRpc rpc;

        RpcWaves(ClusterRpc rpc) {
            this.rpc = rpc;
        }

        @Override
        public Map<String, WriterEpochReply> send(Map<String, WriterEpochLeader.Call> calls,
                Predicate<Map<String, WriterEpochReply>> enough) {
            return send(calls, enough, 0L);
        }

        @Override
        public Map<String, WriterEpochReply> send(Map<String, WriterEpochLeader.Call> calls,
                Predicate<Map<String, WriterEpochReply>> enough, long deadlineNanos) {
            Map<String, WriterEpochReply> replies = new LinkedHashMap<>();
            LinkedBlockingQueue<Reply> queue = new LinkedBlockingQueue<>();
            long waveDeadline = System.nanoTime() + requestTimeout.toNanos();
            long deadline = deadlineNanos > 0L && deadlineNanos - waveDeadline < 0L ? deadlineNanos : waveDeadline;
            int submitted = 0;
            for (Map.Entry<String, WriterEpochLeader.Call> entry : calls.entrySet()) {
                String target = entry.getKey();
                WriterEpochLeader.Call call = entry.getValue();
                try {
                    fanOutExecutor.execute(() -> {
                        WriterEpochReply reply = null;
                        try {
                            long remaining = deadline - System.nanoTime();
                            if (remaining > 0) {
                                reply = call(target, call, Duration.ofNanos(remaining));
                            }
                        } catch (RuntimeException e) {
                            LOGGER.log(Level.FINE, "Sem resposta de " + target + " a " + call.command(), e);
                        }
                        queue.add(new Reply(target, reply));
                    });
                    submitted++;
                } catch (RejectedExecutionException e) {
                    LOGGER.log(Level.FINE, "Executor do registrador de época fechado", e);
                }
            }
            int received = 0;
            while (received < submitted && !enough.test(replies)) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                Reply reply;
                try {
                    reply = queue.poll(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                if (reply == null) {
                    break;
                }
                received++;
                if (reply.reply() != null) {
                    replies.put(reply.target(), reply.reply());
                }
            }
            return replies;
        }

        private WriterEpochReply call(String target, WriterEpochLeader.Call call, Duration timeout) {
            peerHooks.beforePeerCall(call.command(), target);
            if (target.equals(self.value())) {
                return dispatch(call.command(), call.body());
            }
            WriterEpochReply reply = rpc.call(NodeId.of(target), call.command(), call.body(), WriterEpochReply.class,
                    timeout);
            if (reply == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "resposta vazia de " + target + " a "
                        + call.command());
            }
            return reply;
        }
    }

    private record Reply(String target, WriterEpochReply reply) {
    }
}
