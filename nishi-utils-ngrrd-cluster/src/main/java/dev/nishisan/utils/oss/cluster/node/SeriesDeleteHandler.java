package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.*;
import dev.nishisan.utils.oss.cluster.catalog.*;
import dev.nishisan.utils.oss.cluster.protocol.*;
import dev.nishisan.utils.oss.cluster.rpc.*;
import java.time.Clock;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.*;
import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.*;

/** Leader coordinates prepare/commit/apply; local phases are durable and generation fenced. */
public final class SeriesDeleteHandler extends RequestHandlerSupport implements StagedClose {
    private static final Logger LOG = Logger.getLogger(SeriesDeleteHandler.class.getName());
    private final CatalogView catalog;
    private final ClusterRpc rpc;
    private final SeriesLifecycleService lifecycle;
    private final BooleanSupplier leader, synced;
    private final Clock clock;
    /** Storages alcançáveis na visão do líder; um participante fora dela fecha o gate sem RPC. */
    private final Supplier<Set<String>> reachableNodeIds;
    /**
     * Prazo de cada inspeção do gate de criação e, com {@link #INSPECT_WAIT_SLACK}, da espera total. Também é o
     * prazo da sonda de {@link #recoverWithoutPlacement}.
     */
    private final Duration placementInspectTimeout;
    /** Inspeções do gate em paralelo, uma thread virtual por participante; nenhuma segura lock. */
    private final ExecutorService inspections = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("ngrrd-creation-gate-", 0).factory());
    private final Object[] driveLocks = java.util.stream.IntStream.range(0, 256).mapToObj(i -> new Object()).toArray();
    private final ScheduledExecutorService recovery = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "ngrrd-series-deletion-recovery"); thread.setDaemon(true);
        recoveryThread = thread;
        return thread;
    });
    /** RPC da thread de recuperação, cancelada no {@link #close()} (ver {@link #rpc()}). */
    private final CancellableRpc recoveryRpc;
    private volatile Thread recoveryThread;
    private volatile boolean closed;
    /** Se a espera do {@link #closeWithin(CloseBudget)} já foi feita. */
    private volatile boolean closeAwaited;
    /** Teto da espera do {@link #close()} pelo ciclo de recuperação em curso. */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);
    private volatile Duration closeTimeout = CLOSE_TIMEOUT;
    /** Folga da espera total do gate sobre {@code placementInspectTimeout}, para a entrega da resposta. */
    static final Duration INSPECT_WAIT_SLACK = Duration.ofMillis(250);
    /** Janela do log com taxa limitada de {@code NGRRD_PLACEMENT_UNAVAILABLE}. */
    private static final Duration UNAVAILABLE_LOG_WINDOW = Duration.ofSeconds(10);
    private static final long NEVER_LOGGED = Long.MIN_VALUE;
    /** Instante ({@link #clock}) do último WARNING {@code NGRRD_PLACEMENT_UNAVAILABLE}. */
    private final AtomicLong unavailableLoggedAtMs = new AtomicLong(NEVER_LOGGED);
    /** Ocorrências suprimidas desde o último WARNING {@code NGRRD_PLACEMENT_UNAVAILABLE}. */
    private final AtomicLong unavailableSuppressed = new AtomicLong();
    /** Ciclos seguidos de {@code recover()} com exclusão pendente antes do primeiro WARNING. */
    static final int PENDING_CYCLES_BEFORE_WARNING = 5;
    /** Janela do log com taxa limitada de {@code NGRRD_DELETE_PENDING}. */
    static final Duration PENDING_LOG_WINDOW = Duration.ofMinutes(1);
    /** Só a thread de recuperação (ou o teste, no lugar dela) toca estes dois campos. */
    private volatile int pendingCycles;
    private volatile long pendingLoggedAtMs = NEVER_LOGGED;
    /** Primeiro intervalo do backoff da recuperação, depois da primeira tentativa falha de uma operação. */
    static final Duration RECOVERY_BACKOFF_INITIAL = Duration.ofSeconds(1);
    /** Teto do backoff da recuperação: toda exclusão pendente é tentada de novo pelo menos a esta cadência. */
    static final Duration RECOVERY_BACKOFF_MAX = Duration.ofSeconds(60);
    /**
     * Período da reconstrução do índice de pendentes do catálogo enquanto este nó segue líder. Cobre a
     * escrita que chega à réplica do líder sem passar pelo {@code CatalogService} dele (ex.: a de um líder
     * antigo, encaminhada depois da reconstrução feita ao assumir).
     */
    static final Duration PENDING_INDEX_RESYNC = Duration.ofSeconds(60);
    private static final long NEVER_REBUILT = Long.MIN_VALUE;
    /**
     * Idade a partir da qual uma entrada {@code FINISHED} resolvida ({@link #resolvedFinished}) volta a ser
     * conferida no catálogo. Cobre o catálogo que regride depois da resolução (placement da mesma geração
     * ressuscitado) sem custar uma leitura por entrada por ciclo.
     */
    static final Duration RESOLVED_RECHECK = Duration.ofMinutes(10);
    /**
     * Espalhamento da reconferência: cada série soma à {@link #RESOLVED_RECHECK} um atraso fixo, derivado da
     * chave, de zero a esta duração. Depois de um restart todo o histórico é resolvido no mesmo ciclo; sem o
     * espalhamento, as reconferências também cairiam todas juntas, a cada 10 min.
     */
    static final Duration RESOLVED_RECHECK_SPREAD = Duration.ofMinutes(2);
    /**
     * Instante ({@link #clock}) da última reconstrução do índice de pendentes; {@link #NEVER_REBUILT} força
     * a próxima. Volta a {@link #NEVER_REBUILT} sempre que o nó deixa de ser líder sincronizado, para que
     * o novo mandato comece de uma varredura completa. Só a thread de recuperação (ou o teste) toca.
     */
    private volatile long pendingIndexRebuiltAtMs = NEVER_REBUILT;
    /**
     * Backoff da recuperação por série e {@code operationId}. Uma entrada só existe enquanto a operação está
     * pendente: sai quando a tentativa termina ({@code DELETED}/{@code NOT_FOUND}), quando a reserva some
     * do catálogo e quando o nó deixa de ser líder; o tamanho é limitado ao número de pendentes.
     */
    private final Map<RecoveryKey, RecoveryBackoff> recoveryBackoff = new ConcurrentHashMap<>();
    /**
     * Backoff do reenvio de {@code DELETE_RECOVER} por quem tem a entrada no journal, por série e
     * {@code operationId},
     * com a mesma progressão de {@link #recoveryBackoff}. Todo envio avança o intervalo, qualquer que seja a
     * resposta: a entrada que continua candidata depois de uma resposta não tem nada novo a pedir. Sai quando
     * a entrada do journal deixa de ser candidata ao reenvio.
     */
    private final Map<RecoveryKey, RecoveryBackoff> journalRecoveryBackoff = new ConcurrentHashMap<>();
    /**
     * Entradas {@code FINISHED} do journal já resolvidas, por série: geração e operação da entrada que, numa
     * leitura do catálogo, não tinha mais o que pedir ao líder. {@link #recoverJournal()} não lê o catálogo de
     * novo para elas; o histórico de exclusões concluídas custa uma leitura por entrada por processo, e não uma
     * por ciclo. Só em memória: depois de um restart, cada uma é conferida uma vez. Sai quando a entrada do
     * journal muda e expira depois de {@link #RESOLVED_RECHECK} (mais o espalhamento de {@link #resolvedJitterMs}),
     * para que um catálogo que regrediu depois da resolução seja percebido sem esperar um restart.
     */
    private final Map<String, ResolvedFinish> resolvedFinished = new ConcurrentHashMap<>();
    /**
     * Operações pendentes cuja última tentativa terminou em conflito de geração ({@code NGRRD_DELETE_STUCK}), com a
     * marca ({@link #conflictMarks}) do conflito; fonte do gauge {@code seriesDelete.conflicted}. Só em memória no
     * líder: {@link #recover()} faz {@code retainAll} com as pendentes, tira a operação cuja tentativa terminou sem
     * conflito novo (qualquer desfecho, inclusive falha antes do commit) e zera ao perder a liderança, como
     * {@link #recoveryBackoff}. Guardado por {@link #conflictedLock}, que cobre a mudança e a publicação do gauge
     * (nenhum I/O dentro).
     */
    private final Map<RecoveryKey, Long> conflicted = new HashMap<>();
    private final java.util.concurrent.locks.ReentrantLock conflictedLock = new java.util.concurrent.locks.ReentrantLock();
    /** Contador de conflitos registrados; só muda sob {@link #conflictedLock}. */
    private long conflictMarks;
    /** Janela do log com taxa limitada de falha do ciclo de recuperação. */
    static final Duration RECOVERY_LOG_WINDOW = Duration.ofMinutes(1);
    /** Instante ({@link #clock}) do último log de falha do ciclo de recuperação. */
    private final AtomicLong recoveryLoggedAtMs = new AtomicLong(NEVER_LOGGED);
    /** Falhas do ciclo de recuperação suprimidas desde o último log. */
    private final AtomicLong recoverySuppressed = new AtomicLong();

    /** Falhas seguidas da recuperação de uma operação e o instante a partir do qual ela é tentada de novo. */
    private record RecoveryBackoff(int failures, long nextAttemptAtMs) { }

    /**
     * Chave do backoff: série e operação. O {@code operationId} vem do cliente e não precisa ser único entre
     * séries (um lote pode reusar o mesmo), então só ele não identifica a reserva.
     */
    private record RecoveryKey(String seriesKey, String operationId) { }

    /**
     * Geração e operação de uma entrada {@code FINISHED} já resolvida ({@link #resolvedFinished}) e o instante
     * ({@link #clock}) da resolução, de onde sai a expiração.
     */
    private record ResolvedFinish(String generationId, String operationId, long resolvedAtMs) {
        boolean sameEntry(ResolvedFinish other) {
            return other != null && generationId.equals(other.generationId) && operationId.equals(other.operationId);
        }
    }

    /**
     * @param reachableNodeIds        storages alcançáveis na visão do líder (o próprio nó é sempre
     *                                considerado alcançável: a inspeção local não passa pela rede)
     * @param placementInspectTimeout prazo de cada {@code ngrrd.series.inspect} do gate de criação; positivo
     */
    public SeriesDeleteHandler(Transport transport, CatalogView catalog, ClusterRpc rpc,
            SeriesLifecycleService lifecycle, BooleanSupplier leader, BooleanSupplier synced, Clock clock,
            Supplier<Set<String>> reachableNodeIds, Duration placementInspectTimeout) {
        super(transport, Set.of(Commands.SERIES_DELETE, Commands.SERIES_DELETE_BATCH, Commands.DELETE_PREPARE,
                Commands.DELETE_COMMIT, Commands.DELETE_APPLY, Commands.DELETE_ABORT, Commands.DELETE_FINISH,
                Commands.DELETE_RECOVER, Commands.SERIES_INSPECT, Commands.RECONCILE));
        this.catalog = catalog; this.rpc = rpc; this.recoveryRpc = new CancellableRpc(rpc); this.lifecycle = lifecycle;
        this.leader = leader; this.synced = synced; this.clock = clock;
        this.reachableNodeIds = Objects.requireNonNull(reachableNodeIds, "reachableNodeIds");
        this.placementInspectTimeout = Objects.requireNonNull(placementInspectTimeout, "placementInspectTimeout");
        if (placementInspectTimeout.isNegative() || placementInspectTimeout.isZero())
            throw new IllegalArgumentException("placementInspectTimeout deve ser > 0");
    }
    public void start() { recovery.scheduleWithFixedDelay(this::recover, 1, 1, TimeUnit.SECONDS); }

    @Override protected Object handle(String command, Object body, NodeId source) {
        return switch (command) {
            case Commands.SERIES_DELETE -> delete((DeleteRequest) body);
            case Commands.SERIES_DELETE_BATCH -> {
                Map<String, DeleteResult> results = new LinkedHashMap<>();
                for (var request : ((DeleteBatchRequest) body).requests()) results.put(request.seriesKey(), delete(request));
                yield new DeleteBatchResponse(results);
            }
            case Commands.DELETE_PREPARE -> lifecycle.prepare((DeleteControlRequest) body);
            case Commands.DELETE_COMMIT -> lifecycle.commit((DeleteControlRequest) body);
            case Commands.DELETE_APPLY -> lifecycle.apply((DeleteControlRequest) body);
            case Commands.DELETE_ABORT -> lifecycle.abort((DeleteControlRequest) body);
            case Commands.DELETE_FINISH -> lifecycle.finish((DeleteControlRequest) body);
            case Commands.DELETE_RECOVER -> recoverReservation((DeleteControlRequest) body, source);
            case Commands.SERIES_INSPECT -> lifecycle.inspect(((SeriesCommandRequest) body).seriesKey());
            case Commands.RECONCILE -> lifecycle.reconcile((ReconcileRequest) body, rpc);
            default -> throw new IllegalArgumentException(command);
        };
    }

    /**
     * Gate de criação de série nova: protege contra dados sobreviventes não posicionados em qualquer
     * storage registrado. Participantes são os nós do catálogo que anunciam
     * {@link StorageCapabilities#SERIES_DELETE} (nós legados ficam de fora durante a atualização).
     *
     * <p>Um participante fora de {@code reachableNodeIds} fica indisponível sem RPC. Os alcançáveis são
     * inspecionados em paralelo, cada um com {@code placementInspectTimeout}, e a espera total é limitada a
     * esse prazo mais uma folga curta; timeout ou falha conta como indisponível. Precedência:
     * {@code QUARANTINED} &gt; {@code MIGRATING} (remoção em curso) &gt; {@code PLACEMENT_UNAVAILABLE}.</p>
     *
     * <p>Chamado pelo {@link PlacementRequestHandler} fora de qualquer lock de placement.</p>
     */
    public PlacementRequestHandler.CreationGateResult creationGate(String key) {
        List<String> participants = new ArrayList<>();
        for (var node : catalog.nodesLocal()) {
            if (node.capabilities().contains(StorageCapabilities.SERIES_DELETE)) participants.add(node.nodeId());
        }
        participants.sort(String::compareTo);
        if (participants.isEmpty()) return PlacementRequestHandler.CreationGateResult.OPEN;
        Set<String> reachable = reachableNodeIds.get();
        String self = rpc.localId().value();
        SortedSet<String> unavailable = new TreeSet<>();
        Map<String, Future<SeriesInspectResponse>> pending = new LinkedHashMap<>();
        for (String nodeId : participants) {
            if (!nodeId.equals(self) && !reachable.contains(nodeId)) { unavailable.add(nodeId); continue; }
            try {
                pending.put(nodeId, inspections.submit(() -> rpc.call(NodeId.of(nodeId), Commands.SERIES_INSPECT,
                        new SeriesCommandRequest(key), SeriesInspectResponse.class, placementInspectTimeout)));
            } catch (RejectedExecutionException e) {
                unavailable.add(nodeId); // handler fechado: o nó está parando
            }
        }
        boolean quarantined = false, deleting = false;
        long deadline = System.nanoTime() + placementInspectTimeout.plus(INSPECT_WAIT_SLACK).toNanos();
        try {
            for (var entry : pending.entrySet()) {
                try {
                    SeriesInspectResponse inspected = entry.getValue()
                            .get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                    if (inspected == null) { unavailable.add(entry.getKey()); continue; }
                    quarantined |= inspected.quarantined();
                    deleting |= inspected.deleting();
                } catch (TimeoutException e) {
                    unavailable.add(entry.getKey());
                } catch (ExecutionException e) {
                    unavailable.add(entry.getKey());
                    LOG.log(Level.FINE, "creation gate inspection failed: series=" + key + " node=" + entry.getKey(),
                            e.getCause());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                    "interrompido aguardando " + Commands.SERIES_INSPECT + " de " + key, e);
        } finally {
            // A inspeção que não respondeu a tempo é abandonada sem interrupção: a inspeção local pode estar
            // em I/O de canal de arquivo (interromper fecharia o canal), e a remota já tem o próprio prazo.
            for (var future : pending.values()) future.cancel(false);
        }
        if (quarantined) return PlacementRequestHandler.CreationGateResult.blocked(SeriesStatus.QUARANTINED);
        if (deleting) return PlacementRequestHandler.CreationGateResult.blocked(SeriesStatus.MIGRATING);
        if (!unavailable.isEmpty()) {
            logPlacementUnavailable(key, unavailable);
            return PlacementRequestHandler.CreationGateResult.unavailable(List.copyOf(unavailable));
        }
        return PlacementRequestHandler.CreationGateResult.OPEN;
    }

    /**
     * {@code NGRRD_PLACEMENT_UNAVAILABLE} com taxa limitada: no máximo um WARNING por
     * {@link #UNAVAILABLE_LOG_WINDOW}, com os nós da ocorrência atual e quantas ocorrências foram suprimidas
     * desde o último log — com um storage fora e séries novas chegando, um WARNING por PLACE inundaria o log.
     * Só contadores atômicos; o log em si sai fora de qualquer lock.
     */
    private void logPlacementUnavailable(String key, Collection<String> unavailable) {
        long now = clock.millis();
        long last = unavailableLoggedAtMs.get();
        boolean due = last == NEVER_LOGGED || now - last >= UNAVAILABLE_LOG_WINDOW.toMillis();
        if (!due || !unavailableLoggedAtMs.compareAndSet(last, now)) {
            unavailableSuppressed.incrementAndGet();
            return;
        }
        long suppressed = unavailableSuppressed.getAndSet(0);
        LOG.log(Level.WARNING, "NGRRD_PLACEMENT_UNAVAILABLE series=" + key + " nodes=" + unavailable
                + " suppressed=" + suppressed);
    }

    /** Origem de uma tentativa de exclusão: pedido de cliente ou laço de recuperação do líder. */
    enum Origin { CLIENT, RECOVERY }

    /**
     * Ponto único de contagem de {@code seriesDelete.recoveryAttempts}: toda chamada de {@code delete} ou
     * {@code recoverReservation} com origem {@link Origin#RECOVERY} passa por aqui, seja qual for o laço que a
     * dispara (hoje {@link #recover()}).
     */
    private void beginAttempt(Origin origin) {
        if (origin == Origin.RECOVERY) lifecycle.recordRecoveryAttempt();
    }

    /** Pedido de cliente: o status devolvido conta em {@code seriesDelete.requests.<STATUS>}. */
    public DeleteResult delete(DeleteRequest request) {
        DeleteResult result = delete(request, Origin.CLIENT);
        lifecycle.recordRequest(result.status());
        return result;
    }

    private DeleteResult delete(DeleteRequest request, Origin origin) {
        beginAttempt(origin);
        String key = request.seriesKey();
        try (var drive = CoordinationLocks.acquire(driveLocks[Math.floorMod(key.hashCode(), driveLocks.length)])) {
            ensureLeader();
            SeriesPlacement placement;
            try (var guard = CoordinationLocks.acquire(catalog.placementLock(key))) {
                ensureLeader();
                var current = catalog.placementStrong(key);
                if (current.isEmpty()) return DeleteResult.of(DeleteStatus.NOT_FOUND, null);
                placement = current.get();
                // Reserva vista pelo líder: entra já no índice de recuperação, sem esperar a reconstrução.
                if (placement.deletion() != null) catalog.notePendingDeletion(key);
                if (request.generationId() != null && !request.generationId().equals(placement.generationId()))
                    return DeleteResult.of(DeleteStatus.NOT_FOUND, null);
                if (placement.state() == PlacementState.MIGRATING) return refusal(DeleteStatus.REFUSED_MIGRATING, placement.ownerNodeId());
                if (placement.deletion() == null) {
                    List<String> participants = new ArrayList<>();
                    for (var node : catalog.nodesLocal()) {
                        var status = catalog.nodeStatusStrong(node.nodeId()).orElseThrow(() -> new DeleteFailureCause.MissingNodeStatusException(node.nodeId()));
                        if (!status.capabilities().contains(StorageCapabilities.SERIES_DELETE)) {
                            lifecycle.record(DeleteStatus.ERROR);
                            lifecycle.recordAttemptFailed(DeleteFailureCause.PARTICIPANT);
                            return DeleteResult.error(ErrorCode.UNSUPPORTED_BY_NODE, node.nodeId() + " does not announce series.delete");
                        }
                        participants.add(node.nodeId());
                    }
                    if (!participants.contains(placement.ownerNodeId())) {
                        lifecycle.recordAttemptFailed(DeleteFailureCause.PARTICIPANT);
                        return DeleteResult.error(ErrorCode.UNSUPPORTED_BY_NODE, "owner status unavailable: " + placement.ownerNodeId());
                    }
                    participants.sort(String::compareTo);
                    placement = placement.withDeletion(new SeriesDeletion(request.operationId(), request.precondition().lastWriteBefore(), participants, false), clock.millis());
                    catalog.putPlacement(key, placement);
                }
            }
            return drive(key, placement);
        } catch (RuntimeException e) {
            lifecycle.record(DeleteStatus.ERROR);
            lifecycle.recordAttemptFailed(DeleteFailureCause.of(e));
            return DeleteResult.error(e instanceof NgrrdClusterException n ? n.code() : ErrorCode.REMOTE_ERROR, e.getMessage());
        }
    }

    private DeleteResult refusal(DeleteStatus status, String owner) {
        lifecycle.record(status); return DeleteResult.of(status, owner);
    }
    private void ensureLeader() {
        if (closed || !leader.getAsBoolean() || !synced.getAsBoolean())
            throw new NgrrdClusterException(ErrorCode.NO_LEADER, "deletion requires the synchronized current leader");
    }
    /**
     * A RPC da condução de uma exclusão. O {@link #close()} cancela só as esperas da thread de recuperação; as de um pedido
     * de cliente seguem até a resposta ou o prazo, e param na próxima fase ({@link #ensureLeader()}).
     */
    private ClusterRpc rpc() {
        return Thread.currentThread() == recoveryThread ? recoveryRpc : rpc;
    }
    private DeleteResult phase(String node, String command, String key, SeriesPlacement placement) {
        ensureLeader();
        return rpc().call(NodeId.of(node), command, new DeleteControlRequest(key, placement), DeleteResult.class);
    }

    private DeleteResult drive(String key, SeriesPlacement placement) {
        if (!placement.deletion().committed()) {
            try {
                for (String node : placement.deletion().participants()) {
                    DeleteResult response = phase(node, Commands.DELETE_PREPARE, key, placement);
                    if (response.status() != DeleteStatus.DELETED) {
                        cancel(key, placement);
                        lifecycle.recordCancelled();
                        lifecycle.recordAttemptFailed(DeleteFailureCause.PARTICIPANT);
                        lifecycle.record(response.status());
                        return response;
                    }
                }
                try (var guard = CoordinationLocks.acquire(catalog.placementLock(key))) {
                    ensureLeader();
                    var current = catalog.placementStrong(key).orElseThrow();
                    requireSame(current, placement);
                    placement = current.withDeletion(current.deletion().commit(), clock.millis());
                    catalog.putPlacement(key, placement);
                }
            } catch (RuntimeException e) {
                // Cancellation checks the authoritative phase: a lost commit response is never rolled back.
                try { cancel(key, placement); } catch (RuntimeException ignored) { }
                throw e;
            }
        }
        RecoveryKey operation = new RecoveryKey(key, placement.deletion().operationId());
        boolean conflict = false;
        try {
            // Depois do ponto de não retorno (committed=true no catálogo): o participante cuja fase falha é sondado,
            // e o que comprovadamente não tem a geração em exclusão é pulado (skipIfAbsent). A decisão não é
            // persistida: cada tentativa a recalcula a partir do catálogo e do journal do participante.
            Set<String> skipped = new HashSet<>();
            for (String node : placement.deletion().participants()) {
                try { phase(node, Commands.DELETE_COMMIT, key, placement); }
                catch (RuntimeException failure) { skipIfAbsent(key, placement, node, Commands.DELETE_COMMIT, failure, skipped); }
            }
            for (String node : placement.deletion().participants()) {
                if (skipped.contains(node)) continue;
                try { phase(node, Commands.DELETE_APPLY, key, placement); }
                catch (RuntimeException failure) { skipIfAbsent(key, placement, node, Commands.DELETE_APPLY, failure, skipped); }
            }
            // requireSame também revalida a reserva entre a sonda e a remoção: se ela mudou, sai Stale e a
            // próxima tentativa decide com o estado novo.
            try (var guard = CoordinationLocks.acquire(catalog.placementLock(key))) {
                ensureLeader();
                var current = catalog.placementStrong(key);
                if (current.isPresent()) {
                    requireSame(current.get(), placement);
                    catalog.removePlacement(key);
                    lifecycle.recordCompleted();
                }
            }
        } catch (DeleteFailureCause.GenerationConflictException e) {
            conflict = true;
            throw e;
        } finally {
            noteConflict(operation, conflict);
        }
        // Finish changes only the matching local tombstone. A fresh generation is never touched.
        for (String node : placement.deletion().participants()) {
            try { phase(node, Commands.DELETE_FINISH, key, placement); }
            catch (RuntimeException e) { LOG.log(Level.FINE, "tombstone finalization will retry: " + key, e); }
        }
        return DeleteResult.of(DeleteStatus.DELETED, placement.ownerNodeId());
    }

    /**
     * Sonda {@code node} com {@code SERIES_INSPECT} depois que a fase confirmada {@code command} falhou nele. A decisão
     * usa só o estado durável respondido, nunca a mensagem da falha:
     * <ul>
     *   <li><b>ausente</b> ({@code exists=false}, geração diferente da reserva, inclusive nula, e fase que não é de
     *       série viva, {@link #livePhase}): o nó não tem bytes da série nem entrada da geração em exclusão, então não
     *       há o que apagar nele. Ele entra em {@code skipped},
     *       não recebe mais nenhuma fase desta tentativa, e sai o WARNING
     *       {@code NGRRD_DELETE_PARTICIPANT_ABSENT};</li>
     *   <li><b>conflito</b> ({@code exists=true} e geração diferente, inclusive nula: bytes que não são comprovadamente
     *       da geração em exclusão; ou, mesmo sem bytes, entrada viva de outra geração, {@link #livePhase}): sai o SEVERE {@code NGRRD_DELETE_STUCK motivo=GENERATION_CONFLICT} e a tentativa
     *       para com {@link DeleteFailureCause.GenerationConflictException}, sem apagar nada;</li>
     *   <li>sonda que falhou (prazo, erro, sem liderança), sem resposta, ou com a mesma geração da reserva: relança
     *       {@code failure}, como antes da sonda existir. Um participante inalcançável nunca é tratado como ausente.</li>
     * </ul>
     * Um {@code deleting=true} de outra geração não impede o pulo: é estado dela, não da geração em exclusão.
     *
     * <p>Roda sob o {@code driveLock} da série, com o mesmo prazo de {@link #recoverWithoutPlacement}, e só no
     * caminho de falha: o caminho feliz não ganha RPC.</p>
     */
    private void skipIfAbsent(String key, SeriesPlacement placement, String node, String command,
            RuntimeException failure, Set<String> skipped) {
        SeriesInspectResponse inspected;
        try {
            ensureLeader();
            inspected = rpc().call(NodeId.of(node), Commands.SERIES_INSPECT, new SeriesCommandRequest(key),
                    SeriesInspectResponse.class, placementInspectTimeout);
        } catch (RuntimeException probeFailure) {
            failure.addSuppressed(probeFailure);
            throw failure;
        }
        String generation = placement.generationId();
        if (inspected == null || generation.equals(inspected.generationId())) throw failure;
        String operation = placement.deletion().operationId();
        if (inspected.exists() || livePhase(inspected.phase())) {
            String alarm = "NGRRD_DELETE_STUCK motivo=GENERATION_CONFLICT série=" + key + " nó=" + node
                    + " geração=" + generation + " geraçãoLocal=" + inspected.generationId()
                    + " quarentena=" + inspected.quarantined() + " faseLocal=" + inspected.phase()
                    + " operação=" + operation + " fase=" + command
                    + " ação='ver doc/oss/ngrrd-cluster.md#exclusão-em-conflito"
                    + (inspected.quarantined() ? "; com quarentena, depois da conclusão devolva o objeto e rode"
                            + " ngrrd-admin reconcile " + node + " --series " + key + " --adopt ou --purge-orphans" : "")
                    + "'";
            LOG.log(Level.SEVERE, alarm);
            var conflict = new DeleteFailureCause.GenerationConflictException(alarm);
            conflict.addSuppressed(failure);
            throw conflict;
        }
        skipped.add(node);
        lifecycle.recordParticipantSkipped();
        LOG.log(Level.WARNING, "NGRRD_DELETE_PARTICIPANT_ABSENT série=" + key + " nó=" + node
                + " geração=" + generation + " geraçãoLocal=" + inspected.generationId()
                + " existe=false emExclusãoLocal=" + inspected.deleting() + " faseLocal=" + inspected.phase()
                + " operação=" + operation
                + " fase=" + command + " falha=" + failure.getMessage());
    }

    /**
     * Se a fase do journal do participante ({@link SeriesInspectResponse#phase()}), de uma geração que não é a da
     * reserva, é de uma série viva: o participante acredita ter outra geração em uso, mesmo sem bytes ainda (por
     * exemplo, G2 recém-criada por um líder novo enquanto um líder deposto ainda vê G). Pular removeria o placement
     * que o líder deposto vê, e com ele o de G2 no catálogo real.
     * <ul>
     *   <li>{@code null} (sem entrada, ou participante anterior à 8.16, que não envia a fase): não é viva; vale a
     *       regra de pulo da sonda;</li>
     *   <li>{@code FINISHED}, {@code DELETED} e {@code COMMITTED} (exclusão confirmada daquela geração): terminais;</li>
     *   <li>{@code QUARANTINED}: aqui sempre sem bytes ({@code exists=false}; com bytes já é conflito). A quarentena só
     *       nasce com o objeto no volume, então sem ele não há dado a proteger, e tratá-la como viva prenderia a
     *       exclusão sem saída: o {@code reconcile} só enxerga a chave com o objeto e recusa com o placement da reserva
     *       presente;</li>
     *   <li>{@code PREPARED}: aqui sempre sem bytes (com bytes já é conflito). É uma exclusão de G' em preparo, sem
     *       dado de G' a proteger naquele nó; tratá-la como viva prenderia as duas reservas, porque o
     *       {@code recoverJournal} do participante só aborta o {@code PREPARED} de G' quando a reserva de G sai do
     *       catálogo. Depois do pulo, a de G' segue o próprio caminho no journal;</li>
     *   <li>{@code ACTIVE} e qualquer fase desconhecida (versão futura): viva.</li>
     * </ul>
     */
    private static boolean livePhase(String phase) {
        if (phase == null) return false;
        SeriesLifecycleJournal.Phase known;
        try {
            known = SeriesLifecycleJournal.Phase.valueOf(phase);
        } catch (IllegalArgumentException unknown) {
            return true;
        }
        // Switch exaustivo de propósito: uma fase nova no journal precisa ser classificada aqui.
        return switch (known) {
            case FINISHED, DELETED, COMMITTED, QUARANTINED, PREPARED -> false;
            case ACTIVE -> true;
        };
    }

    /** Atualiza {@link #conflicted} com o desfecho da tentativa e publica o gauge {@code seriesDelete.conflicted}. */
    private void noteConflict(RecoveryKey operation, boolean conflict) {
        conflictedLock.lock();
        try {
            if (conflict) conflicted.put(operation, ++conflictMarks);
            else conflicted.remove(operation);
            lifecycle.conflictedDeletes(conflicted.size());
        } finally {
            conflictedLock.unlock();
        }
    }

    /** Marca do último conflito registrado: tirada antes de uma tentativa, para {@link #clearUnlessConflictedSince}. */
    private long conflictMark() {
        conflictedLock.lock();
        try {
            return conflictMarks;
        } finally {
            conflictedLock.unlock();
        }
    }

    /**
     * Tira {@code operation} do gauge se nenhum conflito dela foi registrado depois de {@code mark}: a tentativa que
     * acabou de terminar teve outro desfecho, mesmo que tenha falhado antes de chegar à sonda.
     */
    private void clearUnlessConflictedSince(RecoveryKey operation, long mark) {
        conflictedLock.lock();
        try {
            Long marked = conflicted.get(operation);
            if (marked != null && marked <= mark) conflicted.remove(operation);
            lifecycle.conflictedDeletes(conflicted.size());
        } finally {
            conflictedLock.unlock();
        }
    }

    /** {@code retainAll} de {@link #conflicted} com as operações pendentes, e publica o gauge. */
    private void retainConflicted(Set<RecoveryKey> pendingOperations) {
        conflictedLock.lock();
        try {
            conflicted.keySet().retainAll(pendingOperations);
            lifecycle.conflictedDeletes(conflicted.size());
        } finally {
            conflictedLock.unlock();
        }
    }

    private void requireSame(SeriesPlacement current, SeriesPlacement expected) {
        if (!current.generationId().equals(expected.generationId()) || current.deletion() == null
                || !current.deletion().operationId().equals(expected.deletion().operationId()))
            throw new DeleteFailureCause.StaleReservationException();
    }
    private void cancel(String key, SeriesPlacement placement) {
        try (var guard = CoordinationLocks.acquire(catalog.placementLock(key))) {
            ensureLeader();
            var current = catalog.placementStrong(key);
            if (current.isPresent()) {
                requireSame(current.get(), placement);
                if (current.get().deletion().committed()) return;
                catalog.putPlacement(key, current.get().withDeletion(null, clock.millis()));
            }
        }
        for (String node : placement.deletion().participants()) {
            try { phase(node, Commands.DELETE_ABORT, key, placement); }
            catch (RuntimeException e) { LOG.log(Level.FINE, "preparation cancellation will retry: " + key, e); }
        }
    }

    private DeleteResult recoverReservation(DeleteControlRequest request, NodeId source) {
        beginAttempt(Origin.RECOVERY);
        try {
            return doRecoverReservation(request, source);
        } catch (RuntimeException e) {
            lifecycle.recordAttemptFailed(DeleteFailureCause.of(e));
            throw e;
        }
    }

    /**
     * {@code DELETE_RECOVER} de um participante ({@code source}) com a reserva confirmada do journal dele.
     *
     * <ul>
     *   <li>Placement com a reserva: conduz o que falta.</li>
     *   <li>Placement de outra geração: a do pedido já foi substituída, e o participante recebe só o
     *       {@code DELETE_FINISH} idempotente ({@link #finishSuperseded}).</li>
     *   <li>Placement da mesma geração sem reserva (catálogo que regrediu): regrava a reserva confirmada e conduz.</li>
     *   <li>Placement ausente: nunca é regravado só por causa do pedido. A remoção do placement é o marcador
     *       replicado de conclusão ({@link #drive} só remove depois do {@code DELETE_APPLY} de todos), então o
     *       participante é sondado: se já aplicou, recebe só o {@code DELETE_FINISH} idempotente
     *       ({@link #recoverWithoutPlacement}).</li>
     * </ul>
     */
    private DeleteResult doRecoverReservation(DeleteControlRequest request, NodeId source) {
        String key = request.seriesKey();
        try (var drive = CoordinationLocks.acquire(driveLocks[Math.floorMod(key.hashCode(), driveLocks.length)])) {
            ensureLeader();
            SeriesPlacement placement;
            boolean superseded = false;
            try (var guard = CoordinationLocks.acquire(catalog.placementLock(key))) {
                ensureLeader();
                var current = catalog.placementStrong(key);
                placement = request.placement();
                if (current.isPresent() && !current.get().generationId().equals(placement.generationId())) {
                    superseded = true;
                } else if (current.isPresent() && current.get().deletion() != null) {
                    catalog.notePendingDeletion(key);
                    requireSame(current.get(), placement);
                    placement = current.get();
                } else {
                    if (placement.deletion() == null || !placement.deletion().committed())
                        return DeleteResult.of(DeleteStatus.NOT_FOUND, null);
                    if (current.isEmpty()) placement = null;
                    else catalog.putPlacement(key, placement);
                }
            }
            if (!superseded) {
                if (placement == null) return recoverWithoutPlacement(key, request.placement(), source);
                return drive(key, placement);
            }
        }
        // O FINISH é idempotente e protegido por geração e operationId: não precisa do driveLock, e um RPC
        // remoto demorado não deve prender o stripe da série (nem os de outras séries que o dividem).
        return finishSuperseded(key, request.placement(), source);
    }

    /**
     * {@code DELETE_RECOVER} de uma geração que o catálogo já substituiu por outra. Chamado depois da leitura
     * forte que viu a geração nova, já fora do {@code driveLock} e do lock de placement da série.
     *
     * <p>Só {@link #drive} remove um placement, e só depois do {@code DELETE_APPLY} de todos; uma geração nova
     * só nasce com a anterior fora do catálogo. Então a operação do pedido já concluiu: o participante
     * ({@code source}) recebe o {@code DELETE_FINISH} idempotente, que só muda o tombstone daquela geração e
     * operação, e a resposta é {@code NOT_FOUND}, sem placement gravado e sem contar {@code completed}. Sem o
     * FINISH, o participante que ficou em {@code DELETED} (FINISH perdido na janela entre a remoção e a
     * criação da geração nova) pediria a recuperação para sempre.</p>
     */
    private DeleteResult finishSuperseded(String key, SeriesPlacement placement, NodeId source) {
        if (source != null && placement.deletion() != null
                && placement.deletion().participants().contains(source.value()))
            phase(source.value(), Commands.DELETE_FINISH, key, placement);
        return DeleteResult.of(DeleteStatus.NOT_FOUND, null);
    }

    /**
     * Reserva confirmada cujo placement não está no catálogo. Chamado sob o {@code driveLock} da série, depois da
     * leitura forte que viu o placement ausente.
     *
     * <p>{@link #drive} só remove o placement depois de todo participante responder ao {@code DELETE_APPLY}, e o
     * participante grava {@code DELETED} no journal antes de responder; o journal de uma geração não volta de
     * {@code DELETED}/{@code FINISHED} para {@code COMMITTED}. Então o participante que, sondado depois da leitura,
     * já não está em exclusão naquela geração não tem fase a reconduzir: recebe só o {@code DELETE_FINISH} e a
     * resposta é {@code DELETED}, sem placement regravado e sem contar {@code completed}. A decisão depende só do
     * catálogo replicado e do journal durável do participante, e vale igual para um líder novo.</p>
     *
     * <p>Se o participante ainda está {@code PREPARED}/{@code COMMITTED} naquela geração, a ausência não veio do
     * fluxo (o catálogo perdeu a reserva): a reserva confirmada é regravada e conduzida, como antes.</p>
     */
    private DeleteResult recoverWithoutPlacement(String key, SeriesPlacement placement, NodeId source) {
        if (source == null || !placement.deletion().participants().contains(source.value()))
            return DeleteResult.of(DeleteStatus.NOT_FOUND, null);
        ensureLeader();
        // Mesmo prazo das inspeções do gate de criação: a sonda roda sob o driveLock da série.
        SeriesInspectResponse inspected = rpc().call(source, Commands.SERIES_INSPECT, new SeriesCommandRequest(key),
                SeriesInspectResponse.class, placementInspectTimeout);
        if (inspected == null)
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, Commands.SERIES_INSPECT + " sem resposta: " + source);
        if (!inspected.deleting() || !placement.generationId().equals(inspected.generationId())) {
            phase(source.value(), Commands.DELETE_FINISH, key, placement);
            return DeleteResult.of(DeleteStatus.DELETED, placement.ownerNodeId());
        }
        try (var guard = CoordinationLocks.acquire(catalog.placementLock(key))) {
            ensureLeader();
            // Algo gravou a série entre a leitura e a sonda: o próximo pedido decide com o estado novo.
            if (catalog.placementStrong(key).isPresent()) throw new DeleteFailureCause.StaleReservationException();
            catalog.putPlacement(key, placement);
        }
        return drive(key, placement);
    }

    /**
     * Ciclo de recuperação (a cada 1 s). Contagem de métricas: {@code seriesDelete.recoveryAttempts} sai de
     * {@link #beginAttempt}, chamado por {@code delete(request, Origin.RECOVERY)} e por
     * {@code recoverReservation}; {@code seriesDelete.pending} e o alarme {@code NGRRD_DELETE_PENDING} saem de
     * {@link #trackPending}. Quem reescrever este laço só precisa manter essas chamadas.
     *
     * <p>No líder, as pendentes vêm de {@link CatalogView#pendingDeletionsLocal()} (um índice, custo
     * proporcional aos pendentes) e não de uma cópia do catálogo. O índice é reconstruído por varredura
     * completa quando o nó passa a ser líder sincronizado e a cada {@link #PENDING_INDEX_RESYNC}. Cada
     * operação tem backoff exponencial próprio, de {@link #RECOVERY_BACKOFF_INITIAL} a
     * {@link #RECOVERY_BACKOFF_MAX}; o gauge conta todas as pendentes, inclusive as em espera.</p>
     *
     * <p>Antes, {@link #recoverJournal()} trata o journal local entrada a entrada: a falha de uma não pula a
     * parte do líder, e o reenvio de {@code DELETE_RECOVER} tem backoff próprio por operação.</p>
     */
    void recover() {
        if (closed || !synced.getAsBoolean()) {
            pendingIndexRebuiltAtMs = NEVER_REBUILT;
            return;
        }
        try {
            recoverJournal();
            if (leader.getAsBoolean()) {
                long now = clock.millis();
                long rebuiltAt = pendingIndexRebuiltAtMs;
                // Relógio que recuou (now < rebuiltAt) também força a reconstrução: senão ela ficaria parada.
                if (rebuiltAt == NEVER_REBUILT || now < rebuiltAt || now - rebuiltAt >= PENDING_INDEX_RESYNC.toMillis()) {
                    int found = catalog.rebuildPendingDeletions();
                    pendingIndexRebuiltAtMs = now;
                    LOG.log(Level.FINE, "series deletion pending index rebuilt: found=" + found);
                }
                List<Map.Entry<String, SeriesPlacement>> pending = new ArrayList<>(catalog.pendingDeletionsLocal().entrySet());
                trackPending(pending);
                Set<RecoveryKey> pendingOperations = new HashSet<>();
                for (var item : pending) {
                    pendingOperations.add(new RecoveryKey(item.getKey(), item.getValue().deletion().operationId()));
                }
                recoveryBackoff.keySet().retainAll(pendingOperations);
                retainConflicted(pendingOperations);
                for (var item : pending) {
                    if (closed) return;
                    SeriesDeletion deletion = item.getValue().deletion();
                    RecoveryKey operation = new RecoveryKey(item.getKey(), deletion.operationId());
                    RecoveryBackoff backoff = recoveryBackoff.get(operation);
                    if (!due(backoff, clock.millis())) continue;
                    long mark = conflictMark();
                    DeleteResult result = delete(new DeleteRequest(item.getKey(),
                            new DeletePrecondition(deletion.lastWriteBefore()), deletion.operationId()), Origin.RECOVERY);
                    clearUnlessConflictedSince(operation, mark);
                    recordRecoveryOutcome(operation, backoff, result);
                }
            } else {
                pendingIndexRebuiltAtMs = NEVER_REBUILT;
                recoveryBackoff.clear();
                retainConflicted(Set.of());
                trackPending(List.of());
            }
        } catch (RuntimeException e) { logRecoveryDeferred(e); }
    }

    /**
     * Lado de quem tem a entrada no journal: aborta o {@code PREPARED} cuja reserva sumiu e pede ao líder
     * ({@code DELETE_RECOVER}) que conclua o que já foi confirmado. Cada entrada tem o próprio
     * {@code try}: a falha de uma (RPC, líder indisponível) não pula as demais nem a parte do líder em
     * {@link #recover()}. O reenvio de cada operação segue {@link #journalRecoveryBackoff}.
     *
     * <p>Só lê o catálogo para as entradas que ainda podem ter o que fazer: as fases não terminais
     * ({@code PREPARED}, {@code COMMITTED}, {@code DELETED}) e a {@code FINISHED} ainda não resolvida
     * ({@link #resolvedFinished}). {@code ACTIVE} e {@code QUARANTINED} não são da recuperação de exclusão.
     * Leituras por ciclo: O(exclusões pendentes neste nó), não O(histórico do journal); a cada
     * {@link #RESOLVED_RECHECK} cada resolvida é reconferida uma vez, espalhadas por
     * {@link #RESOLVED_RECHECK_SPREAD}.</p>
     */
    private void recoverJournal() {
        Set<RecoveryKey> candidates = new HashSet<>();
        Set<String> resolved = new HashSet<>();
        for (var local : lifecycle.journal().snapshot().entrySet()) {
            if (closed) return;
            var entry = local.getValue(); String key = local.getKey();
            if (entry.placement() == null || entry.placement().deletion() == null) continue;
            var phase = entry.phase();
            if (phase != PREPARED && phase != COMMITTED && phase != DELETED && phase != FINISHED) continue;
            String operationId = entry.placement().deletion().operationId();
            ResolvedFinish finish = phase == FINISHED
                    ? new ResolvedFinish(entry.placement().generationId(), operationId, clock.millis()) : null;
            if (finish != null && finish.sameEntry(resolvedFinished.get(key))
                    && !resolutionExpired(key, resolvedFinished.get(key), finish.resolvedAtMs())) {
                resolved.add(key);
                continue;
            }
            RecoveryKey operation = new RecoveryKey(key, operationId);
            boolean confirmed = phase != PREPARED;
            // Candidata antes da leitura do catálogo: uma falha transitória ali não zera o backoff da operação.
            if (confirmed) candidates.add(operation);
            try {
                var current = catalog.placementStrong(key);
                if (closed) return;
                if (phase == PREPARED) {
                    if (current.isEmpty() || current.get().deletion() == null)
                        lifecycle.abort(new DeleteControlRequest(key, entry.placement()));
                } else if (needsLeader(entry, current)) {
                    NodeId target = rpc.leaderId().orElse(null);
                    if (target == null) continue;
                    RecoveryBackoff backoff = journalRecoveryBackoff.get(operation);
                    if (!due(backoff, clock.millis())) continue;
                    journalRecoveryBackoff.put(operation, nextBackoff(backoff));
                    rpc().call(target, Commands.DELETE_RECOVER, new DeleteControlRequest(key, entry.placement()),
                            DeleteResult.class);
                } else {
                    candidates.remove(operation);
                    if (finish != null) {
                        resolvedFinished.put(key, finish);
                        resolved.add(key);
                    }
                }
            } catch (RuntimeException e) {
                logRecoveryDeferred(e);
            }
        }
        journalRecoveryBackoff.keySet().retainAll(candidates);
        resolvedFinished.keySet().retainAll(resolved);
    }

    /**
     * Se a resolução de uma entrada {@code FINISHED} já passou da idade de reconferência
     * ({@link #RESOLVED_RECHECK} mais o atraso da chave). Relógio que recuou ({@code now < resolvedAt}) conta
     * como vencida, para que o recuo não congele a entrada como resolvida.
     */
    private static boolean resolutionExpired(String key, ResolvedFinish resolved, long now) {
        long age = now - resolved.resolvedAtMs();
        return age < 0 || age >= RESOLVED_RECHECK.toMillis() + resolvedJitterMs(key);
    }

    /** Atraso fixo da série, em {@code [0, RESOLVED_RECHECK_SPREAD)}, somado à {@link #RESOLVED_RECHECK}. */
    private static long resolvedJitterMs(String key) {
        // Chaves parecidas ("done-1", "done-2") têm hashCode vizinho: o mix de Fibonacci os espalha pelo intervalo.
        long mixed = (key.hashCode() * 0x9E3779B97F4A7C15L) >>> 33;
        return mixed % RESOLVED_RECHECK_SPREAD.toMillis();
    }

    /**
     * Se a entrada confirmada do journal ainda tem o que pedir ao líder com {@code DELETE_RECOVER}.
     * {@code DELETED} sempre: falta o {@code DELETE_FINISH}, e o líder o manda mesmo com a geração já
     * substituída ({@link #finishSuperseded}). {@code COMMITTED} e {@code FINISHED} só se o placement atual for
     * da mesma geração da entrada, e o {@code COMMITTED} também sem placement (o líder sonda e decide,
     * {@link #recoverWithoutPlacement}). Com outra geração no catálogo, a da entrada já saiu dele: o líder não
     * teria fase a conduzir e só responderia {@code NOT_FOUND}.
     */
    private static boolean needsLeader(SeriesLifecycleJournal.Entry entry, Optional<SeriesPlacement> current) {
        if (entry.phase() == DELETED) return true;
        boolean sameGeneration = current.isPresent()
                && current.get().generationId().equals(entry.placement().generationId());
        return sameGeneration || (entry.phase() == COMMITTED && current.isEmpty());
    }

    /**
     * {@code series deletion recovery deferred} com taxa limitada: no máximo um log por
     * {@link #RECOVERY_LOG_WINDOW}, com quantas ocorrências foram suprimidas desde o anterior. Com o
     * {@code try} por entrada do journal, um líder fora do ar geraria um log por entrada a cada ciclo.
     */
    private void logRecoveryDeferred(RuntimeException e) {
        long now = clock.millis();
        long last = recoveryLoggedAtMs.get();
        boolean due = last == NEVER_LOGGED || now - last >= RECOVERY_LOG_WINDOW.toMillis() || now < last;
        if (!due || !recoveryLoggedAtMs.compareAndSet(last, now)) {
            recoverySuppressed.incrementAndGet();
            return;
        }
        LOG.log(Level.FINE, "series deletion recovery deferred: suppressed=" + recoverySuppressed.getAndSet(0), e);
    }

    /**
     * Se a operação pode ser tentada em {@code now}. Uma espera maior que {@link #RECOVERY_BACKOFF_MAX} só
     * acontece com relógio que recuou; ela é tratada como vencida, para não esconder a operação.
     */
    private static boolean due(RecoveryBackoff backoff, long now) {
        return backoff == null || now >= backoff.nextAttemptAtMs()
                || backoff.nextAttemptAtMs() - now > RECOVERY_BACKOFF_MAX.toMillis();
    }

    /** Próximo estado do backoff depois de mais uma tentativa falha (ou envio, no lado do journal). */
    private RecoveryBackoff nextBackoff(RecoveryBackoff previous) {
        int failures = previous == null ? 1 : previous.failures() + 1;
        return new RecoveryBackoff(failures, clock.millis() + recoveryBackoffDelay(failures).toMillis());
    }

    /**
     * Encerra o backoff da operação quando a tentativa terminou ({@code DELETED} ou {@code NOT_FOUND}); em
     * qualquer outro desfecho, agenda a próxima tentativa com o intervalo dobrado
     * ({@link #recoveryBackoffDelay}).
     */
    private void recordRecoveryOutcome(RecoveryKey operation, RecoveryBackoff previous, DeleteResult result) {
        DeleteStatus status = result == null ? null : result.status();
        if (status == DeleteStatus.DELETED || status == DeleteStatus.NOT_FOUND) {
            recoveryBackoff.remove(operation);
            return;
        }
        recoveryBackoff.put(operation, nextBackoff(previous));
    }

    /**
     * Intervalo depois de {@code failures} tentativas falhas seguidas: {@link #RECOVERY_BACKOFF_INITIAL}
     * dobrado a cada falha, limitado a {@link #RECOVERY_BACKOFF_MAX} (1, 2, 4, …, 32, 60, 60 s).
     */
    static Duration recoveryBackoffDelay(int failures) {
        if (failures < 1) throw new IllegalArgumentException("failures deve ser >= 1");
        int exponent = Math.min(failures - 1, 30);
        Duration delay = RECOVERY_BACKOFF_INITIAL.multipliedBy(1L << exponent);
        return delay.compareTo(RECOVERY_BACKOFF_MAX) > 0 ? RECOVERY_BACKOFF_MAX : delay;
    }

    /** Operações com backoff de recuperação registrado (diagnóstico e testes). */
    int recoveryBackoffSize() {
        return recoveryBackoff.size();
    }

    /** Operações com backoff de reenvio de {@code DELETE_RECOVER} registrado (diagnóstico e testes). */
    int journalRecoveryBackoffSize() {
        return journalRecoveryBackoff.size();
    }

    /** Entradas {@code FINISHED} do journal já resolvidas, sem leitura de catálogo por ciclo (diagnóstico e testes). */
    int resolvedFinishedSize() {
        return resolvedFinished.size();
    }

    /**
     * Atualiza o gauge {@code seriesDelete.pending} e emite, no máximo uma vez por
     * {@link #PENDING_LOG_WINDOW}, o WARNING {@code NGRRD_DELETE_PENDING} quando há exclusão pendente por mais
     * de {@link #PENDING_CYCLES_BEFORE_WARNING} ciclos seguidos. A "mais antiga" é a de menor
     * {@code updatedAtEpochMs} do placement (instante da reserva). Relógio que recuou ({@code now < last}) conta
     * como janela vencida, para que o recuo não silencie o alarme.
     */
    private void trackPending(List<Map.Entry<String, SeriesPlacement>> pending) {
        lifecycle.pendingDeletes(pending.size());
        if (pending.isEmpty()) { pendingCycles = 0; return; }
        if (++pendingCycles <= PENDING_CYCLES_BEFORE_WARNING) return;
        long now = clock.millis();
        long last = pendingLoggedAtMs;
        if (last != NEVER_LOGGED && now >= last && now - last < PENDING_LOG_WINDOW.toMillis()) return;
        pendingLoggedAtMs = now;
        String oldest = pending.stream()
                .min(Comparator.comparingLong((Map.Entry<String, SeriesPlacement> e) -> e.getValue().updatedAtEpochMs()))
                .map(e -> e.getValue().deletion().operationId()).orElse("?");
        LOG.log(Level.WARNING, "NGRRD_DELETE_PENDING count=" + pending.size() + " oldestOperationId=" + oldest);
    }

    /**
     * Encerra a recuperação sem interromper gravação: o ciclo grava no journal e apaga do volume na própria thread quando
     * o participante é este nó, e uma interrupção ali fecharia o canal para o nó inteiro. Sinaliza a parada (conferida
     * antes de cada entrada e de cada fase), acorda só a espera por outro nó ({@link #rpc()}); o {@link #close()} espera o ciclo em
     * curso até {@link #CLOSE_TIMEOUT}. Um ciclo que passe do limite sai na próxima checagem, sem fase nova; o que ficou
     * pendente é retomado pelo journal e pela reserva no catálogo.
     */
    @Override public void signalClose() {
        if (closed) return;
        closed = true;
        recoveryRpc.cancel();
        recovery.shutdown();
        // As inspeções do gate também gravam no journal (auto-inspeção) e já têm prazo próprio.
        inspections.shutdown();
    }

    @Override public void closeWithin(CloseBudget budget) {
        if (closeAwaited) return;
        closeAwaited = true;
        signalClose();
        budget.await(recovery, closeTimeout, LOG, "Recuperação de exclusões");
    }

    @Override public void close() { closeWithin(new CloseBudget(closeTimeout)); }

    /** Gancho de teste: teto da espera do {@link #close()}. */
    void closeTimeoutForTests(Duration timeout) { this.closeTimeout = Objects.requireNonNull(timeout, "timeout"); }
}
