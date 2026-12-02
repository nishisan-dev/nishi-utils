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

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.PlacementRequestHandler;
import dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReconcileResponse;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReleaseRequest;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReleaseResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import dev.nishisan.utils.oss.cluster.rpc.RequestHandlerSupport;

import java.time.Clock;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Custódia no líder (8.16.0, desenho da marca "cedida"): o reflip pela cadeia de tags exatos (§6.3) e a liberação
 * administrativa (§4, D6).
 *
 * <p><strong>Reflip.</strong> Com a série {@code ACTIVE} em O e O marcado, segue a cadeia {@code O → N1 → N2...}: cada
 * passo só vale com a custódia válida de N na mesma geração e {@code inTag == t} (ou {@code prevInTag == t} com
 * {@code inTag != 0}). O placement vai para o último nó provado, por CAS sob o {@code placementLock}. Um holder sem
 * marca, sem objeto e sem handle é AMBIGUOUS, sem flip. Sem nenhum nó provado, quem decide é o resolvedor de O.</p>
 *
 * <p>O lock de custódia é local ao líder, por chave, e nenhum handler de storage espera por ele. As RPCs aos nós são
 * feitas só com esse lock, nunca com o {@code placementLock}. O reflip e a liberação administrativa são serializados por
 * ele; entre líderes diferentes, a reescrita do placement invalida o CAS do outro (F5).</p>
 */
public final class CustodyReconciler extends RequestHandlerSupport implements AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(CustodyReconciler.class.getName());

    /** Passos máximos da cadeia de tags. */
    static final int MAX_CHAIN = 8;
    /** Reconciliações em paralelo (R-C2). */
    static final int PARALLELISM = 8;
    /** Teto da fila de reconciliações. */
    static final int MAX_QUEUE = 10_000;

    /** Desfecho de uma reconciliação. */
    public enum Outcome {
        /** Este nó não conduz (não é líder ou fechou). */
        NOT_LEADER,
        /** Nada a fazer: placement não está {@code ACTIVE}, o dono não está marcado, ou outra geração. */
        NOTHING,
        /** Nenhum nó da cadeia provado: o resolvedor do dono decide. */
        NO_PROOF,
        /** Holder provado sem marca, sem objeto e sem handle: AMBIGUOUS, sem flip. */
        AMBIGUOUS,
        /** O placement mudou entre a leitura e o CAS: nada gravado. */
        CHANGED,
        /** Placement regravado para o último nó provado. */
        REFLIPPED
    }

    private final CatalogView catalog;
    private final ClusterRpc rpc;
    private final PlacementRequestHandler.LeaderView leaderView;
    private final Clock clock;
    private final Duration rpcTimeout;
    // Lock de custódia por chave, em faixas: memória limitada; duas chaves da mesma faixa só se serializam.
    private final ReentrantLock[] custodyLocks = java.util.stream.IntStream.range(0, 256)
            .mapToObj(i -> new ReentrantLock()).toArray(ReentrantLock[]::new);
    private final Set<String> inFlight = ConcurrentHashMap.newKeySet();
    private final ExecutorService executor;
    private final LongAdder reflips = new LongAdder();
    private final LongAdder reflipAmbiguous = new LongAdder();
    private final LongAdder adminReleases = new LongAdder();
    private final LongAdder dropped = new LongAdder();
    private volatile boolean closed;

    public CustodyReconciler(Transport transport, CatalogView catalog, ClusterRpc rpc,
            PlacementRequestHandler.LeaderView leaderView, Clock clock, Duration rpcTimeout) {
        super(transport, Set.of(Commands.CUSTODY_RECONCILE, Commands.ADMIN_CUSTODY_RELEASE));
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.leaderView = Objects.requireNonNull(leaderView, "leaderView");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.rpcTimeout = Objects.requireNonNull(rpcTimeout, "rpcTimeout");
        AtomicInteger sequence = new AtomicInteger();
        this.executor = new ThreadPoolExecutor(PARALLELISM, PARALLELISM, 30L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(MAX_QUEUE), runnable -> {
                    Thread thread = new Thread(runnable, "ngrrd-custody-reconcile-" + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
        ((ThreadPoolExecutor) executor).allowCoreThreadTimeOut(true);
    }

    @Override
    protected Object handle(String command, Object body, NodeId source) {
        return switch (command) {
            case Commands.CUSTODY_RECONCILE -> handleReconcile((CustodyReconcileRequest) body);
            case Commands.ADMIN_CUSTODY_RELEASE -> adminRelease((AdminCustodyReleaseRequest) body);
            default -> throw new IllegalArgumentException("Comando não suportado: " + command);
        };
    }

    private CustodyReconcileResponse handleReconcile(CustodyReconcileRequest request) {
        Map<String, String> results = new LinkedHashMap<>();
        for (String key : request.seriesKeys()) {
            results.put(key, driving() ? (enqueue(key) ? "QUEUED" : "DROPPED") : "NOT_LEADER");
        }
        return new CustodyReconcileResponse(results);
    }

    /** Enfileira a reconciliação da chave (deduplicada). */
    public boolean enqueue(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        if (closed) return false;
        if (!inFlight.add(seriesKey)) return true;
        try {
            executor.execute(() -> {
                try {
                    reconcileOnce(seriesKey);
                } catch (RuntimeException e) {
                    LOGGER.log(Level.WARNING, "Falha na reconciliação de custódia de " + seriesKey, e);
                } finally {
                    inFlight.remove(seriesKey);
                }
            });
            return true;
        } catch (RejectedExecutionException e) {
            inFlight.remove(seriesKey);
            dropped.increment();
            LOGGER.warning("NGRRD_CUSTODY_RECONCILE_DROPPED série=" + seriesKey + " ação='o próximo gatilho repete'");
            return false;
        }
    }

    /** Uma reconciliação síncrona da chave (§6.3). Pública para os testes; em produção roda no pool. */
    public Outcome reconcileOnce(String seriesKey) {
        ReentrantLock lock = custodyLock(seriesKey);
        lock.lock();
        try {
            if (!driving()) return Outcome.NOT_LEADER;
            Optional<SeriesPlacement> strong = catalog.placementStrong(seriesKey);
            if (strong.isEmpty() || strong.get().state() != PlacementState.ACTIVE || strong.get().deletion() != null) {
                return Outcome.NOTHING;
            }
            SeriesPlacement placement = strong.get();
            String generation = placement.generationId();
            SeriesCustodyResponse owner = custody(placement.ownerNodeId(), seriesKey, generation);
            if (owner == null || !owner.custodyValid() || owner.cededTag() == 0L
                    || !generation.equals(owner.generationId())) {
                return Outcome.NOTHING;
            }
            Set<String> visited = new HashSet<>();
            visited.add(placement.ownerNodeId());
            String next = owner.cededTo();
            long tag = owner.cededTag();
            String holder = null;
            SeriesCustodyResponse proved = null;
            for (int step = 0; step < MAX_CHAIN && next != null && visited.add(next); step++) {
                SeriesCustodyResponse candidate = custody(next, seriesKey, generation);
                if (candidate == null || !candidate.custodyValid() || !generation.equals(candidate.generationId())) break;
                boolean received = candidate.inTag() == tag || (candidate.prevInTag() == tag && candidate.inTag() != 0L);
                if (!received) break;
                holder = next;
                proved = candidate;
                if (candidate.cededTag() == 0L) break;
                tag = candidate.cededTag();
                next = candidate.cededTo();
            }
            if (holder == null) return Outcome.NO_PROOF;
            if (proved.cededTag() == 0L && !proved.objectPresent() && !proved.handleOpen()) {
                reflipAmbiguous.increment();
                LOGGER.warning("NGRRD_CUSTODY_AMBIGUOUS série=" + seriesKey + " motivo=holderWithoutObject holder="
                        + holder + " ação='sem reflip; ngrrd-admin custody'");
                return Outcome.AMBIGUOUS;
            }
            try (var guard = CoordinationLocks.acquire(catalog.placementLock(seriesKey))) {
                if (!driving()) return Outcome.NOT_LEADER;
                if (!catalog.placementStrong(seriesKey).equals(Optional.of(placement))) return Outcome.CHANGED;
                catalog.putPlacement(seriesKey, SeriesPlacement.reassigned(placement, holder, clock.millis()));
            }
            reflips.increment();
            LOGGER.warning("NGRRD_CUSTODY_REFLIP série=" + seriesKey + " de=" + placement.ownerNodeId() + " para="
                    + holder + " geração=" + generation);
            return Outcome.REFLIPPED;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Liberação administrativa (§4, D6), sob o lock de custódia da chave: (1) consulta o nó marcado e o destino da
     * marca; (2) exige {@code force} quando o destino recebeu a migração, quando a época ou o {@code seq} dele mudaram,
     * ou quando ele não responde; (3) <strong>primeiro</strong> regrava o placement com {@code updatedAt} novo, por CAS
     * sob o {@code placementLock}, o que invalida qualquer reflip em voo; (4) <strong>depois</strong> manda
     * {@code CUSTODY_RELEASE} ao nó marcado, que faz o CAS local da marca.
     */
    public AdminCustodyReleaseResponse adminRelease(AdminCustodyReleaseRequest request) {
        String seriesKey = request.seriesKey();
        ReentrantLock lock = custodyLock(seriesKey);
        lock.lock();
        try {
            if (!driving()) return new AdminCustodyReleaseResponse("NOT_LEADER", "este nó não é o líder", null, null);
            Optional<SeriesPlacement> placement = catalog.placementStrong(seriesKey);
            SeriesCustodyResponse marked = custody(request.nodeId(), seriesKey,
                    placement.map(SeriesPlacement::generationId).orElse(null));
            if (marked == null) {
                return new AdminCustodyReleaseResponse("ERROR", "nó " + request.nodeId() + " inalcançável", null, null);
            }
            if (!marked.custodyValid() || marked.cededTag() == 0L) {
                return new AdminCustodyReleaseResponse("NOT_MARKED", "série sem marca em " + request.nodeId(), marked,
                        null);
            }
            SeriesCustodyResponse destination = marked.cededTo() == null ? null
                    : custody(marked.cededTo(), seriesKey, marked.generationId());
            String evidence = evidence(request.nodeId(), marked, destination);
            boolean received = destination != null && destination.custodyValid()
                    && Objects.equals(destination.generationId(), marked.generationId())
                    && (destination.inTag() == marked.cededTag() || destination.prevInTag() == marked.cededTag());
            boolean changed = destination == null || destination.epoch() != marked.cededToEpoch()
                    || destination.seq() != marked.cededToSeq();
            if ((received || changed) && !request.force()) {
                return new AdminCustodyReleaseResponse("REFUSED_NEEDS_FORCE", (received
                        ? "o destino recebeu a migração" : "a custódia do destino mudou ou é desconhecida")
                        + "; repita com --force se a evidência confirmar. " + evidence, marked, destination);
            }
            if (placement.isPresent()) {
                try (var guard = CoordinationLocks.acquire(catalog.placementLock(seriesKey))) {
                    if (!driving()) return new AdminCustodyReleaseResponse("ERROR", "liderança perdida", marked, destination);
                    Optional<SeriesPlacement> current = catalog.placementStrong(seriesKey);
                    if (!current.equals(placement)) {
                        return new AdminCustodyReleaseResponse("CHANGED", "o placement mudou; repita. " + evidence,
                                marked, destination);
                    }
                    catalog.putPlacement(seriesKey, placement.get().touched(clock.millis()));
                }
            }
            CustodyReleaseResponse released = rpc.call(NodeId.of(request.nodeId()), Commands.CUSTODY_RELEASE,
                    new CustodyReleaseRequest(seriesKey, marked.cededTag()), CustodyReleaseResponse.class, rpcTimeout);
            if (!released.released()) {
                return new AdminCustodyReleaseResponse("CHANGED", "a marca mudou no nó: " + released.message() + ". "
                        + evidence, marked, destination);
            }
            adminReleases.increment();
            LOGGER.severe("NGRRD_CUSTODY_RELEASED série=" + seriesKey + " nó=" + request.nodeId() + " origem=admin force="
                    + request.force() + " " + evidence);
            return new AdminCustodyReleaseResponse("RELEASED", evidence, marked, destination);
        } catch (RuntimeException e) {
            return new AdminCustodyReleaseResponse("ERROR", describe(e), null, null);
        } finally {
            lock.unlock();
        }
    }

    private static String evidence(String nodeId, SeriesCustodyResponse marked, SeriesCustodyResponse destination) {
        return "marcado=" + nodeId + "{época=" + marked.epoch() + ",seq=" + marked.seq() + ",marca=" + marked.cededTag()
                + ",destino=" + marked.cededTo() + ",épocaDestino=" + marked.cededToEpoch() + ",seqDestino="
                + marked.cededToSeq() + ",objeto=" + marked.objectPresent() + "} destino="
                + (destination == null ? "inalcançável" : "{época=" + destination.epoch() + ",seq=" + destination.seq()
                        + ",inTag=" + destination.inTag() + ",prevInTag=" + destination.prevInTag() + ",marca="
                        + destination.cededTag() + ",objeto=" + destination.objectPresent() + "}");
    }

    private SeriesCustodyResponse custody(String nodeId, String seriesKey, String generationId) {
        try {
            return rpc.call(NodeId.of(nodeId), Commands.SERIES_CUSTODY,
                    new SeriesCustodyRequest(seriesKey, generationId, 0L), SeriesCustodyResponse.class, rpcTimeout);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Custódia de " + seriesKey + " em " + nodeId + " indisponível", e);
            return null;
        }
    }

    private ReentrantLock custodyLock(String seriesKey) {
        return custodyLocks[Math.floorMod(seriesKey.hashCode(), custodyLocks.length)];
    }

    private boolean driving() {
        return !closed && leaderView.isLeader();
    }

    /** Métricas do líder: {@code custody.reflips}, {@code custody.reflipAmbiguous}, {@code custody.adminReleases}. */
    public Map<String, Long> metrics() {
        return Map.of("custody.reflips", reflips.sum(), "custody.reflipAmbiguous", reflipAmbiguous.sum(),
                "custody.adminReleases", adminReleases.sum(), "custody.reconcileDropped", dropped.sum());
    }

    private static String describe(RuntimeException e) {
        return e.getClass().getSimpleName() + (e.getMessage() != null ? ": " + e.getMessage() : "");
    }

    @Override
    public void close() {
        closed = true;
        executor.shutdownNow();
    }
}
