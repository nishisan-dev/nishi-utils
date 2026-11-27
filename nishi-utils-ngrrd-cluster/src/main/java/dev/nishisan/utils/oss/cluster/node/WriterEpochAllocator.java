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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.metrics.LatencyHistogram;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote.Outcome;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Alocador de época do escritor no líder (8.16.0, §3.3.6, D23): registrador de máximo com CAS por quórum dos
 * storage nodes, com commit em grupo e piso de tempo.
 *
 * <p><b>Rodada.</b> {@code V} são todos os storage nodes registrados em {@code ngrrd.nodes} (em qualquer versão,
 * com ou sem a capacidade); só os que anunciam {@code writer.epoch.provider} votam, mas todos contam no
 * denominador: a maioria é {@code ⌊|V|/2⌋+1} respostas de votantes. Com menos votantes que a maioria, a
 * alocação falha com {@link ErrorCode#UNSUPPORTED_BY_NODE}. Na primeira rodada depois de assumir a liderança, e
 * sempre que {@code V} mudar, o alocador lê ({@code READ}) o teto de uma maioria antes de propor. A proposta é
 * {@code p = max(maxSeen + k, now × 1000)} para {@code k} pedidos agrupados, com o intervalo
 * {@code [p-k+1, p]} enviado em {@code PROMISE} a todos os votantes. Com maioria de {@code ACCEPTED}, os valores
 * vão aos pedidos em ordem de chegada. Com algum {@code REJECTED{c}}, {@code maxSeen} sobe para {@code c} e a
 * rodada se repete, até {@value #MAX_ROUNDS} vezes; sem maioria e sem recusa (nós fora), {@link ErrorCode#TIMEOUT}.</p>
 *
 * <p><b>Correção.</b> Um valor só é devolvido depois de uma maioria aceitar o intervalo que o contém, e cada
 * aceitação exige {@code rangeStart > ceiling}. Duas maiorias se intersectam, então intervalos aceitos são
 * disjuntos e ordenados, mesmo com dois alocadores simultâneos. {@code maxSeen} e a leitura de maioria só
 * evitam recusas: a garantia não depende deles nem do epoch de liderança do NGrid.</p>
 *
 * <p><b>Commit em grupo.</b> Os pedidos entram numa fila; quem obtém o lock do alocador drena a fila inteira e
 * roda a rodada para todos. Pedidos que chegam com uma rodada em voo esperam a próxima.</p>
 *
 * <p><b>Lock.</b> O lock do alocador fica preso durante as chamadas aos votantes (é a própria rodada) e serializa
 * as rodadas com o {@code forget-node} ({@link #forget}) e com o registro de nós novos ({@link #serialized}). Cada
 * onda de chamadas é limitada por {@code requestTimeout}; uma rodada completa leva no máximo uma leitura e
 * {@value #MAX_ROUNDS} propostas.</p>
 */
public final class WriterEpochAllocator implements AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochAllocator.class.getName());

    /** Propostas por lote antes de desistir com {@link ErrorCode#TIMEOUT}. */
    static final int MAX_ROUNDS = 3;
    /** Piso de tempo: {@code nowEpochMillis × 1000}. */
    static final long TIME_FLOOR_MULTIPLIER = 1_000L;

    /** Pedidos a um storage node. Qualquer exceção significa "sem resposta" (não conta para a maioria). */
    public interface Peers {
        /** {@code WRITER_EPOCH_PROMISE} a {@code nodeId}. */
        WriterEpochVote promise(String nodeId, long rangeStart, long rangeEnd, Duration timeout);

        /** {@code WRITER_EPOCH_READ} a {@code nodeId}. */
        WriterEpochVote read(String nodeId, Duration timeout);

        /** {@code WRITER_EPOCH_SYNC} a {@code nodeId}. */
        WriterEpochVote sync(String nodeId, long value, Duration timeout);
    }

    /** Visão de membros do líder. */
    public interface Membership {
        /** {@code V}: todos os storage nodes registrados em {@code ngrrd.nodes} que não foram esquecidos. */
        Set<String> registered();

        /** Se {@code nodeId} vota (anuncia {@code writer.epoch.provider}). */
        boolean votes(String nodeId);

        /** Se a réplica local de {@code ngrrd.nodes} já alcançou os peers (mesma condição de §4.3.2). */
        boolean caughtUp();

        /** Se {@code nodeId} tem teto de época ilegível ainda não reparado (só para explicar a recusa). */
        default boolean corrupt(String nodeId) {
            return false;
        }

        /**
         * Se {@code nodeId} já anunciou {@code writer.epoch.provider} alguma vez (campo pegajoso
         * {@code writerEpochVoterSince} de {@code ngrrd.nodes}), e portanto pode ter votado, mesmo que hoje não
         * vote. Decide o atalho do {@code forget-node} para todos os nós, o líder incluído.
         */
        default boolean everVoted(String nodeId) {
            return votes(nodeId);
        }

        /**
         * Se {@code nodeId} é pendente: desta versão, registrado, não admitido e sem teto corrompido (em bootstrap do
         * teto ou aguardando admissão).
         */
        default boolean bootstrapPending(String nodeId) {
            return false;
        }

        /** Se {@code nodeId} é candidato à admissão: anuncia {@code writer.epoch.provider} e não foi admitido. */
        default boolean candidate(String nodeId) {
            return false;
        }

        /**
         * Se {@code nodeId} já reportou um teto de época maior que zero ({@code writerEpochCeiling} em
         * {@code ngrrd.nodes}): o registrador já alocou algo. Na falta de qualquer admitido, distingue a primeira
         * formação de um rebaixamento em massa.
         */
        default boolean reportedIssued(String nodeId) {
            return false;
        }

        /**
         * Se {@code nodeId} está alcançável agora pela malha. Um nó em bootstrap fora do ar não termina o
         * bootstrap (falta par para a visão completa), então não conta como bootstrap em andamento.
         */
        default boolean reachable(String nodeId) {
            return true;
        }
    }

    /** Ganchos de teste; nenhum faz nada por padrão. Não é API estável. */
    public interface Hooks {
        /** Chamado antes de cada pedido a um peer; lançar simula a falta de resposta (partição). */
        default void beforePeerCall(String command, String nodeId) {
        }

        /** Chamado no líder depois da maioria aceitar {@code [rangeStart, rangeEnd]} e antes de responder. */
        default void afterPromiseQuorum(long rangeStart, long rangeEnd) {
        }
    }

    /** Ganchos que não fazem nada. */
    static final Hooks NO_HOOKS = new Hooks() {
    };

    private final Peers peers;
    private final Membership membership;
    /** Relógio do piso de tempo; trocável só nos testes ({@link #clock(Clock)}). */
    private volatile Clock clock;
    private final Duration requestTimeout;
    private final ExecutorService executor;
    private volatile Hooks hooks = NO_HOOKS;

    /** Justo: pedidos, {@code forget} e registro de nós são atendidos na ordem de chegada ao lock. */
    private final ReentrantLock lock = new ReentrantLock(true);
    private final ConcurrentLinkedQueue<Pending> queue = new ConcurrentLinkedQueue<>();
    /** Incrementado a cada troca de liderança: invalida a leitura de maioria feita antes. */
    private final AtomicLong leadershipGeneration = new AtomicLong();
    private volatile boolean closed;

    // Estado da rodada: só lido e escrito sob lock.
    private long maxSeen;
    private long primedGeneration = -1L;
    private Set<String> lastView;

    private final AtomicLong acquired = new AtomicLong();
    private final AtomicLong rounds = new AtomicLong();
    private final AtomicLong rejectedRounds = new AtomicLong();
    private final AtomicLong timeouts = new AtomicLong();
    private final LatencyHistogram roundLatency = new LatencyHistogram();

    /**
     * @param peers          pedidos aos votantes (o próprio líder incluído)
     * @param membership     {@code V}, votantes e catch-up de {@code ngrrd.nodes}
     * @param clock          relógio do piso de tempo
     * @param requestTimeout prazo de cada onda de pedidos aos votantes
     */
    public WriterEpochAllocator(Peers peers, Membership membership, Clock clock, Duration requestTimeout) {
        this.peers = Objects.requireNonNull(peers, "peers");
        this.membership = Objects.requireNonNull(membership, "membership");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
        if (requestTimeout.isNegative() || requestTimeout.isZero()) {
            throw new IllegalArgumentException("requestTimeout deve ser > 0");
        }
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    /** Troca o relógio do piso de tempo (só testes: relógio parado tira o piso e força a disputa). */
    void clock(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Instala ganchos de teste ({@code null} volta ao padrão). */
    void hooks(Hooks hooks) {
        this.hooks = hooks != null ? hooks : NO_HOOKS;
    }

    Hooks hooks() {
        return hooks;
    }

    /** Troca de liderança: a próxima rodada relê o teto de uma maioria antes de propor. */
    public void onLeadershipChanged() {
        leadershipGeneration.incrementAndGet();
    }

    /**
     * Aloca uma época nova, estritamente maior que qualquer valor devolvido por uma chamada que terminou antes
     * desta começar.
     *
     * @param scope   nome livre do chamador (só log em {@code FINE})
     * @param maxWait espera máxima pela vez na fila do alocador
     * @throws NgrrdClusterException {@link ErrorCode#UNSUPPORTED_BY_NODE} com votantes abaixo da maioria de
     *                               {@code V}; {@link ErrorCode#TIMEOUT} sem maioria, na fila ou com
     *                               {@code ngrrd.nodes} ainda sincronizando; {@link ErrorCode#CLOSED} no fechamento
     */
    public long acquire(String scope, Duration maxWait) {
        Objects.requireNonNull(maxWait, "maxWait");
        ensureOpen();
        Pending pending = new Pending(scope);
        queue.add(pending);
        long deadline = System.nanoTime() + Math.max(0L, maxWait.toNanos());
        while (!pending.future.isDone()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                if (queue.remove(pending)) {
                    timeouts.incrementAndGet();
                    throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                            "alocador de época ocupado: pedido não atendido dentro de " + maxWait);
                }
                // Já drenado por uma rodada em curso, que vai completá-lo dentro do próprio prazo.
                break;
            }
            boolean locked;
            try {
                locked = lock.tryLock(remaining, TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                queue.remove(pending);
                throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido aguardando o alocador de época", e);
            }
            if (locked) {
                try {
                    if (!pending.future.isDone()) {
                        runBatch();
                    }
                } finally {
                    lock.unlock();
                }
            }
        }
        try {
            return pending.future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido aguardando o alocador de época", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof NgrrdClusterException clusterFailure) {
                throw clusterFailure;
            }
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "falha no alocador de época", e.getCause());
        }
    }

    /** Sob o lock: drena a fila e atende o lote inteiro numa rodada. */
    private void runBatch() {
        List<Pending> batch = new ArrayList<>();
        for (Pending next; (next = queue.poll()) != null; ) {
            batch.add(next);
        }
        if (batch.isEmpty()) {
            return;
        }
        try {
            long first = allocateRange(batch.size());
            for (int i = 0; i < batch.size(); i++) {
                Pending pending = batch.get(i);
                long value = first + i;
                if (LOGGER.isLoggable(Level.FINE)) {
                    LOGGER.fine("NGRRD_WRITER_EPOCH_ACQUIRED scope=" + pending.scope + " epoch=" + value);
                }
                pending.future.complete(value);
            }
            acquired.addAndGet(batch.size());
        } catch (NgrrdClusterException e) {
            if (e.code() == ErrorCode.TIMEOUT) {
                timeouts.addAndGet(batch.size());
            }
            batch.forEach(pending -> pending.future.completeExceptionally(e));
        } catch (RuntimeException e) {
            NgrrdClusterException failure = new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                    "falha no alocador de época: " + e.getMessage(), e);
            batch.forEach(pending -> pending.future.completeExceptionally(failure));
            LOGGER.log(Level.WARNING, "Falha no alocador de época", e);
        }
    }

    /**
     * Sob o lock: reserva {@code k} valores consecutivos por maioria e devolve o primeiro.
     */
    private long allocateRange(int k) {
        ensureOpen();
        View view = currentView();
        prime(view);
        Hooks currentHooks = hooks;
        for (int round = 1; round <= MAX_ROUNDS; round++) {
            long floor = Math.multiplyExact(clock.millis(), TIME_FLOOR_MULTIPLIER);
            long end = Math.max(Math.addExact(maxSeen, k), floor);
            long start = end - k + 1;
            rounds.incrementAndGet();
            long startedAt = System.nanoTime();
            Map<String, WriterEpochVote> votes = fanOut(executor, view.voters(),
                    (node, timeout) -> peers.promise(node, start, end, timeout), requestTimeout, view.majority(),
                    vote -> vote.outcome() == Outcome.ACCEPTED);
            roundLatency.record(System.nanoTime() - startedAt);
            int accepted = 0;
            long rejectedCeiling = -1L;
            for (WriterEpochVote vote : votes.values()) {
                if (vote.outcome() == Outcome.ACCEPTED) {
                    accepted++;
                } else if (vote.outcome() == Outcome.REJECTED) {
                    rejectedCeiling = Math.max(rejectedCeiling, vote.ceiling());
                }
            }
            // Pular valores é seguro; reusar não. O intervalo proposto pode ter ficado gravado numa minoria.
            maxSeen = Math.max(maxSeen, Math.max(end, rejectedCeiling));
            if (accepted >= view.majority()) {
                lastView = view.registered();
                currentHooks.afterPromiseQuorum(start, end);
                return start;
            }
            if (rejectedCeiling < 0) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "sem maioria no PROMISE de época: aceitos="
                        + accepted + " maioria=" + view.majority() + " votantes=" + view.voters().size()
                        + " |V|=" + view.registered().size());
            }
            rejectedRounds.incrementAndGet();
        }
        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "PROMISE de época recusado em " + MAX_ROUNDS
                + " rodadas seguidas; maxSeen=" + maxSeen);
    }

    /** Sob o lock: lê o teto de uma maioria se esta é a primeira rodada da liderança ou se {@code V} mudou. */
    private void prime(View view) {
        long generation = leadershipGeneration.get();
        if (primedGeneration == generation && view.registered().equals(lastView)) {
            return;
        }
        long read = readMajority(view, "leitura de maioria antes de propor");
        maxSeen = Math.max(maxSeen, read);
        primedGeneration = generation;
        lastView = view.registered();
    }

    /** Sob o lock: maior teto lido de uma maioria de {@code V}, ou {@link ErrorCode#TIMEOUT} sem maioria. */
    private long readMajority(View view, String what) {
        Map<String, WriterEpochVote> votes = fanOut(executor, view.voters(), peers::read, requestTimeout,
                view.majority(), vote -> vote.outcome() == Outcome.OK);
        long max = 0L;
        int ready = 0;
        for (WriterEpochVote vote : votes.values()) {
            if (vote.outcome() == Outcome.OK) {
                ready++;
                max = Math.max(max, vote.ceiling());
            }
        }
        if (ready < view.majority()) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, what + " sem maioria: lidos=" + ready
                    + " maioria=" + view.majority() + " |V|=" + view.registered().size());
        }
        return max;
    }

    /** {@code V}, votantes e maioria atuais; falha se a réplica não alcançou os peers ou sem votantes suficientes. */
    private View currentView() {
        if (!membership.caughtUp()) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                    "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
        }
        View view = View.of(membership.registered(), membership::votes);
        if (view.registered().isEmpty() || view.voters().size() < view.majority()) {
            List<String> corrupt = view.registered().stream().filter(membership::corrupt).sorted().toList();
            List<String> nonVoters = view.registered().stream().filter(node -> !view.voters().contains(node))
                    .sorted().toList();
            String counts = view.voters().size() + " de |V|=" + view.registered().size() + " (maioria "
                    + view.majority() + ")";
            if (bootstrapCanComplete(view, nonVoters, corrupt)) {
                // Bootstrap ou admissão em andamento: recusa retentável.
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "votantes de época ainda em bootstrap ou admissão: "
                        + counts + "; pendentes=" + nonVoters);
            }
            boolean massDemotion = view.registered().stream().noneMatch(membership::everVoted)
                    && (maxSeen > 0 || view.registered().stream().anyMatch(membership::reportedIssued));
            // No rebaixamento em massa a primeira admissão lê todos os nós de V: qualquer um fora do ar bloqueia.
            List<String> unreachable = view.registered().stream()
                    .filter(node -> (massDemotion || membership.bootstrapPending(node)) && !membership.reachable(node))
                    .sorted().toList();
            List<String> reachablePending = nonVoters.stream()
                    .filter(node -> membership.bootstrapPending(node) && membership.reachable(node)).toList();
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "votantes de época abaixo da maioria: "
                    + counts + (corrupt.isEmpty() ? "" : "; " + StorageCapabilities.WRITER_EPOCH_CORRUPT_REASON
                            + ": " + corrupt)
                    + (unreachable.isEmpty() ? "" : "; votante pendente inalcançável: " + unreachable
                            + "; esqueça o nó ou suba-o")
                    + (reachablePending.isEmpty() ? "" : "; pendentes alcançáveis sem como concluir: "
                            + reachablePending));
        }
        return view;
    }

    /**
     * Se a falta de votantes é só bootstrap ou admissão em andamento. Só então o líder responde {@code TIMEOUT},
     * que o cliente retenta; em qualquer outro caso a ausência é estável e a resposta é
     * {@code UNSUPPORTED_BY_NODE} com o motivo, nunca um {@code TIMEOUT} que se repetiria para sempre. Pode
     * terminar um não votante alcançável que seja:
     * <ul>
     *   <li>corrompido, pelo quórum de leitura de {@code min(maioria, |V|-1)} votantes;</li>
     *   <li>candidato (anuncia o provider sem admissão): pela admissão, que lê a maioria de {@code V} sem ele ou
     *       todos os admitidos; ou, sem nenhum admitido em {@code V}, pela primeira admissão, que exige uma
     *       maioria de {@code V} em candidatos, todos alcançáveis (e, no rebaixamento em massa, todos os nós de
     *       {@code V} alcançáveis);</li>
     *   <li>pendente sem teto: pela visão completa (todos os não votantes pendentes e alcançáveis, nenhum
     *       corrompido em {@code V}) ou pelo quórum de leitura.</li>
     * </ul>
     * <p>Estáveis: nó corrompido sem pares suficientes, nó de versão anterior em {@code V}, pendente fora do ar.</p>
     */
    private boolean bootstrapCanComplete(View view, List<String> nonVoters, List<String> corrupt) {
        int n = view.registered().size();
        int voters = view.voters().size();
        boolean quorumRead = n >= 2 && voters >= Math.min(view.majority(), n - 1);
        boolean anyAdmitted = view.registered().stream().anyMatch(membership::everVoted);
        boolean allAdmittedVoting = view.registered().stream().filter(membership::everVoted)
                .allMatch(node -> view.voters().contains(node) && membership.reachable(node));
        boolean fresh = corrupt.isEmpty() && nonVoters.stream()
                .allMatch(node -> membership.bootstrapPending(node) && membership.reachable(node));
        // Primeira admissão (nenhum admitido em V): exige todos os candidatos alcançáveis, porque ela lê e
        // propaga a todos; no rebaixamento em massa (algum teto já emitido), todos os nós de V alcançáveis.
        List<String> candidates = nonVoters.stream().filter(membership::candidate).toList();
        boolean massDemotion = !anyAdmitted
                && (maxSeen > 0 || view.registered().stream().anyMatch(membership::reportedIssued));
        boolean firstAdmissionPossible = !anyAdmitted && candidates.size() >= view.majority()
                && candidates.stream().allMatch(membership::reachable)
                && (!massDemotion || view.registered().stream().allMatch(membership::reachable));
        for (String node : nonVoters) {
            if (!membership.reachable(node)) {
                continue;
            }
            if (membership.corrupt(node)) {
                if (quorumRead) {
                    return true;
                }
            } else if (membership.candidate(node)) {
                if (!anyAdmitted ? firstAdmissionPossible
                        : allAdmittedVoting || voters >= view.without(node).majority()) {
                    return true;
                }
            } else if (membership.bootstrapPending(node) && (fresh || quorumRead)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Admite {@code nodeId} como votante do registrador de época, sob o lock do alocador (serializado com as
     * rodadas, o {@code forget-node} e o registro de nós). Só vale para um candidato: registrado, anunciando
     * {@code writer.epoch.provider} e não admitido.
     * <ol>
     *   <li>lê o teto dos votantes admitidos; vale a leitura de uma maioria de {@code V' = V \ {nodeId}} ou de
     *       todos os admitidos;</li>
     *   <li>manda {@code SYNC{m}} ao candidato, com {@code m = max(maxSeen, lidos)}, e exige o {@code OK};</li>
     *   <li>só então roda {@code markAdmitted}, que grava {@code writerEpochVoterSince} sob o lock do nó.</li>
     * </ol>
     * <p><b>Por que basta.</b> Todo intervalo aceito foi aceito por uma maioria {@code M} de votantes admitidos.
     * Com o candidato possivelmente em {@code M} (nó rebaixado que já votou), {@code |M \ {nodeId}| >= maj(V) - 1}
     * dentro de {@code V'}, e {@code maj(V') + maj(V) - 1 > |V'|}: a leitura intersecta {@code M}. Ler todos os
     * admitidos contém {@code M}. O candidato sai com teto maior ou igual a todo intervalo aceito antes de votar.</p>
     * <p><b>Primeira admissão.</b> Sem nenhum admitido em {@code V}, nenhuma alocação foi feita (só admitidos votam):
     * o alocador admite de uma vez os candidatos, desde que sejam uma maioria de {@code V}, depois de ler o teto de
     * todos eles e de propagar o máximo a todos. Os candidatos chegaram ao teto pela visão completa do bootstrap.</p>
     *
     * @param markAdmitted grava a admissão de um nó; roda sob o lock do alocador
     * @return os nós admitidos nesta chamada (vazio se {@code nodeId} não é candidato)
     * @throws NgrrdClusterException sem a leitura de maioria ou sem o {@code OK} do candidato
     */
    public List<String> admit(String nodeId, Consumer<String> markAdmitted, Duration lockWait) {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(markAdmitted, "markAdmitted");
        return underLock(lockWait, "admissão de " + nodeId, () -> {
            if (!membership.caughtUp()) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                        "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
            }
            Set<String> registered = new TreeSet<>(membership.registered());
            if (!registered.contains(nodeId) || !membership.candidate(nodeId)) {
                return List.of();
            }
            if (registered.stream().noneMatch(membership::everVoted)) {
                return admitFirst(registered, markAdmitted);
            }
            View withoutCandidate = View.of(registered, membership::votes).without(nodeId);
            List<String> admitted = registered.stream()
                    .filter(node -> !node.equals(nodeId) && membership.everVoted(node)).toList();
            // Para na maioria; abaixo dela a espera vai até todos responderem (regra "todos os admitidos").
            Map<String, WriterEpochVote> reads = fanOut(executor, withoutCandidate.voters(), peers::read,
                    requestTimeout, withoutCandidate.majority(), vote -> vote.outcome() == Outcome.OK);
            List<String> readOk = reads.entrySet().stream().filter(e -> e.getValue().outcome() == Outcome.OK)
                    .map(Map.Entry::getKey).toList();
            if (readOk.size() < withoutCandidate.majority() && !readOk.containsAll(admitted)) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "admissão de " + nodeId + " sem leitura de maioria:"
                        + " lidos=" + readOk.size() + " maioria=" + withoutCandidate.majority() + " admitidos="
                        + admitted.size());
            }
            long ceiling = Math.max(maxSeen, reads.values().stream().filter(vote -> vote.outcome() == Outcome.OK)
                    .mapToLong(WriterEpochVote::ceiling).max().orElse(0L));
            syncCandidates(List.of(nodeId), ceiling);
            maxSeen = ceiling;
            lastView = null;
            markAdmitted.accept(nodeId);
            LOGGER.info("NGRRD_WRITER_EPOCH_ADMITTED mode=quorum node=" + nodeId + " ceiling=" + ceiling
                    + " lidos=" + readOk.size());
            return List.of(nodeId);
        });
    }

    /** Sob o lock: primeira admissão, sem nenhum admitido em {@code V} (ver {@link #admit}). */
    private List<String> admitFirst(Set<String> registered, Consumer<String> markAdmitted) {
        List<String> candidates = registered.stream().filter(membership::candidate).toList();
        int majority = registered.size() / 2 + 1;
        if (candidates.size() < majority) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "primeira admissão aguarda uma maioria de candidatos:"
                    + " candidatos=" + candidates.size() + " maioria=" + majority);
        }
        List<String> unreachableCandidates = candidates.stream().filter(node -> !membership.reachable(node)).toList();
        if (!unreachableCandidates.isEmpty()) {
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "votante pendente inalcançável: "
                    + unreachableCandidates + "; esqueça o nó ou suba-o");
        }
        Map<String, WriterEpochVote> reads = fanOut(executor, candidates, peers::read, requestTimeout,
                Integer.MAX_VALUE, vote -> vote.outcome() == Outcome.OK);
        if (reads.values().stream().filter(vote -> vote.outcome() == Outcome.OK).count() < candidates.size()) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "primeira admissão sem a leitura de todos os candidatos");
        }
        long ceiling = Math.max(maxSeen,
                reads.values().stream().mapToLong(WriterEpochVote::ceiling).max().orElse(0L));
        if (ceiling > 0 || registered.stream().anyMatch(membership::reportedIssued)) {
            ceiling = Math.max(ceiling, readAllForMassDemotion(registered, candidates));
        }
        syncCandidates(candidates, ceiling);
        maxSeen = ceiling;
        lastView = null;
        candidates.forEach(markAdmitted);
        LOGGER.info("NGRRD_WRITER_EPOCH_ADMITTED mode=first nodes=" + candidates + " ceiling=" + ceiling);
        return candidates;
    }

    /**
     * Sob o lock: primeira admissão depois de alocações (algum teto lido ou reportado maior que zero). Os
     * candidatos sozinhos podem não guardar o fim do último intervalo aceito: os votantes que o aceitaram podem ter
     * perdido a admissão (campo apagado por um líder de versão anterior num rollback) sem perder o teto. Lê então
     * todos os nós de {@code V}, com teto ou sem, e devolve o maior teto lido. Com algum nó de {@code V} fora do ar,
     * recusa com {@code UNSUPPORTED_BY_NODE}.
     */
    private long readAllForMassDemotion(Set<String> registered, List<String> candidates) {
        List<String> unreachable = registered.stream().filter(node -> !membership.reachable(node)).toList();
        if (!unreachable.isEmpty()) {
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "votante pendente inalcançável: "
                    + unreachable + "; esqueça o nó ou suba-o");
        }
        Map<String, WriterEpochVote> reads = fanOut(executor, List.copyOf(registered), peers::read, requestTimeout,
                Integer.MAX_VALUE, vote -> true);
        List<String> corrupt = reads.entrySet().stream()
                .filter(entry -> entry.getValue() != null && entry.getValue().outcome() == Outcome.CORRUPT)
                .map(Map.Entry::getKey).sorted().toList();
        if (!corrupt.isEmpty()) {
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "primeira admissão depois de alocações: "
                    + StorageCapabilities.WRITER_EPOCH_CORRUPT_REASON + ": " + corrupt + "; esqueça o nó ou reponha-o");
        }
        // Sem teto (ABSENT) o nó não guarda intervalo algum; qualquer outra resposta deixa a leitura incompleta.
        List<String> missing = registered.stream()
                .filter(node -> reads.get(node) == null || (reads.get(node).outcome() != Outcome.OK
                        && reads.get(node).outcome() != Outcome.ABSENT))
                .sorted().toList();
        if (!missing.isEmpty()) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "primeira admissão depois de alocações sem a leitura de"
                    + " todos os nós de V: faltam " + missing);
        }
        long max = reads.values().stream().filter(vote -> vote.outcome() == Outcome.OK)
                .mapToLong(WriterEpochVote::ceiling).max().orElse(0L);
        LOGGER.severe("NGRRD_WRITER_EPOCH_ADMIT_FIRST motivo=rebaixamentoEmMassa candidatos=" + candidates
                + " |V|=" + registered.size() + " teto=" + max + " — nenhum admitido em V depois de alocações;"
                + " lido o teto de todos os nós de V antes de admitir");
        return max;
    }

    /** Sob o lock: {@code SYNC{ceiling}} a cada candidato, exigindo o {@code OK} de todos. */
    private void syncCandidates(List<String> candidates, long ceiling) {
        Map<String, WriterEpochVote> acks = fanOut(executor, candidates,
                (node, timeout) -> peers.sync(node, ceiling, timeout), requestTimeout, Integer.MAX_VALUE,
                vote -> vote.outcome() == Outcome.OK);
        for (String candidate : candidates) {
            WriterEpochVote ack = acks.get(candidate);
            if (ack == null || ack.outcome() != Outcome.OK || ack.ceiling() < ceiling) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "SYNC do teto " + ceiling + " sem OK de "
                        + candidate + ": " + ack);
            }
        }
    }

    /**
     * {@code forget-node} de {@code target} sob o lock do alocador (§3.3.6, "Saída"): lê o teto de uma maioria
     * de {@code V' = V \ {target}}, manda {@code SYNC{m}} com {@code m = max(maxSeen, lidos)} a {@code V'} e
     * exige {@code OK} de uma maioria de {@code V'}. Só então roda {@code action} (que tira o nó do catálogo),
     * ainda sob o lock. Se nenhum nó de {@code V}, o líder incluído, jamais anunciou {@code writer.epoch.provider}
     * ({@link Membership#everVoted}, campo pegajoso), o registrador nunca foi usado e {@code action} roda direto.
     *
     * <p><b>Por que ler a maioria de {@code V'} basta, para qualquer alvo.</b> Todo intervalo aceito foi aceito
     * por uma maioria {@code M} de {@code V}. No pior caso o alvo está em {@code M}, e então
     * {@code |M \ {alvo}| >= maj(V) - 1}, com {@code M \ {alvo}} contido em {@code V'}. Como
     * {@code maj(V') + maj(V) - 1 > |V'|} para todo {@code |V| = n >= 2} (a desigualdade se reduz a
     * {@code n > n - 1}), qualquer leitura de {@code maj(V')} nós de {@code V'} intersecta {@code M \ {alvo}} num
     * nó que guarda o fim do intervalo, e {@code m} o cobre. O {@code SYNC} de {@code m} a uma maioria de
     * {@code V'} intersecta toda maioria futura de {@code V'}. Com {@code |V'| = 0} (forget do único nó, que já
     * votou) não há maioria a ler, e o forget falha como antes.</p>
     *
     * <p>O lock fica preso durante {@code action}; quem chama limita o tempo dela.</p>
     *
     * @param lockWait espera máxima pelo lock (uma rodada em curso)
     * @throws NgrrdClusterException se o teto não pôde ser propagado; {@code action} não roda
     */
    public <T> T forget(String target, Supplier<T> action, Duration lockWait) {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(action, "action");
        return underLock(lockWait, "forget-node de " + target, () -> {
            if (!membership.caughtUp()) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                        "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
            }
            Set<String> registered = new TreeSet<>(membership.registered());
            if (!registered.contains(target) || registered.stream().noneMatch(membership::everVoted)) {
                // Nenhum nó de V jamais anunciou writer.epoch.provider (campo pegajoso): não há teto a preservar.
                lastView = null;
                return action.get();
            }
            View withoutTarget = View.of(registered, membership::votes).without(target);
            // Leitura da maioria de V', para qualquer alvo (prova no Javadoc).
            long read = readMajority(withoutTarget, "leitura do teto no forget-node");
            long ceiling = Math.max(maxSeen, read);
            Map<String, WriterEpochVote> acks = fanOut(executor, withoutTarget.voters(),
                    (node, timeout) -> peers.sync(node, ceiling, timeout), requestTimeout, withoutTarget.majority(),
                    vote -> vote.outcome() == Outcome.OK);
            long confirmed = acks.values().stream().filter(vote -> vote.outcome() == Outcome.OK).count();
            if (confirmed < withoutTarget.majority()) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "SYNC do teto sem maioria em V': confirmados="
                        + confirmed + " maioria=" + withoutTarget.majority() + " |V'|="
                        + withoutTarget.registered().size());
            }
            maxSeen = ceiling;
            // V muda com a remoção: a próxima rodada relê a maioria do V novo.
            lastView = null;
            LOGGER.info("NGRRD_WRITER_EPOCH_FORGET_SYNC alvo=" + target + " teto=" + ceiling + " confirmados="
                    + confirmed + " maioria=" + withoutTarget.majority());
            return action.get();
        });
    }

    /**
     * Roda {@code action} sob o lock do alocador — serializa o registro de um storage node novo com as rodadas
     * e com o {@code forget-node} (§3.3.6, "Uma mudança por vez").
     */
    public <T> T serialized(Supplier<T> action, Duration lockWait) {
        Objects.requireNonNull(action, "action");
        return underLock(lockWait, "registro de nó", action);
    }

    private <T> T underLock(Duration lockWait, String what, Supplier<T> action) {
        ensureOpen();
        boolean locked;
        try {
            locked = lock.tryLock(Math.max(0L, lockWait.toNanos()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido aguardando o alocador de época", e);
        }
        if (!locked) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "alocador de época ocupado: " + what
                    + " não obteve o lock em " + lockWait);
        }
        try {
            return action.get();
        } finally {
            lock.unlock();
        }
    }

    /** Métricas do líder ({@code writerEpoch.*}). {@code writerEpoch.roundMs} é o p99 das rodadas. */
    public Map<String, Long> metrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("writerEpoch.acquired", acquired.get());
        metrics.put("writerEpoch.rounds", rounds.get());
        metrics.put("writerEpoch.roundMs", roundLatency.snapshot().p99Micros() / 1_000L);
        metrics.put("writerEpoch.rejectedRounds", rejectedRounds.get());
        metrics.put("writerEpoch.timeouts", timeouts.get());
        return metrics;
    }

    private void ensureOpen() {
        if (closed) {
            throw new NgrrdClusterException(ErrorCode.CLOSED, "alocador de época fechado");
        }
    }

    @Override
    public void close() {
        closed = true;
        executor.shutdownNow();
        NgrrdClusterException failure = new NgrrdClusterException(ErrorCode.CLOSED, "alocador de época fechado");
        for (Pending next; (next = queue.poll()) != null; ) {
            next.future.completeExceptionally(failure);
        }
    }

    /**
     * Manda {@code call} a cada alvo em paralelo e espera até {@code stopAt} respostas que satisfaçam
     * {@code counts}, até todas chegarem ou até {@code timeout}. Alvos sem resposta ficam fora do mapa.
     */
    static Map<String, WriterEpochVote> fanOut(ExecutorService executor, Collection<String> targets,
            BiFunction<String, Duration, WriterEpochVote> call, Duration timeout, int stopAt,
            Predicate<WriterEpochVote> counts) {
        Map<String, WriterEpochVote> votes = new LinkedHashMap<>();
        if (targets.isEmpty()) {
            return votes;
        }
        LinkedBlockingQueue<Reply> replies = new LinkedBlockingQueue<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        int submitted = 0;
        for (String target : targets) {
            try {
                executor.execute(() -> {
                    WriterEpochVote vote = null;
                    try {
                        long remaining = deadline - System.nanoTime();
                        if (remaining > 0) {
                            vote = call.apply(target, Duration.ofNanos(remaining));
                        }
                    } catch (RuntimeException e) {
                        LOGGER.log(Level.FINE, "Sem resposta de " + target + " no registrador de época", e);
                    }
                    replies.add(new Reply(target, vote));
                });
                submitted++;
            } catch (RejectedExecutionException e) {
                LOGGER.log(Level.FINE, "Executor do registrador de época fechado", e);
            }
        }
        int received = 0;
        int counted = 0;
        while (received < submitted && counted < stopAt) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                break;
            }
            Reply reply;
            try {
                reply = replies.poll(remaining, TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (reply == null) {
                break;
            }
            received++;
            if (reply.vote() != null) {
                votes.put(reply.target(), reply.vote());
                if (counts.test(reply.vote())) {
                    counted++;
                }
            }
        }
        return votes;
    }

    private record Reply(String target, WriterEpochVote vote) {
    }

    /** Pedido de época na fila do alocador. */
    private static final class Pending {
        final String scope;
        final CompletableFuture<Long> future = new CompletableFuture<>();

        Pending(String scope) {
            this.scope = scope;
        }
    }

    /** {@code V}, votantes ({@code V} ∩ capacidade) e maioria de {@code V}. */
    record View(Set<String> registered, List<String> voters) {

        static View of(Collection<String> registered, Predicate<String> votes) {
            Set<String> all = Set.copyOf(new TreeSet<>(registered));
            List<String> voters = new TreeSet<>(all).stream().filter(votes).toList();
            return new View(all, voters);
        }

        int majority() {
            return registered.size() / 2 + 1;
        }

        View without(String nodeId) {
            Set<String> all = new TreeSet<>(registered);
            all.remove(nodeId);
            return new View(Set.copyOf(all), voters.stream().filter(voter -> !voter.equals(nodeId)).toList());
        }
    }
}
