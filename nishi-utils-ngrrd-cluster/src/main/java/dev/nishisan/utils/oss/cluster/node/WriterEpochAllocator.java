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
import dev.nishisan.utils.oss.cluster.metrics.LatencyHistogram;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Alocador de época do escritor no líder (8.16.0, §3.3.6): fila com commit em grupo e lock justo em volta do
 * {@link WriterEpochLeader}, que guarda a configuração de votantes vigente e os algoritmos do desenho T14.
 *
 * <p><b>Commit em grupo.</b> Os pedidos de {@link #acquire} entram numa fila; quem obtém o lock drena a fila e
 * reserva um intervalo para o lote inteiro, devolvendo os valores na ordem de chegada.</p>
 *
 * <p><b>Lock.</b> Justo: pedidos, {@code writer-epoch-init}, {@code writer-epoch-admit}, {@code writer-epoch-reset}
 * e {@code forget-node} são atendidos na ordem de chegada. O lock fica preso durante as ondas aos nós, cada uma
 * limitada por {@code requestTimeout}. A troca de liderança é aplicada ao {@link WriterEpochLeader} sob o lock,
 * antes da próxima operação.</p>
 */
public final class WriterEpochAllocator implements AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochAllocator.class.getName());

    private final WriterEpochLeader leader;
    private final ReentrantLock lock = new ReentrantLock(true);
    private final ConcurrentLinkedQueue<Pending> queue = new ConcurrentLinkedQueue<>();
    private final AtomicLong leadershipGeneration = new AtomicLong();
    private long appliedGeneration;
    private volatile boolean closed;

    private final AtomicLong acquired = new AtomicLong();
    private final AtomicLong timeouts = new AtomicLong();
    private final AtomicLong forgetsAssumedUninitialized = new AtomicLong();
    private final LatencyHistogram roundLatency = new LatencyHistogram();
    private volatile Snapshot snapshot = Snapshot.EMPTY;

    /** Valores publicados do líder para métricas e status (lidos fora do lock). */
    private record Snapshot(long mv, int voters, List<String> pendingAdmit, long decides, long cacheInvalidations,
            long rejectedRounds, long rounds, long maxSeen) {
        static final Snapshot EMPTY = new Snapshot(0L, 0, List.of(), 0L, 0L, 0L, 0L, 0L);
    }

    WriterEpochAllocator(WriterEpochLeader leader) {
        this.leader = Objects.requireNonNull(leader, "leader");
    }

    /** Troca de liderança: a próxima operação esquece a configuração em cache e relê os nós. */
    public void onLeadershipChanged() {
        leadershipGeneration.incrementAndGet();
    }

    /** Ganchos de teste do líder ({@code null} volta ao padrão). */
    void hooks(WriterEpochLeader.Hooks hooks) {
        lock.lock();
        try {
            leader.hooks(hooks);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Aloca uma época nova, estritamente maior que qualquer valor devolvido por uma chamada que terminou antes desta
     * começar.
     *
     * @param scope   nome livre do chamador (só log em {@code FINE})
     * @param maxWait espera máxima pela vez na fila do alocador
     * @throws NgrrdClusterException {@link ErrorCode#UNSUPPORTED_BY_NODE} quando a falta é estável (registrador não
     *                               inicializado, membros sem como votar), com a ação na mensagem;
     *                               {@link ErrorCode#TIMEOUT} transitório; {@link ErrorCode#CLOSED} no fechamento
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

    /** Sob o lock: drena a fila e atende o lote inteiro numa alocação. */
    private void runBatch() {
        List<Pending> batch = new ArrayList<>();
        for (Pending next; (next = queue.poll()) != null; ) {
            batch.add(next);
        }
        if (batch.isEmpty()) {
            return;
        }
        long startedAt = System.nanoTime();
        try {
            ensureOpen();
            applyLeadership();
            long first = leader.allocate(batch.size());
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
        } finally {
            roundLatency.record(System.nanoTime() - startedAt);
            publish();
        }
    }

    /** {@code writer-epoch-init --expect E [--absent ..]} sob o lock (ver {@link WriterEpochLeader#init}). */
    WriterEpochLeader.InitResult init(Set<String> expect, Set<String> absent, Duration lockWait) {
        return init(expect, absent, lockWait, null);
    }

    /**
     * Como {@link #init(Set, Set, Duration)}, com prazo total {@code budget} (espera do lock e ondas): o comando
     * termina, com a recusa da etapa em que parou, antes de o cliente desistir. {@code null} = sem prazo total.
     */
    WriterEpochLeader.InitResult init(Set<String> expect, Set<String> absent, Duration lockWait, Duration budget) {
        return underLock(lockWait, budget, "writer-epoch-init", () -> leader.init(expect, absent));
    }

    /** {@code writer-epoch-admit <nó> [--force]} sob o lock (ver {@link WriterEpochLeader#admit}). */
    WriterEpochLeader.AdmitResult admit(String node, boolean force, Duration lockWait) {
        return admit(node, force, lockWait, null);
    }

    /** Como {@link #admit(String, boolean, Duration)}, com prazo total {@code budget}. */
    WriterEpochLeader.AdmitResult admit(String node, boolean force, Duration lockWait, Duration budget) {
        return underLock(lockWait, budget, "writer-epoch-admit de " + node, () -> leader.admit(node, force));
    }

    /** {@code writer-epoch-reset --expect E} sob o lock (ver {@link WriterEpochLeader#reset}). */
    WriterEpochLeader.ResetResult reset(Set<String> expect, String resetId, Duration lockWait) {
        return reset(expect, resetId, lockWait, null);
    }

    /** Como {@link #reset(Set, String, Duration)}, com prazo total {@code budget}. */
    WriterEpochLeader.ResetResult reset(Set<String> expect, String resetId, Duration lockWait, Duration budget) {
        return underLock(lockWait, budget, "writer-epoch-reset", () -> leader.reset(expect, resetId));
    }

    /**
     * {@code forget-node} de {@code target} sob o lock (§4.6): se {@code target} é membro de {@code C_s}, decide
     * {@code C_s ∖ {target}} antes de rodar {@code action} (que tira o nó do catálogo), ainda sob o lock.
     *
     * @throws NgrrdClusterException se a configuração não pôde ser decidida; {@code action} não roda
     */
    public <T> T forget(String target, Supplier<T> action, Duration lockWait) {
        return forget(target, action, lockWait, null);
    }

    /**
     * Como {@link #forget(String, Supplier, Duration)}, com prazo total {@code budget} para a parte do registrador
     * (espera do lock e {@code decide}); {@code action} roda sem esse prazo.
     */
    public <T> T forget(String target, Supplier<T> action, Duration lockWait, Duration budget) {
        return forget(target, false, action, lockWait, budget);
    }

    /**
     * Como {@link #forget(String, Supplier, Duration, Duration)}, com {@code forget-node --assume-uninitialized} (ver
     * {@link WriterEpochLeader#forget(String, boolean)}); cada uso conta em
     * {@code writerEpoch.forgetAssumedUninitialized}.
     */
    public <T> T forget(String target, boolean assumeUninitialized, Supplier<T> action, Duration lockWait,
            Duration budget) {
        Objects.requireNonNull(action, "action");
        return underLock(lockWait, budget, "forget-node de " + target, () -> {
            if (leader.forget(target, assumeUninitialized)) {
                forgetsAssumedUninitialized.incrementAndGet();
            }
            leader.deadline(0L);
            return action.get();
        });
    }

    /** Configuração comprometida vigente, lendo os nós se preciso (status do admin, testes). */
    WriterEpochConfig currentConfig(Duration lockWait) {
        return underLock(lockWait, "leitura da configuração", leader::ensureConfig);
    }

    /** Membros de {@code C_s} vistos com encarnação nova, à espera de {@code writer-epoch-admit}. */
    public List<String> pendingAdmit() {
        return snapshot.pendingAdmit();
    }

    private <T> T underLock(Duration lockWait, String what, Supplier<T> action) {
        return underLock(lockWait, null, what, action);
    }

    private <T> T underLock(Duration lockWait, Duration budget, String what, Supplier<T> action) {
        ensureOpen();
        long started = System.nanoTime();
        long wait = Math.max(0L, lockWait.toNanos());
        if (budget != null) {
            wait = Math.min(wait, Math.max(0L, budget.toNanos()));
        }
        boolean locked;
        try {
            locked = lock.tryLock(wait, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido aguardando o alocador de época", e);
        }
        if (!locked) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "alocador de época ocupado: " + what
                    + " não obteve o lock em " + lockWait);
        }
        try {
            ensureOpen();
            applyLeadership();
            if (budget != null) {
                // B-b: 75% do prazo para as ondas antes do SYNC e os backoffs; o resto fica reservado ao SYNC, que
                // sai depois de um quórum de ACCEPT mesmo com a primeira parte vencida.
                long total = Math.max(1L, budget.toNanos());
                leader.deadline(started + total - total / 4, started + total);
            }
            return action.get();
        } finally {
            leader.deadline(0L);
            publish();
            lock.unlock();
        }
    }

    /** Sob o lock: aplica a troca de liderança pendente ao líder. */
    private void applyLeadership() {
        long generation = leadershipGeneration.get();
        if (generation != appliedGeneration) {
            appliedGeneration = generation;
            leader.leadershipChanged();
        }
    }

    /** Sob o lock: publica os valores do líder para métricas e status. */
    private void publish() {
        WriterEpochConfig config = leader.cachedConfig();
        snapshot = new Snapshot(config != null ? config.mv() : 0L, config != null ? config.voters().size() : 0,
                leader.pendingAdmit(), leader.decides(), leader.cacheInvalidations(), leader.rejectedRounds(),
                leader.rounds(), leader.maxSeen());
    }

    /** Métricas do líder ({@code writerEpoch.*}); {@code writerEpoch.roundMs} é o p99 dos lotes. */
    public Map<String, Long> metrics() {
        Snapshot current = snapshot;
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("writerEpoch.acquired", acquired.get());
        metrics.put("writerEpoch.rounds", current.rounds());
        metrics.put("writerEpoch.roundMs", roundLatency.snapshot().p99Micros() / 1_000L);
        metrics.put("writerEpoch.rejectedRounds", current.rejectedRounds());
        metrics.put("writerEpoch.timeouts", timeouts.get());
        metrics.put("writerEpoch.decides", current.decides());
        metrics.put("writerEpoch.cacheInvalidations", current.cacheInvalidations());
        metrics.put("writerEpoch.configMv", current.mv());
        metrics.put("writerEpoch.configVoters", (long) current.voters());
        metrics.put("writerEpoch.pendingAdmit", (long) current.pendingAdmit().size());
        metrics.put("writerEpoch.forgetAssumedUninitialized", forgetsAssumedUninitialized.get());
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
        NgrrdClusterException failure = new NgrrdClusterException(ErrorCode.CLOSED, "alocador de época fechado");
        for (Pending next; (next = queue.poll()) != null; ) {
            next.future.completeExceptionally(failure);
        }
    }

    /** Pedido de época na fila do alocador. */
    private static final class Pending {
        final String scope;
        final CompletableFuture<Long> future = new CompletableFuture<>();

        Pending(String scope) {
            this.scope = scope;
        }
    }
}
