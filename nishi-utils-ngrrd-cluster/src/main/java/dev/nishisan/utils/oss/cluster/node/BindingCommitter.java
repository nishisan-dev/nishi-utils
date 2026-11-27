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

import dev.nishisan.utils.oss.cluster.metrics.LatencyHistogram;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Commit em grupo dos vínculos de definição e dos epochs de escritor no journal de lifecycle (8.16, §2.3.6).
 *
 * <p>Uma fila ({@code pending}, uma entrada por série) e uma thread de plataforma própria juntam os vínculos
 * assíncronos (vínculo novo ou com o mesmo hash, D2) e as atualizações síncronas (troca de hash na mesma geração,
 * subida de epoch no OPEN) num único {@link SeriesLifecycleJournal#bindDefinitions} por janela, com um
 * {@code fsync}. Um pedido síncrono acorda o committer na hora e recebe um {@link CompletableFuture} que conclui
 * depois do {@code fsync}; um assíncrono espera a janela ({@code bindingCommitInterval}) ou o teto de
 * {@value #WAKE_THRESHOLD} pendentes.</p>
 *
 * <p><strong>Ordem.</strong> Uma chave só sai de {@code pending} depois que {@code bindDefinitions} retornou: dentro
 * de um {@code persist}, a contagem de referências do journal pode passar por zero por um instante, e a coleta de
 * lixo do {@link DefinitionStore} lê essa contagem sem o lock do journal. Por isso {@link #isPending(String)}
 * continua respondendo pelo hash até o journal já ter publicado a referência.</p>
 *
 * <p>Dois pedidos da mesma série e da mesma geração se fundem: o vínculo mais recente vence e o epoch fica no
 * máximo. Um pedido de outra geração substitui o anterior, cujos futures falham com
 * {@link StaleBindingException}. Um pedido descartado pelo journal (entrada ausente, fora de {@code ACTIVE} ou de
 * outra geração) também falha os seus futures com {@link StaleBindingException}: nada dele ficou durável. Uma falha
 * de I/O no journal falha os futures da janela com a exceção original.</p>
 */
public final class BindingCommitter implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(BindingCommitter.class.getName());

    /** Pendentes a partir dos quais o committer acorda sem esperar a janela. */
    static final int WAKE_THRESHOLD = 4096;
    /** Espera máxima pelo fim da thread no {@link #close()}. */
    private static final long CLOSE_JOIN_SECONDS = 30;

    /** O pedido não ficou durável: a entrada mudou de fase ou de geração antes do commit. */
    public static final class StaleBindingException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        StaleBindingException(String message) {
            super(message);
        }
    }

    /** Pedido pendente de uma série; identidade importa (remoção condicional depois do commit). */
    private static final class Pending {
        private final SeriesLifecycleJournal.BindingUpdate update;
        private final List<CompletableFuture<Void>> waiters;

        private Pending(SeriesLifecycleJournal.BindingUpdate update, List<CompletableFuture<Void>> waiters) {
            this.update = update;
            this.waiters = waiters;
        }

        private String hash() {
            return update.definition() == null ? null : update.definition().definitionHash();
        }
    }

    private final SeriesLifecycleJournal journal;
    private final long intervalNanos;
    private final Map<String, Pending> pending = new ConcurrentHashMap<>();
    // hash → número de chaves pendentes que o referenciam (consulta da coleta de lixo, sem varredura).
    private final Map<String, Integer> pendingByHash = new ConcurrentHashMap<>();
    private final ReentrantLock wakeLock = new ReentrantLock();
    private final Condition wake = wakeLock.newCondition();
    // Serializa os commits (thread própria e flush explícito de teste).
    private final ReentrantLock commitLock = new ReentrantLock();
    private final LongAdder committed = new LongAdder();
    private final LongAdder stale = new LongAdder();
    private final LongAdder failedCommits = new LongAdder();
    private final LatencyHistogram commitLatency = new LatencyHistogram();
    private final Thread thread;
    private boolean wakeRequested;
    private volatile boolean closed;

    /**
     * @param journal  journal de lifecycle do volume
     * @param interval janela do commit em grupo dos pedidos assíncronos
     */
    public BindingCommitter(SeriesLifecycleJournal journal, Duration interval) {
        this.journal = Objects.requireNonNull(journal, "journal");
        Objects.requireNonNull(interval, "interval");
        if (interval.isNegative() || interval.isZero()) throw new IllegalArgumentException("interval must be positive");
        this.intervalNanos = interval.toNanos();
        this.thread = new Thread(this::run, "ngrrd-binding-committer");
        this.thread.setDaemon(true);
        this.thread.start();
    }

    /**
     * Enfileira o vínculo e/ou o epoch da série. Não faz I/O: o chamador pode estar sob o stripe da série.
     *
     * @param sync {@code true} acorda o committer na hora; o future conclui depois do {@code fsync}
     * @return future que conclui quando o pedido ficou durável; falha com {@link StaleBindingException} se o journal
     *         o descartou, ou com a falha de I/O do commit
     */
    public CompletableFuture<Void> submit(String seriesKey, SeriesLifecycleJournal.BindingUpdate update, boolean sync) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(update, "update");
        CompletableFuture<Void> waiter = new CompletableFuture<>();
        if (closed) {
            waiter.completeExceptionally(new IllegalStateException("binding committer closed"));
            return waiter;
        }
        List<CompletableFuture<Void>> superseded = new ArrayList<>(0);
        pending.compute(seriesKey, (key, current) -> {
            Pending merged;
            if (current == null) {
                merged = new Pending(update, List.of(waiter));
            } else if (!current.update.generationId().equals(update.generationId())) {
                superseded.addAll(current.waiters);
                merged = new Pending(update, List.of(waiter));
            } else {
                var definition = update.definition() != null ? update.definition() : current.update.definition();
                long epoch = Math.max(current.update.writerEpoch(), update.writerEpoch());
                List<CompletableFuture<Void>> waiters = new ArrayList<>(current.waiters.size() + 1);
                waiters.addAll(current.waiters);
                waiters.add(waiter);
                merged = new Pending(new SeriesLifecycleJournal.BindingUpdate(update.generationId(), definition, epoch),
                        List.copyOf(waiters));
            }
            // Conta o hash novo antes de descontar o antigo: a coleta nunca vê o hash pendente sem contagem.
            incrementHash(merged.hash());
            if (current != null) decrementHash(current.hash());
            return merged;
        });
        for (CompletableFuture<Void> old : superseded) {
            old.completeExceptionally(new StaleBindingException("geração substituída antes do commit: " + seriesKey));
        }
        if (sync || pending.size() >= WAKE_THRESHOLD) requestWake();
        if (closed) {
            // Corrida com o close(): a thread pode já ter feito o último commit; o pedido não fica para trás.
            flushNow();
        }
        return waiter;
    }

    /** Vínculo pendente (ainda não durável) da série na geração dada, se houver. */
    public Optional<DefinitionBinding> pendingDefinition(String seriesKey, String generationId) {
        Pending current = pending.get(seriesKey);
        if (current == null || current.update.definition() == null
                || !current.update.generationId().equals(generationId)) {
            return Optional.empty();
        }
        return Optional.of(current.update.definition());
    }

    /** Indica se algum pedido pendente referencia o hash. Sem lock e sem varredura. */
    public boolean isPending(String definitionHash) {
        return definitionHash != null && pendingByHash.containsKey(definitionHash);
    }

    /** Pedidos pendentes agora ({@code definitions.bindingsPending}). */
    public int pendingCount() {
        return pending.size();
    }

    /** Pedidos aplicados ao journal ({@code definitions.bindingsCommitted}). */
    public long committedCount() {
        return committed.sum();
    }

    /** Pedidos descartados pelo journal por fase ou geração obsoleta. */
    public long staleCount() {
        return stale.sum();
    }

    /** Commits que falharam no journal. */
    public long failedCommitCount() {
        return failedCommits.sum();
    }

    /** Duração de cada commit ({@code definitions.commitMs}). */
    public LatencySnapshot commitLatency() {
        return commitLatency.snapshot();
    }

    private void incrementHash(String hash) {
        if (hash != null) pendingByHash.merge(hash, 1, Integer::sum);
    }

    private void decrementHash(String hash) {
        if (hash != null) pendingByHash.computeIfPresent(hash, (h, count) -> count <= 1 ? null : count - 1);
    }

    private void requestWake() {
        wakeLock.lock();
        try {
            wakeRequested = true;
            wake.signalAll();
        } finally {
            wakeLock.unlock();
        }
    }

    private void run() {
        while (true) {
            wakeLock.lock();
            try {
                long remaining = intervalNanos;
                while (!wakeRequested && !closed && remaining > 0) {
                    remaining = wake.awaitNanos(remaining);
                }
                wakeRequested = false;
            } catch (InterruptedException e) {
                // Interrupção só vem do close(); o laço drena e sai.
                Thread.currentThread().interrupt();
            } finally {
                wakeLock.unlock();
            }
            boolean stopping = closed || Thread.currentThread().isInterrupted();
            try {
                flushNow();
            } catch (RuntimeException e) {
                // flushNow já trata a falha do journal; isto é defesa contra um defeito inesperado.
                LOG.log(Level.WARNING, "NGRRD_BINDING_COMMIT_FAILED erro inesperado no committer", e);
            }
            if (stopping) {
                flushNow();
                return;
            }
        }
    }

    /**
     * Aplica de uma vez todos os pedidos pendentes. Visível para testes; a thread própria chama a cada janela.
     */
    void flushNow() {
        commitLock.lock();
        try {
            if (pending.isEmpty()) return;
            Map<String, Pending> window = new LinkedHashMap<>(pending);
            Map<String, SeriesLifecycleJournal.BindingUpdate> updates = new LinkedHashMap<>(window.size() * 2);
            window.forEach((key, value) -> updates.put(key, value.update));
            long started = System.nanoTime();
            Set<String> staleKeys;
            try {
                staleKeys = journal.bindDefinitions(updates);
            } catch (RuntimeException e) {
                failedCommits.increment();
                LOG.log(Level.WARNING, "NGRRD_BINDING_COMMIT_FAILED pedidos=" + window.size(), e);
                window.forEach((key, value) -> {
                    if (pending.remove(key, value)) decrementHash(value.hash());
                    value.waiters.forEach(waiter -> waiter.completeExceptionally(e));
                });
                return;
            }
            commitLatency.record(System.nanoTime() - started);
            // Só agora, com a referência já publicada no journal, as chaves saem de pending.
            window.forEach((key, value) -> {
                if (pending.remove(key, value)) decrementHash(value.hash());
                if (staleKeys.contains(key)) {
                    stale.increment();
                    StaleBindingException failure = new StaleBindingException(
                            "entrada fora de ACTIVE ou de outra geração no commit: " + key);
                    value.waiters.forEach(waiter -> waiter.completeExceptionally(failure));
                } else {
                    committed.increment();
                    value.waiters.forEach(waiter -> waiter.complete(null));
                }
            });
        } finally {
            commitLock.unlock();
        }
    }

    /**
     * Para de aceitar pedidos, aplica os pendentes num último commit e encerra a thread. Chamado antes de fechar o
     * journal. Idempotente.
     */
    @Override
    public void close() {
        if (closed) return;
        closed = true;
        requestWake();
        try {
            thread.join(TimeUnit.SECONDS.toMillis(CLOSE_JOIN_SECONDS));
            if (thread.isAlive()) {
                LOG.warning("NGRRD_BINDING_COMMITTER_STOP_TIMEOUT pedidos=" + pending.size());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // Nada fica pendurado: o que sobrou (commit preso ou pedido tardio) falha.
        IllegalStateException failure = new IllegalStateException("binding committer closed");
        pending.forEach((key, value) -> {
            if (pending.remove(key, value)) decrementHash(value.hash());
            value.waiters.forEach(waiter -> waiter.completeExceptionally(failure));
        });
    }
}
