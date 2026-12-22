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

    /**
     * Pedido pendente de uma série; identidade importa (remoção condicional depois do commit). Imutável: uma fusão cria
     * outro pedido, então quem o leu de {@code pending} vê vínculo, epoch e future coerentes entre si.
     */
    static final class Pending {
        private final SeriesLifecycleJournal.BindingUpdate update;
        private final List<CompletableFuture<Void>> waiters;
        // Subconjunto de waiters vindos de pedidos que trazem um vínculo de definição.
        private final List<CompletableFuture<Void>> definitionWaiters;
        // Future da troca síncrona que trouxe o vínculo de update (ou herdado por uma fusão), ou nulo.
        private final CompletableFuture<Void> definitionSync;

        private Pending(SeriesLifecycleJournal.BindingUpdate update, List<CompletableFuture<Void>> waiters,
                List<CompletableFuture<Void>> definitionWaiters, CompletableFuture<Void> definitionSync) {
            this.update = update;
            this.waiters = waiters;
            this.definitionWaiters = definitionWaiters;
            this.definitionSync = definitionSync;
        }

        /** Vínculo e/ou epoch do pedido. */
        SeriesLifecycleJournal.BindingUpdate update() {
            return update;
        }

        /**
         * Future da troca síncrona que trouxe o vínculo deste pedido, ou {@code null} se nenhuma troca síncrona da série
         * está pendente (vínculo só assíncrono, ou pedido sem vínculo). Um vínculo assíncrono fundido sobre uma troca
         * síncrona pendente não a apaga: o future passa a ser o waiter dele. Conclui depois do {@code fsync} do commit
         * que grava o vínculo, ou falha com a mesma exceção dele.
         */
        CompletableFuture<Void> definitionSync() {
            return definitionSync;
        }

        private static boolean changesDefinition(SeriesLifecycleJournal.BindingUpdate update) {
            return update.definition() != null;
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
    // hash → número de pedidos da janela em commit agora. Protege o hash de um pedido substituído por um submit
    // concorrente ao commit: ele sai de pendingByHash, mas só fica referenciado no journal quando o commit publicar.
    private final Map<String, Integer> inFlightByHash = new ConcurrentHashMap<>();
    // Serializa a fusão de um submit com a captura da janela (sem I/O): a janela e as contagens são vistas juntas.
    private final ReentrantLock pendingLock = new ReentrantLock();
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
    // Abandono (só testes de queda): a thread sai sem o último commit.
    private volatile boolean abandoned;
    /**
     * Gancho <strong>só para teste</strong>: roda em {@link #flushNow}, com o {@code commitLock} tomado e a janela já
     * montada, logo antes de {@code commitWindow} (simula um {@code fsync} lento com a janela em voo). Nulo em produção.
     */
    volatile Runnable beforeCommitWindow;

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
        if (update.clear()) {
            throw new IllegalArgumentException("revocation goes through supersedeDefinition, not submit: " + seriesKey);
        }
        CompletableFuture<Void> waiter = new CompletableFuture<>();
        if (closed) {
            waiter.completeExceptionally(new IllegalStateException("binding committer closed"));
            return waiter;
        }
        List<CompletableFuture<Void>> superseded = new ArrayList<>(0);
        Pending queued;
        pendingLock.lock();
        try {
        queued = pending.compute(seriesKey, (key, current) -> {
            Pending merged;
            List<CompletableFuture<Void>> own = Pending.changesDefinition(update) ? List.of(waiter) : List.of();
            CompletableFuture<Void> ownSync = Pending.changesDefinition(update) && sync ? waiter : null;
            if (current == null) {
                merged = new Pending(update, List.of(waiter), own, ownSync);
            } else if (!current.update.generationId().equals(update.generationId())) {
                superseded.addAll(current.waiters);
                merged = new Pending(update, List.of(waiter), own, ownSync);
            } else {
                // A escrita mais recente vence: um vínculo novo substitui o pendente; um epoch sozinho o preserva.
                var definition = update.definition() != null ? update.definition() : current.update.definition();
                long epoch = Math.max(current.update.writerEpoch(), update.writerEpoch());
                List<CompletableFuture<Void>> waiters = new ArrayList<>(current.waiters.size() + 1);
                waiters.addAll(current.waiters);
                waiters.add(waiter);
                List<CompletableFuture<Void>> definitionWaiters = new ArrayList<>(current.definitionWaiters);
                definitionWaiters.addAll(own);
                // O future síncrono acompanha o vínculo: um vínculo novo síncrono traz o dele. Um vínculo novo
                // assíncrono sobre uma troca síncrona pendente não a apaga. O waiter dele passa a ser o future, porque
                // só conclui no commit que grava o pedido fundido. Um epoch sozinho preserva o future corrente.
                CompletableFuture<Void> definitionSync;
                if (!Pending.changesDefinition(update)) {
                    definitionSync = current.definitionSync;
                } else if (ownSync != null || current.definitionSync == null) {
                    definitionSync = ownSync;
                } else {
                    definitionSync = waiter;
                }
                merged = new Pending(new SeriesLifecycleJournal.BindingUpdate(update.generationId(), definition, epoch),
                        List.copyOf(waiters), List.copyOf(definitionWaiters), definitionSync);
            }
            // Conta o hash novo antes de descontar o antigo: a coleta nunca vê o hash pendente sem contagem.
            incrementHash(pendingByHash, merged.hash());
            if (current != null) decrementHash(pendingByHash, current.hash());
            return merged;
        });
        } finally {
            pendingLock.unlock();
        }
        for (CompletableFuture<Void> old : superseded) {
            old.completeExceptionally(new StaleBindingException("geração substituída antes do commit: " + seriesKey));
        }
        // Um pedido assíncrono que herdou a troca síncrona pendente acorda o committer como ela.
        boolean inheritedSync = !sync && queued.definitionSync == waiter;
        if (sync || inheritedSync || pending.size() >= WAKE_THRESHOLD) requestWake();
        if (closed && !abandoned) {
            // Corrida com o close(): a thread pode já ter feito o último commit; o pedido não fica para trás.
            flushNow();
        }
        return waiter;
    }

    /**
     * Vínculo pendente (ainda não durável) que muda o vínculo da série.
     *
     * @param binding o vínculo novo
     */
    public record PendingDefinition(DefinitionBinding binding) {
    }

    /**
     * Vínculo pendente da série na geração dada, se algum pedido pendente trouxer um vínculo.
     *
     * <p><strong>Atenção à ordem.</strong> Não combine esta consulta com uma entrada do journal lida
     * <strong>antes</strong> dela (por exemplo, filtrando pela geração dessa entrada): um commit em grupo que termine
     * entre as duas leituras publica o vínculo no journal e tira o pedido do pendente, e quem leu nessa ordem não vê o
     * vínculo em nenhum dos dois. Quem decide entre o pendente e o journal lê o pedido com {@link #pendingRequest}
     * <strong>antes</strong> da entrada. Esta consulta serve a diagnóstico e a testes.</p>
     */
    public Optional<PendingDefinition> pendingDefinition(String seriesKey, String generationId) {
        Pending current = pending.get(seriesKey);
        if (current == null || !current.update.generationId().equals(generationId)) {
            return Optional.empty();
        }
        return current.update.definition() == null ? Optional.empty()
                : Optional.of(new PendingDefinition(current.update.definition()));
    }

    /**
     * Pedido pendente da série (vínculo e/ou epoch, com o future da troca síncrona que trouxe o vínculo), sem filtro de
     * geração, ou {@code null}. Sem alocação. Serve a quem precisa ler o pendente <strong>antes</strong> da entrada do
     * journal: um pedido só sai de {@code pending} depois que o commit em grupo o publicou no journal, então, lido o
     * pendente primeiro, ou ele ainda vale, ou a entrada lida depois já traz o vínculo dele. Quem chama confere a
     * geração contra essa entrada. A única exceção é {@link #supersedeDefinition}, que tira o vínculo antes de gravar
     * no journal, sob o stripe da série ou o {@code seriesLock} da migração (ver lá).
     */
    Pending pendingRequest(String seriesKey) {
        return pending.get(seriesKey);
    }

    /**
     * Substitui o vínculo de definição pendente da série por uma escrita direta no journal (B1: revogação; T4: vínculo
     * recebido numa migração). Sob {@code commitLock} — nenhum commit em grupo corre ao mesmo tempo — tira do pedido
     * pendente da série a parte do vínculo: se houver epoch pendente, o pedido fica só com ele (os waiters de epoch
     * seguem esperando o próximo commit); os waiters do vínculo removido concluem com {@link StaleBindingException}.
     * Ainda sob o lock, roda {@code journalWrite}, que vira a última escrita de vínculo aplicada à série: um commit em
     * grupo seguinte não aplica mais o vínculo descartado por cima dela.
     *
     * <p>Ordem de locks: quem chama pode segurar o lock de leitura do {@link DefinitionStore}; daqui se toma
     * {@code commitLock} e depois o lock do journal (dentro de {@code journalWrite}), a mesma ordem de {@link #flushNow}.
     * A coleta de lixo toma o lock de escrita do store sem {@code commitLock}, e nenhum caminho toma {@code commitLock}
     * e depois o store.</p>
     *
     * <p>Exceção à ordem de {@link #pendingRequest}: aqui o vínculo sai de {@code pending} <strong>antes</strong> da
     * escrita no journal. É seguro porque os chamadores rodam sob o stripe da série (revogação B1 no OPEN) ou sob o
     * {@code seriesLock} do destino da migração, onde nenhum leitor da mesma série se intercala; um leitor sem esses
     * locks entre os dois passos veria o vínculo durável anterior, linearizável antes da substituição, e o vínculo
     * descartado nunca fica durável.</p>
     *
     * @param journalWrite escrita no journal; uma exceção dela volta ao chamador (o pendente já foi ajustado)
     */
    public void supersedeDefinition(String seriesKey, Runnable journalWrite) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(journalWrite, "journalWrite");
        List<CompletableFuture<Void>> dropped = new ArrayList<>(0);
        commitLock.lock();
        try {
            pendingLock.lock();
            try {
                pending.computeIfPresent(seriesKey, (key, current) -> {
                    if (!Pending.changesDefinition(current.update)) {
                        return current;
                    }
                    dropped.addAll(current.definitionWaiters);
                    decrementPending(current.hash());
                    if (current.update.writerEpoch() == 0) {
                        return null;
                    }
                    List<CompletableFuture<Void>> remaining = new ArrayList<>(current.waiters);
                    remaining.removeAll(current.definitionWaiters);
                    return new Pending(new SeriesLifecycleJournal.BindingUpdate(current.update.generationId(), null,
                            current.update.writerEpoch()), List.copyOf(remaining), List.of(), null);
                });
            } finally {
                pendingLock.unlock();
            }
            StaleBindingException failure = new StaleBindingException(
                    "vínculo pendente substituído por uma escrita direta no journal: " + seriesKey);
            dropped.forEach(waiter -> waiter.completeExceptionally(failure));
            journalWrite.run();
        } finally {
            commitLock.unlock();
        }
    }

    /**
     * Indica se algum pedido pendente, ou da janela em commit agora, referencia o hash. Sem lock e sem varredura. Um
     * hash continua protegido até o journal publicar a referência dele, mesmo que um submit concorrente o substitua.
     */
    public boolean isPending(String definitionHash) {
        return definitionHash != null
                && (pendingByHash.containsKey(definitionHash) || inFlightByHash.containsKey(definitionHash));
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

    private static void incrementHash(Map<String, Integer> counts, String hash) {
        if (hash != null) counts.merge(hash, 1, Integer::sum);
    }

    private static void decrementHash(Map<String, Integer> counts, String hash) {
        if (hash != null) counts.computeIfPresent(hash, (h, count) -> count <= 1 ? null : count - 1);
    }

    private void decrementPending(String hash) {
        decrementHash(pendingByHash, hash);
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
            if (abandoned) {
                return;
            }
            try {
                flushNow();
            } catch (RuntimeException e) {
                // flushNow já trata a falha do journal; isto é defesa contra um defeito inesperado.
                LOG.log(Level.WARNING, "NGRRD_BINDING_COMMIT_FAILED erro inesperado no committer", e);
            }
            if (stopping) {
                if (!abandoned) flushNow();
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
            Map<String, Pending> window;
            pendingLock.lock();
            try {
                window = new LinkedHashMap<>(pending);
                // Antes de soltar o lock: um submit que substitua um pedido da janela não deixa o hash dele sem proteção.
                window.values().forEach(value -> incrementHash(inFlightByHash, value.hash()));
            } finally {
                pendingLock.unlock();
            }
            try {
                Runnable hook = beforeCommitWindow;
                if (hook != null) hook.run();
                commitWindow(window);
            } finally {
                // O journal já publicou (ou falhou e nada referencia): a proteção da janela pode sair.
                window.values().forEach(value -> decrementHash(inFlightByHash, value.hash()));
            }
        } finally {
            commitLock.unlock();
        }
    }

    /** Aplica a janela no journal com um {@code fsync} e conclui os futures. Roda sob {@code commitLock}. */
    private void commitWindow(Map<String, Pending> window) {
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
                if (pending.remove(key, value)) decrementPending(value.hash());
                value.waiters.forEach(waiter -> waiter.completeExceptionally(e));
            });
            return;
        }
        commitLatency.record(System.nanoTime() - started);
        // Só agora, com a referência já publicada no journal, as chaves saem de pending.
        window.forEach((key, value) -> {
            if (pending.remove(key, value)) decrementPending(value.hash());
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
    }

    /**
     * Só para testes de queda: para a thread sem o último commit, como se o processo morresse com a janela em curso. Os
     * pedidos pendentes falham e nada deles chega ao journal (um commit que já estava em voo termina).
     */
    void abandon() {
        abandoned = true;
        close();
    }

    /**
     * Para de aceitar pedidos, aplica os pendentes num último commit e encerra a thread. Chamado antes de fechar o
     * journal. Idempotente. Uma interrupção de quem fecha não encurta a espera pelo último commit, que faria os vínculos
     * pendentes falharem; a flag volta ligada na saída.
     */
    @Override
    public void close() {
        if (closed) return;
        closed = true;
        requestWake();
        boolean interrupted = awaitThread();
        if (thread.isAlive()) {
            LOG.warning("NGRRD_BINDING_COMMITTER_STOP_TIMEOUT pedidos=" + pending.size());
        }
        // Nada fica pendurado: o que sobrou (commit preso ou pedido tardio) falha.
        IllegalStateException failure = new IllegalStateException("binding committer closed");
        pending.forEach((key, value) -> {
            if (pending.remove(key, value)) decrementPending(value.hash());
            value.waiters.forEach(waiter -> waiter.completeExceptionally(failure));
        });
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Espera a thread sair, até {@link #CLOSE_JOIN_SECONDS}, mesmo interrompida. Devolve se houve interrupção. */
    private boolean awaitThread() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(CLOSE_JOIN_SECONDS);
        boolean interrupted = false;
        while (true) {
            try {
                thread.join(Duration.ofNanos(deadline - System.nanoTime())); // prazo vencido: volta na hora
                return interrupted;
            } catch (InterruptedException e) {
                if (!interrupted) {
                    LOG.warning("Espera pelo último commit de vínculos interrompida; segue até o prazo");
                }
                interrupted = true;
            }
        }
    }
}
