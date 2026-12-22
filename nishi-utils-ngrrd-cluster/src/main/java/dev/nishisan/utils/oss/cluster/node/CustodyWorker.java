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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.CustodyOutcome;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReconcileResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyResponse;
import dev.nishisan.utils.oss.cluster.rpc.CancellableRpc;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Trabalho assíncrono da custódia num storage node (8.16.0, desenho da marca "cedida").
 *
 * <ul>
 *   <li><strong>Resolvedor</strong> no nó marcado (§6.2), em três etapas, sem stripe durante a RPC:
 *       <ol>
 *         <li>E1, sob o stripe e só local: copia a marca, a geração, o {@code custodySeq} e o {@code writeCount}.
 *             Fora do stripe, confere a impressão da imagem: diferente leva a AMBIGUOUS (D2).</li>
 *         <li>E2, sem lock: o placement forte só serve de gatilho; pergunta ao destino, com cercamento.</li>
 *         <li>E3, sob o stripe e só local: reconfere tudo o que E1 copiou e só libera com {@code NOT_RECEIVED_FENCED} na
 *             mesma época e no mesmo {@code seq} guardados na marca. {@code RECEIVED} pede a reconciliação ao líder.</li>
 *       </ol></li>
 *   <li><strong>Limpeza do ABORT</strong> no destino (§5.6), em duas etapas: consulta a custódia da origem sem
 *       stripe e só apaga a cópia com a prova completa, depois de desfazer a reivindicação ({@code revokeIn}).</li>
 * </ul>
 *
 * <p>Fila deduplicada e limitada, uma thread de plataforma, backoff de 1 s a 30 s. Nenhuma RPC é feita segurando um
 * stripe, e nenhum handler de storage espera por este componente.</p>
 *
 * <p>O {@link #close()} nunca interrompe a thread fora de uma espera de RPC: ela grava no journal, nos cercamentos e no
 * WAL do volume, e uma interrupção ali fecharia o canal para o nó inteiro.</p>
 */
public final class CustodyWorker implements StagedClose {

    private static final Logger LOGGER = Logger.getLogger(CustodyWorker.class.getName());

    /** Teto da fila deduplicada. Acima dele, o pedido é descartado com WARN (o próximo gatilho repete). */
    static final int MAX_PENDING = 100_000;
    static final Duration MIN_BACKOFF = Duration.ofSeconds(1);
    static final Duration MAX_BACKOFF = Duration.ofSeconds(30);
    /** Idade a partir da qual uma marca com o forte em {@code ACTIVE(self)} conta como presa (F3). */
    static final Duration STUCK_AFTER = Duration.ofSeconds(60);
    private static final Duration STUCK_LOG_INTERVAL = Duration.ofMinutes(10);
    /** Espera máxima do {@link #close()} pela rodada em curso. */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    /** Desfecho de uma rodada do resolvedor ou da limpeza. */
    public enum Outcome {
        /** Nada a fazer: sem marca, sem reivindicação desta migração, ou a série já está noutro dono. */
        NOTHING,
        /** Marca liberada (resolvedor) ou cópia apagada com prova (limpeza). */
        RELEASED,
        /** Reconciliação pedida ao líder ({@code RECEIVED}); repete com backoff. */
        RECONCILE_REQUESTED,
        /** Estado ambíguo: recusa, alerta e espera o admin. */
        AMBIGUOUS,
        /** Sem decisão agora (inalcançável, erro, estado mudou entre as etapas): repete com backoff. */
        RETRY,
        /** Cópia mantida sem prova (limpeza): conta em {@code custody.unprovenCopies}. */
        KEPT
    }

    /** Pontos de intercepção, só para os testes de intercalação determinística. Não é API estável. */
    public interface Hooks {
        /** Depois da E1 (stripe solto), antes do hash e da E2. */
        default void afterStep1(String seriesKey) {
        }

        /** Depois da RPC da E2, antes de retomar o stripe na E3. */
        default void beforeStep3(String seriesKey) {
        }

        Hooks NONE = new Hooks() {
        };
    }

    private record TaskKey(String seriesKey, long cleanupTag) {
    }

    private static final class Attempt {
        private int failures;
        private long notBeforeMs;
        private boolean scheduled;
    }

    private final SeriesHandleRegistry registry;
    private final BlobVolume volume;
    private final CatalogView catalog;
    private final CancellableRpc rpc;
    private final String self;
    private final String seriesObjectPrefix;
    private final Clock clock;
    private final ScheduledThreadPoolExecutor executor;
    private final Map<TaskKey, Attempt> attempts = new ConcurrentHashMap<>();
    private final Set<String> ambiguous = ConcurrentHashMap.newKeySet();
    private final Set<String> stuck = ConcurrentHashMap.newKeySet();
    private final Set<String> unproven = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> stuckLoggedAtMs = new ConcurrentHashMap<>();
    private final LongAdder released = new LongAdder();
    private final LongAdder cleanedCopies = new LongAdder();
    private final LongAdder reconcileRequests = new LongAdder();
    private final LongAdder dropped = new LongAdder();
    private volatile Hooks hooks = Hooks.NONE;
    /** Gancho de teste: com a fila retida, os pedidos só são registrados em {@link #heldTasks()}. */
    private volatile boolean held;
    private final List<String> heldTasks = new java.util.concurrent.CopyOnWriteArrayList<>();
    private volatile Duration rpcTimeout = Duration.ofSeconds(20);
    private volatile Duration closeTimeout = CLOSE_TIMEOUT;
    private volatile boolean closed;
    /** Se a espera do {@link #closeWithin(CloseBudget)} já foi feita. */
    private volatile boolean closeAwaited;

    public CustodyWorker(SeriesHandleRegistry registry, BlobVolume volume, CatalogView catalog, ClusterRpc rpc,
            String self, String seriesObjectPrefix, Clock clock) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.volume = Objects.requireNonNull(volume, "volume");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.rpc = new CancellableRpc(rpc);
        this.self = Objects.requireNonNull(self, "self");
        this.seriesObjectPrefix = Objects.requireNonNull(seriesObjectPrefix, "seriesObjectPrefix");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.executor = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "ngrrd-custody-worker");
            thread.setDaemon(true);
            return thread;
        });
        // O shutdown() descarta o que espera backoff; o que já venceu e está na fila sai na checagem de closed.
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    /** Gancho de teste. */
    public void hooks(Hooks value) {
        this.hooks = Objects.requireNonNull(value, "hooks");
    }

    /**
     * Gancho de teste: retém a fila. Os pedidos ({@code resolve:<chave>} e {@code cleanup:<chave>:<tag>}) só são
     * registrados, e o teste roda as etapas com {@link #resolveOnce}/{@link #cleanupOnce}. Não é API estável.
     */
    public void hold(boolean value) {
        this.held = value;
    }

    /** Pedidos registrados com a fila retida ({@link #hold}). */
    public List<String> heldTasks() {
        return List.copyOf(heldTasks);
    }

    /** Gancho de teste: teto da espera do {@link #close()}. */
    void closeTimeoutForTests(Duration timeout) {
        this.closeTimeout = Objects.requireNonNull(timeout, "timeout");
    }

    /** Prazo das RPCs de custódia feitas por este componente. */
    public void rpcTimeout(Duration timeout) {
        this.rpcTimeout = Objects.requireNonNull(timeout, "timeout");
    }

    /** Enfileira o resolvedor da série (deduplicado). */
    public void resolve(String seriesKey) {
        enqueue(new TaskKey(Objects.requireNonNull(seriesKey, "seriesKey"), 0L));
    }

    /** Enfileira a limpeza da cópia da migração {@code migrationId} no destino (deduplicada). */
    public void abortCleanup(String seriesKey, String migrationId) {
        claimCleanup(seriesKey, MigrationTag.of(migrationId));
    }

    /** Enfileira a limpeza da cópia com a reivindicação {@code inTag} no destino (deduplicada). */
    public void claimCleanup(String seriesKey, long inTag) {
        if (inTag == 0L) throw new IllegalArgumentException("inTag must not be zero");
        enqueue(new TaskKey(Objects.requireNonNull(seriesKey, "seriesKey"), inTag));
    }

    private void enqueue(TaskKey task) {
        if (closed) return;
        if (held) {
            heldTasks.add(task.cleanupTag() == 0L ? "resolve:" + task.seriesKey()
                    : "cleanup:" + task.seriesKey() + ":" + task.cleanupTag());
            return;
        }
        if (!attempts.containsKey(task) && attempts.size() >= MAX_PENDING) {
            dropped.increment();
            LOGGER.log(Level.WARNING, "NGRRD_CUSTODY_QUEUE_FULL série=" + task.seriesKey()
                    + " ação='pedido descartado; o próximo gatilho repete'");
            return;
        }
        Attempt attempt = attempts.computeIfAbsent(task, ignored -> new Attempt());
        long delay;
        synchronized (attempt) {
            if (attempt.scheduled) return;
            attempt.scheduled = true;
            delay = Math.max(0L, attempt.notBeforeMs - clock.millis());
        }
        try {
            executor.schedule(() -> run(task, attempt), delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            attempts.remove(task, attempt);
        }
    }

    private void run(TaskKey task, Attempt attempt) {
        if (closed) return;
        synchronized (attempt) {
            attempt.scheduled = false;
        }
        Outcome outcome;
        try {
            outcome = task.cleanupTag() == 0L ? resolveOnce(task.seriesKey())
                    : cleanupOnce(task.seriesKey(), task.cleanupTag());
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha no trabalho de custódia da série " + task.seriesKey(), e);
            outcome = Outcome.RETRY;
        }
        boolean again;
        synchronized (attempt) {
            if (outcome == Outcome.RETRY || outcome == Outcome.RECONCILE_REQUESTED) {
                attempt.failures++;
                long backoff = Math.min(MAX_BACKOFF.toMillis(),
                        MIN_BACKOFF.toMillis() << Math.min(10, attempt.failures - 1));
                attempt.notBeforeMs = clock.millis() + backoff;
                again = true;
            } else {
                // Desfecho estável: um gatilho novo só reabre a decisão depois do backoff máximo, para não girar em
                // laço a cada escrita recusada.
                attempt.failures = 0;
                attempt.notBeforeMs = outcome == Outcome.AMBIGUOUS || outcome == Outcome.KEPT
                        ? clock.millis() + MAX_BACKOFF.toMillis() : 0L;
                again = false;
            }
        }
        if (again) {
            enqueue(task);
        } else if (outcome == Outcome.NOTHING || outcome == Outcome.RELEASED) {
            attempts.remove(task, attempt);
        }
    }

    // ------------------------------------------------------------------ resolvedor (§6.2)

    /**
     * Uma rodada síncrona do resolvedor da série neste nó. Público para os testes de intercalação; em produção roda na
     * thread do componente.
     */
    public Outcome resolveOnce(String seriesKey) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null) return Outcome.NOTHING;
        SeriesLifecycleJournal journal = lifecycle.journal();
        String objectKey = SeriesObjectKeys.objectKey(seriesObjectPrefix, seriesKey);
        // E1: sob o stripe, só local.
        SeriesLifecycleJournal.Custody mark;
        String generation;
        long seq;
        long writes;
        boolean present;
        try (var guard = CoordinationLocks.acquire(registry.operationLock(seriesKey))) {
            SeriesLifecycleJournal.Entry entry = journal.get(seriesKey);
            if (entry == null || !entry.marked()) {
                forget(seriesKey);
                return Outcome.NOTHING;
            }
            if (entry.phase() != SeriesLifecycleJournal.Phase.ACTIVE) {
                return Outcome.NOTHING; // série em exclusão: a fase bloqueia, a marca não precisa sair
            }
            mark = entry.custody();
            generation = entry.generationId();
            seq = entry.custodySeq();
            writes = registry.objectWriteCount(seriesKey);
            present = volume.storage().exists(objectKey);
        }
        hooks.afterStep1(seriesKey);
        if (!present) {
            // Depois do FINISH: liberar é impossível. Com o forte em ACTIVE(self) (regressão), o líder faz o reflip.
            Optional<SeriesPlacement> strong = strongPlacement(seriesKey);
            if (strong.isPresent() && strong.get().state() == PlacementState.ACTIVE && strong.get().isOwnedBy(self)) {
                trackStuck(seriesKey, mark);
                return requestReconcile(seriesKey);
            }
            return Outcome.NOTHING;
        }
        // D2: a impressão é calculada sem stripe; o writeCount inalterado na E3 prova que é a do objeto que está lá.
        byte[] image = volume.storage().get(objectKey).orElse(null);
        if (image == null) return Outcome.RETRY;
        if (MigrationTag.image(image) != mark.cededImage()) {
            try (var guard = CoordinationLocks.acquire(registry.operationLock(seriesKey))) {
                if (registry.objectWriteCount(seriesKey) != writes) return Outcome.RETRY;
            }
            return ambiguous(seriesKey, mark, "imageChanged");
        }
        if (closed) return Outcome.RETRY;
        // E2: sem lock. O forte só dispara a decisão; nunca a sustenta (F1).
        Optional<SeriesPlacement> strong;
        try {
            strong = catalog.placementStrong(seriesKey);
        } catch (RuntimeException e) {
            return Outcome.RETRY;
        }
        if (strong.isEmpty()) {
            LOGGER.warning("NGRRD_CUSTODY_UNRESOLVED série=" + seriesKey + " motivo=placementAbsent");
            return Outcome.RETRY;
        }
        if (strong.get().state() != PlacementState.ACTIVE || !strong.get().isOwnedBy(self)) {
            stuck.remove(seriesKey);
            return Outcome.NOTHING;
        }
        trackStuck(seriesKey, mark);
        SeriesCustodyResponse response;
        try {
            response = rpc.call(NodeId.of(mark.cededTo()), Commands.SERIES_CUSTODY,
                    new SeriesCustodyRequest(seriesKey, generation, mark.cededTag()), SeriesCustodyResponse.class,
                    rpcTimeout);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Destino " + mark.cededTo() + " inalcançável para a custódia de " + seriesKey, e);
            return Outcome.RETRY;
        }
        hooks.beforeStep3(seriesKey);
        // E3: sob o stripe, só local.
        boolean reconcile = false;
        try (var guard = CoordinationLocks.acquire(registry.operationLock(seriesKey))) {
            if (closed) return Outcome.RETRY; // nada é gravado depois do close(): a marca fica para a próxima subida
            SeriesLifecycleJournal.Entry entry = journal.get(seriesKey);
            if (entry == null || !entry.marked() || !mark.equals(entry.custody())
                    || !Objects.equals(generation, entry.generationId()) || entry.custodySeq() != seq
                    || !volume.storage().exists(objectKey) || registry.objectWriteCount(seriesKey) != writes) {
                return Outcome.RETRY; // algo mudou entre E1 e E3: a próxima rodada decide sobre o estado novo
            }
            if (response != null && response.outcome() == CustodyOutcome.NOT_RECEIVED_FENCED) {
                if (response.epoch() != mark.cededToEpoch() || response.seq() != mark.cededToSeq()) {
                    return ambiguous(seriesKey, mark, response.epoch() != mark.cededToEpoch()
                            ? "destinationEpochChanged" : "destinationSeqChanged");
                }
                if (Objects.equals(response.generationId(), generation) && deletionPhase(response.phase())) {
                    return ambiguous(seriesKey, mark, "destinationPhase" + response.phase());
                }
                if (!journal.releaseCeded(seriesKey, generation, mark.cededTag(), seq)) {
                    return Outcome.RETRY;
                }
                registry.invalidateOwnership(seriesKey);
                released.increment();
                forget(seriesKey);
                LOGGER.warning("NGRRD_CUSTODY_RELEASED série=" + seriesKey + " tag=" + mark.cededTag() + " destino="
                        + mark.cededTo() + " épocaDestino=" + response.epoch() + " seqDestino=" + response.seq());
                return Outcome.RELEASED;
            }
            if (response != null && response.outcome() == CustodyOutcome.RECEIVED && response.custodyValid()) {
                reconcile = true;
            }
        }
        if (reconcile) {
            return requestReconcile(seriesKey);
        }
        LOGGER.log(Level.FINE, "Custódia de " + seriesKey + " sem decisão: destino respondeu "
                + (response == null ? "nada" : response.outcome() + " " + response.message()));
        return Outcome.RETRY;
    }

    private static boolean deletionPhase(String phase) {
        return "PREPARED".equals(phase) || "COMMITTED".equals(phase) || "DELETED".equals(phase)
                || "FINISHED".equals(phase);
    }

    private Outcome requestReconcile(String seriesKey) {
        Optional<NodeId> leader = rpc.leaderId();
        if (leader.isEmpty()) return Outcome.RETRY;
        try {
            CustodyReconcileResponse ignored = rpc.call(leader.get(), Commands.CUSTODY_RECONCILE,
                    new CustodyReconcileRequest(List.of(seriesKey)), CustodyReconcileResponse.class, rpcTimeout);
            reconcileRequests.increment();
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Falha ao pedir a reconciliação de custódia de " + seriesKey + " ao líder", e);
        }
        return Outcome.RECONCILE_REQUESTED;
    }

    private Outcome ambiguous(String seriesKey, SeriesLifecycleJournal.Custody mark, String reason) {
        if (ambiguous.add(seriesKey)) {
            LOGGER.warning("NGRRD_CUSTODY_AMBIGUOUS série=" + seriesKey + " motivo=" + reason + " tag="
                    + mark.cededTag() + " destino=" + mark.cededTo() + " ação='série recusada; ngrrd-admin custody "
                    + self + " --release " + seriesKey + "'");
        }
        return Outcome.AMBIGUOUS;
    }

    private void trackStuck(String seriesKey, SeriesLifecycleJournal.Custody mark) {
        long now = clock.millis();
        if (now - mark.cededAtMs() < STUCK_AFTER.toMillis()) return;
        stuck.add(seriesKey);
        Long last = stuckLoggedAtMs.get(seriesKey);
        if (last == null || now - last >= STUCK_LOG_INTERVAL.toMillis()) {
            stuckLoggedAtMs.put(seriesKey, now);
            LOGGER.warning("NGRRD_CUSTODY_STUCK série=" + seriesKey + " tag=" + mark.cededTag() + " destino="
                    + mark.cededTo() + " idadeMs=" + (now - mark.cededAtMs()));
        }
    }

    private void forget(String seriesKey) {
        ambiguous.remove(seriesKey);
        stuck.remove(seriesKey);
        stuckLoggedAtMs.remove(seriesKey);
    }

    // ------------------------------------------------------------------ limpeza do ABORT (§5.6)

    /**
     * Uma rodada síncrona da limpeza da cópia com a reivindicação {@code inTag} neste nó (destino). Só apaga com a prova
     * completa da origem: custódia válida, mesma época de {@code inFromEpoch}, sem a marca {@code inTag}, entrada
     * {@code ACTIVE} na geração e objeto presente. Antes do delete, {@code revokeIn} restaura a custódia anterior.
     */
    public Outcome cleanupOnce(String seriesKey, long inTag) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null) return Outcome.NOTHING;
        SeriesLifecycleJournal journal = lifecycle.journal();
        String objectKey = SeriesObjectKeys.objectKey(seriesObjectPrefix, seriesKey);
        String inFrom;
        long inFromEpoch;
        String generation;
        long seq;
        try (var guard = CoordinationLocks.acquire(registry.operationLock(seriesKey))) {
            SeriesLifecycleJournal.Entry entry = journal.get(seriesKey);
            if (entry == null || !entry.custodyValid() || entry.custody().inTag() != inTag) {
                unproven.remove(seriesKey);
                return Outcome.NOTHING;
            }
            if (entry.marked()) {
                // D5: este nó cedeu a série adiante; a cópia pode ser a única. Mantém e alerta.
                return kept(seriesKey, "cededForward");
            }
            inFrom = entry.custody().inFrom();
            inFromEpoch = entry.custody().inFromEpoch();
            generation = entry.generationId();
            seq = entry.custodySeq();
        }
        if (closed) return Outcome.RETRY;
        Optional<SeriesPlacement> strong = strongPlacement(seriesKey);
        if (strong.isEmpty() || strong.get().state() != PlacementState.ACTIVE) return Outcome.RETRY;
        if (strong.get().isOwnedBy(self)) {
            unproven.remove(seriesKey);
            return Outcome.NOTHING; // a cópia é a ativa
        }
        if (inFrom == null) return kept(seriesKey, "noOrigin");
        SeriesCustodyResponse origin;
        try {
            origin = rpc.call(NodeId.of(inFrom), Commands.SERIES_CUSTODY, new SeriesCustodyRequest(seriesKey, generation,
                    0L), SeriesCustodyResponse.class, rpcTimeout);
        } catch (RuntimeException e) {
            return Outcome.RETRY;
        }
        boolean proof = origin != null && origin.outcome() == CustodyOutcome.QUERIED && origin.custodyValid()
                && origin.epoch() == inFromEpoch && origin.cededTag() != inTag
                && Objects.equals(origin.generationId(), generation) && "ACTIVE".equals(origin.phase())
                && origin.objectPresent();
        if (!proof) return kept(seriesKey, "noProof");
        try (var guard = CoordinationLocks.acquire(registry.operationLock(seriesKey))) {
            if (closed) return Outcome.RETRY; // como na E3: a cópia fica para a próxima subida
            SeriesLifecycleJournal.Entry entry = journal.get(seriesKey);
            if (entry == null || !entry.custodyValid() || entry.custody().inTag() != inTag
                    || entry.custodySeq() != seq || entry.marked()) {
                return Outcome.RETRY;
            }
            if (registry.isOpen(seriesKey) || registry.isMigrating(seriesKey)) return Outcome.RETRY;
            if (!journal.revokeIn(seriesKey, generation, inTag, seq)) return Outcome.RETRY;
            volume.storage().delete(objectKey);
            registry.recordObjectWrite(seriesKey);
            registry.invalidateOwnership(seriesKey);
        }
        unproven.remove(seriesKey);
        cleanedCopies.increment();
        LOGGER.info("NGRRD_CUSTODY_COPY_DELETED série=" + seriesKey + " inTag=" + inTag + " origem=" + inFrom);
        return Outcome.RELEASED;
    }

    private Outcome kept(String seriesKey, String reason) {
        if (unproven.add(seriesKey)) {
            LOGGER.warning("NGRRD_CUSTODY_COPY_KEPT série=" + seriesKey + " motivo=" + reason
                    + " ação='cópia mantida sem prova; ngrrd-admin custody'");
        }
        return Outcome.KEPT;
    }

    private Optional<SeriesPlacement> strongPlacement(String seriesKey) {
        try {
            return catalog.placementStrong(seriesKey);
        } catch (RuntimeException e) {
            return Optional.empty();
        }
    }

    // ------------------------------------------------------------------ coleta dos cercamentos (§2.5)

    /**
     * Retenção mínima de um cercamento: {@code max(24 h, 10 × T_vida)}, com {@code T_vida} = vida máxima de uma
     * mensagem da migração ({@code migrationTimeout} + expiração da reserva + timeout de RPC). Margem, não argumento de
     * segurança (I5).
     */
    public static Duration fenceRetention(Duration lifetime) {
        Duration tenLives = lifetime.multipliedBy(10);
        return tenLives.compareTo(Duration.ofHours(24)) > 0 ? tenLives : Duration.ofHours(24);
    }

    /** Coleta os cercamentos uma vez: idade de retenção, ou geração nova com idade de {@code lifetime} (§2.5). */
    public int collectFences(Duration lifetime) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null || closed) return 0;
        SeriesLifecycleJournal journal = lifecycle.journal();
        int removed = journal.fences().collect(clock.millis(), fenceRetention(lifetime), lifetime, key -> {
            SeriesLifecycleJournal.Entry entry = journal.get(key);
            return entry == null ? null : entry.generationId();
        });
        if (removed > 0) {
            LOGGER.info("NGRRD_CUSTODY_FENCES_COLLECTED removidos=" + removed + " vivos=" + journal.fences().size());
        }
        return removed;
    }

    /** Agenda a coleta dos cercamentos no start e a cada {@code interval}. */
    public void startFenceCollector(Duration interval, Duration lifetime) {
        try {
            executor.scheduleWithFixedDelay(() -> {
                try {
                    collectFences(lifetime);
                } catch (RuntimeException e) {
                    LOGGER.log(Level.WARNING, "Falha na coleta dos cercamentos de custódia", e);
                }
            }, 0L, interval.toMillis(), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            LOGGER.log(Level.FINE, "Coleta dos cercamentos não agendada (fechado)", e);
        }
    }

    // ------------------------------------------------------------------ métricas

    /** Métricas do nó: {@code custody.released}, {@code custody.ambiguous}, {@code custody.stuck}... */
    public Map<String, Long> metrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("custody.released", released.sum());
        metrics.put("custody.ambiguous", (long) ambiguous.size());
        metrics.put("custody.stuck", (long) stuck.size());
        metrics.put("custody.unprovenCopies", (long) unproven.size());
        metrics.put("custody.copiesDeleted", cleanedCopies.sum());
        metrics.put("custody.reconcileRequests", reconcileRequests.sum());
        metrics.put("custody.queue", (long) attempts.size());
        metrics.put("custody.dropped", dropped.sum());
        return metrics;
    }

    /** Indica se a série está em AMBIGUOUS neste nó (diagnóstico e testes). */
    public boolean isAmbiguous(String seriesKey) {
        return ambiguous.contains(seriesKey);
    }

    /** Indica se a cópia da série está mantida sem prova neste nó. */
    public boolean isUnproven(String seriesKey) {
        return unproven.contains(seriesKey);
    }

    /**
     * Encerra sem interromper gravação: acorda só a espera por outro nó ({@link CancellableRpc}) e descarta a fila; o
     * {@link #close()} espera a rodada em curso até {@link #CLOSE_TIMEOUT}. Uma thread que passe do limite (disco ou
     * leitura forte presos) sai na próxima checagem de {@code closed}. A etapa em que ela já estivesse segue até o fim: uma
     * gravação no journal termina antes do fechamento dele, que toma o mesmo lock, ou falha no canal fechado; na limpeza, o
     * delete do objeto pode começar depois do {@code revokeIn}, como numa retomada após queda entre os dois passos.
     */
    @Override
    public void signalClose() {
        if (closed) return;
        closed = true;
        rpc.cancel();
        executor.shutdown();
    }

    @Override
    public void closeWithin(CloseBudget budget) {
        if (closeAwaited) {
            return;
        }
        closeAwaited = true;
        signalClose();
        budget.await(executor, closeTimeout, LOGGER, "Trabalho de custódia do nó " + self);
    }

    @Override
    public void close() {
        closeWithin(new CloseBudget(closeTimeout));
    }
}
