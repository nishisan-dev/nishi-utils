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

package dev.nishisan.utils.oss.cluster.client;

import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Teto e ociosidade do cache de handles ({@code client.handles.maxOpen}, {@code client.handles.idleTtl}, 8.17, §4.4).
 * Existe só com uma das duas chaves ligada: sem elas, {@link SeriesHandleCache} não cria este objeto e nenhum handle
 * registra uso.
 *
 * <p>Cada handle do cache tem um {@link TrackedHandle}, que o alcança sempre pela referência fraca e, enquanto a entrada
 * for <em>forte</em>, também por uma referência forte. Acima do teto, o handle ocioso usado há mais tempo passa a
 * <em>fraco</em>; com a ociosidade ligada, também passa o que está sem uso há {@code idleTtl}. O uso seguinte devolve a
 * referência forte, sem RPC. Fraco, o handle continua o mesmo para quem o procura pela chave enquanto alguém o guardar;
 * se ninguém o guarda, o coletor o recolhe e a entrada sai do cache ({@link #nextCollected}).</p>
 *
 * <p>Não passa a fraco o handle com operação em curso, já fechado (terminal, em {@code close} ou em {@code release}) ou
 * cuja rota de escrita tem amostra sem desfecho.</p>
 *
 * <p>Os candidatos ficam numa fila de prioridade pelo último uso conhecido, um por entrada forte. O uso não mexe na fila:
 * quem chega à frente dela e foi usado depois volta com o instante certo. Uma passada confere um número limitado de
 * candidatos, e o que sobrar fica para a varredura seguinte. Quem não consegue o lock da fila não espera. Nenhum lock
 * daqui é mantido durante I/O nem ao chamar outro objeto que trave, exceto a consulta de pendências, que não bloqueia.</p>
 */
final class IdleHandleTracker {

    /** Candidatos conferidos por uma abertura ou por um uso que devolve a referência forte. */
    static final int PROBES_PER_OPERATION = 32;
    /** Candidatos conferidos por volta da varredura. */
    static final int PROBES_PER_SWEEP = 1_024;
    /** Abaixo disto, os candidatos de entradas já descartadas ficam na fila até chegarem à frente. */
    private static final int MIN_COMPACTION_SIZE = 64;

    private final int maxOpen;
    private final long idleTtlNanos;
    private final Predicate<String> pendingWrites;
    private final LongSupplier nanoClock;

    private final ReferenceQueue<RemoteSeriesHandle> collected = new ReferenceQueue<>();
    private final AtomicInteger strongHandles = new AtomicInteger();
    /** Entradas que passaram a fortes e ainda não entraram em {@link #candidates}. */
    private final Queue<Candidate> arrivals = new ConcurrentLinkedQueue<>();
    private final ReentrantLock candidatesLock = new ReentrantLock();
    /** Sob {@link #candidatesLock}. */
    private final PriorityQueue<Candidate> candidates =
            new PriorityQueue<>((one, other) -> Long.signum(one.usedAtNanos() - other.usedAtNanos()));

    /** Entrada forte e o último uso dela quando entrou na fila (ou quando foi vista em uso). */
    private record Candidate(TrackedHandle entry, long usedAtNanos) { }

    /**
     * @param maxOpen       entradas fortes toleradas; {@code 0} = sem teto
     * @param idleTtl       tempo sem uso que torna a entrada fraca; zero = desligado
     * @param pendingWrites se a rota de escrita da série tem (ou pode ter) amostra sem desfecho; não pode bloquear
     * @param nanoClock     relógio monotônico, como {@link System#nanoTime()}
     */
    IdleHandleTracker(int maxOpen, Duration idleTtl, Predicate<String> pendingWrites, LongSupplier nanoClock) {
        this.maxOpen = maxOpen;
        this.idleTtlNanos = Objects.requireNonNull(idleTtl, "idleTtl").toNanos();
        this.pendingWrites = Objects.requireNonNull(pendingWrites, "pendingWrites");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
    }

    /** Entrada forte nova de {@code handle}, que passa a registrar uso nela. Chamar antes de publicá-la no cache. */
    TrackedHandle track(String seriesKey, RemoteSeriesHandle handle) {
        TrackedHandle entry = new TrackedHandle(seriesKey, handle);
        strongHandles.incrementAndGet();
        handle.trackUsage(entry);
        return entry;
    }

    /** {@code entry} está no cache: passa a ser candidata, e o teto é conferido. */
    void published(TrackedHandle entry) {
        strengthened(entry);
    }

    private void strengthened(TrackedHandle entry) {
        arrivals.add(new Candidate(entry, nanoClock.getAsLong()));
        if (overCeiling()) {
            trim(PROBES_PER_OPERATION);
        }
    }

    /** Confere o teto e a ociosidade; chamada periodicamente, com custo proporcional ao que venceu. */
    void sweep() {
        trim(PROBES_PER_SWEEP);
    }

    /** Próxima entrada cujo handle o coletor recolheu, ou {@code null}. */
    TrackedHandle nextCollected() {
        Reference<? extends RemoteSeriesHandle> reference = collected.poll();
        return (TrackedHandle) reference;
    }

    /** Entradas fortes agora. */
    int strongHandles() {
        return strongHandles.get();
    }

    /** Candidatos já na fila de prioridade — visível para testes. */
    int candidates() {
        candidatesLock.lock();
        try {
            return candidates.size();
        } finally {
            candidatesLock.unlock();
        }
    }

    private boolean overCeiling() {
        return maxOpen > 0 && strongHandles.get() > maxOpen;
    }

    private void trim(int maxProbes) {
        if (!candidatesLock.tryLock()) {
            return;
        }
        try {
            for (Candidate arrival = arrivals.poll(); arrival != null; arrival = arrivals.poll()) {
                candidates.add(arrival);
            }
            if (candidates.size() > MIN_COMPACTION_SIZE && candidates.size() / 2 > strongHandles.get()) {
                candidates.removeIf(candidate -> candidate.entry().isDiscarded());
            }
            long now = nanoClock.getAsLong();
            for (int probes = 0; probes < maxProbes; probes++) {
                Candidate oldest = candidates.peek();
                // Quem está em uso volta à fila com now: ao chegar nele, a passada já viu todos os outros.
                long idleNanos = oldest == null ? 0L : now - oldest.usedAtNanos();
                boolean due = idleNanos > 0 && (overCeiling() || (idleTtlNanos > 0 && idleNanos >= idleTtlNanos));
                if (!due) {
                    return;
                }
                candidates.poll();
                Candidate kept = weakenIfIdle(oldest, now);
                if (kept != null) {
                    candidates.add(kept);
                }
            }
        } finally {
            candidatesLock.unlock();
        }
    }

    /**
     * Torna fraca a entrada de {@code candidate} se ela está ociosa desde o instante conhecido.
     *
     * @return o candidato que volta à fila, com o último uso certo ou, se está em uso, com {@code now}; {@code null} se a
     *         entrada ficou fraca, já saiu do cache ou tem o handle fechado, que sai pelo próprio encerramento
     */
    private Candidate weakenIfIdle(Candidate candidate, long now) {
        TrackedHandle entry = candidate.entry();
        TrackedHandle.Usage usage = entry.usage();
        if (usage == null || !usage.handle().isOpen()) {
            return null;
        }
        if (usage.active()) {
            return new Candidate(entry, now);
        }
        if (usage.usedAtNanos() - candidate.usedAtNanos() > 0) {
            return new Candidate(entry, usage.usedAtNanos());
        }
        // As pendências são lidas antes da troca, e a troca recusa se houve uso desde a leitura acima: uma escrita
        // admitida no meio nunca fica com a entrada fraca.
        if (pendingWrites.test(entry.seriesKey()) || !entry.weaken(usage)) {
            return new Candidate(entry, now);
        }
        return null;
    }

    /** Entrada do cache de handles: a referência fraca, de sempre, e a forte, só enquanto a entrada for forte. */
    final class TrackedHandle extends WeakReference<RemoteSeriesHandle> implements SeriesHandleCache.Entry {
        private final String seriesKey;
        // Seções curtas e sem I/O: o próprio monitor basta. Todos os campos abaixo mudam sob ele.
        private RemoteSeriesHandle strong;
        private int activeOperations;
        /** Usos desde a criação: distingue dois instantes ociosos com um uso entre eles. */
        private long uses;
        private long usedAtNanos;
        private boolean discarded;

        /** Foto do uso de uma entrada forte. */
        private record Usage(RemoteSeriesHandle handle, boolean active, long uses, long usedAtNanos) { }

        private TrackedHandle(String seriesKey, RemoteSeriesHandle handle) {
            super(handle, collected);
            this.seriesKey = seriesKey;
            this.strong = handle;
            this.usedAtNanos = nanoClock.getAsLong();
        }

        String seriesKey() {
            return seriesKey;
        }

        @Override
        public RemoteSeriesHandle handle() {
            return get();
        }

        /** Começo de uma operação de {@code handle}, o desta entrada: uma entrada fraca volta a forte. */
        void enter(RemoteSeriesHandle handle) {
            boolean strengthened = false;
            synchronized (this) {
                activeOperations++;
                uses++;
                if (strong == null && !discarded) {
                    strong = handle;
                    strongHandles.incrementAndGet();
                    strengthened = true;
                }
            }
            if (strengthened) {
                strengthened(this);
            }
        }

        /** Fim da operação começada em {@link #enter}. */
        void exit() {
            long now = nanoClock.getAsLong();
            synchronized (this) {
                activeOperations--;
                usedAtNanos = now;
            }
        }

        /** A entrada saiu do cache, ou nunca chegou a entrar: não segura mais o handle nem volta a forte. */
        synchronized void discard() {
            discarded = true;
            dropStrong();
        }

        synchronized boolean isDiscarded() {
            return discarded;
        }

        /** Se a entrada segura o handle. */
        synchronized boolean isStrong() {
            return strong != null;
        }

        /** {@code null} se a entrada não é forte. */
        private synchronized Usage usage() {
            return strong == null ? null : new Usage(strong, activeOperations > 0, uses, usedAtNanos);
        }

        /** Solta a referência forte se nada usou o handle desde {@code seen}. */
        private synchronized boolean weaken(Usage seen) {
            if (strong == null || activeOperations > 0 || uses != seen.uses()) {
                return false;
            }
            dropStrong();
            return true;
        }

        private void dropStrong() {
            if (strong != null) {
                strong = null;
                strongHandles.decrementAndGet();
            }
        }
    }
}
