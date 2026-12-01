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

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Gravação assíncrona do espelho de votantes do registrador de época ({@code writerEpochVoterSince} em
 * {@code ngrrd.nodes}, 8.16.0). O líder reafirma o espelho a cada decisão e a cada alocação, sob o lock do alocador;
 * a gravação ({@code DistributedMap.put}, que pode esperar vários {@code requestTimeout} sem líder) não pode ficar
 * nesse caminho. Aqui o pedido só guarda a configuração mais recente e agenda uma execução fora do lock; pedidos
 * seguidos se fundem no último, e as execuções respeitam um intervalo mínimo.
 *
 * <p>A limpeza do {@code writer-epoch-reset} ({@link #clear}) é síncrona e descarta o pedido pendente: uma gravação
 * agendada antes do reset nunca recoloca a marca depois dele (geração).</p>
 */
final class WriterEpochMirrorWriter {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochMirrorWriter.class.getName());

    private record Request(Map<String, Long> voters, long generation) {
    }

    private final Consumer<Map<String, Long>> apply;
    private final Executor executor;
    private final long minIntervalNanos;
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicReference<Request> pending = new AtomicReference<>();
    private final AtomicBoolean scheduled = new AtomicBoolean();
    private final AtomicLong generation = new AtomicLong();
    private final AtomicLong applied = new AtomicLong();
    private volatile long lastRunNanos;
    private volatile boolean ran;

    /**
     * @param apply       grava as marcas da configuração dada (pode bloquear; roda fora do lock do alocador)
     * @param executor    onde as gravações rodam
     * @param minInterval intervalo mínimo entre duas gravações
     */
    WriterEpochMirrorWriter(Consumer<Map<String, Long>> apply, Executor executor, Duration minInterval) {
        this.apply = Objects.requireNonNull(apply, "apply");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.minIntervalNanos = Math.max(0L, Objects.requireNonNull(minInterval, "minInterval").toNanos());
    }

    /** Pede a gravação do espelho de {@code voters}; volta na hora. */
    void request(Map<String, Long> voters) {
        pending.set(new Request(Map.copyOf(voters), generation.get()));
        schedule();
    }

    /** Limpeza síncrona (reset): descarta o pedido pendente e roda {@code clear} sem gravação concorrente. */
    void clear(Runnable clear) {
        lock.lock();
        try {
            generation.incrementAndGet();
            pending.set(null);
            clear.run();
        } finally {
            lock.unlock();
        }
    }

    /** Gravações concluídas (testes e métricas). */
    long applied() {
        return applied.get();
    }

    private void schedule() {
        if (!scheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            executor.execute(this::run);
        } catch (RejectedExecutionException e) {
            scheduled.set(false);
            LOGGER.log(Level.FINE, "Espelho do votante de época não agendado", e);
        }
    }

    private void run() {
        if (ran) {
            long wait = lastRunNanos + minIntervalNanos - System.nanoTime();
            if (wait > 0) {
                try {
                    Thread.sleep(Duration.ofNanos(wait));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    scheduled.set(false);
                    return;
                }
            }
        }
        scheduled.set(false);
        Request request = pending.getAndSet(null);
        if (request != null) {
            lock.lock();
            try {
                if (request.generation() == generation.get()) {
                    apply.accept(request.voters());
                    applied.incrementAndGet();
                }
            } catch (RuntimeException e) {
                LOGGER.log(Level.FINE, "Espelho do votante de época não gravado", e);
            } finally {
                lastRunNanos = System.nanoTime();
                ran = true;
                lock.unlock();
            }
        }
        if (pending.get() != null) {
            schedule();
        }
    }
}
