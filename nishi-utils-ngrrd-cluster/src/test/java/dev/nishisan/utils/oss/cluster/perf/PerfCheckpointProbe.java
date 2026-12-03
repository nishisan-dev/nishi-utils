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

package dev.nishisan.utils.oss.cluster.perf;

import dev.nishisan.utils.oss.NgrrdHandle;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import static dev.nishisan.utils.oss.cluster.perf.PerfSupport.max;
import static dev.nishisan.utils.oss.cluster.perf.PerfSupport.micros;
import static dev.nishisan.utils.oss.cluster.perf.PerfSupport.percentile;

/**
 * Sonda do ack de {@code CHECKPOINT}: uma thread por série sondada chama {@link NgrrdHandle#checkpoint()} em laço,
 * com um intervalo entre as chamadas, enquanto a carga escreve nas mesmas séries. A latência é a do
 * {@code checkpoint()} inteiro, que é o que o chamador vê: a drenagem das amostras pendentes da série
 * ({@code flushGenerationSync}) mais o RPC {@code CHECKPOINT} até o storage confirmar.
 *
 * <p>Mede a cauda do ack de checkpoint (p99 e máximo) nas duas versões, nos mesmos instantes dos cenários. A sonda
 * é API comum à 8.15.0 e à 8.16.</p>
 */
final class PerfCheckpointProbe implements AutoCloseable {

    /** Uma chamada de checkpoint: instantes em {@code System.nanoTime()} e o dono da série no início. */
    record Call(long startNanos, long endNanos, boolean failed, String ownerNodeId) {
        long durationNanos() {
            return endNanos - startNanos;
        }
    }

    private final List<Call> calls = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(true);

    /**
     * Começa a sondar {@code probes} (série → nó dono) a cada {@code intervalMs}. O dono só serve para separar as
     * chamadas nas estatísticas (ex.: séries do nó reiniciado e as demais).
     */
    PerfCheckpointProbe(Map<NgrrdHandle, String> probes, long intervalMs) {
        for (Map.Entry<NgrrdHandle, String> probe : probes.entrySet()) {
            NgrrdHandle handle = probe.getKey();
            String owner = probe.getValue();
            Thread thread = new Thread(() -> loop(handle, owner, intervalMs), "perf-checkpoint-probe");
            thread.setDaemon(true);
            threads.add(thread);
        }
        threads.forEach(Thread::start);
    }

    private void loop(NgrrdHandle handle, String owner, long intervalMs) {
        while (running.get()) {
            long start = System.nanoTime();
            boolean failed = false;
            try {
                handle.checkpoint();
            } catch (RuntimeException e) {
                // A falha conta como chamada (com a duração até a falha); o laço segue, como um chamador real.
                failed = true;
            }
            long end = System.nanoTime();
            synchronized (calls) {
                calls.add(new Call(start, end, failed, owner));
            }
            try {
                Thread.sleep(intervalMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    List<Call> snapshot() {
        synchronized (calls) {
            return List.copyOf(calls);
        }
    }

    /**
     * Preenche {@code <prefix>Count}, {@code <prefix>P50Ms}, {@code <prefix>P99Ms}, {@code <prefix>MaxMs} e
     * {@code <prefix>Failed} com as chamadas que passam em {@code filter}.
     */
    void putStats(Map<String, Object> result, String prefix, Predicate<Call> filter) {
        List<Call> selected = snapshot().stream().filter(filter).toList();
        long[] durations = selected.stream().mapToLong(Call::durationNanos).toArray();
        result.put(prefix + "Count", selected.size());
        result.put(prefix + "P50Ms", micros(percentile(durations, 50)));
        result.put(prefix + "P99Ms", micros(percentile(durations, 99)));
        result.put(prefix + "MaxMs", micros(max(durations)));
        result.put(prefix + "Failed", selected.stream().filter(Call::failed).count());
    }

    /** Chamada que se sobrepõe a {@code [fromNanos, toNanos]} (uma chamada presa no evento termina depois dele). */
    static Predicate<Call> overlapping(long fromNanos, long toNanos) {
        return call -> call.endNanos() >= fromNanos && call.startNanos() <= toNanos;
    }

    /** Chamada concluída antes de {@code nanos}. */
    static Predicate<Call> endedBefore(long nanos) {
        return call -> call.endNanos() < nanos;
    }

    /** Para as threads e espera a chamada em curso de cada uma terminar. */
    @Override
    public void close() throws InterruptedException {
        running.set(false);
        for (Thread thread : threads) {
            thread.join(120_000L);
        }
    }
}
