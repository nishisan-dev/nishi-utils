/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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
package dev.nishisan.utils.testsupport;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Apoio aos testes de inanição de carriers do scheduler de virtual threads.
 * <p>
 * No JDK 21, uma virtual thread bloqueada na entrada de um monitor ({@code synchronized}) prende a
 * carrier; com tantas esperando quanto o paralelismo do scheduler, nenhuma outra virtual thread roda
 * no JVM. Os testes fixam {@code jdk.virtualThreadScheduler.parallelism} num bloco {@code static},
 * antes de qualquer virtual thread existir (cada classe de teste roda numa fork própria), e usam
 * {@link #observedCarriers()} para confirmar que a propriedade valeu.
 */
public final class VirtualThreadCarriers {

    /** Propriedade do JDK que fixa o número de carriers do scheduler padrão. */
    public static final String PARALLELISM_PROPERTY = "jdk.virtualThreadScheduler.parallelism";

    private VirtualThreadCarriers() {
    }

    /**
     * Fixa o paralelismo do scheduler. Só tem efeito antes da primeira virtual thread do JVM.
     *
     * @param parallelism número de carriers
     */
    public static void limitParallelism(int parallelism) {
        System.setProperty(PARALLELISM_PROPERTY, Integer.toString(parallelism));
    }

    /**
     * Conta as carriers distintas vistas por um punhado de virtual threads ocupadas por alguns
     * milissegundos. Serve de sanidade: deve dar no máximo o paralelismo configurado.
     *
     * @return número de carriers distintas observadas
     * @throws InterruptedException se interrompido esperando as virtual threads
     */
    public static int observedCarriers() throws InterruptedException {
        Set<String> carriers = ConcurrentHashMap.newKeySet();
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            threads.add(Thread.ofVirtual().start(() -> {
                long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(20);
                while (System.nanoTime() < end) {
                    // VirtualThread[#22]/runnable@ForkJoinPool-1-worker-1: o que vem depois do '@' é a carrier.
                    String description = Thread.currentThread().toString();
                    int at = description.indexOf('@');
                    if (at > 0) {
                        carriers.add(description.substring(at + 1));
                    }
                }
            }));
        }
        for (Thread thread : threads) {
            thread.join();
        }
        return carriers.size();
    }

    /**
     * Indica se uma virtual thread nova chega a rodar dentro do prazo. Com todas as carriers presas,
     * ela fica pronta e nunca é montada.
     *
     * @param timeout prazo para a virtual thread rodar
     * @return {@code true} se ela rodou dentro do prazo
     * @throws InterruptedException se interrompido esperando
     */
    public static boolean freshVirtualThreadRunsWithin(Duration timeout) throws InterruptedException {
        CountDownLatch ran = new CountDownLatch(1);
        Thread.ofVirtual().name("carrier-starvation-probe").start(ran::countDown);
        return ran.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Espera até que todas as threads dadas estejam bloqueadas num monitor ou estacionadas num lock,
     * ou até o prazo. Com as carriers já presas, as últimas podem nem ser montadas; o chamador decide
     * o que fazer com o que sobrou.
     *
     * @param threads threads a observar
     * @param timeout prazo máximo
     * @return quantas estavam bloqueadas ou estacionadas na última leitura
     * @throws InterruptedException se interrompido esperando
     */
    public static int awaitParked(List<Thread> threads, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        int parked = 0;
        while (System.nanoTime() < deadline) {
            parked = 0;
            for (Thread thread : threads) {
                Thread.State state = thread.getState();
                if (state == Thread.State.BLOCKED || state == Thread.State.WAITING
                        || state == Thread.State.TIMED_WAITING) {
                    parked++;
                }
            }
            if (parked == threads.size()) {
                return parked;
            }
            Thread.sleep(10);
        }
        return parked;
    }
}
