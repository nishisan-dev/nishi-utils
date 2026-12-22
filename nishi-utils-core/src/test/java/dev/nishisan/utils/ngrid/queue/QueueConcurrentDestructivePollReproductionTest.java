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
package dev.nishisan.utils.ngrid.queue;

import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reproduz a corrida entre consumidores destrutivos do líder, sem interrupção: dois leem o mesmo primeiro item e
 * replicam duas remoções. A corrida ainda não tem correção, então este teste fica fora da suíte. Para rodar:
 * {@code -Dnqueue.reproduce.pollRace=true}.
 */
@EnabledIfSystemProperty(named = "nqueue.reproduce.pollRace", matches = "true")
@Timeout(value = 180, unit = TimeUnit.SECONDS)
class QueueConcurrentDestructivePollReproductionTest {

    private static final int ITEMS = 2_000;

    @TempDir
    Path tempDir;

    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 8 })
    void consumidoresSimultaneosRecebemCadaItemUmaVez(int consumers) throws Exception {
        try (QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir,
                NQueue.Options.defaults().withFsync(false))) {
            for (int i = 0; i < ITEMS; i++) {
                cluster.queue.offer("item-" + i);
            }
            List<String> received = new CopyOnWriteArrayList<>();
            List<Throwable> failures = new CopyOnWriteArrayList<>();
            CyclicBarrier start = new CyclicBarrier(consumers);
            List<Thread> threads = new ArrayList<>();
            for (int c = 0; c < consumers; c++) {
                threads.add(new Thread(() -> {
                    try {
                        start.await();
                        Optional<String> item = cluster.queue.poll();
                        while (item.isPresent()) {
                            received.add(item.get());
                            item = cluster.queue.poll();
                        }
                    } catch (Throwable t) {
                        failures.add(t);
                    }
                }));
            }
            threads.forEach(Thread::start);
            for (Thread thread : threads) {
                thread.join();
            }

            List<String> left = new ArrayList<>(cluster.service.queue().readRange(0, ITEMS).items());
            Set<String> distinct = new HashSet<>(received);
            Set<String> lost = new HashSet<>();
            for (int i = 0; i < ITEMS; i++) {
                if (!distinct.contains("item-" + i) && !left.contains("item-" + i)) {
                    lost.add("item-" + i);
                }
            }
            String outcome = "consumidores=" + consumers + " recebidos=" + received.size() + " duplicados="
                    + (received.size() - distinct.size()) + " perdidos=" + lost.size() + " naFila=" + left.size()
                    + " falhas=" + failures.size();
            System.out.println("[corrida do poll] " + outcome);
            assertEquals(List.of(), failures, outcome);
            assertTrue(received.size() == distinct.size() && lost.isEmpty() && left.isEmpty(), outcome);
        }
    }
}
