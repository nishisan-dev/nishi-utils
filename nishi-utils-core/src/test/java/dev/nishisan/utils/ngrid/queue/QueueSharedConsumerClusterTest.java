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

import dev.nishisan.utils.ngrid.structures.DistributedQueue;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridCluster;
import dev.nishisan.utils.ngrid.structures.NGridLocalBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Vários consumidores com a mesma identidade numa fila {@code TIME_BASED}: cada item chega uma vez. */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class QueueSharedConsumerClusterTest {

    private static final int ITEMS = 240;

    @TempDir
    static Path tempDir;

    private static NGridCluster cluster;
    private static int leader;

    /** Onde estão os consumidores e por qual API leem; cada caso usa uma fila própria. */
    record Scenario(int consumers, String where, boolean plainPoll, boolean producing) {
        String queue() {
            return "q" + consumers + where + plainPoll + producing;
        }
    }

    static List<Scenario> scenarios() {
        List<Scenario> scenarios = new ArrayList<>();
        for (int consumers : new int[] {2, 8}) {
            for (boolean producing : new boolean[] {false, true}) {
                for (String where : new String[] {"leader", "follower"}) {
                    scenarios.add(new Scenario(consumers, where, true, producing));
                    scenarios.add(new Scenario(consumers, where, false, producing));
                }
                // poll() sem grupo usa a identidade do nó: em nós diferentes, são consumidores diferentes.
                scenarios.add(new Scenario(consumers, "both", false, producing));
            }
        }
        return scenarios;
    }

    @BeforeAll
    static void startCluster() throws Exception {
        NGridLocalBuilder builder = NGrid.local(2).dataDir(tempDir).queue("warmup");
        for (Scenario scenario : scenarios()) {
            builder.queue(scenario.queue());
        }
        cluster = builder.start();
        leader = cluster.nodes().indexOf(cluster.leader().orElseThrow());
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        boolean ready = false;
        while (!ready) {
            assertTrue(System.nanoTime() < deadline, "o cluster não ficou pronto");
            try {
                cluster.queue(leader, "warmup", String.class).offer("x");
                ready = cluster.queue(1 - leader, "warmup", String.class).openConsumer("g", "c").poll().isPresent();
            } catch (IllegalStateException e) {
                Thread.sleep(200);
            }
        }
    }

    @AfterAll
    static void stopCluster() throws Exception {
        if (cluster != null) {
            cluster.close();
        }
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    void cadaItemChegaUmaVez(Scenario scenario) throws Exception {
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < ITEMS; i++) {
            expected.add(String.format("item-%03d", i));
        }
        if (!scenario.producing()) {
            offer(scenario, expected);
        }
        List<String> received = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean failed = new AtomicBoolean();
        ExecutorService workers = Executors.newFixedThreadPool(scenario.consumers() + 4);
        try {
            List<Future<?>> running = new ArrayList<>();
            for (int c = 0; c < scenario.consumers(); c++) {
                Supplier<Optional<String>> consumer = consumer(scenario, c);
                running.add(workers.submit(() -> {
                    try {
                        while (received.size() < ITEMS && !failed.get()) {
                            consumer.get().ifPresent(received::add);
                        }
                    } catch (RuntimeException e) {
                        failed.set(true);
                        throw e;
                    }
                }));
            }
            if (scenario.producing()) {
                for (int p = 0; p < 4; p++) {
                    List<String> share = expected.subList(p * ITEMS / 4, (p + 1) * ITEMS / 4);
                    running.add(workers.submit(() -> offer(scenario, share)));
                }
            }
            for (Future<?> worker : running) {
                worker.get(60, TimeUnit.SECONDS);
            }
        } finally {
            failed.set(true);
            workers.shutdownNow();
        }
        List<String> sorted = new ArrayList<>(received);
        Collections.sort(sorted);
        assertEquals(expected, sorted);
        assertEquals(Optional.empty(), consumer(scenario, 0).get());
    }

    private static void offer(Scenario scenario, List<String> items) {
        DistributedQueue<String> queue = cluster.queue(leader, scenario.queue(), String.class);
        items.forEach(queue::offer);
    }

    private static Supplier<Optional<String>> consumer(Scenario scenario, int number) {
        boolean onLeader = scenario.where().equals("leader") || (scenario.where().equals("both") && number % 2 == 0);
        DistributedQueue<String> queue = cluster.queue(onLeader ? leader : 1 - leader, scenario.queue(), String.class);
        return scenario.plainPoll() ? queue::poll : queue.openConsumer("group", "c")::poll;
    }
}
