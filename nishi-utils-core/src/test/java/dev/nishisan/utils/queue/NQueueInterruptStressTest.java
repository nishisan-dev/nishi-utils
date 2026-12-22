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
package dev.nishisan.utils.queue;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Produtores e consumidores interrompidos ao acaso: nenhum item confirmado some, nenhum sai duas vezes, a ordem de
 * cada produtor se mantém e a fila continua funcionando.
 */
class NQueueInterruptStressTest {

    private static final int PRODUCERS = 3;
    private static final int ITEMS_PER_PRODUCER = 500;

    @TempDir
    Path tempDir;

    @ParameterizedTest(name = "fsync={0} buffer={1} compactação={2} consumidores={3}")
    @CsvSource({ "false,false,false,1", "false,false,true,3", "false,true,false,3", "false,true,true,1",
            "true,false,true,3", "true,true,true,3" })
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void nenhumItemConfirmadoSomeNemRepete(boolean fsync, boolean buffer, boolean compaction, int consumers)
            throws Exception {
        NQueue.Options options = NQueue.Options.defaults().withFsync(fsync).withMemoryBuffer(buffer)
                .withMemoryBufferSize(64)
                .withCompactionWasteThreshold(compaction ? 0.1d : 1.0d)
                .withCompactionInterval(compaction ? Duration.ofMillis(5) : Duration.ofHours(1));
        Set<String> confirmed = Collections.synchronizedSet(new HashSet<>());
        Set<String> refused = Collections.synchronizedSet(new HashSet<>());
        List<List<String>> received = new ArrayList<>();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicBoolean producing = new AtomicBoolean(true);
        NQueue<String> queue = NQueue.open(tempDir, "stress", options);

        List<Thread> producers = new ArrayList<>();
        for (int p = 0; p < PRODUCERS; p++) {
            int producer = p;
            producers.add(new Thread(() -> {
                for (int i = 0; i < ITEMS_PER_PRODUCER; i++) {
                    String item = producer + ":" + i;
                    try {
                        queue.offer(item);
                        confirmed.add(item);
                    } catch (IOException e) {
                        // Só com o buffer cheio: a espera por espaço reage à interrupção, e o item é recusado.
                        refused.add(item);
                    } catch (Throwable t) {
                        failures.add(t);
                    }
                    Thread.interrupted();
                }
            }, "producer-" + p));
        }
        List<Thread> consumerThreads = new ArrayList<>();
        for (int c = 0; c < consumers; c++) {
            List<String> mine = new ArrayList<>();
            received.add(mine);
            consumerThreads.add(new Thread(() -> {
                while (producing.get() || !queue.isEmpty()) {
                    try {
                        queue.poll(2, TimeUnit.MILLISECONDS).ifPresent(mine::add);
                    } catch (Throwable t) {
                        failures.add(t);
                        return;
                    }
                    Thread.interrupted();
                }
            }, "consumer-" + c));
        }
        List<Thread> workers = new ArrayList<>(producers);
        workers.addAll(consumerThreads);
        workers.forEach(Thread::start);
        Thread interrupter = new Thread(() -> {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            while (workers.stream().anyMatch(Thread::isAlive)) {
                workers.get(random.nextInt(workers.size())).interrupt();
                if (random.nextInt(20) == 0) {
                    try {
                        Thread.sleep(1);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            }
        }, "interrupter");
        interrupter.setDaemon(true);
        interrupter.start();

        for (Thread t : producers) {
            t.join();
        }
        producing.set(false);
        for (Thread t : consumerThreads) {
            t.join();
        }
        List<String> tail = new ArrayList<>();
        Optional<String> next = queue.poll(200, TimeUnit.MILLISECONDS);
        while (next.isPresent()) {
            tail.add(next.get());
            next = queue.poll(200, TimeUnit.MILLISECONDS);
        }
        received.add(tail);
        queue.close();

        assertEquals(List.of(), failures);
        assertTrue(buffer || refused.isEmpty(), "sem buffer, offer interrompido precisa concluir: " + refused);
        List<String> all = new ArrayList<>();
        received.forEach(all::addAll);
        Set<String> unique = new HashSet<>(all);
        assertEquals(all.size(), unique.size(), "item entregue mais de uma vez");
        Set<String> lost = new HashSet<>(confirmed);
        lost.removeAll(unique);
        assertEquals(Set.of(), lost, "item confirmado e nunca entregue");
        Set<String> ghosts = new HashSet<>(unique);
        ghosts.retainAll(refused);
        assertEquals(Set.of(), ghosts, "item recusado e entregue");
        received.forEach(NQueueInterruptStressTest::assertPerProducerOrder);
        assertEquals(List.of(), NQueueFaults.reopenAndDrain(tempDir, "stress"));
    }

    private static void assertPerProducerOrder(List<String> items) {
        int[] last = new int[PRODUCERS];
        Arrays.fill(last, -1);
        for (String item : items) {
            String[] parts = item.split(":");
            int producer = Integer.parseInt(parts[0]);
            int sequence = Integer.parseInt(parts[1]);
            assertTrue(sequence > last[producer], "fora de ordem: " + item + " depois de " + last[producer]);
            last[producer] = sequence;
        }
    }
}
