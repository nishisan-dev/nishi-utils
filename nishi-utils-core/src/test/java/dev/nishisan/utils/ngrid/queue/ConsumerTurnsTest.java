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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 60, unit = TimeUnit.SECONDS)
class ConsumerTurnsTest {

    private static final long LONG = TimeUnit.SECONDS.toNanos(30);

    private final ConsumerTurns turns = new ConsumerTurns();

    @Test
    void umaChaveNaoEsperaAOutra() {
        turns.acquire("a", LONG);
        CompletableFuture.runAsync(() -> {
            turns.acquire("b", 0);
            turns.release("b");
        }).join();
        assertEquals(1, turns.size());
        turns.release("a");
        assertEquals(0, turns.size());
    }

    @Test
    void quemDesistePorPrazoNaoDeixaNadaNemTiraAVezDeQuemATem() {
        turns.acquire("a", LONG);
        CompletableFuture.runAsync(() -> {
            assertThrows(IllegalStateException.class, () -> turns.acquire("a", TimeUnit.MILLISECONDS.toNanos(50)));
            assertEquals(1, turns.size());
            assertThrows(IllegalStateException.class, () -> turns.acquire("a", 0), "a vez continua com a outra thread");
        }).join();
        turns.release("a");
        assertEquals(0, turns.size());
    }

    /** Se a chave sumisse com alguém à espera, o próximo criaria outra vez para ela, e dois entrariam juntos. */
    @Test
    void chavesQueVaoEVoltamNuncaDeixamDoisEntraremNemSobram() throws Exception {
        int keys = 3;
        AtomicInteger[] inside = new AtomicInteger[keys];
        for (int i = 0; i < keys; i++) {
            inside[i] = new AtomicInteger();
        }
        AtomicInteger overlaps = new AtomicInteger();
        AtomicInteger timeouts = new AtomicInteger();
        ExecutorService workers = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> running = new ArrayList<>();
            for (int w = 0; w < 8; w++) {
                int worker = w;
                running.add(workers.submit(() -> {
                    for (int i = 0; i < 20_000; i++) {
                        int key = (i + worker) % keys;
                        try {
                            turns.acquire("k" + key, i % 5 == 0 ? 0 : LONG);
                        } catch (IllegalStateException e) {
                            timeouts.incrementAndGet();
                            continue;
                        }
                        if (inside[key].incrementAndGet() != 1) {
                            overlaps.incrementAndGet();
                        }
                        inside[key].decrementAndGet();
                        turns.release("k" + key);
                    }
                }));
            }
            for (Future<?> worker : running) {
                worker.get(50, TimeUnit.SECONDS);
            }
        } finally {
            workers.shutdownNow();
        }
        assertEquals(0, overlaps.get());
        assertTrue(timeouts.get() > 0, "alguma desistência precisa cruzar com as outras");
        assertEquals(0, turns.size());
    }
}
