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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.Window;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.ONLY_ON_FLUSH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Ordem por série com a rota despejada e recriada entre os lotes (spec 8.17.0, §4.1, I2). */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class EphemeralRouteOrderTest {

    private static final int THREADS = 4;
    private static final int PER_THREAD = 600;
    private static final long THREAD_SPAN = 1_000_000L;

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    private List<Long> delivered() {
        return fixture.nodes.accepted.stream().map(FencingNodes.Accepted::ts).toList();
    }

    @Test
    void admissaoConcorrenteComDespejoForcadoPreservaAOrdemPorThread() throws Exception {
        fixture.start(WriteFailureReporting.MARKS, 20, Duration.ofMillis(2));
        AtomicBoolean writing = new AtomicBoolean(true);
        CompletableFuture<Void> sweeper = CompletableFuture.runAsync(() -> {
            while (writing.get()) {
                fixture.evict();
                Thread.onSpinWait();
            }
        });
        List<CompletableFuture<Void>> writers = new ArrayList<>();
        for (int thread = 0; thread < THREADS; thread++) {
            long base = thread * THREAD_SPAN;
            FakeWriterContext context = new FakeWriterContext();
            writers.add(CompletableFuture.runAsync(() -> {
                for (int i = 0; i < PER_THREAD; i++) {
                    fixture.write(context, K, base + i);
                    if (i % 25 == 24) {
                        fixture.flush(K);
                    }
                }
            }, task -> Thread.ofPlatform().daemon(true).start(task)));
        }
        for (CompletableFuture<Void> writer : writers) {
            writer.get(50, TimeUnit.SECONDS);
        }
        fixture.flush(K);
        writing.set(false);
        sweeper.get(10, TimeUnit.SECONDS);

        assertTrue(fixture.dispatcher.routesEvicted() > 0, "o teste precisa de despejos entre os lotes");
        List<Long> delivered = delivered();
        assertEquals(THREADS * PER_THREAD, delivered.size());
        for (int thread = 0; thread < THREADS; thread++) {
            long base = thread * THREAD_SPAN;
            List<Long> own = delivered.stream().filter(ts -> ts / THREAD_SPAN == base / THREAD_SPAN).toList();
            List<Long> expected = new ArrayList<>();
            for (int i = 0; i < PER_THREAD; i++) {
                expected.add(base + i);
            }
            assertEquals(expected, own, "ordem da thread " + thread);
        }
    }

    @Test
    void despejoEntreALeituraDaRotaEOLockDaAdmissaoRecomecaNaRotaNova() {
        fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        FakeWriterContext context = new FakeWriterContext();
        fixture.write(context, K, 1L);
        fixture.flush(K);
        List<Integer> evicted = new ArrayList<>();
        fixture.once(Window.ADMISSION, () -> evicted.add(fixture.evict()));

        fixture.write(context, K, 2L);

        assertEquals(List.of(1), evicted, "a rota saiu do mapa com a admissão já de posse dela");
        assertTrue(fixture.dispatcher.hasRoute(K), "a admissão recriou a rota");
        fixture.flush(K);
        assertEquals(List.of(1L, 2L), delivered(), "a amostra não ficou na rota destacada");
    }

    @Test
    void admissaoEntreAEscolhaDaVarreduraEARemocaoSeguraARota() {
        fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        FakeWriterContext context = new FakeWriterContext();
        fixture.write(context, K, 1L);
        fixture.flush(K);
        fixture.once(Window.REMOVAL, () -> fixture.write(context, K, 2L));

        assertEquals(0, fixture.evict(), "a remoção reconfere a rota sob o lock");

        assertTrue(fixture.dispatcher.hasRoute(K));
        fixture.write(context, K, 3L);
        fixture.flush(K);
        assertEquals(List.of(1L, 2L, 3L), delivered());
    }
}
