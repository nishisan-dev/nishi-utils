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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.ONLY_ON_FLUSH;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Contador das rotas sem cerca confirmada, mantido nas transições, contra a contagem rota a rota (spec 8.17.0, §4.1). */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class UnfencedCounterTest {

    private static final int SERIES = 30;

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();
    private final FakeWriterContext context = new FakeWriterContext().epoch(5L);

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    private void writeAll(int series, long ts) {
        for (int i = 0; i < series; i++) {
            fixture.write(context, "k" + i, ts);
        }
        fixture.dispatcher.flushAllSync();
    }

    private void assertUnfenced(int expected) {
        assertEquals(expected, fixture.dispatcher.unfencedSeries());
        assertEquals(expected, fixture.dispatcher.liveUnfencedRoutes());
    }

    @Test
    void contadorSegueConfirmacaoDespejoETrocaDeGeracao() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 100, ONLY_ON_FLUSH);
        fixture.nodes.legacy.add(A);
        writeAll(SERIES, 1L);
        assertUnfenced(SERIES);
        writeAll(SERIES, 2L);
        assertUnfenced(SERIES);

        assertEquals(SERIES, fixture.evict());
        assertUnfenced(0);

        writeAll(10, 3L);
        assertUnfenced(10);
        dispatcher.beginGeneration("k0", "g2", A, null);
        assertUnfenced(9);

        fixture.nodes.legacy.clear();
        fixture.write(context, "k1", 4L);
        dispatcher.flushAllSync();
        assertUnfenced(8);
    }

    @Test
    void contadorBateDepoisDeEscritaEDespejoConcorrentes() throws Exception {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 10, Duration.ofMillis(1));
        AtomicBoolean running = new AtomicBoolean(true);
        CompletableFuture<Void> sweeper = CompletableFuture.runAsync(() -> {
            while (running.get()) {
                fixture.evict();
                Thread.onSpinWait();
            }
        });
        for (long ts = 1; ts <= 100; ts++) {
            if (ts % 2 == 0) {
                fixture.nodes.legacy.add(A);
            } else {
                fixture.nodes.legacy.remove(A);
            }
            writeAll(SERIES, ts);
        }
        running.set(false);
        sweeper.get(10, TimeUnit.SECONDS);

        assertTrue(dispatcher.routesEvicted() > 0);
        assertEquals(dispatcher.liveUnfencedRoutes(), dispatcher.unfencedSeries());
        fixture.nodes.legacy.add(A);
        fixture.write(context, K, 1L);
        dispatcher.flushAllSync();
        fixture.evict();
        assertUnfenced(0);
    }
}
