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
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.B;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Toda amostra admitida tem desfecho, com a rota despejada no meio de tudo (spec 8.17.0, §4.1, I3 e I6). */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class EphemeralRouteOutcomeTest {

    private static final int WRITERS = 4;
    private static final int PER_WRITER = 1_500;
    private static final int SERIES_PER_WRITER = 3;

    @TempDir
    Path tempDir;

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    @Test
    void despejoRedirecionamentoSpillEFalhaDeTransporteNaoPerdemAmostra() throws Exception {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 10, Duration.ofMillis(2), 40L,
                tempDir.resolve("spill"));
        AtomicBoolean running = new AtomicBoolean(true);
        CompletableFuture<Void> sweeper = CompletableFuture.runAsync(() -> {
            while (running.get()) {
                fixture.evict();
                Thread.onSpinWait();
            }
        });
        CompletableFuture<Void> faults = CompletableFuture.runAsync(() -> injectFaults(running));
        AtomicLong failedInMarks = new AtomicLong();
        List<CompletableFuture<Void>> writers = new ArrayList<>();
        for (int writer = 0; writer < WRITERS; writer++) {
            int id = writer;
            FakeWriterContext context = new FakeWriterContext();
            writers.add(CompletableFuture.runAsync(() -> {
                for (int i = 0; i < PER_WRITER; i++) {
                    fixture.write(context, "w" + id + "-" + i % SERIES_PER_WRITER, i);
                    if (i % 50 == 49) {
                        // Entre as rajadas, a marca colhe as falhas e espera o que está pendente: sem isso, cada rota
                        // ficaria presa pela primeira falha dela e quase nenhuma sairia.
                        failedInMarks.addAndGet(fixture.markFailures());
                        fixture.evict();
                    }
                }
            }));
        }
        for (CompletableFuture<Void> writer : writers) {
            writer.get(60, TimeUnit.SECONDS);
        }
        running.set(false);
        faults.get(10, TimeUnit.SECONDS);
        sweeper.get(10, TimeUnit.SECONDS);
        failedInMarks.addAndGet(fixture.markFailures());

        assertTrue(dispatcher.routesEvicted() > 0, "o teste precisa de despejos");
        assertEquals((long) WRITERS * PER_WRITER, dispatcher.samplesEnqueued());
        assertEquals(dispatcher.samplesEnqueued(), dispatcher.samplesSent() + dispatcher.samplesFailed(),
                "toda amostra admitida tem exatamente um desfecho");
        assertEquals(dispatcher.samplesFailed(), failedInMarks.get(), "e toda falha é reportada numa marca");
        assertEquals(dispatcher.samplesSent(), fixture.nodes.accepted.size());
        assertEquals(fixture.nodes.accepted.size(), new HashSet<>(fixture.nodes.accepted.stream()
                .map(sample -> sample.key() + "@" + sample.ts()).toList()).size(), "nenhuma foi aceita duas vezes");
        for (int writer = 0; writer < WRITERS; writer++) {
            for (int series = 0; series < SERIES_PER_WRITER; series++) {
                assertInOrder("w" + writer + "-" + series);
            }
        }
        assertEquals(0L, dispatcher.spillOrderViolations());
        // Um aviso de troca de dono ainda em curso segura a rota por um instante depois do último lote.
        Await.untilTrue("sem nada pendente, todas as rotas saem", AWAIT, () -> {
            fixture.evict();
            return dispatcher.routes() == 0;
        });
    }

    private void assertInOrder(String key) {
        List<Long> accepted = fixture.nodes.accepted.stream().filter(sample -> sample.key().equals(key))
                .map(FencingNodes.Accepted::ts).toList();
        assertEquals(accepted.stream().sorted().toList(), accepted, "ordem de " + key);
    }

    /** Alterna queda do nó, redirecionamento para o outro e {@code ERROR}, e deixa os dois nós sãos no fim. */
    private void injectFaults(AtomicBoolean running) {
        Random random = new Random(817L);
        try {
            while (running.get()) {
                switch (random.nextInt(4)) {
                    case 0 -> fixture.nodes.down.add(A);
                    case 1 -> fixture.nodes.wrongOwner.put(A, B);
                    case 2 -> fixture.nodes.errorNext.incrementAndGet();
                    default -> { }
                }
                pause(15L);
                fixture.nodes.down.remove(A);
                fixture.nodes.wrongOwner.remove(A);
                pause(10L);
            }
        } finally {
            fixture.nodes.down.clear();
            fixture.nodes.wrongOwner.clear();
            fixture.nodes.errorNext.set(0);
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Test
    void rotaComAmostrasNoSpillNaoSaiESaiDepoisDoDreno() {
        WriteDispatcher dispatcher = fixture.start(WriteFailureReporting.MARKS, 2, Duration.ofMillis(2), 4L,
                tempDir.resolve("spill"));
        FakeWriterContext context = new FakeWriterContext();
        fixture.nodes.down.add(A);
        for (long ts = 1; ts <= 40; ts++) {
            fixture.write(context, EphemeralRouteFixture.K, ts);
        }
        Await.untilTrue("amostras no spill", AWAIT, () -> dispatcher.nodeSpill(A) != null
                && dispatcher.nodeSpill(A).liveSamples() > 0);
        assertEquals(0, fixture.evict(), "com amostras no spill a rota fica");

        fixture.nodes.down.remove(A);
        fixture.flush(EphemeralRouteFixture.K);
        assertEquals(40L, dispatcher.samplesSent());
        assertEquals(1, fixture.evict());
        assertInOrder(EphemeralRouteFixture.K);
    }
}
