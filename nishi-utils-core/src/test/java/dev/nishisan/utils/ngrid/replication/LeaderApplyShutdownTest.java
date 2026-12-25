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
package dev.nishisan.utils.ngrid.replication;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — a parada do nó aplica o que já está no op-log e só declara a parada limpa se tudo foi aplicado.
 *
 * <p>O que a pista descarta está no op-log e fora do estado local. Com o marcador limpo, o próximo start confiaria
 * nesse estado; sem ele, o nó refaz o tópico pelo líder.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class LeaderApplyShutdownTest {

    private static final String TOPIC = "map:catalog";

    @TempDir
    Path data;

    @Test
    void paradaAplicaOQueJaEstaNoOpLogEFicaLimpa() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate gate = handler.gate("n");
            CompletableFuture<ReplicationResult> first = node.write(TOPIC, "n");
            gate.awaitEntered();
            CompletableFuture<ReplicationResult> second = node.write(TOPIC, "n+1");

            CompletableFuture<Throwable> closing = closeAsync(node);
            awaitStopping(node);
            gate.release();

            assertNull(closing.get(30, TimeUnit.SECONDS));
            assertEquals(List.of("n", "n+1"), handler.applied);
            first.get(1, TimeUnit.SECONDS);
            second.get(1, TimeUnit.SECONDS);
            assertFalse(RelayStore.isUncleanRestart(data.resolve("relay")), "tudo aplicado: parada limpa");
        }
    }

    @Test
    void paradaComDiscoFalhandoDesisteENaoFicaLimpa() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate gate = handler.gate("n");
            handler.breakOn("n", new IOException("disco fora"));
            CompletableFuture<ReplicationResult> first = node.write(TOPIC, "n");
            gate.awaitEntered();
            CompletableFuture<ReplicationResult> second = node.write(TOPIC, "n+1");
            gate.release();
            TopicHoldTestSupport.awaitCondition(() -> handler.attempts("n") >= 2, 10_000, "a operação é repetida");

            node.manager.close();

            assertTrue(first.isCompletedExceptionally());
            assertTrue(second.isCompletedExceptionally());
            assertEquals(List.of(), handler.applied, "a seguinte não pode ser aplicada sem a anterior");
            assertTrue(RelayStore.isUncleanRestart(data.resolve("relay")),
                    "operação no op-log e fora do estado: a parada não é limpa");
        }
    }

    @Test
    void paradaComAplicacaoPresaVoltaNoPrazoENaoFicaLimpa() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate gate = handler.gate("stuck");
            CompletableFuture<ReplicationResult> write = node.write(TOPIC, "stuck");
            gate.awaitEntered();

            assertNull(closeAsync(node).get(30, TimeUnit.SECONDS));

            assertTrue(write.isCompletedExceptionally());
            assertEquals(List.of(), handler.applied);
            assertTrue(RelayStore.isUncleanRestart(data.resolve("relay")));
        }
    }

    /**
     * O {@code apply} nunca volta e ignora a interrupção: 5 s para esvaziar a fila e mais 3 s para a thread terminar. O
     * fechamento volta mesmo assim, a thread fica viva e a parada não é limpa.
     */
    @Test
    void aplicacaoQueNuncaVoltaNemComInterrupcaoNaoSeguraOFechamento() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        AtomicReference<Thread> stuckThread = new AtomicReference<>();
        AtomicInteger interruptions = new AtomicInteger();
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30), TOPIC)) {
            node.handler(TOPIC).during("stuck", () -> {
                stuckThread.set(Thread.currentThread());
                while (true) {
                    try {
                        never.await();
                        return null;
                    } catch (InterruptedException e) {
                        interruptions.incrementAndGet();
                    }
                }
            });
            CompletableFuture<ReplicationResult> write = node.write(TOPIC, "stuck");
            CompletableFuture<ReplicationResult> queued = node.write(TOPIC, "queued");
            TopicHoldTestSupport.awaitCondition(() -> stuckThread.get() != null, 5_000, "o apply deve começar");

            long start = System.nanoTime();
            assertNull(closeAsync(node).get(30, TimeUnit.SECONDS));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertTrue(elapsedMs >= 7_500 && elapsedMs < 12_000, () -> "fechou em " + elapsedMs + " ms");
            assertEquals(1, interruptions.get());
            assertTrue(stuckThread.get().isAlive(), "ninguém consegue terminar a thread presa");
            assertTrue(stuckThread.get().isDaemon(), "ela não impede a JVM de sair");
            assertTrue(write.isCompletedExceptionally());
            assertTrue(queued.isCompletedExceptionally());
            assertEquals(List.of(), node.handler(TOPIC).applied);
            assertTrue(RelayStore.isUncleanRestart(data.resolve("relay")));
        } finally {
            never.countDown();
        }
    }

    /** Fecha o gerenciador em outra thread; o futuro traz o erro do fechamento, ou {@code null}. */
    private static CompletableFuture<Throwable> closeAsync(LeaderApplyTestNode node) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                node.manager.close();
                return null;
            } catch (IOException e) {
                return e;
            }
        }, task -> Thread.ofPlatform().start(task));
    }

    private static void awaitStopping(LeaderApplyTestNode node) throws Exception {
        Field field = ReplicationManager.class.getDeclaredField("stopped");
        field.setAccessible(true);
        TopicHoldTestSupport.awaitCondition(() -> {
            try {
                return field.getBoolean(node.manager);
            } catch (IllegalAccessException e) {
                throw new IllegalStateException(e);
            }
        }, 10_000, "a parada deve começar");
    }
}
