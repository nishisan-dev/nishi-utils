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

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — o líder aplica as operações de um tópico uma por vez e na ordem da sequência, e um tópico lento não atrasa
 * os outros.
 *
 * <p>Até a 8.15.0 a aplicação do líder ia para um pool de quatro threads. A operação seguinte passava na frente de uma
 * lenta, e o líder divergia dos seguidores, que aplicam na ordem do op-log.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LeaderApplyOrderTest {

    private static final String TOPIC = "map:catalog";

    @TempDir
    Path data;

    @Test
    void operacaoSeguinteEsperaAAnteriorTerminar() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate slow = handler.gate("n");

            CompletableFuture<ReplicationResult> first = node.write(TOPIC, "n");
            slow.awaitEntered();
            CompletableFuture<ReplicationResult> second = node.write(TOPIC, "n+1");

            assertThrows(TimeoutException.class, () -> second.get(1, TimeUnit.SECONDS),
                    "a operação seguinte não pode ser aplicada antes da anterior");
            assertEquals(List.of(), handler.applied);

            slow.release();
            first.get(10, TimeUnit.SECONDS);
            second.get(10, TimeUnit.SECONDS);
            assertEquals(List.of("n", "n+1"), handler.applied);
        }
    }

    @Test
    void escritasDeVariasThreadsSaoAplicadasNaOrdemDoOpLog() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            // encodePayload roda sob o lock de emissão, na ordem em que o op-log recebe as operações.
            List<String> emitted = new ArrayList<>();
            handler.onEncodedValue = emitted::add;
            List<Thread> writers = new ArrayList<>();
            for (int w = 0; w < 4; w++) {
                String prefix = "w" + w + "-";
                writers.add(Thread.ofPlatform().start(() -> {
                    for (int i = 0; i < 500; i++) {
                        node.write(TOPIC, prefix + i);
                    }
                }));
            }
            for (Thread writer : writers) {
                writer.join();
            }
            node.write(TOPIC, "last").get(30, TimeUnit.SECONDS);
            TopicHoldTestSupport.awaitCondition(() -> handler.applied.size() == 2001, 30_000,
                    "todas as escritas devem ser aplicadas");

            assertEquals(emitted, handler.applied, "a ordem aplicada no líder é a do op-log");
            assertEquals(Set.of("ngrid-apply-" + TOPIC), handler.applyThreads, "uma única thread aplica o tópico");
        }
    }

    @Test
    void repeticaoDePendentesNaoFuraAOrdemDoOpLog() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            List<String> emitted = new ArrayList<>();
            handler.onEncodedValue = emitted::add;
            // retryPending não pega o lock de emissão: se enfileirasse, uma operação poderia entrar depois da seguinte.
            AtomicBoolean writing = new AtomicBoolean(true);
            CompletableFuture<Void> retries = CompletableFuture.runAsync(() -> {
                while (writing.get()) {
                    LeaderApplyEmissionGuardTest.retryPending(node.manager);
                }
            }, task -> Thread.ofPlatform().start(task));
            try {
                for (int i = 0; i < 5_000; i++) {
                    node.write(TOPIC, "v" + i);
                }
            } finally {
                writing.set(false);
            }
            retries.get(10, TimeUnit.SECONDS);
            TopicHoldTestSupport.awaitCondition(() -> handler.applied.size() == 5_000, 30_000,
                    "todas as escritas devem ser aplicadas");

            assertEquals(emitted, handler.applied);
        }
    }

    @Test
    void topicosComAplicacaoPresaNaoAtrasamOutroTopico() throws Exception {
        List<String> stuck = List.of("map:a", "map:b", "map:c", "map:d");
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30),
                "map:a", "map:b", "map:c", "map:d", TOPIC)) {
            for (String topic : stuck) {
                LeaderApplyTestNode.Gate gate = node.handler(topic).gate("stuck");
                node.write(topic, "stuck");
                gate.awaitEntered();
            }

            node.write(TOPIC, "free").get(10, TimeUnit.SECONDS);

            assertEquals(List.of("free"), node.handler(TOPIC).applied);
            for (String topic : stuck) {
                assertEquals(List.of(), node.handler(topic).applied);
            }
        }
    }

    @Test
    void timeoutNaoCancelaNemReordenaAAplicacao() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(1), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            node.write(TOPIC, "before").get(5, TimeUnit.SECONDS);
            LeaderApplyTestNode.Gate slow = handler.gate("slow");
            CompletableFuture<ReplicationResult> first = node.write(TOPIC, "slow");
            slow.awaitEntered();
            CompletableFuture<ReplicationResult> second = node.write(TOPIC, "behind");

            for (CompletableFuture<ReplicationResult> write : List.of(first, second)) {
                ExecutionException failure = assertThrows(ExecutionException.class,
                        () -> write.get(10, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class, failure.getCause());
            }
            assertEquals(0, node.manager.getPendingOperationsCount());
            assertEquals(List.of("before"), handler.applied, "nada passa na frente da aplicação presa");
            assertTrue(node.hasTrackedApplies(), "as duas aplicações continuam por fazer");
            assertEquals(1L, node.frontier(TOPIC), "a fronteira não passa da operação presa");
            assertEquals(1L, node.snapshotLabel(TOPIC), "o rótulo do snapshot fica abaixo da mais antiga por aplicar");

            slow.release();
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 3L, 10_000,
                    "as operações expiradas ainda são aplicadas, na vez delas");
            assertEquals(List.of("before", "slow", "behind"), handler.applied);
            assertFalse(node.hasTrackedApplies());
            assertEquals(3L, node.snapshotLabel(TOPIC));
        }
    }

    @Test
    void erroQueNaoEDeDiscoFalhaAOperacaoESegue() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30), TOPIC);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            IllegalStateException broken = new IllegalStateException("payload ilegível");
            handler.failNext("exception", broken);
            StackOverflowError fatal = new StackOverflowError("injetado");
            handler.failNext("error", fatal);

            ExecutionException first = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "exception").get(10, TimeUnit.SECONDS));
            assertSame(broken, first.getCause());
            ExecutionException second = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "error").get(10, TimeUnit.SECONDS));
            assertSame(fatal, second.getCause(), "um Error também chega a quem chamou");

            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("after"), handler.applied, "a thread da pista sobrevive aos dois erros");
            assertEquals(3L, node.frontier(TOPIC));
            assertTrue(log.contains(Level.SEVERE, "NGRID_LEADER_APPLY_FAILED topic=" + TOPIC + " seq=1"));
            assertTrue(log.contains(Level.SEVERE, "NGRID_LEADER_APPLY_FAILED topic=" + TOPIC + " seq=2"));
        }
    }
}
