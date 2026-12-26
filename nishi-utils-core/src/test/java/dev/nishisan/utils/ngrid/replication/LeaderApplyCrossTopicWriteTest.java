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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — {@code apply} de um tópico que escreve em outro tópico parado por erro de disco.
 *
 * <p>Recusar essa escrita faria falhar uma operação cujo próprio disco está bom, e o líder ficaria sem algo que os
 * seguidores aplicam. Ela é aceita e espera na fila do outro tópico, na ordem. A escrita de fora continua recusada.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LeaderApplyCrossTopicWriteTest {

    private static final String TOPIC = "map:catalog";
    /** Tópico parado por disco. */
    private static final String STALLED = "map:stalled";
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final Duration SHORT = Duration.ofSeconds(3);
    private static final int DEFAULT_MAX_QUEUED = TopicApplyLane.maxQueued;

    @TempDir
    Path data;

    @AfterEach
    void restoreQueueLimit() {
        TopicApplyLane.maxQueued = DEFAULT_MAX_QUEUED;
    }

    @Test
    void escritaEmTopicoParadoEsperaNaFilaDeleEQuemEscreveuSegue() throws Exception {
        List<byte[]> topicFrames;
        List<byte[]> stalledFrames;
        List<String> topicContent;
        List<String> stalledContent;
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data.resolve("leader"), LONG, TOPIC, STALLED)) {
            CompletableFuture<ReplicationResult> stuck = stall(node);
            node.handler(TOPIC).during("t1", () -> node.write(STALLED, "from-t1"));
            node.handler(TOPIC).during("t2", () -> node.write(STALLED, "from-t2"));

            node.write(TOPIC, "t1").get(5, TimeUnit.SECONDS);
            node.write(TOPIC, "t2").get(5, TimeUnit.SECONDS);
            assertFalse(stuck.isDone(), "o outro tópico continua parado");
            assertEquals(List.of(), node.handler(STALLED).applied);

            node.handler(STALLED).heal("stuck");
            stuck.get(10, TimeUnit.SECONDS);
            node.write(STALLED, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("t1", "t2"), node.handler(TOPIC).applied);
            assertEquals(List.of("stuck", "from-t1", "from-t2", "after"), node.handler(STALLED).applied);
            assertEquals(1, node.handler(TOPIC).attempts("t1"), "quem escreveu não é repetido");

            topicFrames = node.streamFrames(TOPIC);
            stalledFrames = node.streamFrames(STALLED);
            topicContent = List.copyOf(node.handler(TOPIC).applied);
            stalledContent = List.copyOf(node.handler(STALLED).applied);
        }

        try (LeaderApplyTestNode follower = LeaderApplyTestNode.start(data.resolve("follower"), LONG, TOPIC,
                STALLED)) {
            follower.demote();
            TopicHoldTestSupport.awaitCondition(() -> {
                follower.deliverRivalStream(TOPIC, topicFrames);
                follower.deliverRivalStream(STALLED, stalledFrames);
                return follower.frontier(TOPIC) == 2L && follower.frontier(STALLED) == 4L;
            }, 10_000, "o seguidor deve aplicar os dois tópicos");
            assertEquals(topicContent, follower.handler(TOPIC).applied);
            assertEquals(stalledContent, follower.handler(STALLED).applied, "líder e seguidor ficam iguais");
        }
    }

    /** O outro tópico pode ficar parado por muito tempo: quem espera por ele falha no prazo da operação. */
    @ParameterizedTest
    @ValueSource(strings = {"get", "join"})
    void esperarEscritaEmTopicoParadoTerminaNoPrazoDaOperacao(String wait) throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, SHORT, TOPIC, STALLED);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            stall(node);
            node.handler(TOPIC).during("t1", () -> {
                CompletableFuture<ReplicationResult> inner = node.write(STALLED, "from-t1");
                return wait.equals("get") ? inner.get() : inner.join();
            });

            long start = System.nanoTime();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "t1").get(20, TimeUnit.SECONDS));
            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertInstanceOf(TimeoutException.class, failure.getCause());
            assertTrue(log.contains(Level.SEVERE, "topic " + STALLED + " is stopped by a storage failure at sequence 1:"
                    + " java.io.IOException: disco fora"), "o log da operação diz por que a espera não terminou");
            // O prazo da operação, mais a varredura que o aplica.
            assertTrue(elapsedMs < SHORT.toMillis() * 3, () -> "o tópico ficou parado " + elapsedMs + " ms");
            assertEquals(List.of("after"), node.handler(TOPIC).applied, "o tópico anda com o outro ainda parado");
            assertEquals(List.of(), node.handler(STALLED).applied);

            node.handler(STALLED).heal("stuck");
            TopicHoldTestSupport.awaitCondition(
                    () -> node.handler(STALLED).applied.equals(List.of("stuck", "from-t1")), 10_000,
                    "a escrita aceita entra quando o disco volta");
        }
    }

    /** Dois tópicos parados por disco cujas operações escrevem um no outro: nenhum pode esperar o outro andar. */
    @Test
    void doisTopicosQueEscrevemUmNoOutroVoltamAAndar() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, STALLED)) {
            AtomicBoolean diskBroken = new AtomicBoolean(true);
            node.handler(TOPIC).during("a", () -> {
                failIf(diskBroken);
                return node.write(STALLED, "from-a");
            });
            node.handler(STALLED).during("b", () -> {
                failIf(diskBroken);
                return node.write(TOPIC, "from-b");
            });
            CompletableFuture<ReplicationResult> a = node.write(TOPIC, "a");
            CompletableFuture<ReplicationResult> b = node.write(STALLED, "b");
            TopicHoldTestSupport.awaitCondition(() -> node.handler(TOPIC).attempts("a") >= 3
                    && node.handler(STALLED).attempts("b") >= 3, 10_000, "os dois tópicos devem parar");

            diskBroken.set(false);

            a.get(10, TimeUnit.SECONDS);
            b.get(10, TimeUnit.SECONDS);
            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            node.write(STALLED, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("a", "from-b", "after"), node.handler(TOPIC).applied);
            assertEquals(List.of("b", "from-a", "after"), node.handler(STALLED).applied);
        }
    }

    /** A fila do tópico parado tem limite também para essas escritas: cheia, a operação falha só no líder. */
    @Test
    void filaCheiaDoTopicoParadoAindaRecusaEAOperacaoFalhaSoNoLider() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, STALLED);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            TopicApplyLane.maxQueued = 2;
            CompletableFuture<ReplicationResult> stuck = stall(node);
            for (int i = 1; i <= 3; i++) {
                String inner = "from-t" + i;
                node.handler(TOPIC).during("t" + i, () -> node.write(STALLED, inner));
            }
            node.write(TOPIC, "t1").get(5, TimeUnit.SECONDS);
            node.write(TOPIC, "t2").get(5, TimeUnit.SECONDS);

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "t3").get(5, TimeUnit.SECONDS));

            LeaderSyncingException refusal = assertInstanceOf(LeaderSyncingException.class, failure.getCause());
            assertEquals("Leader has too many writes of topic " + STALLED + " waiting to be applied, write rejected",
                    refusal.getMessage());
            assertTrue(log.contains(Level.SEVERE, "NGRID_LEADER_APPLY_FAILED topic=" + TOPIC + " seq=3"));
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("t1", "t2", "after"), node.handler(TOPIC).applied, "o tópico anda depois da falha");
            assertEquals(4, node.streamFrames(TOPIC).size(), "os seguidores recebem também a que falhou no líder");

            node.handler(STALLED).heal("stuck");
            stuck.get(10, TimeUnit.SECONDS);
            node.awaitNothingPending(); // até lá a fila de duas posições ainda está cheia
            node.write(STALLED, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("stuck", "from-t1", "from-t2", "after"), node.handler(STALLED).applied);
        }
    }

    @Test
    void escritaDeForaEmTopicoParadoContinuaRecusada() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, STALLED)) {
            stall(node);

            LeaderSyncingException refusal = assertThrows(LeaderSyncingException.class,
                    () -> node.write(STALLED, "outside"));

            assertEquals(LeaderSyncingException.class, refusal.getClass());
            assertEquals("Leader cannot apply sequence 1 of topic " + STALLED
                    + " because of a storage failure and is retrying, write rejected", refusal.getMessage());
            assertInstanceOf(IOException.class, refusal.getCause());
            assertEquals(1, node.streamFrames(STALLED).size(), "a recusada não chega ao op-log");
        }
    }

    /** Uma continuação é código de quem escreveu, não do {@code apply}: conta como escrita de fora. */
    @Test
    void continuacaoQueRodaNaThreadDeOutroTopicoContaComoEscritaDeFora() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, STALLED)) {
            stall(node);
            LeaderApplyTestNode.Gate gate = node.handler(TOPIC).gate("t1");
            CompletableFuture<Object> continuation = node.write(TOPIC, "t1")
                    .thenApply(ignored -> node.write(STALLED, "from-callback"));
            gate.release();

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> continuation.get(5, TimeUnit.SECONDS));

            assertInstanceOf(LeaderSyncingException.class, failure.getCause());
            node.write(TOPIC, "after").get(5, TimeUnit.SECONDS);
            assertEquals(List.of("t1", "after"), node.handler(TOPIC).applied);
        }
    }

    /** Com o futuro já pronto, a continuação roda ali mesmo, dentro do {@code apply}, e conta como parte dele. */
    @Test
    void continuacaoDeFuturoProntoDentroDoApplyContaComoApply() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, STALLED)) {
            CompletableFuture<ReplicationResult> stuck = stall(node);
            CompletableFuture<ReplicationResult> done = node.write(TOPIC, "first");
            done.get(5, TimeUnit.SECONDS);
            node.handler(TOPIC).during("t1", () -> done.thenApply(ignored -> node.write(STALLED, "from-t1")).join());

            node.write(TOPIC, "t1").get(5, TimeUnit.SECONDS);

            node.handler(STALLED).heal("stuck");
            stuck.get(10, TimeUnit.SECONDS);
            node.write(STALLED, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("stuck", "from-t1", "after"), node.handler(STALLED).applied);
        }
    }

    /** Escreve "stuck", que falha por disco, e espera o tópico parar. */
    private static CompletableFuture<ReplicationResult> stall(LeaderApplyTestNode node) throws InterruptedException {
        LeaderApplyTestNode.GatedHandler handler = node.handler(STALLED);
        handler.breakOn("stuck", new IOException("disco fora"));
        CompletableFuture<ReplicationResult> stuck = node.write(STALLED, "stuck");
        TopicHoldTestSupport.awaitCondition(() -> handler.attempts("stuck") >= 2, 10_000, "o tópico deve parar");
        return stuck;
    }

    private static void failIf(AtomicBoolean diskBroken) throws IOException {
        if (diskBroken.get()) {
            throw new IOException("disco fora");
        }
    }
}
