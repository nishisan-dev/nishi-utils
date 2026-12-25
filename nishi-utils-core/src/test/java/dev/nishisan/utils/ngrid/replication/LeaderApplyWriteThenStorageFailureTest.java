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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — {@code apply} que escreve em outro tópico e depois falha por disco.
 *
 * <p>A escrita já está no op-log do outro tópico. Repetir o {@code apply} a faria de novo a cada tentativa, então a
 * operação falha, só no líder, em vez de ser repetida. A tentativa que não escreveu continua sendo repetida.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LeaderApplyWriteThenStorageFailureTest {

    private static final String TOPIC = "map:catalog";
    private static final String OTHER = "map:other";
    private static final String THIRD = "map:third";
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final int DEFAULT_MAX_QUEUED = TopicApplyLane.maxQueued;

    @TempDir
    Path data;

    @AfterEach
    void restoreQueueLimit() {
        TopicApplyLane.maxQueued = DEFAULT_MAX_QUEUED;
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "get", "join"})
    void escreveEDepoisFalhaPorDiscoSemRepetir(String wait) throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            IOException disk = new IOException("disco fora");
            node.write(OTHER, "before").get(5, TimeUnit.SECONDS);
            handler.during("outer", () -> {
                CompletableFuture<ReplicationResult> inner = node.write(OTHER, "copy");
                switch (wait) {
                    case "get" -> inner.get();
                    case "join" -> inner.join();
                    default -> {
                    }
                }
                throw disk;
            });

            Throwable failure = failureOf(node.write(TOPIC, "outer"));

            assertEquals(notRepeated(1, 2, OTHER), failure.getMessage());
            assertInstanceOf(IllegalStateException.class, failure);
            assertSame(disk, failure.getCause());
            assertTrue(log.contains(Level.SEVERE, "NGRID_LEADER_APPLY_FAILED topic=" + TOPIC + " seq=1"));
            assertTrue(log.contains(Level.SEVERE, notRepeated(1, 2, OTHER)), "o log diz por que não repetiu");
            assertRunsAgain(node, TOPIC, OTHER);
            assertEquals(1, handler.attempts("outer"));
            assertEquals(List.of("after"), handler.applied);
            assertEquals(List.of("before", "copy", "after"), node.handler(OTHER).applied);
            assertEquals(3, node.streamFrames(OTHER).size(), "uma cópia só no op-log");
            assertEquals(2, node.streamFrames(TOPIC).size(), "os seguidores recebem a que falhou no líder");
        }
    }

    /** A tentativa que não escreveu é repetida, e a que escreve e dá certo aplica a operação. */
    @Test
    void falhaSemEscreverEEscreveNaTentativaSeguinte() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.failNext("outer", new IOException("disco fora"), new IOException("disco fora"));
            handler.during("outer", () -> node.write(OTHER, "copy"));

            node.write(TOPIC, "outer").get(10, TimeUnit.SECONDS);

            assertRunsAgain(node, TOPIC, OTHER);
            assertEquals(3, handler.attempts("outer"));
            assertEquals(List.of("outer", "after"), handler.applied);
            assertEquals(List.of("copy", "after"), node.handler(OTHER).applied);
        }
    }

    /** O tópico já estava parado quando a tentativa escreveu e falhou: ela é a última, e o tópico volta a andar. */
    @Test
    void falhaSemEscreverEDepoisEscreveEFalha() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.failNext("outer", new IOException("disco fora"), new IOException("disco fora"));
            handler.during("outer", () -> {
                node.write(OTHER, "copy");
                throw new IOException("disco fora de novo");
            });

            Throwable failure = failureOf(node.write(TOPIC, "outer"));

            assertEquals(notRepeated(1, 1, OTHER), failure.getMessage());
            assertEquals("disco fora de novo", failure.getCause().getMessage());
            assertRunsAgain(node, TOPIC, OTHER);
            assertEquals(3, handler.attempts("outer"));
            assertEquals(List.of("after"), handler.applied);
            assertEquals(List.of("copy", "after"), node.handler(OTHER).applied);
        }
    }

    @Test
    void variosTopicosDeDestinoFicamComUmaCopiaCada() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER, THIRD)) {
            node.handler(TOPIC).during("outer", () -> {
                node.write(OTHER, "copy");
                node.write(THIRD, "copy");
                node.write(OTHER, "second");
                throw new IOException("disco fora");
            });

            Throwable failure = failureOf(node.write(TOPIC, "outer"));

            assertTrue(failure.getMessage().contains("sequence 1 of topic " + OTHER + " and 2 more writes"),
                    failure::getMessage);
            assertRunsAgain(node, TOPIC, OTHER, THIRD);
            assertEquals(List.of("copy", "second", "after"), node.handler(OTHER).applied);
            assertEquals(List.of("copy", "after"), node.handler(THIRD).applied);
        }
    }

    /** A escrita recusada não existe em lugar nenhum: repetir não a duplica, e o tópico espera o disco como sempre. */
    @Test
    void escritaRecusadaNaoImpedeARepeticao() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER)) {
            node.handler(OTHER).breakOn("stuck", new IOException("disco fora"));
            CompletableFuture<ReplicationResult> stuck = node.write(OTHER, "stuck");
            TopicHoldTestSupport.awaitCondition(() -> node.handler(OTHER).attempts("stuck") >= 2, 10_000,
                    "o outro tópico deve parar");
            node.handler(TOPIC).during("fill", () -> node.write(OTHER, "filler"));
            node.write(TOPIC, "fill").get(5, TimeUnit.SECONDS);
            TopicApplyLane.maxQueued = 1;
            AtomicInteger refusals = new AtomicInteger();
            node.handler(TOPIC).during("outer", () -> {
                try {
                    node.write(OTHER, "refused");
                } catch (LeaderSyncingException e) {
                    if (refusals.incrementAndGet() <= 2) {
                        throw new IOException("disco fora");
                    }
                }
                return null;
            });

            node.write(TOPIC, "outer").get(10, TimeUnit.SECONDS);

            assertEquals(3, refusals.get());
            assertEquals(List.of("fill", "outer"), node.handler(TOPIC).applied, "repetida até o disco voltar");
            TopicApplyLane.maxQueued = DEFAULT_MAX_QUEUED;
            node.handler(OTHER).heal("stuck");
            stuck.get(10, TimeUnit.SECONDS);
            assertRunsAgain(node, TOPIC, OTHER);
            assertEquals(List.of("stuck", "filler", "after"), node.handler(OTHER).applied);
        }
    }

    /** O futuro já está pronto, então a continuação roda dentro do {@code apply}, e o que ela escreve conta. */
    @Test
    void escritaNumaContinuacaoDentroDoApplyConta() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER)) {
            CompletableFuture<ReplicationResult> done = node.write(OTHER, "before");
            done.get(5, TimeUnit.SECONDS);
            node.handler(TOPIC).during("outer", () -> {
                done.thenRun(() -> node.write(OTHER, "copy")).join();
                throw new IOException("disco fora");
            });

            Throwable failure = failureOf(node.write(TOPIC, "outer"));

            assertEquals(notRepeated(1, 2, OTHER), failure.getMessage());
            assertRunsAgain(node, TOPIC, OTHER);
            assertEquals(List.of("before", "copy", "after"), node.handler(OTHER).applied);
        }
    }

    /** A marca é da operação: a thread que assume a pista não repete a tentativa que a anterior deixou. */
    @Test
    void threadTrocadaDepoisDaEscritaNaoRepete() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER);
                ApplyLaneThreadKiller killer = ApplyLaneThreadKiller.attach()) {
            IOException disk = ApplyLaneThreadKiller.unclassifiable();
            node.handler(TOPIC).during("outer", () -> {
                node.write(OTHER, "copy");
                throw disk;
            });
            CompletableFuture<ReplicationResult> outer = node.write(TOPIC, "outer");
            killer.awaitThreadDeath(TOPIC);

            Throwable failure = failureOf(outer);

            assertEquals(notRepeated(1, 1, OTHER), failure.getMessage());
            assertSame(disk, failure.getCause());
            assertTrue(killer.logged("NGRID_APPLY_LANE_THREAD_RESTARTED topic=" + TOPIC));
            assertRunsAgain(node, TOPIC, OTHER);
            assertEquals(1, node.handler(TOPIC).attempts("outer"));
            assertEquals(List.of("copy", "after"), node.handler(OTHER).applied);
        }
    }

    /**
     * Quem espera, dentro do {@code apply}, uma escrita que falhou assim recebe o erro para sempre. Ele traz a falha de
     * disco como causa, mas o disco de quem espera está bom: repetir pararia o tópico sem fim.
     */
    @Test
    void quemEsperaAOperacaoQueFalhouNaoFicaParado() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, LONG, TOPIC, OTHER, THIRD)) {
            node.handler(OTHER).during("chained", () -> {
                node.write(THIRD, "copy");
                throw new IOException("disco fora");
            });
            CompletableFuture<ReplicationResult> chained = node.write(OTHER, "chained");
            node.handler(TOPIC).during("outer", chained::get);

            Throwable failure = failureOf(node.write(TOPIC, "outer"));

            assertEquals(notRepeated(1, 1, OTHER, THIRD), failure.getCause().getMessage());
            assertRunsAgain(node, TOPIC, OTHER, THIRD);
            assertEquals(1, node.handler(TOPIC).attempts("outer"));
        }
    }

    private static String notRepeated(long sequence, long written, String destination) {
        return notRepeated(sequence, written, TOPIC, destination);
    }

    private static String notRepeated(long sequence, long written, String topic, String destination) {
        return "Sequence " + sequence + " of topic " + topic + " failed on the leader only: its apply had already"
                + " written sequence " + written + " of topic " + destination + " when the storage failed, so it is not"
                + " repeated. The op-log and the followers have it";
    }

    private static Throwable failureOf(CompletableFuture<ReplicationResult> write) {
        return assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS)).getCause();
    }

    /** Cada tópico aceita e aplica mais uma escrita. */
    private static void assertRunsAgain(LeaderApplyTestNode node, String... topics) throws Exception {
        for (String topic : topics) {
            node.write(topic, "after").get(10, TimeUnit.SECONDS);
        }
    }
}
