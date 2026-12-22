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

import com.fasterxml.jackson.core.JsonParseException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — erro de disco ao aplicar no líder para o tópico em vez de pular a operação.
 *
 * <p>O op-log já tem a operação e os seguidores a aplicam. Até a 8.15.0 o líder a pulava e seguia, e ficava sem um dado
 * que os outros nós têm. Agora repete a mesma operação e recusa escritas do tópico, antes do op-log, até o disco voltar.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LeaderApplyStorageFailureTest {

    private static final String TOPIC = "map:catalog";
    private static final String OTHER = "map:other";
    private static final int DEFAULT_MAX_QUEUED = TopicApplyLane.maxQueued;

    @TempDir
    Path data;

    @AfterEach
    void restoreQueueLimit() {
        TopicApplyLane.maxQueued = DEFAULT_MAX_QUEUED;
    }

    @Test
    void erroDeDiscoRepeteAMesmaOperacaoERecusaEscritasDoTopico() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC, OTHER)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            IOException diskFull = new IOException("No space left on device");
            LeaderApplyTestNode.Gate gate = handler.gate("n");
            handler.breakOn("n", new UncheckedIOException(diskFull));
            CompletableFuture<ReplicationResult> first = node.write(TOPIC, "n");
            gate.awaitEntered();
            CompletableFuture<ReplicationResult> second = node.write(TOPIC, "n+1");

            gate.release();
            TopicHoldTestSupport.awaitCondition(() -> handler.attempts("n") >= 3, 10_000,
                    "a mesma operação deve ser repetida");

            assertFalse(first.isDone(), "a operação não falha nem conclui enquanto é repetida");
            assertFalse(second.isDone());
            assertEquals(List.of(), handler.applied, "nada passa na frente da operação que falha");
            LeaderSyncingException refused = assertThrows(LeaderSyncingException.class,
                    () -> node.write(TOPIC, "refused"));
            assertSame(diskFull, refused.getCause().getCause());
            assertEquals(2, node.manager.getPendingOperationsCount(), "a escrita recusada não deixa rastro");
            assertFalse(node.manager.isLeaderSyncing(), "a recusa é só do tópico");
            node.write(OTHER, "free").get(10, TimeUnit.SECONDS);

            handler.heal("n");
            first.get(10, TimeUnit.SECONDS);
            second.get(10, TimeUnit.SECONDS);
            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("n", "n+1", "after"), handler.applied);
            assertEquals(3L, node.frontier(TOPIC), "a escrita recusada não gasta sequência");
        }
    }

    @Test
    void pistaParadaApareceNoLogUmaVezEAvisaNaVolta() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            node.write(TOPIC, "before").get(10, TimeUnit.SECONDS);
            handler.breakOn("n", new IOException("disco fora"));
            CompletableFuture<ReplicationResult> write = node.write(TOPIC, "n");

            // As esperas somam mais de 3 s até a décima tentativa: a inspeção, de 1 em 1 s, passa mais de uma vez.
            TopicHoldTestSupport.awaitCondition(() -> handler.attempts("n") >= 10, 30_000, "a operação é repetida");

            String stalled = "NGRID_APPLY_LANE_STALLED topic=" + TOPIC + " seq=2 role=leader reason=io-error";
            assertEquals(1, log.count(Level.SEVERE, stalled), "o aviso tem limite de frequência");
            assertTrue(log.contains(Level.SEVERE, "cause=java.io.IOException: disco fora"));
            assertEquals(0, log.countAny("NGRID_APPLY_LANE_RESUMED"));

            handler.heal("n");
            write.get(10, TimeUnit.SECONDS);
            TopicHoldTestSupport.awaitCondition(
                    () -> log.contains(Level.INFO, "NGRID_APPLY_LANE_RESUMED topic=" + TOPIC), 10_000,
                    "a volta também deve aparecer");
        }
    }

    @Test
    void payloadIlegivelNaoERepetido() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            IllegalStateException unreadable =
                    new IllegalStateException("codec", new JsonParseException(null, "injetado"));
            handler.breakOn("unreadable", unreadable);

            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> node.write(TOPIC, "unreadable").get(10, TimeUnit.SECONDS));

            assertSame(unreadable, failure.getCause());
            assertEquals(1, handler.attempts("unreadable"));
            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("after"), handler.applied);
        }
    }

    @Test
    void threadMortaVoltaSemEsperarOutraEscrita() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
                ApplyLaneThreadKiller killer = ApplyLaneThreadKiller.attach()) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            handler.failNext("n", ApplyLaneThreadKiller.unclassifiable());

            CompletableFuture<ReplicationResult> write = node.write(TOPIC, "n");

            killer.awaitThreadDeath(TOPIC);
            write.get(10, TimeUnit.SECONDS); // a inspeção periódica refaz a thread
            assertEquals(List.of("n"), handler.applied);
            assertEquals(2, handler.attempts("n"));
            assertEquals(1L, node.frontier(TOPIC));
        }
    }

    @Test
    void fecharONoCancelaARepeticao() throws Exception {
        LeaderApplyTestNode.GatedHandler handler;
        CompletableFuture<ReplicationResult> first;
        CompletableFuture<ReplicationResult> second;
        LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
        try {
            handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate gate = handler.gate("n");
            handler.breakOn("n", new IOException("disco fora"));
            first = node.write(TOPIC, "n");
            gate.awaitEntered();
            second = node.write(TOPIC, "n+1");
            gate.release();
            TopicHoldTestSupport.awaitCondition(() -> handler.attempts("n") >= 2, 10_000, "a operação é repetida");
        } finally {
            node.close();
        }
        assertTrue(first.isCompletedExceptionally());
        assertTrue(second.isCompletedExceptionally());
        assertEquals(List.of(), handler.applied, "a operação seguinte não pode ser aplicada sem a anterior");
        assertTrue(Thread.getAllStackTraces().keySet().stream()
                .noneMatch(thread -> thread.getName().equals("ngrid-apply-" + TOPIC)), "a thread da pista termina");
    }

    @Test
    void filaCheiaRecusaAntesDoOpLog() throws Exception {
        TopicApplyLane.maxQueued = 2;
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate gate = handler.gate("running");
            node.write(TOPIC, "running");
            gate.awaitEntered();
            node.write(TOPIC, "waiting-1");
            CompletableFuture<ReplicationResult> last = node.write(TOPIC, "waiting-2");

            assertThrows(LeaderSyncingException.class, () -> node.write(TOPIC, "refused"));
            assertEquals(3, node.manager.getPendingOperationsCount());

            gate.release();
            last.get(10, TimeUnit.SECONDS);
            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("running", "waiting-1", "waiting-2", "after"), handler.applied);
            assertEquals(4L, node.frontier(TOPIC));
        }
    }
}
