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

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — um lote do stream aceito do líder anterior não entra no relay depois que a liderança mudou.
 *
 * <p>O lote confere o líder na chegada e só depois pega o lock de gravação. Se o nó fosse promovido nesse intervalo, o
 * portão de drenagem podia soltar com o relay vazio, e o lote gravado em seguida era aplicado por cima das escritas do
 * próprio nó. O teste para o lote antes do lock de gravação.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class RelayBatchAcrossPromotionTest {

    private static final String TOPIC = "map:catalog";
    private static final String OTHER = "map:other";

    @TempDir
    Path data;

    @AfterEach
    void clearHook() {
        ReplicationManager.BEFORE_RELAY_INGEST_LOCK_FOR_TEST = null;
    }

    @Test
    void loteParadoAteDepoisDaPromocaoEDescartado() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            followRivalUntilSequenceTwo(node);
            try (ParkedBatch late = new ParkedBatch(node, 3, 4)) {
                node.promoteAgain();
                awaitAcceptsWrites(node);

                late.resume();
                assertNothingIngested(node, 2L);
            }
            node.write(TOPIC, "mine").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("first", "r2", "mine"), node.handler(TOPIC).applied);
            assertEquals(3L, node.frontier(TOPIC));
        }
    }

    @Test
    void loteNaoEntraEmTopicoConferidoEnquantoOutroAindaDrena() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC, OTHER)) {
            followRivalUntilSequenceTwo(node);
            LeaderApplyTestNode.Gate draining = node.handler(OTHER).gate("o1");
            node.deliverRivalFrames(OTHER, 1, 1, "o");
            draining.awaitEntered();
            try (ParkedBatch late = new ParkedBatch(node, 3, 4)) {
                node.promoteAgain();
                Set<?> gated = (Set<?>) field("leaderSyncTopics").get(node.manager);
                TopicHoldTestSupport.awaitCondition(
                        () -> node.manager.isLeaderSyncing() && !gated.contains(TOPIC), 20_000,
                        "o tópico sai do portão, que o outro ainda segura");

                late.resume();
                assertNothingIngested(node, 2L);
            }
            draining.release();
            awaitAcceptsWrites(node);
            node.write(TOPIC, "mine").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("first", "r2", "mine"), node.handler(TOPIC).applied);
        }
    }

    @Test
    void loteDeUmaLiderancaQueFoiEVoltouEDescartado() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            followRivalUntilSequenceTwo(node);
            try (ParkedBatch late = new ParkedBatch(node, 3, 4)) {
                node.promoteAgain();
                awaitAcceptsWrites(node);
                node.write(TOPIC, "mine").get(10, TimeUnit.SECONDS);
                node.demote();

                late.resume(); // o líder é de novo o da chegada do lote; só a época denuncia a troca
                assertNothingIngested(node, 3L);
            }
            node.deliverRivalFrames(TOPIC, 4, 4, "new");
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 4L, 10_000, "o nó segue o rival");
            assertEquals(List.of("first", "r2", "mine", "new4"), node.handler(TOPIC).applied);
        }
    }

    @Test
    void loteDescartadoNaoAtrasaABuscaSeguinte() throws Exception {
        // Com este prazo, só o descarte pode liberar a busca seguinte dentro do teste.
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), true,
                builder -> builder.relayStreamFetchTimeout(Duration.ofMinutes(5)), TOPIC)) {
            followRivalUntilSequenceTwo(node);
            TopicHoldTestSupport.awaitCondition(() -> {
                if (node.fetchesFrom(TOPIC, 3L) > 0) {
                    return true;
                }
                node.deliverRivalFrames(TOPIC, 2, 2, "r"); // responde uma busca da 2 que tenha cruzado com o lote
                return false;
            }, 10_000, "o nó busca a sequência 3");
            node.transport.clearSent();
            try (ParkedBatch late = new ParkedBatch(node, 3, 4)) {
                node.raiseRivalEpoch();
                assertEquals(0L, node.fetchesFrom(TOPIC, 3L), "a busca em curso ainda segura a seguinte");

                late.resume();
                assertNothingIngested(node, 2L);
            }
            TopicHoldTestSupport.awaitCondition(() -> node.fetchesFrom(TOPIC, 3L) > 0, 10_000,
                    "o nó pede a mesma faixa de novo, sem esperar o prazo da busca");
            node.deliverRivalFrames(TOPIC, 3, 4, "r");
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 4L, 10_000, "a faixa é aplicada");
            assertEquals(List.of("first", "r2", "r3", "r4"), node.handler(TOPIC).applied);
        }
    }

    /** O nó escreve a sequência 1 como líder, é rebaixado e aplica a sequência 2 do rival. */
    private static void followRivalUntilSequenceTwo(LeaderApplyTestNode node) throws Exception {
        node.write(TOPIC, "first").get(10, TimeUnit.SECONDS);
        node.demote();
        node.deliverRivalFrames(TOPIC, 2, 2, "r");
        TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 2L, 10_000, "o nó segue o rival");
    }

    private static void awaitAcceptsWrites(LeaderApplyTestNode node) throws InterruptedException {
        TopicHoldTestSupport.awaitCondition(() -> node.coordinator.isLeader() && !node.manager.isLeaderSyncing(),
                20_000, "o nó promovido deve aceitar escritas");
    }

    private static void assertNothingIngested(LeaderApplyTestNode node, long cursor) {
        assertEquals(cursor, node.manager.getRelayStreamCursor(TOPIC), "o cursor não avança");
        assertEquals(0L, node.manager.getRelaySize(TOPIC), "nada entra no relay");
        assertEquals(cursor, node.frontier(TOPIC), "a fronteira não avança");
    }

    private static Field field(String name) throws NoSuchFieldException {
        Field field = ReplicationManager.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    /** Um lote {@code first..last} do rival, já classificado e parado antes do lock de gravação. */
    private static final class ParkedBatch implements AutoCloseable {
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch resumed = new CountDownLatch(1);
        private final CompletableFuture<Void> delivery = new CompletableFuture<>();

        private ParkedBatch(LeaderApplyTestNode node, int first, int last) throws InterruptedException {
            Thread courier = Thread.ofPlatform().unstarted(() -> {
                try {
                    node.deliverRivalFrames(TOPIC, first, last, "r");
                    delivery.complete(null);
                } catch (Throwable error) {
                    delivery.completeExceptionally(error);
                }
            });
            ReplicationManager.BEFORE_RELAY_INGEST_LOCK_FOR_TEST = () -> {
                if (Thread.currentThread() == courier) {
                    reached.countDown();
                    try {
                        resumed.await();
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            };
            courier.start();
            assertTrue(reached.await(10, TimeUnit.SECONDS), "o lote deve chegar ao lock de gravação");
        }

        /** Solta o lote e espera a entrega dele terminar. */
        void resume() throws Exception {
            resumed.countDown();
            delivery.get(10, TimeUnit.SECONDS);
        }

        @Override
        public void close() {
            resumed.countDown();
        }
    }
}
