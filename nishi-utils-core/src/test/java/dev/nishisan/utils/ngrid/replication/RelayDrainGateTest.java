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

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — o portão de drenagem só solta um tópico com o relay dele vazio na hora de soltar.
 *
 * <p>O laço de aplicação via o relay vazio e soltava o tópico em seguida, sem olhar de novo. Um lote gravado e uma
 * promoção entre os dois passos abriam o portão com o relay por drenar.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class RelayDrainGateTest {

    private static final String TOPIC = "map:catalog";

    @TempDir
    Path data;

    @AfterEach
    void clearHook() {
        ReplicationManager.BEFORE_RELAY_DRAIN_GATE_FOR_TEST = null;
    }

    @Test
    void loteGravadoAntesDaConferenciaSeguraOPortao() throws Exception {
        CountDownLatch emptySeen = new CountDownLatch(1);
        CountDownLatch checkGate = new CountDownLatch(1);
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            node.write(TOPIC, "first").get(10, TimeUnit.SECONDS);
            node.demote();
            LeaderApplyTestNode.Gate draining = handler.gate("r2");
            try {
                // O laço de aplicação do tópico viu o relay vazio e para antes de conferir o portão.
                AtomicBoolean parked = new AtomicBoolean();
                ReplicationManager.BEFORE_RELAY_DRAIN_GATE_FOR_TEST = () -> {
                    if (parked.compareAndSet(false, true)) {
                        emptySeen.countDown();
                        try {
                            checkGate.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                };
                assertTrue(emptySeen.await(10, TimeUnit.SECONDS), "o laço deve ver o relay vazio");
                node.deliverRivalFrames(TOPIC, 2, 3, "r");
                assertEquals(2L, node.manager.getRelaySize(TOPIC), "o lote chega antes da promoção");
                node.promoteAgain();
                TopicHoldTestSupport.awaitCondition(node.manager::isLeaderSyncing, 10_000,
                        "a promoção levanta o portão");

                checkGate.countDown();
                draining.awaitEntered();
                assertTrue(node.manager.isLeaderSyncing(), "com o relay por drenar, o portão continua fechado");
            } finally {
                checkGate.countDown();
                draining.release();
            }
            TopicHoldTestSupport.awaitCondition(() -> !node.manager.isLeaderSyncing(), 10_000,
                    "drenado, o portão solta");
            node.write(TOPIC, "mine").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("first", "r2", "r3", "mine"), handler.applied);
            assertEquals(4L, node.frontier(TOPIC));
        }
    }
}
