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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.HOLD_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.INTERVAL_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.await;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.millisSince;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Nó que sobe no meio de uma devolução (8.16.0). O preferido instala a cópia, anuncia que não tem estado e recusa a
 * busca; se o nó novo ouve isso antes do primeiro batimento de quem lidera, parecia um cluster sem líder e ele assumia.
 * Só esse escape espera dois intervalos depois da subida; a eleição comum não.
 */
@Timeout(60)
class StalemateEscapeAfterStartTest {

    private static final NodeInfo LOCAL = new NodeInfo(NodeId.of("boot-local"), "127.0.0.1", 1, Set.of(), 50);
    private static final NodeInfo PREFERRED = new NodeInfo(NodeId.of("boot-preferred"), "127.0.0.1", 2, Set.of(), 100);
    private static final NodeInfo SERVING = new NodeInfo(NodeId.of("boot-serving"), "127.0.0.1", 3, Set.of(), 10);
    private static final Duration LEASE = Duration.ofSeconds(30);

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
    }

    @Test
    void quemAcabaDeSubirNaoEscapaDoImpasseAntesDeOuvirQuemLidera() throws Exception {
        CoordinatorHarness node = harness(LOCAL, PREFERRED, SERVING);
        node.coordinator.setAffinityHandbackMode(true);
        long started = System.nanoTime();
        node.start();
        refuse(node);
        assertTrue(millisSince(started) < HOLD_MS, "o teste precisa caber na espera");
        assertFalse(node.coordinator.isLeader(), "assumiu por cima de quem serve a devolução");
        node.say(SERVING, true, 10L, 7L);
        Thread.sleep(HOLD_MS);
        refuse(node);
        assertFalse(node.ledSince(started), "há quem lidere: não existe impasse");
        assertTrue(follows(node, SERVING));
    }

    @Test
    void umIntervaloDepoisDeSubirAindaEEspera() throws Exception {
        CoordinatorHarness node = harness(LOCAL, PREFERRED, SERVING);
        long started = System.nanoTime();
        node.start();
        node.say(SERVING, false, 0L, 0L);
        Thread.sleep(INTERVAL_MS + 20L);
        refuse(node);
        assertTrue(millisSince(started) < HOLD_MS, "o teste precisa caber na espera");
        assertFalse(node.coordinator.isLeader(), "um intervalo não basta para ouvir todos os pares");
    }

    @Test
    void passadaAEsperaOImpasseDeVerdadeAindaSeResolve() throws Exception {
        CoordinatorHarness node = harness(LOCAL, PREFERRED, SERVING);
        node.start();
        node.say(SERVING, false, 0L, 0L);
        refuse(node);
        assertFalse(node.coordinator.isLeader());
        Thread.sleep(HOLD_MS);
        refuse(node);
        assertTrue(node.coordinator.isLeader(), "ninguém lidera e o eleito recusa: quem está à frente assume");
    }

    @Test
    void clusterQueSobeInteiroENoUnicoNaoEsperam() throws Exception {
        CoordinatorHarness alone = harness(LOCAL);
        alone.start();
        assertTrue(alone.coordinator.isLeader(), "o nó único elege na subida");

        CoordinatorHarness[] cluster = {harness(SERVING, LOCAL, PREFERRED), harness(LOCAL, SERVING, PREFERRED),
                harness(PREFERRED, LOCAL, SERVING)};
        ExecutorService wire = Executors.newVirtualThreadPerTaskExecutor();
        closeables.add(wire);
        for (CoordinatorHarness node : cluster) {
            node.transport.onBroadcast = message -> {
                for (CoordinatorHarness peer : cluster) {
                    if (peer != node) {
                        wire.execute(() -> peer.transport.deliver(message));
                    }
                }
            };
        }
        for (CoordinatorHarness node : cluster) {
            node.start();
        }
        long started = System.nanoTime();
        await(() -> cluster[2].coordinator.isLeader(), "o preferido deve liderar");
        long tookMs = millisSince(started);
        assertTrue(tookMs < HOLD_MS, "a eleição comum esperou: " + tookMs + " ms");
    }

    // ------------------------------------------------------------------ apoio

    private CoordinatorHarness harness(NodeInfo local, NodeInfo... peers) {
        CoordinatorHarness node = new CoordinatorHarness(local, false, LEASE, peers);
        closeables.add(node);
        return node;
    }

    /** O preferido instala a cópia: anuncia -1, recusa a busca, e o batimento seguinte confirma que não lidera. */
    private static void refuse(CoordinatorHarness node) throws InterruptedException {
        node.hearLate(PREFERRED, false, -1L, 6L, 0L);
        node.coordinator.noteLeaderRefusal(PREFERRED.nodeId());
        Thread.sleep(5L);
        node.hearLate(PREFERRED, false, -1L, 6L, 0L);
    }

    private static boolean follows(CoordinatorHarness node, NodeInfo leader) {
        return node.coordinator.leaderInfo().map(NodeInfo::nodeId).filter(leader.nodeId()::equals).isPresent();
    }
}
