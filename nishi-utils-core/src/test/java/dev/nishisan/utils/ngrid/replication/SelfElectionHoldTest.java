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
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.HELD;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.HOLD_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.INTERVAL_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.TIMEOUT_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.await;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.millisSince;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Quem desce da liderança não se elege de novo antes de ouvir cada par outra vez (8.16.0). Um líder que parou acorda com
 * uma fila de batimentos, os mais velhos na frente, e se reelegia com eles em milissegundos, por cima do substituto que
 * já tinha confirmado escritas.
 */
@Timeout(60)
class SelfElectionHoldTest {

    private static final NodeInfo LOCAL = new NodeInfo(NodeId.of("hold-local"), "127.0.0.1", 1, Set.of(), 100);
    private static final NodeInfo SUBSTITUTE = new NodeInfo(NodeId.of("hold-substitute"), "127.0.0.1", 2, Set.of(), 50);
    private static final NodeInfo THIRD = new NodeInfo(NodeId.of("hold-third"), "127.0.0.1", 3, Set.of(), 10);
    private static final NodeInfo ABOVE = new NodeInfo(NodeId.of("hold-above"), "127.0.0.1", 4, Set.of(), 200);
    private static final Duration LEASE = Duration.ofSeconds(30);

    private CoordinatorHarness node;

    @AfterEach
    void tearDown() throws Exception {
        node.close();
    }

    @Test
    void substitutoQueJaLideraESeguidoEmVezDeDisputado() throws Exception {
        long down = leadThenStepDown();
        node.say(SUBSTITUTE, true, 10L, 9L);
        await(() -> follows(SUBSTITUTE), "deve seguir quem lidera");
        node.hearLate(THIRD, false, 9L, 9L, 0L);
        assertTrue(millisSince(down) < HOLD_MS, "o teste precisa caber na segura");
        assertFalse(node.ledSince(down), "não pode ter se elegido por cima do substituto");
        assertEquals(1, node.count(HELD));
    }

    @Test
    void batimentosVelhosDaFilaNaoElegemQuemDesceu() throws Exception {
        node = new CoordinatorHarness(LOCAL, false, LEASE, SUBSTITUTE, THIRD);
        node.coordinator.setAffinityHandbackMode(true);
        long down = leadThenStepDown();
        // A fila, em ordem: o substituto ainda não liderava. Cada marca nova pede um recálculo.
        for (int queued = 5; queued >= 1; queued--) {
            node.hearLate(SUBSTITUTE, false, 10L - queued, 1L, queued);
            node.hearLate(THIRD, false, 10L - queued, 1L, queued);
        }
        assertFalse(node.ledSince(down), "elegeu-se com os batimentos de antes do substituto");
        node.say(SUBSTITUTE, true, 10L, 9L);
        node.say(THIRD, false, 10L, 9L);
        Thread.sleep(HOLD_MS + 3L * INTERVAL_MS);
        assertFalse(node.ledSince(down), "com a devolução ligada, a volta é pela devolução");
        assertTrue(follows(SUBSTITUTE));
    }

    @Test
    void quemDesceuSegueOInterinoPelaDevolucaoInteiraENaoSoDuranteASegura() throws Exception {
        node = new CoordinatorHarness(LOCAL, false, LEASE, SUBSTITUTE, THIRD);
        node.coordinator.setAffinityHandbackMode(true);
        long down = leadThenStepDown();
        // O interino está congelado, devolvendo a liderança ao terceiro: afirma sempre a mesma marca.
        node.say(SUBSTITUTE, true, 10L, 9L);
        node.say(THIRD, false, -1L, 9L);
        // O resto da fila chega depois dos batimentos novos, mais velho do que o descarte de fora de ordem alcança.
        for (int queued = 5; queued >= 1; queued--) {
            node.hearLate(SUBSTITUTE, false, 10L, 1L, TIMEOUT_MS + 100L * queued);
            node.hearLate(THIRD, false, 10L, 1L, TIMEOUT_MS + 100L * queued);
        }
        Thread.sleep(HOLD_MS + 10L * INTERVAL_MS);
        assertFalse(node.ledSince(down), "disputou a liderança de quem está devolvendo");
        assertTrue(follows(SUBSTITUTE));
        assertFalse(node.coordinator.hasValidLease(), "não pode aceitar escrita");
    }

    @Test
    void semNinguemLiderandoElegeSeQuandoASeguraVenceSemEventoExterno() throws Exception {
        long down = leadThenStepDown();
        node.say(SUBSTITUTE, false, 0L, 1L); // o mesmo que já diziam: nenhum recálculo por batimento
        node.say(THIRD, false, 0L, 1L);
        await(() -> node.ledSince(down), "deve voltar a liderar sozinho");
        long tookMs = (node.views.get(node.views.size() - 1).atNanos() - down) / 1_000_000L;
        assertTrue(tookMs >= HOLD_MS - 10L && tookMs < HOLD_MS + 2L * INTERVAL_MS, "levou " + tookMs + " ms");
    }

    @Test
    void escapeDoImpasseTambemEspera() throws Exception {
        node = new CoordinatorHarness(LOCAL, false, LEASE, SUBSTITUTE);
        node.coordinator.setAffinityHandbackMode(true);
        node.start();
        node.say(SUBSTITUTE, false, 0L, 0L);
        await(() -> node.coordinator.isLeader(), "deve liderar antes de o de cima chegar");
        node.transport.connect(ABOVE);
        node.say(ABOVE, false, -1L, 0L);
        long down = node.loseEveryPeerUntilStepDown(SUBSTITUTE, ABOVE);
        refuse(ABOVE);
        assertTrue(millisSince(down) < HOLD_MS, "o teste precisa caber na segura");
        assertFalse(node.ledSince(down), "escapou do impasse antes de ouvir os pares");
        Thread.sleep(HOLD_MS);
        refuse(ABOVE);
        assertTrue(node.coordinator.isLeader(), "passada a segura, o escape vale como sempre");
    }

    @Test
    void sugestaoDeLiderNaoFuraASegura() throws Exception {
        long down = leadThenStepDown();
        node.coordinator.setPreferredLeader(LOCAL.nodeId(), Duration.ofSeconds(10));
        assertTrue(millisSince(down) < HOLD_MS, "o teste precisa caber na segura");
        assertFalse(node.ledSince(down));
    }

    /** Descida por isolamento, com os pares ainda na lista de ativos: um recálculo ali elege este nó. */
    @Test
    void quemPedeNovaEleicaoAoSaberDaDescidaNaoFuraASegura() throws Exception {
        node = new CoordinatorHarness(LOCAL, false, LEASE, SUBSTITUTE, THIRD);
        AtomicInteger asked = new AtomicInteger();
        node.coordinator.addLeadershipListener(leader -> {
            if (leader == null && node.coordinator.activeMembers().size() == 3) {
                node.coordinator.reevaluateLeadership();
                asked.incrementAndGet();
            }
        });
        long down = leadThenStepDown();
        await(() -> asked.get() >= 1, "a descida devia ter encontrado os pares ainda ativos");
        assertTrue(millisSince(down) < HOLD_MS, "o teste precisa caber na segura");
        assertFalse(node.ledSince(down), "reelegeu-se de dentro do próprio aviso de descida");
    }

    @Test
    void devolucaoOrdenadaPromoveDuranteASeguraEAEncerra() throws Exception {
        long down = leadThenStepDown();
        node.say(SUBSTITUTE, true, 10L, 9L);
        node.say(THIRD, false, 10L, 9L);
        long mandate = node.coordinator.leaderMandateGeneration(SUBSTITUTE.nodeId());
        OptionalLong epoch = node.coordinator.assumeLeadershipForHandback(9L, SUBSTITUTE.nodeId(), mandate);
        assertTrue(epoch.isPresent() && node.coordinator.isLeader(), "a devolução não espera a segura");
        node.coordinator.acceptHandbackWinner(SUBSTITUTE.nodeId(), epoch.getAsLong() + 1L);
        node.depart(SUBSTITUTE);
        assertTrue(millisSince(down) < HOLD_MS, "o teste precisa caber na segura");
        assertTrue(node.coordinator.isLeader(), "a segura acabou com a devolução");
    }

    @Test
    void quedaESaidaDoLiderElegemSemEspera() throws Exception {
        node = new CoordinatorHarness(LOCAL, false, LEASE, SUBSTITUTE, THIRD);
        node.coordinator.setAffinityHandbackMode(true);
        node.start();
        node.say(SUBSTITUTE, true, 10L, 5L);
        node.say(THIRD, false, 10L, 5L);
        await(() -> follows(SUBSTITUTE), "deve seguir quem lidera");
        node.depart(SUBSTITUTE);
        assertTrue(node.coordinator.isLeader(), "a saída do líder elege na hora");
        assertEquals(0, node.count(HELD));
        assertEquals(0, node.count(CoordinatorHarness.WAS_PAUSED));
    }

    @Test
    void noUnicoVoltaALiderarNoRecalculoSeguinte() throws Exception {
        node = new CoordinatorHarness(LOCAL, false, Duration.ofMillis(1_100)).start();
        await(() -> node.coordinator.isLeader(), "deve liderar sozinho");
        int before = node.views.size();
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(1_500L);
        }
        await(() -> node.views.size() >= before + 2, "deve descer e voltar");
        assertEquals(0, node.count(HELD), "não há quem ouvir");
        long tookMs = (node.views.get(before + 1).atNanos() - node.views.get(before).atNanos()) / 1_000_000L;
        assertTrue(tookMs < HOLD_MS, "levou " + tookMs + " ms");
        assertTrue(node.coordinator.isLeader());
    }

    // ------------------------------------------------------------------ apoio

    private long leadThenStepDown() throws Exception {
        if (node == null) {
            node = new CoordinatorHarness(LOCAL, false, LEASE, SUBSTITUTE, THIRD);
        }
        node.start();
        node.say(SUBSTITUTE, false, 0L, 1L);
        node.say(THIRD, false, 0L, 1L);
        await(() -> node.coordinator.isLeader(), "deve liderar");
        return node.loseEveryPeerUntilStepDown(SUBSTITUTE, THIRD);
    }

    /** O eleito recusa servir e o batimento seguinte dele confirma que não lidera. */
    private void refuse(NodeInfo peer) throws InterruptedException {
        node.hearLate(SUBSTITUTE, false, 0L, 0L, 0L);
        node.coordinator.noteLeaderRefusal(peer.nodeId());
        Thread.sleep(5L);
        node.hearLate(peer, false, -1L, 0L, 0L);
    }

    private boolean follows(NodeInfo peer) {
        return node.coordinator.leaderInfo().map(NodeInfo::nodeId).filter(peer.nodeId()::equals).isPresent();
    }
}
