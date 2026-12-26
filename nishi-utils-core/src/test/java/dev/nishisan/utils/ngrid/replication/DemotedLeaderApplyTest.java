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

import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HandbackAbortPayload;
import dev.nishisan.utils.ngrid.common.HandbackRequestPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — nó que deixou de liderar com operações do tópico ainda por aplicar.
 *
 * <p>Ele termina as próprias operações antes de aplicar ou buscar o que o líder novo produz, e um snapshot do tópico
 * substitui o que sobrou. Uma parada por disco num tópico não segura os outros, nem depois de voltar a liderar.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class DemotedLeaderApplyTest {

    private static final String TOPIC = "map:catalog";
    private static final String OTHER = "map:other";

    @TempDir
    Path data;

    @Test
    void rebaixadoTerminaAPropriaFilaAntesDeSeguirOLiderNovo() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC, OTHER);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            stall(node, "n1", "n2");
            node.demote();
            node.transport.clearSent();

            // O outro tópico segue o líder novo; quando ele termina, o relay do tópico parado já teve a vez dele.
            node.deliverRivalFrames(TOPIC, 1, 4, "r");
            node.deliverRivalFrames(OTHER, 1, 3, "o");
            TopicHoldTestSupport.awaitCondition(() -> node.handler(OTHER).applied.size() == 3, 10_000,
                    "o outro tópico deve seguir o líder novo");
            TopicHoldTestSupport.awaitCondition(() -> node.fetches(OTHER) >= 1, 10_000,
                    "o outro tópico deve buscar o stream");

            assertEquals(List.of(), handler.applied, "nada do líder novo entra antes da própria fila");
            assertEquals(0L, node.fetches(TOPIC), "o tópico parado não busca o stream");
            TopicHoldTestSupport.awaitCondition(() -> log.contains(Level.SEVERE,
                    "NGRID_APPLY_LANE_STALLED topic=" + TOPIC + " seq=1 role=demoted"), 10_000,
                    "a parada deve aparecer com o papel do nó");

            handler.heal("n1");
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 4L, 10_000,
                    "o nó termina a própria fila e segue o líder novo");
            assertEquals(List.of("n1", "n2", "r3", "r4"), handler.applied);
            TopicHoldTestSupport.awaitCondition(() -> node.fetches(TOPIC) > 0L, 10_000, "a busca volta");
            TopicHoldTestSupport.awaitCondition(
                    () -> log.contains(Level.INFO, "NGRID_APPLY_LANE_RESUMED topic=" + TOPIC), 10_000,
                    "a volta também deve aparecer");
        }
    }

    @Test
    void reeleitoComTopicoParadoRecusaSoEsseTopico() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC, OTHER)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            stall(node, "n1", "n2");
            node.demote();
            node.promoteAgain();

            TopicHoldTestSupport.awaitCondition(() -> !node.manager.isLeaderSyncing(), 20_000,
                    "a fila parada de um tópico não pode segurar o portão de todos");
            node.write(OTHER, "free").get(10, TimeUnit.SECONDS);
            LeaderSyncingException refused = assertThrows(LeaderSyncingException.class,
                    () -> node.write(TOPIC, "refused"));
            assertTrue(refused.getMessage().contains("storage failure"), refused.getMessage());

            handler.heal("n1");
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 2L, 10_000, "a fila anda");
            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("n1", "n2", "after"), handler.applied);
            assertEquals(3L, node.frontier(TOPIC));
        }
    }

    @Test
    void handbackComTopicoParadoERecusadoSemCongelarAProducao() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.startWithHandback(data, Duration.ofSeconds(60), TOPIC,
                OTHER)) {
            stall(node, "n1", "n2");
            node.connectRivalBehind();
            node.transport.clearSent();

            // O candidato só é aceito quando a conexão dele já está no coordenador: o motivo diz qual porta recusou.
            TopicHoldTestSupport.awaitCondition(() -> {
                node.transport.deliver(ClusterMessage.request(MessageType.HANDBACK_REQUEST, "handback",
                        LeaderApplyTestNode.RIVAL, LeaderApplyTestNode.LOCAL,
                        new HandbackRequestPayload(LeaderApplyTestNode.RIVAL, 0L, 2L)));
                return node.manager.isHandoverFreezing() || node.transport.sentOfType(MessageType.HANDBACK_ABORT)
                        .stream().map(message -> message.payload(HandbackAbortPayload.class).reason())
                        .anyMatch(reason -> reason.startsWith("local apply stalled for"));
            }, 10_000, "o pedido deve ser recusado por causa do tópico parado");

            assertFalse(node.manager.isHandoverFreezing(), "a produção não pode ser congelada");
            assertTrue(node.transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty());
            node.write(OTHER, "free").get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void snapshotSubstituiOQueEstavaPorAplicar() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            stall(node, "n1", "n2");
            node.demote();

            node.deliverNeedSnapshot(TOPIC);
            TopicHoldTestSupport.serveSyncRequest(node.transport, LeaderApplyTestNode.RIVAL, TOPIC, 1, 10L,
                    List.of("s1"));
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 10L, 10_000,
                    "o snapshot deve instalar sem esperar o disco da operação parada");
            assertFalse(node.hasTrackedApplies(), "o que foi substituído sai da conta das aplicações pendentes");

            handler.heal("n1");
            // Um lote que chega antes de a instalação terminar é descartado, por isso o reenvio.
            TopicHoldTestSupport.awaitCondition(() -> {
                node.deliverRivalFrames(TOPIC, 11, 12, "r");
                return node.frontier(TOPIC) == 12L;
            }, 10_000, "o tópico segue o líder novo a partir do rótulo");
            assertEquals(List.of("s1", "r11", "r12"), handler.applied, "nada da fila antiga entra sobre o snapshot");
            assertEquals(12L, node.manager.getRelayStreamCursor(TOPIC));
        }
    }

    @Test
    void snapshotEsperaSoAAplicacaoEmCursoEEntaoInstala() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate gate = handler.gate("n1");
            node.write(TOPIC, "n1");
            gate.awaitEntered();
            node.write(TOPIC, "n2");
            node.write(TOPIC, "n3");
            node.demote();

            node.deliverNeedSnapshot(TOPIC);
            TopicHoldTestSupport.serveSyncRequest(node.transport, LeaderApplyTestNode.RIVAL, TOPIC, 1, 10L,
                    List.of("s1"));
            TopicHoldTestSupport.awaitCondition(() -> log.contains(Level.WARNING,
                    "Snapshot of " + TOPIC + " postponed"), 10_000,
                    "com a aplicação em curso, a instalação espera sem tocar no estado");
            assertEquals(0L, node.frontier(TOPIC), "a espera não muda a fronteira");
            assertEquals(List.of(), handler.applied);

            gate.release();
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 10L, 10_000,
                    "o snapshot instala assim que a aplicação em curso termina");
            assertEquals(List.of("s1"), handler.applied);
            assertEquals(0, handler.attempts("n2") + handler.attempts("n3"),
                    "a fila que estava atrás não adia o snapshot nem entra sobre ele");
            assertEquals(1, TopicHoldTestSupport.syncRequests(node.transport, TOPIC), "bastou um pedido");
            assertFalse(node.hasTrackedApplies());
            // A instalação muda a fronteira antes do cursor.
            TopicHoldTestSupport.awaitCondition(() -> node.manager.getRelayStreamCursor(TOPIC) == 10L, 10_000,
                    "o cursor recomeça no rótulo do snapshot");
        }
    }

    @Test
    void instalacoesEmEsperaNaoSeguramAPromocao() throws Exception {
        // Dez vezes as threads da replicação: se cada instalação segurasse uma delas por 5 s, seriam 50 s de espera.
        String[] busy = IntStream.range(0, 40).mapToObj(index -> "map:busy-" + index).toArray(String[]::new);
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(120), busy);
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            List<LeaderApplyTestNode.Gate> gates = new ArrayList<>();
            for (String topic : busy) {
                gates.add(node.handler(topic).gate("n1"));
                node.write(topic, "n1");
            }
            for (LeaderApplyTestNode.Gate gate : gates) {
                gate.awaitEntered();
            }
            node.demote();
            for (String topic : busy) {
                node.deliverNeedSnapshot(topic);
                TopicHoldTestSupport.serveSyncRequest(node.transport, LeaderApplyTestNode.RIVAL, topic, 1, 10L,
                        List.of("s1"));
            }
            TopicHoldTestSupport.awaitCondition(() -> log.count(Level.WARNING, " postponed: ") == busy.length, 20_000,
                    "todas as instalações devem ter a vez delas com as aplicações ainda presas");

            node.promoteAgain();
            TopicHoldTestSupport.awaitCondition(() -> !node.manager.isLeaderSyncing(), 20_000,
                    "a promoção não pode esperar as aplicações presas");

            // A instalação abandonada pela promoção devolve a pista: a fila local volta a andar.
            gates.forEach(LeaderApplyTestNode.Gate::release);
            for (String topic : busy) {
                node.write(topic, "after").get(10, TimeUnit.SECONDS);
                assertEquals(List.of("n1", "after"), node.handler(topic).applied);
                assertEquals(2L, node.frontier(topic));
            }
        }
    }

    /** Escreve duas operações e deixa a primeira repetindo por erro de disco, com a segunda atrás dela. */
    private static void stall(LeaderApplyTestNode node, String failing, String behind) throws Exception {
        LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
        LeaderApplyTestNode.Gate gate = handler.gate(failing);
        handler.breakOn(failing, new IOException("disco fora"));
        CompletableFuture<ReplicationResult> first = node.write(TOPIC, failing);
        gate.awaitEntered();
        node.write(TOPIC, behind);
        gate.release();
        TopicHoldTestSupport.awaitCondition(() -> handler.attempts(failing) >= 2, 10_000, "a operação é repetida");
        assertFalse(first.isDone());
    }
}
