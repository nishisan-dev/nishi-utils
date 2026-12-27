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

import dev.nishisan.utils.ngrid.HandoverListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HandbackAbortPayload;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HandbackRequestPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.replication.LeaderApplyTestNode.Gate;
import dev.nishisan.utils.ngrid.replication.LeaderApplyTestNode.GatedHandler;
import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static dev.nishisan.utils.ngrid.replication.CrashTestNode.opLogDirectory;
import static dev.nishisan.utils.ngrid.replication.LeaderApplyTestNode.LOCAL;
import static dev.nishisan.utils.ngrid.replication.LeaderApplyTestNode.RIVAL;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Pedido de devolução da liderança feito a um líder com um tópico cujo op-log não abre (8.16.0). O candidato não teria
 * como instalar esse tópico, e as escritas de todos ficariam congeladas até o prazo da devolução a cada pedido: o líder
 * recusa antes de congelar.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class HandbackOpLogRefusalTest {

    private static final String HEALTHY = "queue:healthy";
    private static final String BROKEN = "queue:broken";
    private static final String REFUSAL = "no usable op-log for [" + BROKEN + "]";

    @TempDir
    Path root;
    private Path data;
    private Path obstacle;

    /**
     * Duas operações em cada tópico, parada limpa e, no op-log de um deles, um diretório com nome de segmento: a
     * abertura falha para qualquer usuário do sistema, e o conserto é um passo só, sem corrida com as tentativas do nó.
     */
    @BeforeEach
    void breakOneOpLog() throws Exception {
        data = root.resolve("data");
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(10), HEALTHY, BROKEN)) {
            for (String value : List.of("n1", "n2")) {
                write(node, HEALTHY, value);
                write(node, BROKEN, value);
            }
        }
        obstacle = Files.createDirectory(opLogDirectory(data, BROKEN).resolve("seg-0000000099.dat"));
    }

    @Test
    @DisplayName("O pedido é recusado sem congelar, e o tópico saudável segue aceitando escritas")
    void topicoSaudavelSegueAceitandoEscritas() throws Exception {
        try (LeaderApplyTestNode node = startWithHandback(HEALTHY, BROKEN)) {
            AtomicInteger preparations = countPreparations(node);
            node.connectRivalBehind();

            for (int request = 1; request <= 3; request++) {
                assertEquals(REFUSAL, requestUntilAnswered(node));
                write(node, HEALTHY, "after-" + request);
            }

            assertEquals(0, preparations.get(), "recusado antes de pedir à aplicação que se prepare");
            assertEquals(List.of("after-1", "after-2", "after-3"), node.handler(HEALTHY).applied);
            ExecutionException refused = assertThrows(ExecutionException.class, () -> write(node, BROKEN, "refused"));
            assertEquals("The op-log of topic " + BROKEN + " does not open, write rejected",
                    refused.getCause().getMessage());
        }
    }

    /**
     * Só um tópico registrado no meio do caminho fica ruim depois do pedido aceito: um op-log que já abriu não volta a
     * esse estado.
     */
    @Test
    @DisplayName("Tópico que fica ruim durante a preparação aborta a devolução e descongela na hora")
    void topicoQueFicaRuimNaPreparacaoAborta() throws Exception {
        try (LeaderApplyTestNode node = startWithHandback(HEALTHY)) {
            node.manager.addHandoverListener(new HandoverListener() {
                @Override
                public void onHandoverPrepare() {
                    node.manager.registerHandler(BROKEN, new GatedHandler());
                }
            });
            node.connectRivalBehind();

            assertEquals(REFUSAL, requestUntilAnswered(node));

            assertEquals(List.of(), node.transport.sentOfType(MessageType.HANDBACK_GRANT));
            write(node, HEALTHY, "after");
            assertEquals(List.of("after"), node.handler(HEALTHY).applied);
        }
    }

    @Test
    @DisplayName("Quando o op-log volta a abrir, a devolução é aceita sem reiniciar o nó e sem escrita no tópico")
    void devolucaoVoltaASerAceitaQuandoOOpLogAbre() throws Exception {
        try (LeaderApplyTestNode node = startWithHandback(HEALTHY, BROKEN)) {
            node.connectRivalBehind();
            assertEquals(REFUSAL, requestUntilAnswered(node));

            Files.delete(obstacle);

            assertEquals(Map.of(HEALTHY, 2L, BROKEN, 2L), grantedFrontiers(node));
        }
    }

    @Test
    @DisplayName("Com o op-log de volta, a devolução ainda espera o tópico aplicar o que o líder anterior deixou")
    void devolucaoEsperaOTopicoAplicarOProprioRelay() throws Exception {
        RelayStore relay = new RelayStore(data.resolve("relay"), Duration.ofHours(1));
        NQueue<byte[]> left = relay.relayFor(BROKEN);
        for (byte[] frame : TopicHoldTestSupport.frames(BROKEN, 1L, RIVAL, 3, 4, "left-")) {
            left.offer(frame);
        }
        relay.close();
        try (LeaderApplyTestNode node = startWithHandback(HEALTHY, BROKEN)) {
            Gate last = node.handler(BROKEN).gate("left-4");
            node.connectRivalBehind();
            assertEquals(REFUSAL, requestUntilAnswered(node));

            Files.delete(obstacle);
            last.awaitEntered();
            assertEquals(REFUSAL, requestUntilAnswered(node), "a fronteira do tópico ainda sobe");
            write(node, HEALTHY, "after");

            last.release();
            assertEquals(Map.of(HEALTHY, 3L, BROKEN, 4L), grantedFrontiers(node));
        }
    }

    private LeaderApplyTestNode startWithHandback(String... topics) throws InterruptedException {
        return LeaderApplyTestNode.startWithHandback(data, Duration.ofSeconds(10), topics);
    }

    private static void write(LeaderApplyTestNode node, String topic, String value) throws Exception {
        node.write(topic, value).get(10, TimeUnit.SECONDS);
    }

    private static AtomicInteger countPreparations(LeaderApplyTestNode node) {
        AtomicInteger preparations = new AtomicInteger();
        node.manager.addHandoverListener(new HandoverListener() {
            @Override
            public void onHandoverPrepare() {
                preparations.incrementAndGet();
            }
        });
        return preparations;
    }

    private static void requestHandback(LeaderApplyTestNode node) {
        node.transport.deliver(ClusterMessage.request(MessageType.HANDBACK_REQUEST, "handback", RIVAL, LOCAL,
                new HandbackRequestPayload(RIVAL, 0L, 0L)));
    }

    /**
     * Pede a devolução uma vez e devolve o motivo da recusa, com a produção já liberada. Repete só enquanto o líder
     * ainda não vê o candidato entre os membros.
     */
    private static String requestUntilAnswered(LeaderApplyTestNode node) throws InterruptedException {
        while (true) {
            node.transport.clearSent();
            requestHandback(node);
            awaitCondition(() -> !node.transport.sentOfType(MessageType.HANDBACK_ABORT).isEmpty(), 5_000,
                    "o pedido deve ser recusado, e não ficar com a produção congelada");
            String reason = node.transport.sentOfType(MessageType.HANDBACK_ABORT).get(0)
                    .payload(HandbackAbortPayload.class).reason();
            if (!reason.equals("candidate is not higher-affinity")) {
                assertFalse(node.manager.isHandoverFreezing(), "a recusa sai com a produção liberada");
                return reason;
            }
            Thread.sleep(20);
        }
    }

    /** Repete o pedido até o líder conceder e devolve a fronteira de cada tópico na concessão. */
    private static Map<String, Long> grantedFrontiers(LeaderApplyTestNode node) throws InterruptedException {
        node.requestHandbackUntilFrozen();
        awaitCondition(() -> !node.transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), 10_000,
                "a devolução deve ser aceita");
        return node.transport.sentOfType(MessageType.HANDBACK_GRANT).get(0).payload(HandbackGrantPayload.class)
                .frozenByTopic();
    }
}
