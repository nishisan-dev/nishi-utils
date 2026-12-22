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
import dev.nishisan.utils.ngrid.common.HandbackCompletePayload;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.LogCapture;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.stream.Stream;

import static dev.nishisan.utils.ngrid.replication.CrashTestNode.opLogDirectory;
import static dev.nishisan.utils.ngrid.replication.CrashTestNode.values;
import static dev.nishisan.utils.ngrid.replication.LeaderApplyTestNode.LOCAL;
import static dev.nishisan.utils.ngrid.replication.LeaderApplyTestNode.RIVAL;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.serveSyncRequest;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.syncRequests;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Troca de linhagem do tópico (instalação de snapshot e devolução da liderança) depois que o op-log passou a mandar na
 * numeração (8.16.0): o que sobrar da linhagem substituída volta como número na próxima subida, então o op-log sai
 * primeiro e o estado novo vai ao disco na hora.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LineageCutoverNumberingTest {

    private static final String TOPIC = "queue:orders";

    @TempDir
    Path root;

    @Test
    @DisplayName("Enquanto sobra arquivo do op-log antigo, a instalação falha sem mexer nos números e é repetida")
    void instalacaoFalhaEnquantoSobraOpLogEDepoisConclui() throws Exception {
        Path data = root.resolve("data");
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(10), TOPIC);
                LogCapture log = LogCapture.attach()) {
            write(node, "n1", "n2", "n3");
            node.demote();
            Path obstacle = blockTruncation(data);

            node.deliverNeedSnapshot(TOPIC);
            serveSyncRequest(node.transport, RIVAL, TOPIC, 1, 10L, List.of("s1"));
            awaitCondition(() -> log.contains(Level.SEVERE, "Failed to install snapshot chunk"), 10_000,
                    "a instalação não pode concluir com sobra do op-log antigo");
            assertEquals(3L, node.frontier(TOPIC), "os números só mudam depois que o op-log sai");
            assertTrue(status(node.manager, TOPIC).relayPendingBootstrap());
            assertFalse(node.manager.isLeadershipEligible());

            Files.delete(obstacle);
            // O intervalo mínimo entre pedidos de snapshot é de 5 s.
            awaitCondition(() -> syncRequests(node.transport, TOPIC) >= 2, 20_000, "o snapshot é pedido de novo");
            serveSyncRequest(node.transport, RIVAL, TOPIC, 2, 10L, List.of("s1"));
            awaitCondition(() -> node.frontier(TOPIC) == 10L && !status(node.manager, TOPIC).relayPendingBootstrap(),
                    10_000, "sem o obstáculo, a instalação conclui");
            assertEquals(List.of("s1"), node.handler(TOPIC).applied);
            assertEquals(List.of(), segments(data), "nada da linhagem substituída fica no disco");
        }
    }

    @Test
    @DisplayName("Queda logo depois da instalação não traz de volta os números da linhagem substituída")
    void quedaLogoDepoisDaInstalacaoMantemONumeroDoSnapshot() throws Exception {
        Path data = root.resolve("data");
        Path after = Files.createDirectories(root.resolve("after"));
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(10), TOPIC)) {
            write(node, "n1", "n2", "n3");
            // Espera a gravação periódica: assim só a gravação da própria instalação explica o número novo no disco.
            awaitCondition(() -> Long.valueOf(4L).equals(savedState(data).get(TOPIC)), 10_000, "estado gravado");
            node.handler(TOPIC).onCutover = () -> copyState(data, after);
            node.demote();
            node.deliverNeedSnapshot(TOPIC);
            serveSyncRequest(node.transport, RIVAL, TOPIC, 1, 10L, List.of("s1"));
            awaitCondition(() -> node.frontier(TOPIC) == 10L && Files.exists(after.resolve("sequence-state.dat")),
                    10_000, "o snapshot instala");
        }
        assertEquals(11L, savedState(after).get(TOPIC));
        assertEquals(10L, savedState(after).get("_topic:" + TOPIC));

        try (CrashTestNode restarted = new CrashTestNode(after).register(TOPIC, List.of("s1")).start().lead()) {
            restarted.write(TOPIC, "new-1");
            RelayStreamBatchPayload batch = restarted.fetch(TOPIC, 11L);
            assertEquals(List.of("new-1"), values(batch));
            assertEquals(11L, batch.leaderHighWatermark());
        }
    }

    @Test
    @DisplayName("Na devolução da liderança, a sobra do op-log não impede a cedência e sai antes da próxima gravação")
    void devolucaoDaLiderancaSegueComSobraDoOpLog() throws Exception {
        Path data = root.resolve("data");
        try (LeaderApplyTestNode node = LeaderApplyTestNode.startWithHandback(data, Duration.ofSeconds(10), TOPIC);
                LogCapture log = LogCapture.attach()) {
            write(node, "n1", "n2");
            node.connectRivalBehind();
            node.requestHandbackUntilFrozen();
            awaitCondition(() -> !node.transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), 10_000,
                    "o nó concede a devolução");
            HandbackGrantPayload grant = node.transport.sentOfType(MessageType.HANDBACK_GRANT).get(0)
                    .payload(HandbackGrantPayload.class);
            assertEquals(Map.of(TOPIC, 2L), grant.frozenByTopic());
            Path obstacle = blockTruncation(data);

            node.transport.deliver(ClusterMessage.request(MessageType.HANDBACK_COMPLETE, "handback", RIVAL, LOCAL,
                    new HandbackCompletePayload(2L, grant.leaderEpoch() + 1L, Map.of(TOPIC, 2L))));
            node.demote();

            assertEquals(2L, node.frontier(TOPIC));
            assertTrue(log.contains(Level.SEVERE, "was not emptied on demotion at 2"));
            Files.delete(obstacle);
            awaitCondition(() -> {
                node.deliverRivalFrames(TOPIC, 3, 4, "r");
                return node.frontier(TOPIC) == 4L;
            }, 10_000, "o nó segue o líder novo");
            assertEquals(List.of("n1", "n2", "r3", "r4"), node.handler(TOPIC).applied);
            assertEquals(1, segments(data).size(), "só o segmento novo; os antigos saíram antes dele");
        }
        try (ResendLog log = new ResendLog(opLogDirectory(data, TOPIC), 1_000, Duration.ZERO, 0L, Duration.ZERO,
                1_000L, 0, false)) {
            assertEquals(3L, log.oldestSequence());
            assertEquals(4L, log.newestSequence());
        }
    }

    private static void write(LeaderApplyTestNode node, String... values) throws Exception {
        for (String value : values) {
            node.write(TOPIC, value).get(10, TimeUnit.SECONDS);
        }
    }

    /**
     * Põe um diretório com conteúdo no lugar do segmento mais novo do op-log: a exclusão dele falha para qualquer
     * usuário do sistema.
     *
     * @return o arquivo a apagar para o próximo corte conseguir
     */
    private static Path blockTruncation(Path data) throws IOException {
        Path stuck = Files.createDirectories(opLogDirectory(data, TOPIC).resolve("seg-0000000099.dat"));
        return Files.createFile(stuck.resolve("inside"));
    }

    private static List<Path> segments(Path data) throws IOException {
        try (Stream<Path> files = Files.list(opLogDirectory(data, TOPIC))) {
            return files.filter(file -> file.getFileName().toString().startsWith("seg-")).toList();
        }
    }

    private static void copyState(Path from, Path to) {
        try {
            Files.copy(from.resolve("sequence-state.dat"), to.resolve("sequence-state.dat"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Long> savedState(Path data) {
        Path file = data.resolve("sequence-state.dat");
        if (!Files.exists(file)) {
            return Map.of();
        }
        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(file))) {
            return (Map<String, Long>) in.readObject();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (ClassNotFoundException e) {
            throw new AssertionError(e);
        }
    }
}
