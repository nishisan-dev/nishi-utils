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

import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.LogCapture;
import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static dev.nishisan.utils.ngrid.replication.CrashTestNode.LEADER;
import static dev.nishisan.utils.ngrid.replication.CrashTestNode.breakOpLog;
import static dev.nishisan.utils.ngrid.replication.CrashTestNode.crashImage;
import static dev.nishisan.utils.ngrid.replication.CrashTestNode.opLogDirectory;
import static dev.nishisan.utils.ngrid.replication.CrashTestNode.values;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.serveSyncRequest;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.syncRequests;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tópico cujo op-log não abre depois de uma queda (8.16.0): sem saber até onde ele numerou, o nó não aceita escrita
 * dele, não responde busca nem snapshot e não aplica o relay. Os outros tópicos seguem, e ele volta sozinho.
 *
 * <p>O obstáculo é um arquivo no lugar do diretório do op-log, que impede a abertura para qualquer usuário do sistema.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class OpLogOpenFailureTest {

    private static final String TOPIC = "queue:orders";
    private static final String OTHER_TOPIC = "queue:audit";
    private static final List<String> OLD = List.of("old-1", "old-2", "old-3", "old-4", "old-5");
    private static final String FAILED = "NGRID_OPLOG_OPEN_FAILED";
    private static final String RECOVERED = "NGRID_OPLOG_OPEN_RECOVERED";

    @TempDir
    Path root;

    @Test
    @DisplayName("Registrado depois da promoção, recusa só as próprias escritas até o op-log abrir")
    void topicoRegistradoDepoisDaPromocaoRecusaAteOOpLogAbrir() throws Exception {
        Path data = crashWithBlockedOpLog();
        try (LogCapture capture = LogCapture.attach();
                CrashTestNode restarted = new CrashTestNode(data).register(OTHER_TOPIC, List.of("t-1")).start()
                        .lead()) {
            restarted.register(TOPIC, OLD);

            for (int attempt = 1; attempt <= 3; attempt++) {
                assertEquals("The op-log of topic " + TOPIC + " does not open, write rejected",
                        refusal(restarted, "refused").getMessage());
            }
            restarted.write(OTHER_TOPIC, "t-2");
            assertEquals(List.of("t-1", "t-2"), restarted.state(OTHER_TOPIC));
            // A entrega do transporte de teste é síncrona: sem resposta agora, sem resposta nenhuma.
            restarted.sendFetch(TOPIC, 6L);
            assertEquals(List.of(), restarted.transport.sentOfType(MessageType.RELAY_STREAM_BATCH),
                    "uma resposta anunciaria um limite abaixo do que o seguidor já tem");
            restarted.sendSyncRequest(TOPIC);
            assertEquals(List.of(), restarted.transport.sentOfType(MessageType.SYNC_RESPONSE),
                    "o rótulo sairia abaixo do conteúdo");
            assertEquals(1, capture.count(Level.SEVERE, FAILED + " topic=" + TOPIC + " "), "um aviso por minuto");
            assertEquals(0, capture.countAny(RECOVERED));

            unblockOpLog(data);
            restarted.write(TOPIC, "new-1");

            RelayStreamBatchPayload batch = restarted.fetch(TOPIC, 4L);
            assertEquals(List.of("old-4", "old-5", "new-1"), values(batch));
            assertEquals(6L, batch.leaderHighWatermark());
            assertEquals(1, capture.count(Level.INFO, RECOVERED + " topic=" + TOPIC + " "));
            assertTrue(capture.contains(Level.WARNING, "NGRID_SEQUENCE_SEEDED_FROM_OPLOG topic=" + TOPIC + " "));
            List<String> expected = new ArrayList<>(OLD);
            expected.add("new-1");
            assertEquals(expected, restarted.state(TOPIC), "nenhuma escrita recusada foi aplicada");
        }
    }

    @Test
    @DisplayName("Não segura a liderança dos outros tópicos, e só volta a escrever depois de aplicar o próprio relay")
    void topicoComRelayPorDrenarNaoSeguraOsOutros() throws Exception {
        Path data = crashWithBlockedOpLog();
        RelayStore relay = new RelayStore(data.resolve("relay"), Duration.ofHours(1));
        NQueue<byte[]> left = relay.relayFor(TOPIC);
        for (byte[] frame : TopicHoldTestSupport.frames(TOPIC, 1L, CrashTestNode.FOLLOWER, 5, 7, "left-")) {
            left.offer(frame);
        }
        relay.close();
        try (CrashTestNode restarted = new CrashTestNode(data).register(TOPIC, OLD)
                .register(OTHER_TOPIC, List.of("t-1")).start().lead()) {
            restarted.write(OTHER_TOPIC, "t-2");
            assertEquals("The op-log of topic " + TOPIC + " does not open, write rejected",
                    refusal(restarted, "refused").getMessage());
            assertEquals(OLD, restarted.state(TOPIC), "sem o número, left-5 pareceria novo e duplicaria a operação 5");

            unblockOpLog(data);
            writeOnceDrained(restarted, "new-1");

            List<String> expected = new ArrayList<>(OLD);
            expected.addAll(List.of("left-6", "left-7", "new-1"));
            assertEquals(expected, restarted.state(TOPIC));
            RelayStreamBatchPayload batch = restarted.fetch(TOPIC, 6L);
            assertEquals(List.of("left-6", "left-7", "new-1"), values(batch));
            assertEquals(8L, batch.leaderHighWatermark());
        }
    }

    /** Sem dados de relay do tópico, a volta não arma bootstrap: só o op-log diz de onde seguir. */
    @Test
    @DisplayName("Seguidor não busca o tópico enquanto o op-log não abre, e depois busca a partir do que já tem")
    void seguidorSoBuscaDepoisQueOOpLogAbre() throws Exception {
        Path data = crash();
        for (String topic : List.of(TOPIC, OTHER_TOPIC)) {
            Files.delete(data.resolve("relay").resolve(RelayStore.dirName(topic)));
        }
        Path obstacle = breakOpLog(data, TOPIC);
        try (CrashTestNode follower = CrashTestNode.besideLeader(data).register(TOPIC, OLD)
                .register(OTHER_TOPIC, List.of("t-1")).start().follow(Map.of(TOPIC, 20L, OTHER_TOPIC, 20L))) {
            awaitCondition(() -> follower.fetchStarts(OTHER_TOPIC).size() >= 2, 20_000, "o outro tópico segue o líder");
            assertEquals(List.of(), follower.fetchStarts(TOPIC), "buscaria de novo as operações 4 e 5");

            Files.delete(obstacle);
            awaitCondition(() -> !follower.fetchStarts(TOPIC).isEmpty(), 10_000, "a busca volta sozinha");
            assertEquals(6L, follower.fetchStarts(TOPIC).get(0));
        }
    }

    /** Durante a instalação nada mais abre o op-log: se a própria virada não o der por aberto, nada o faz. */
    @Test
    @DisplayName("O snapshot que esvazia o op-log já consertado também dá o tópico por recuperado")
    void snapshotComOOpLogConsertadoRecuperaOTopico() throws Exception {
        Path data = crash();
        Path obstacle = breakOpLog(data, TOPIC);
        try (LogCapture capture = LogCapture.attach();
                CrashTestNode follower = CrashTestNode.besideLeader(data).register(TOPIC, OLD).start()) {
            AtomicInteger recoveredAtCutover = new AtomicInteger(-1);
            follower.handler(TOPIC).onCutover = () -> recoveredAtCutover.set(
                    capture.count(Level.INFO, RECOVERED + " topic=" + TOPIC + " "));
            follower.follow(Map.of(TOPIC, 20L));
            awaitCondition(() -> syncRequests(follower.transport, TOPIC) >= 1, 10_000, "a volta suja pede snapshot");
            assertEquals(1, capture.count(Level.SEVERE, FAILED + " topic=" + TOPIC + " "));

            Files.delete(obstacle);
            serveSyncRequest(follower.transport, LEADER, TOPIC, 1, 10L, List.of("s1"));

            awaitCondition(() -> follower.fetchStarts(TOPIC).contains(11L), 10_000, "segue o líder depois do snapshot");
            assertEquals(1, recoveredAtCutover.get());
            assertEquals(List.of("s1"), follower.state(TOPIC));
        }
    }

    /** Escreve quando o relay do tópico acabar; até lá, a única recusa aceitável é a de líder em sincronização. */
    private static void writeOnceDrained(CrashTestNode node, String value) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000L;
        while (true) {
            try {
                node.write(TOPIC, value);
                return;
            } catch (ExecutionException refused) {
                assertInstanceOf(LeaderSyncingException.class, refused.getCause());
                assertTrue(System.currentTimeMillis() < deadline, "o relay do tópico deve drenar depois do conserto");
                Thread.sleep(20);
            }
        }
    }

    private static Throwable refusal(CrashTestNode node, String value) {
        return assertThrows(ExecutionException.class, () -> node.write(TOPIC, value)).getCause();
    }

    /** Disco de uma queda com cinco operações no op-log e o contador gravado em 3. */
    private Path crash() throws Exception {
        Path before = root.resolve("before");
        Path after = root.resolve("after");
        try (CrashTestNode leader = new CrashTestNode(before).register(TOPIC, List.of())
                .register(OTHER_TOPIC, List.of()).start().lead()) {
            leader.write(TOPIC, OLD.toArray(String[]::new));
            leader.write(OTHER_TOPIC, "t-1");
            crashImage(before, after, Map.of(TOPIC, 3L, OTHER_TOPIC, 1L));
        }
        return after;
    }

    /** Como {@link #crash}, com um arquivo no lugar do diretório do op-log. */
    private Path crashWithBlockedOpLog() throws Exception {
        Path after = crash();
        Files.move(opLogDirectory(after, TOPIC), after.resolve("aside"));
        Files.createFile(opLogDirectory(after, TOPIC));
        return after;
    }

    private static void unblockOpLog(Path data) throws Exception {
        Files.delete(opLogDirectory(data, TOPIC));
        Files.move(data.resolve("aside"), opLogDirectory(data, TOPIC));
    }
}
