/*
 *  Copyright (C) 2020-2025 Lucas Nishimura <lucas.nishimura at gmail.com>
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
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.LOCAL;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.ORDERS;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.RIVAL;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.syncRequests;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Seguidor que tem, na sua última sequência, uma operação diferente da do líder: avisa
 * ({@code NGRID_LEADER_DIVERGENCE}) e continua exatamente como estava, sem pedir cópia. O líder aqui responde como o da
 * 8.15, que não conhece a conferência.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LeaderDivergenceWarningTest {

    private static final NodeId THIRD = NodeId.of("ccc-third");
    /** Os líderes daqui nunca parecem atrás deste nó, para a liderança não ser disputada durante o teste. */
    private static final long LEADER_WATERMARK = 2L * LeaderTermTestNode.APPLIED + 100L;

    @TempDir
    Path tempDir;
    private ScheduledExecutorService scheduler;
    private final List<String> logs = new CopyOnWriteArrayList<>();
    private final Handler handler = new Handler() {
        @Override
        public void publish(LogRecord record) {
            if (record.getMessage() != null && record.getMessage().contains("NGRID_LEADER_DIVERGENCE")
                    && record.getMessage().contains(ORDERS)) {
                logs.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };
    private final Logger logger = Logger.getLogger(ReplicationManager.class.getName());

    @BeforeEach
    void setUp() {
        scheduler = Executors.newScheduledThreadPool(2);
        logger.addHandler(handler);
    }

    @AfterEach
    void tearDown() {
        logger.removeHandler(handler);
        scheduler.shutdownNow();
    }

    /** A época é a mesma dos dois lados: só o identificador da operação separa as linhagens. */
    @Test
    void exLiderComCaudaPropriaAvisaENaoPedeCopia() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            RelayEntry own = leadAndWrite(node, 3).get(2);
            node.follow(RIVAL, LEADER_WATERMARK);
            ScriptedLeader leader = new ScriptedLeader(node, RIVAL).produces(own.epoch(), 10_001, 10_006);

            leader.serveUntil(() -> node.manager.getLeaderDivergenceCount() == 1L
                    && frontier(node.manager, ORDERS) == 10_006L);

            assertEquals(List.of("NGRID_LEADER_DIVERGENCE node=" + LOCAL + " leader=" + RIVAL + " topic=" + ORDERS
                    + " seq=10003 localEpoch=" + own.epoch() + " leaderEpoch=" + own.epoch() + " localOperationId="
                    + own.operationId() + " leaderOperationId=" + leader.at(10_003L).operationId()
                    + " (the last operation this node held is not the one the leader holds at that sequence, so their"
                    + " contents differ. This check only warns: it changes nothing here)"), logs);
            assertNothingArmed(node);
        }
    }

    @Test
    void seguidorQueNuncaLiderouAvisaNaTrocaDeLider() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.follow(RIVAL, LEADER_WATERMARK);
            new ScriptedLeader(node, RIVAL).produces(2L, 10_001, 10_005)
                    .serveUntil(() -> frontier(node.manager, ORDERS) == 10_005L);
            logs.clear(); // a posição inicial, sem registro no log local, não é conferível

            node.connect(THIRD, 200);
            node.follow(THIRD, LEADER_WATERMARK);
            new ScriptedLeader(node, THIRD).produces(3L, 10_001, 10_007)
                    .serveUntil(() -> node.manager.getLeaderDivergenceCount() == 1L);

            assertEquals(1, logs.size(), logs::toString);
            assertEquals(1, logs.stream().filter(line -> line.contains(" leader=" + THIRD + " topic=" + ORDERS
                    + " seq=10005 ")).count(), logs::toString);
            assertNothingArmed(node);
        }
    }

    /** Mesma operação carimbada com outra época, como depois de uma convergência: é a mesma. */
    @Test
    void trocaLimpaConfereEmSilencio() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            List<RelayEntry> own = leadAndWrite(node, 3);
            node.follow(RIVAL, LEADER_WATERMARK);
            ScriptedLeader leader = new ScriptedLeader(node, RIVAL);
            for (RelayEntry entry : own) {
                leader.holds(new RelayEntry(entry.epoch() + 5L, entry.sequence(), ORDERS, entry.operationId(),
                        entry.payloadBytes()));
            }
            leader.produces(9L, 10_004, 10_008);

            leader.serveUntil(() -> leader.checksAnswered == 1 && frontier(node.manager, ORDERS) == 10_008L);
            leader.serveNormal(3);

            assertEquals(1, leader.checksAnswered, "uma vez por mandato");
            assertEquals(List.of(), logs);
            assertEquals(0L, node.manager.getLeaderDivergenceCount());
            assertNothingArmed(node);
        }
    }

    /** O líder acabou de instalar uma cópia: o log dele começa logo depois da última sequência deste nó. */
    @Test
    void liderComLogQueComecaDepoisNaoEConferivelENaoPedeCopia() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            leadAndWrite(node, 3);
            node.follow(RIVAL, LEADER_WATERMARK);
            ScriptedLeader leader = new ScriptedLeader(node, RIVAL).produces(9L, 10_004, 10_008);

            leader.serveUntil(() -> frontier(node.manager, ORDERS) == 10_008L);
            leader.serveNormal(3);

            assertEquals(0, leader.checksAnswered);
            assertEquals(1, logs.size(), logs::toString);
            assertEquals(1, logs.stream().filter(line -> line.contains("_UNVERIFIED ")
                    && line.contains(" seq=10003 reason=leaderPruned:")).count(), logs::toString);
            assertNothingArmed(node);
        }
    }

    @Test
    void liderDrenandoDeixaPendenteEDecideQuandoChegaNaSequencia() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            leadAndWrite(node, 3);
            node.follow(RIVAL, LEADER_WATERMARK);
            ScriptedLeader leader = new ScriptedLeader(node, RIVAL);
            leader.draining = true;
            leader.serveNormal(5);
            assertEquals(0, leader.checksAnswered);
            assertEquals(List.of(), logs);

            leader.draining = false;
            leader.produces(9L, 10_001, 10_004);
            leader.serveUntil(() -> node.manager.getLeaderDivergenceCount() == 1L);

            assertNothingArmed(node);
        }
    }

    /** Ao ceder, a busca só começa depois da cópia: sem o encerramento, a conferência abriria no rótulo dela. */
    @Test
    void noQueAcabouDeCopiarNaoConfereComAOrigemDaCopia() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.yieldToRival(0L);
            node.leaderHeartbeat(RIVAL, LEADER_WATERMARK, 0L);
            node.serveSnapshot(RIVAL, ORDERS, 1, 10_050L);
            ScriptedLeader leader = new ScriptedLeader(node, RIVAL).produces(9L, 10_040, 10_055);
            leader.ignoreEarlierRequests();

            leader.serveUntil(() -> frontier(node.manager, ORDERS) == 10_055L);
            leader.serveNormal(3);

            assertEquals(0, leader.checksAnswered);
            assertEquals(List.of(), logs);
        }
    }

    /** O que a conferência receber, ou não receber, não muda os pedidos normais, o cursor, as cópias nem o líder. */
    @Test
    void respostaDaConferenciaNaoMudaABuscaNormal() throws Exception {
        List<Long> withoutCheck = pull(CheckAnswer.NOT_ASKED);
        for (CheckAnswer answer : CheckAnswer.values()) {
            assertEquals(withoutCheck, pull(answer), () -> "pedidos normais com a conferência em " + answer);
        }
    }

    /** O líder responde à conferência depois de deixar de ser líder, e outra vez depois de voltar a ser. */
    @Test
    void respostaAtrasadaDeLiderAnteriorNaoArmaCopia() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            leadAndWrite(node, 3);
            node.follow(RIVAL, LEADER_WATERMARK);
            ScriptedLeader rival = new ScriptedLeader(node, RIVAL).produces(9L, 10_001, 10_003);
            rival.checkAnswer = CheckAnswer.NONE;
            rival.serveUntil(() -> rival.checksIgnored == 2);
            node.connect(THIRD, 200);
            node.follow(THIRD, LEADER_WATERMARK);
            rival.answerCheckWithNeedSnapshot(10_003L);
            assertNothingArmed(node);

            node.follow(RIVAL, LEADER_WATERMARK);
            rival.answerCheckWithNeedSnapshot(10_003L);

            assertNothingArmed(node);
            assertEquals(0L, node.manager.getLeaderDivergenceCount());
        }
    }

    /**
     * Um lote pedido ao líder no primeiro mandato chega no segundo, antes do primeiro pedido deste nó, e passa da
     * última sequência que o líder do meio deu. A comparação é nessa sequência, e não no fim do lote.
     */
    @Test
    void loteAtrasadoDoMesmoLiderNaoEscondeADivergencia() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            List<RelayEntry> own = leadAndWrite(node, 3);
            node.follow(RIVAL, LEADER_WATERMARK);
            ScriptedLeader rival = new ScriptedLeader(node, RIVAL);
            own.forEach(rival::holds);
            rival.serveUntil(() -> rival.checksAnswered == 1);
            node.connect(THIRD, 200);
            node.follow(THIRD, LEADER_WATERMARK);
            ScriptedLeader third = new ScriptedLeader(node, THIRD);
            own.forEach(third::holds);
            third.produces(7L, 10_004, 10_006)
                    .serveUntil(() -> third.checksAnswered == 1 && frontier(node.manager, ORDERS) == 10_006L);
            assertEquals(List.of(), logs);

            rival.produces(8L, 10_004, 10_020);
            rival.ignoreEarlierRequests();
            node.beforeManagerOnDemotion.set(() -> rival.serve(10_004L, 17));
            node.follow(RIVAL, LEADER_WATERMARK);
            node.beforeManagerOnDemotion.set(null);
            rival.serveUntil(() -> rival.checksAnswered == 2 && frontier(node.manager, ORDERS) == 10_020L);
            rival.serveNormal(3);

            assertEquals(1, logs.size(), logs::toString);
            assertEquals(1, logs.stream().filter(line -> line.startsWith("NGRID_LEADER_DIVERGENCE ")
                    && line.contains(" leader=" + RIVAL + " topic=" + ORDERS + " seq=10006 ")
                    && line.contains(" leaderOperationId=" + rival.at(10_006L).operationId() + " ")).count(),
                    logs::toString);
            assertEquals(1L, node.manager.getLeaderDivergenceCount());
            assertNothingArmed(node);
        }
    }

    @Test
    void paradaDoNoDizOQueFicouSemConferir() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            leadAndWrite(node, 3);
            node.follow(RIVAL, LEADER_WATERMARK);
            ScriptedLeader leader = new ScriptedLeader(node, RIVAL);
            leader.draining = true;
            leader.serveNormal(3);
            assertEquals(List.of(), logs);

            node.manager.stop();

            assertEquals(1, logs.size(), logs::toString);
            assertEquals(1, logs.stream().filter(line -> line.contains("_UNVERIFIED ")
                    && line.contains(" seq=10003 reason=leaderDraining:")).count(), logs::toString);
        }
    }

    private enum CheckAnswer { NOT_ASKED, SAME, DIFFERENT, NEED_SNAPSHOT, UNAVAILABLE, NONE }

    private List<Long> pull(CheckAnswer answer) throws Exception {
        Path dataDir = Files.createTempDirectory(tempDir, "pull");
        ScheduledExecutorService own = Executors.newScheduledThreadPool(2); // o nó o encerra ao fechar
        try (LeaderTermTestNode node = new LeaderTermTestNode(dataDir, own, false)) {
            List<RelayEntry> written = leadAndWrite(node, 3);
            node.follow(RIVAL, LEADER_WATERMARK);
            ScriptedLeader leader = new ScriptedLeader(node, RIVAL);
            leader.checkAnswer = answer;
            leader.maxPerBatch = 2;
            if (answer == CheckAnswer.DIFFERENT) {
                leader.produces(9L, 10_001, 10_003);
            } else if (answer != CheckAnswer.NOT_ASKED) {
                written.forEach(leader::holds);
            }
            leader.produces(9L, 10_004, 10_043);

            leader.serveUntil(() -> frontier(node.manager, ORDERS) == 10_043L);

            assertNothingArmed(node);
            assertEquals(10_043L, node.manager.getRelayStreamCursor(ORDERS));
            assertEquals(RIVAL, node.leader());
            assertEquals(answer == CheckAnswer.DIFFERENT ? 1L : 0L, node.manager.getLeaderDivergenceCount());
            assertEquals(answer == CheckAnswer.NOT_ASKED, leader.checksAnswered + leader.checksIgnored == 0);
            return leader.normalFrom.stream().filter(from -> from <= 10_043L).toList();
        }
    }

    /** Lidera, escreve e devolve as operações gravadas no próprio log, como um seguidor as receberia. */
    private static List<RelayEntry> leadAndWrite(LeaderTermTestNode node, int operations) throws Exception {
        node.awaitLeadership();
        node.connectRival();
        node.write(ORDERS, operations);
        assertEquals(operations, node.fetch(RIVAL, ORDERS, LeaderTermTestNode.APPLIED + 1L, operations + 1));
        List<ClusterMessage> sent = node.transport.sentOfType(MessageType.RELAY_STREAM_BATCH);
        return sent.get(sent.size() - 1).payload(RelayStreamBatchPayload.class).frames().stream()
                .map(RelayEntryCodec::decode).toList();
    }

    private static void assertNothingArmed(LeaderTermTestNode node) {
        assertEquals(0, syncRequests(node.transport, ORDERS), "nenhuma cópia pedida");
        assertFalse(status(node.manager, ORDERS).syncing());
        assertFalse(status(node.manager, ORDERS).relayPendingBootstrap(), "o nó continua elegível");
    }

    /** Responde aos pedidos de stream como {@code handleRelayStreamFetch} da 8.15, a partir de um log do teste. */
    private static final class ScriptedLeader {
        final List<Long> normalFrom = new ArrayList<>();
        private final LeaderTermTestNode node;
        private final NodeId id;
        private final TreeMap<Long, RelayEntry> log = new TreeMap<>();
        CheckAnswer checkAnswer = CheckAnswer.SAME;
        boolean draining;
        int maxPerBatch = Integer.MAX_VALUE;
        int checksAnswered;
        int checksIgnored;
        private int seen;

        ScriptedLeader(LeaderTermTestNode node, NodeId id) {
            this.node = node;
            this.id = id;
        }

        void holds(RelayEntry entry) {
            log.put(entry.sequence(), entry);
        }

        ScriptedLeader produces(long epoch, int first, int last) {
            TopicHoldTestSupport.frames(ORDERS, epoch, id, first, last, "r")
                    .forEach(frame -> holds(RelayEntryCodec.decode(frame)));
            return this;
        }

        RelayEntry at(long sequence) {
            return log.get(sequence);
        }

        void ignoreEarlierRequests() {
            seen = node.transport.sentOfType(MessageType.RELAY_STREAM_FETCH).size();
        }

        void serveUntil(BooleanSupplier done) throws InterruptedException {
            awaitCondition(() -> {
                servePending();
                return done.getAsBoolean();
            }, 20_000, "o seguidor não chegou ao estado esperado; pedidos: " + normalFrom + " avisos: "
                    + node.manager.getLeaderDivergenceCount());
        }

        /** Atende mais alguns pedidos normais, para dar chance a uma conferência indevida. */
        void serveNormal(int requests) throws InterruptedException {
            int target = normalFrom.size() + requests;
            serveUntil(() -> normalFrom.size() >= target);
        }

        void answerCheckWithNeedSnapshot(long sequence) {
            deliver(new RelayStreamBatchPayload(ORDERS, sequence, List.of(), sequence + 50L, sequence + 40L, true));
        }

        private void servePending() {
            List<ClusterMessage> requests = node.transport.sentOfType(MessageType.RELAY_STREAM_FETCH);
            for (; seen < requests.size(); seen++) {
                RelayStreamFetchPayload request = requests.get(seen).payload(RelayStreamFetchPayload.class);
                if (!id.equals(requests.get(seen).destination()) || !ORDERS.equals(request.topic())) {
                    continue;
                }
                if (request.maxBatch() == 1) {
                    serveCheck(request.fromSequence());
                } else {
                    normalFrom.add(request.fromSequence());
                    serve(request.fromSequence(), Math.min(maxPerBatch, request.maxBatch()));
                }
            }
        }

        private void serveCheck(long from) {
            if (checkAnswer == CheckAnswer.NONE) {
                checksIgnored++;
                return;
            }
            checksAnswered++;
            if (checkAnswer == CheckAnswer.NEED_SNAPSHOT) {
                answerCheckWithNeedSnapshot(from);
            } else if (checkAnswer == CheckAnswer.UNAVAILABLE) {
                deliver(new RelayStreamBatchPayload(ORDERS, from, List.of(), -1L, -1L, false, true));
            } else {
                serve(from, 1);
            }
        }

        private void serve(long requested, int maxBatch) {
            long from = Math.max(1L, requested);
            List<byte[]> frames = new ArrayList<>();
            for (long next = from; frames.size() < maxBatch && log.containsKey(next); next++) {
                frames.add(RelayEntryCodec.encode(log.get(next)));
            }
            long oldest = log.isEmpty() ? -1L : log.firstKey();
            long hwm = draining ? -1L : log.isEmpty() ? 0L : log.lastKey();
            deliver(new RelayStreamBatchPayload(ORDERS, from, frames, hwm, oldest,
                    frames.isEmpty() && oldest > 0L && from < oldest));
        }

        private void deliver(RelayStreamBatchPayload batch) {
            node.transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", id, LOCAL, batch));
        }
    }
}
