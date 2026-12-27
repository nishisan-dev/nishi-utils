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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.OperationStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.APPLIED;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.EVENTS;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.LOCAL;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.ORDERS;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.RIVAL;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Aviso de que a cópia instalada pode ter apagado escritas que este nó confirmou como líder
 * ({@code NGRID_SNAPSHOT_MAY_DISCARD_LOCAL_WRITES}). O número é um teto: conta o que a origem da cópia nunca disse
 * ter. Um nó que só estava atrasado instala a cópia em silêncio.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class SnapshotLocalWritesAtRiskTest {

    private static final String MARKER = "NGRID_SNAPSHOT_MAY_DISCARD_LOCAL_WRITES";
    /** Menor afinidade que o nó local: assume enquanto ele está parado e depois devolve a liderança. */
    private static final NodeId INTERIM = NodeId.of("bbb-interim");

    @TempDir
    Path tempDir;
    private ScheduledExecutorService scheduler;
    private WarningCapture logs;

    @BeforeEach
    void setUp() {
        scheduler = Executors.newScheduledThreadPool(2);
        logs = new WarningCapture();
    }

    @AfterEach
    void tearDown() {
        logs.close();
        scheduler.shutdownNow();
    }

    /**
     * O caso medido: o líder para com 3 escritas que o interino não buscou, o interino reocupa as sequências, o antigo
     * líder volta, alcança o interino pelo stream e instala a cópia da devolução, que está à frente dele.
     */
    @Test
    void copiaDaDevolucaoComFronteiraMaiorAvisaOTetoDoQueApagou() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false, true)) {
            node.awaitLeadership();
            node.connect(INTERIM, 10);
            node.write(ORDERS, 8);
            node.fetch(INTERIM, ORDERS, 10_001L, 5);
            node.fetch(INTERIM, ORDERS, 10_006L, 5); // diz que tem até 10005; a resposta a este não teve retorno
            node.follow(INTERIM);
            node.stream(INTERIM, ORDERS, 10_009, 10_015);

            node.beGrantedHandback(INTERIM, Map.of(ORDERS, 10_020L, EVENTS, 10_000L));
            long interimEpoch = node.coordinator.getTrackedLeaderEpoch();
            node.serveSnapshot(INTERIM, ORDERS, 1, 10_020L);

            assertEquals(List.of(MARKER + " node=" + LOCAL + " topic=" + ORDERS + " source=" + INTERIM
                    + " sourceEpoch=" + interimEpoch + " atMost=3 seq=[10006..10008] local=10015 installed=10020"
                    + " sourceReportedUpTo=10005 handback=true: at most 3 locally confirmed writes MAY have been"
                    + " discarded (upper bound, not a count; the actual number may be zero, since the source may hold"
                    + " writes it never confirmed to this node)"),
                    logs.markers());
            assertEquals(3L, node.manager.getLocalWritesDiscardedUpperBound());
            assertEquals(0L, node.manager.getDualLeaderYieldCount());
        }
    }

    @Test
    void seguidorSoAtrasadoInstalaACopiaEmSilencio() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertSilent(node);
        }
    }

    @Test
    void trocaNormalComSeguidorEmDiaNaoAvisaNaCopiaSeguinte() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 8);
            node.fetch(RIVAL, ORDERS, 10_001L, 5);
            node.fetch(RIVAL, ORDERS, 10_006L, 5);
            node.fetch(RIVAL, ORDERS, 10_009L, 5);
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertSilent(node);
        }
    }

    /**
     * O falso aviso conhecido: a troca foi limpa, mas a confirmação do último lote não teve quem a recebesse. Com a
     * origem em dia com este nó na troca, o teto passa do real pelo tamanho desse lote, e por nada mais.
     */
    @Test
    void trocaComEscritaAteOFimExcedeOPerdidoNoMaximoPorUmLote() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            ContinuousWriter writer = new ContinuousWriter(node);
            int maxBatch = 4;
            long reported = APPLIED;
            int served = 0;
            long deadline = System.currentTimeMillis() + 20_000;
            while (reported < APPLIED + 40 || served == 0) {
                assertTrue(System.currentTimeMillis() < deadline, "o seguidor não avançou");
                reported += served;
                served = node.fetch(RIVAL, ORDERS, reported + 1L, maxBatch);
            }
            node.follow(RIVAL);
            long confirmed = writer.awaitRefusal();

            node.installCopyBecauseBehind(RIVAL, ORDERS, 1_000_000L);

            assertEquals(1, logs.markers().size(), () -> "um aviso: " + logs.markers());
            Matcher line = Pattern.compile(" atMost=(\\d+) seq=\\[(\\d+)\\.\\.(\\d+)] .* sourceReportedUpTo=(\\d+) ")
                    .matcher(logs.markers().get(0));
            assertTrue(line.find(), logs.markers().get(0));
            long last = Long.parseLong(line.group(3));
            assertEquals(reported, Long.parseLong(line.group(4)));
            assertEquals(reported + 1L, Long.parseLong(line.group(2)));
            assertTrue(last >= APPLIED + confirmed, "nenhuma confirmada pode ficar de fora: " + line.group());
            long lost = last - (reported + served);
            long excess = Long.parseLong(line.group(1)) - lost;
            assertEquals(served, excess, "o excesso é o lote sem retorno");
            assertTrue(excess <= maxBatch);
        }
    }

    @Test
    void devolucaoLimpaComEscritaAteOFimNaoAvisaNaCopiaSeguinte() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false, true)) {
            node.awaitLeadership();
            node.connectRival();
            ContinuousWriter writer = new ContinuousWriter(node);
            awaitCondition(() -> writer.confirmed.get() >= 20L, 20_000, "a escrita não andou");
            node.handBackTo(RIVAL);
            writer.awaitRefusal();

            node.installCopyBecauseBehind(RIVAL, ORDERS, 1_000_000L);

            assertSilent(node);
        }
    }

    /**
     * A escrita passou pela checagem do congelamento antes do GRANT e só foi numerada depois: foi confirmada, e não
     * está na cópia que o candidato levou.
     */
    @Test
    void escritaConfirmadaAcimaDaCopiaEntregueAvisaNaCopiaSeguinte() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false, true)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 5);
            node.handBackTo(RIVAL, () -> {
                ReplicationResult late = node.emitAdmittedWrite(ORDERS, () -> { }).get(10, TimeUnit.SECONDS);
                assertEquals(OperationStatus.COMMITTED, late.status());
            });

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=1 seq=[10006..10006] ");
            assertEquals(1L, node.manager.getLocalWritesDiscardedUpperBound());
        }
    }

    /** Quem escreveu já recebeu sucesso quando a cópia entra: a escrita tem de estar no teto antes de confirmar. */
    @Test
    void escritaEntraNoTetoAntesDeSerConfirmada() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();

            node.emitAdmittedWrite(ORDERS, () -> {
                node.follow(RIVAL);
                node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);
            }).get(60, TimeUnit.SECONDS);

            assertOnlyMarker(" atMost=1 seq=[10001..10001] ");
        }
    }

    /** O seguidor caiu com um lote no caminho e volta com o cursor logo depois dele, que outro líder pode ter dado. */
    @Test
    void seguidorQueReconectaNaoConfirmaOLoteQueEstavaNoCaminho() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 4);
            node.fetch(RIVAL, ORDERS, 10_001L, 2);
            node.fetch(RIVAL, ORDERS, 10_003L, 2);
            node.connectRival();
            node.fetch(RIVAL, ORDERS, 10_005L, 2);
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=2 seq=[10003..10004] ", " sourceReportedUpTo=10002 ");
        }
    }

    @Test
    void seguidorQueCaiuNaoConfirmaOLoteQueEstavaNoCaminho() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 4);
            node.fetch(RIVAL, ORDERS, 10_001L, 4);
            node.manager.onPeerDisconnected(RIVAL);
            node.fetch(RIVAL, ORDERS, 10_005L, 2);
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=4 seq=[10001..10004] ", " sourceReportedUpTo=unknown ");
        }
    }

    /** Afirmar liderança basta: um líder não busca o stream de ninguém, então o cursor dele veio de outro lugar. */
    @Test
    void seguidorQueSeAfirmouLiderNaoConfirmaOLoteQueEstavaNoCaminho() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connect(INTERIM, 10);
            node.write(ORDERS, 4);
            node.fetch(INTERIM, ORDERS, 10_001L, 4);
            node.leaderHeartbeat(INTERIM, APPLIED, 0L);
            assertTrue(node.coordinator.isLeader(), "um par de menor afinidade não derruba o líder");
            node.fetch(INTERIM, ORDERS, 10_005L, 2);
            node.follow(INTERIM);

            node.installCopyBecauseBehind(INTERIM, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=4 seq=[10001..10004] ", " sourceReportedUpTo=unknown ");
        }
    }

    /** O seguidor compara a resposta da conferência e não a grava: ela não prova que ele tem a operação. */
    @Test
    void respostaDaConferenciaDeDivergenciaNaoConfirmaAEscrita() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 3);
            assertEquals(1, node.fetch(RIVAL, ORDERS, 10_003L, 1));
            assertEquals(0, node.fetch(RIVAL, ORDERS, 10_004L, 512));
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=3 seq=[10001..10003] ", " sourceReportedUpTo=unknown ");
        }
    }

    /** Com lote 1 a busca normal e a conferência são iguais no fio, e o rival aqui tem outra operação em 10003. */
    @Test
    void comLoteUmAConferenciaNaoBaixaOTeto() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false, false, 1)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 3);
            node.fetch(RIVAL, ORDERS, 10_004L, 1);
            assertEquals(1, node.fetch(RIVAL, ORDERS, 10_003L, 1));
            node.fetch(RIVAL, ORDERS, 10_004L, 1);
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=3 seq=[10001..10003] ", " sourceReportedUpTo=unknown ");
        }
    }

    /** O preço do caso acima: quem busca uma operação por vez recebeu tudo, e o teto conta tudo mesmo assim. */
    @Test
    void seguidorDeLoteUmNaoConfirmaNada() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false, false, 1)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 3);
            for (long from = 10_001L; from <= 10_004L; from++) {
                node.fetch(RIVAL, ORDERS, from, 1);
            }
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=3 seq=[10001..10003] ", " sourceReportedUpTo=unknown ");
        }
    }

    /** O heartbeat de um seguidor não diz nada sobre o lote a caminho. */
    @Test
    void heartbeatDeSeguidorNaoDesfazAConfirmacaoDoLote() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 3);
            node.fetch(RIVAL, ORDERS, 10_001L, 5);
            node.followerHeartbeat(RIVAL, 10L);
            node.fetch(RIVAL, ORDERS, 10_004L, 5);
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertSilent(node);
        }
    }

    @Test
    void doisEpisodiosContamCadaUmUmaVez() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 3);
            node.follow(RIVAL);
            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);
            assertOnlyMarker(" atMost=3 seq=[10001..10003] ", " sourceReportedUpTo=unknown ");

            node.loseRivalAndLeadAgain();
            node.write(ORDERS, 2);
            node.connectRival();
            node.follow(RIVAL);
            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_100L);

            assertEquals(2, logs.markers().size(), () -> "um aviso por episódio: " + logs.markers());
            assertTrue(logs.markers().get(1).contains(" atMost=2 seq=[10051..10052] "), logs.markers().get(1));
            assertEquals(5L, node.manager.getLocalWritesDiscardedUpperBound());
        }
    }

    @Test
    void reeleicaoGuardaOTetoPendenteSemDobrar() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            leadTwiceWithoutInstalling(node);
            node.write(ORDERS, 2);

            node.connectRival();
            node.follow(RIVAL);
            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=5 seq=[10001..10005] ", " sourceReportedUpTo=unknown ");
            assertEquals(5L, node.manager.getLocalWritesDiscardedUpperBound());
        }
    }

    @Test
    void depoisDaReeleicaoOTetoCaiQuandoOSeguidorBuscaAsEscritas() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            leadTwiceWithoutInstalling(node);
            node.fetch(RIVAL, ORDERS, 10_001L, 2);
            node.fetch(RIVAL, ORDERS, 10_003L, 10);

            node.connectRival();
            node.follow(RIVAL);
            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=1 seq=[10003..10003] ", " sourceReportedUpTo=10002 ");
        }
    }

    /** O lote ficou sem retorno no mandato 1; a posição igual, no mandato 2, pode ser de operações de outro líder. */
    @Test
    void loteDeMandatoAnteriorNaoEConfirmadoPorPedidoDoMandatoSeguinte() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 3);
            assertEquals(3, node.fetch(RIVAL, ORDERS, 10_001L, 10));
            node.follow(RIVAL);
            node.loseRivalAndLeadAgain();
            node.fetch(RIVAL, ORDERS, 10_004L, 10);

            node.connectRival();
            node.follow(RIVAL);
            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=3 seq=[10001..10003] ", " sourceReportedUpTo=unknown ");
        }
    }

    @Test
    void pedidoRecebidoSemLiderarNaoConta() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 3);
            node.fetch(RIVAL, ORDERS, 10_001L, 10);
            node.follow(RIVAL);
            node.fetch(RIVAL, ORDERS, 10_004L, 10);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertOnlyMarker(" atMost=3 seq=[10001..10003] ", " sourceReportedUpTo=unknown ");
        }
    }

    @Test
    void cessaoPorDoisLideresContaAsEscritasSoNaInstalacao() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 4);
            node.fetch(RIVAL, ORDERS, 10_001L, 2);
            node.fetch(RIVAL, ORDERS, 10_003L, 2);

            node.yieldToRival(0L);
            assertEquals(0L, node.manager.getLocalWritesDiscardedUpperBound(), "nada foi apagado ainda");
            node.serveSnapshot(RIVAL, ORDERS, 1, 10_050L);

            assertOnlyMarker(" atMost=2 seq=[10003..10004] local=10004 installed=10050 ",
                    " sourceReportedUpTo=10002 handback=false: ");
            assertEquals(2L, node.manager.getLocalWritesDiscardedUpperBound());
        }
    }

    @Test
    void seguidorQueEntrouPorCopiaDesteNoTemAsEscritasDele() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.connectRival();
            node.write(ORDERS, 6);
            node.serveCopyTo(RIVAL, ORDERS);
            node.fetch(RIVAL, ORDERS, 10_007L, 10); // retoma logo depois do rótulo: a cópia entrou
            node.follow(RIVAL);

            node.installCopyBecauseBehind(RIVAL, ORDERS, 10_050L);

            assertSilent(node);
        }
    }

    /** Três escritas que ninguém buscou, uma troca de líder sem cópia e a volta à liderança. */
    private static void leadTwiceWithoutInstalling(LeaderTermTestNode node) throws Exception {
        node.awaitLeadership();
        node.connectRival();
        node.write(ORDERS, 3);
        node.follow(RIVAL);
        node.loseRivalAndLeadAgain();
    }

    private void assertOnlyMarker(String... fragments) {
        assertEquals(1, logs.markers().size(), () -> "um aviso: " + logs.markers());
        String marker = logs.markers().get(0);
        for (String fragment : fragments) {
            assertTrue(marker.contains(fragment), () -> "faltou '" + fragment + "' em: " + marker);
        }
    }

    private void assertSilent(LeaderTermTestNode node) {
        assertEquals(List.of(), logs.markers());
        assertEquals(0L, node.manager.getLocalWritesDiscardedUpperBound());
    }

    /** Escreve sem parar, esperando cada confirmação, até o nó recusar. */
    private static final class ContinuousWriter {
        final AtomicLong confirmed = new AtomicLong();
        private final Thread thread;

        ContinuousWriter(LeaderTermTestNode node) {
            thread = new Thread(() -> {
                while (true) {
                    try {
                        node.replicate(ORDERS).get(10, TimeUnit.SECONDS);
                        confirmed.incrementAndGet();
                    } catch (LeaderSyncingException e) {
                        if (confirmed.get() > 0L) {
                            return; // congelado para devolver a liderança
                        }
                        Thread.onSpinWait(); // ainda no portão da promoção
                    } catch (RuntimeException | ExecutionException | InterruptedException
                            | TimeoutException e) {
                        return;
                    }
                }
            }, "continuous-writer");
            thread.setDaemon(true);
            thread.start();
        }

        long awaitRefusal() throws InterruptedException {
            thread.join(20_000);
            assertFalse(thread.isAlive(), "o nó deixou de liderar e continuou confirmando");
            return confirmed.get();
        }
    }

    /** Guarda as linhas do marcador emitidas pelo {@link ReplicationManager}. */
    private static final class WarningCapture extends Handler {
        private final Logger logger = Logger.getLogger(ReplicationManager.class.getName());
        private final List<String> markers = new CopyOnWriteArrayList<>();

        WarningCapture() {
            logger.addHandler(this);
        }

        List<String> markers() {
            return List.copyOf(markers);
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getMessage() != null && record.getMessage().startsWith(MARKER)) {
                markers.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
