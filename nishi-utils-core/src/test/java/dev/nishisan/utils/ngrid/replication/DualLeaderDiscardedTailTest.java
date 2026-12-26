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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.EVENTS;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.LOCAL;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.ORDERS;
import static dev.nishisan.utils.ngrid.replication.LeaderTermTestNode.RIVAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sinal do que o perdedor de uma resolução de dois líderes descarta: a linha
 * {@code NGRID_DUAL_LEADER_TAIL_DISCARDED} e o contador de cessões do {@link ReplicationManager}. O número é um limite
 * superior do que o nó gravou no mandato cedido; aqui ele é conferido contra o que o teste escreveu.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class DualLeaderDiscardedTailTest {

    private static final Pattern MARKER = Pattern.compile(
            "NGRID_DUAL_LEADER_TAIL_DISCARDED node=(\\S+) rival=(\\S+) epoch=(\\d+) discarded(<=|=)(\\d+)"
                    + " topics=(\\d+) \\[(.*)]: (.*)");

    @TempDir
    Path tempDir;
    private ScheduledExecutorService scheduler;
    private LogCapture logs;

    @BeforeEach
    void setUp() {
        scheduler = Executors.newScheduledThreadPool(2);
        logs = new LogCapture();
    }

    @AfterEach
    void tearDown() {
        logs.close();
        scheduler.shutdownNow();
    }

    @Test
    void cessaoComEscritaDizContagemEFaixaDeCadaTopico() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            long termEpoch = node.coordinator.getLeaderEpoch();
            node.write(ORDERS, 3);
            node.write(EVENTS, 5);

            // O rival chega com época maior, que o nó adota antes de ceder: a linha diz a do mandato.
            node.yieldToRival(termEpoch + 7);

            Marker marker = logs.onlyMarker();
            assertEquals(LOCAL.value(), marker.node());
            assertEquals(RIVAL.value(), marker.rival());
            assertEquals(termEpoch, marker.epoch());
            assertEquals("<=", marker.operator(), "contagem positiva sai como limite superior, nunca como exata");
            assertEquals(8L, marker.discarded());
            assertEquals("queue:events<=5 seq=10001..10005, map:orders<=3 seq=10001..10003", marker.topics());
            assertEquals(1L, node.manager.getDualLeaderYieldCount());
            assertEquals("at most 8 locally confirmed writes MAY be discarded (upper bound, not a count; the actual"
                    + " number may be zero, since the rival may already hold them)", marker.explanation());
            assertEquals(0L, node.manager.getLocalWritesDiscardedUpperBound(),
                    "as operações só entram no acumulado quando a cópia do rival é instalada");
            // As linhas de que a operação já depende continuam saindo.
            assertEquals(1, logs.count("Dual-leader yield: topics "));
        }
    }

    @Test
    void cessaoSemEscritaNoMandatoDizZero() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();

            node.yieldToRival(0L);

            Marker marker = logs.onlyMarker();
            assertEquals("=", marker.operator());
            assertEquals(0L, marker.discarded());
            assertEquals("", marker.topics());
            assertEquals(1L, node.manager.getDualLeaderYieldCount(), "cedeu sem perda, mas cedeu");
            assertEquals(0L, node.manager.getLocalWritesDiscardedUpperBound());
        }
    }

    @Test
    void segundoMandatoNaoSomaOPrimeiroNaLinhaEOAcumuladoContaCadaEscritaUmaVez() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.write(ORDERS, 4);
            node.yieldToRival(0L);
            assertEquals(4L, logs.onlyMarker().discarded());

            node.loseRivalAndLeadAgain();
            node.write(ORDERS, 2);
            node.write(EVENTS, 1);
            node.yieldToRival(0L);

            List<Marker> markers = logs.markers();
            assertEquals(2, markers.size(), "uma linha por cessão: " + markers);
            assertEquals(3L, markers.get(1).discarded());
            assertEquals("map:orders<=2 seq=10005..10006, queue:events<=1 seq=10001..10001", markers.get(1).topics());
            assertTrue(markers.get(1).epoch() > markers.get(0).epoch(), "épocas de mandatos distintos: " + markers);
            assertEquals(2L, node.manager.getDualLeaderYieldCount());

            // A primeira cessão não chegou a instalar cópia nenhuma: as escritas dela só somem agora, com as outras.
            node.serveSnapshot(RIVAL, ORDERS, 1, 10_020L);
            node.serveSnapshot(RIVAL, EVENTS, 1, 10_020L);
            assertEquals(7L, node.manager.getLocalWritesDiscardedUpperBound());
        }
    }

    @Test
    void mandatoEncerradoSemCessaoNaoGeraLinhaNemEntraNaSeguinte() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.write(ORDERS, 6);
            node.connectRival();
            node.coordinator.acceptHandbackWinner(RIVAL, node.coordinator.getLeaderEpoch() + 1);
            assertFalse(node.coordinator.isLeader());
            assertEquals(List.of(), logs.markers(), "devolução combinada não é cessão por dois líderes");
            assertEquals(0L, node.manager.getDualLeaderYieldCount());

            node.loseRivalAndLeadAgain();
            node.write(EVENTS, 2);
            node.yieldToRival(0L);

            assertEquals("queue:events<=2 seq=10001..10002", logs.onlyMarker().topics());
        }
    }

    @Test
    void trocaCombinadaDepoisDeUmaCessaoNaoContaComoCessao() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.write(ORDERS, 4);
            node.yieldToRival(0L);
            node.loseRivalAndLeadAgain();
            node.write(ORDERS, 2);

            node.connectRival();
            node.follow(RIVAL);

            assertEquals("map:orders<=4 seq=10001..10004", logs.onlyMarker().topics());
            assertEquals(1L, node.manager.getDualLeaderYieldCount());
        }
    }

    @Test
    void escritaRecusadaPorFalhaNoOpLogNaoEntraNaContagem() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.write(ORDERS, 1);
            node.failEncoding.set(true);
            assertThrows(Exception.class, () -> node.replicate(ORDERS).get(10, TimeUnit.SECONDS));
            node.failEncoding.set(false);
            node.write(ORDERS, 1);

            node.yieldToRival(0L);

            assertEquals("map:orders<=2 seq=10001..10002", logs.onlyMarker().topics());
        }
    }

    /** Entre o início da cessão e a troca do líder o nó ainda responde como líder e ainda confirma escrita. */
    @Test
    void escritaConfirmadaDepoisDeACessaoComecarEntraNaContagem() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, false)) {
            node.awaitLeadership();
            node.write(ORDERS, 1);
            AtomicReference<Throwable> lateWriteFailure = new AtomicReference<>();
            AtomicLong lateWrites = new AtomicLong();
            logs.onMessage("Dual-leader yield: topics ", () -> {
                Thread writer = new Thread(() -> {
                    try {
                        node.replicate(ORDERS).get(10, TimeUnit.SECONDS);
                        lateWrites.incrementAndGet();
                    } catch (Exception e) {
                        lateWriteFailure.set(e);
                    }
                });
                writer.start();
                try {
                    writer.join(15_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            node.yieldToRival(0L);

            assertEquals(1L, lateWrites.get(), "a escrita deveria ter sido confirmada: " + lateWriteFailure.get());
            assertEquals("map:orders<=2 seq=10001..10002", logs.onlyMarker().topics());
        }
    }

    /** Por que o número é limite superior: conta o que está no op-log, mesmo sem confirmação ao chamador. */
    @Test
    void escritaAindaNaoConfirmadaEntraNoLimiteSuperior() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, true)) {
            node.awaitLeadership();
            node.write(ORDERS, 2);
            CountDownLatch release = new CountDownLatch(1);
            node.applyGate.set(release);
            try {
                CompletableFuture<ReplicationResult> unconfirmed = node.replicate(ORDERS);

                node.yieldToRival(0L);

                assertThrows(Exception.class, () -> unconfirmed.get(10, TimeUnit.SECONDS));
                assertEquals("map:orders<=3 seq=10001..10003", logs.onlyMarker().topics());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void comEscritaConcorrenteAContagemNuncaFicaAbaixoDasConfirmacoes() throws Exception {
        try (LeaderTermTestNode node = new LeaderTermTestNode(tempDir, scheduler, true)) {
            AtomicLong confirmed = new AtomicLong();
            AtomicLong confirmedBeforeYield = new AtomicLong(-1L);
            node.awaitLeadership();
            node.write(ORDERS, 1);
            confirmed.incrementAndGet();
            // Registrado antes do ReplicationManager, então roda antes dele na mesma troca de líder.
            node.beforeManagerOnDemotion.set(() -> confirmedBeforeYield.compareAndSet(-1L, confirmed.get()));

            AtomicBoolean stop = new AtomicBoolean();
            List<Thread> writers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                String topic = i % 2 == 0 ? ORDERS : EVENTS;
                Thread writer = new Thread(() -> {
                    while (!stop.get()) {
                        try {
                            node.replicate(topic).whenComplete((result, failure) -> {
                                if (failure == null) {
                                    confirmed.incrementAndGet();
                                }
                            }).get(10, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            // Recusada: o nó deixou de liderar no meio da carga.
                            Thread.onSpinWait();
                        }
                    }
                });
                writer.start();
                writers.add(writer);
            }
            try {
                long deadline = System.currentTimeMillis() + 20_000;
                while (confirmed.get() < 200 && System.currentTimeMillis() < deadline) {
                    Thread.sleep(5);
                }
                node.yieldToRival(0L);
            } finally {
                stop.set(true);
                for (Thread writer : writers) {
                    writer.join(20_000);
                }
            }

            Marker marker = logs.onlyMarker();
            assertTrue(confirmedBeforeYield.get() >= 200, "a carga não chegou a rodar: " + confirmedBeforeYield);
            assertTrue(marker.discarded() >= confirmedBeforeYield.get(), "contou " + marker.discarded()
                    + ", mas " + confirmedBeforeYield + " já estavam confirmadas antes da cessão");
        }
    }

    // ---- apoio ----

    private record Marker(String node, String rival, long epoch, String operator, long discarded, String topics,
                          String explanation) {
    }

    /** Captura o log do ReplicationManager; a ação registrada roda na própria thread que loga. */
    private static final class LogCapture extends Handler {
        private final Logger logger = Logger.getLogger(ReplicationManager.class.getName());
        private final List<String> messages = new CopyOnWriteArrayList<>();
        private volatile String triggerPrefix;
        private volatile Runnable triggerAction;

        LogCapture() {
            setLevel(Level.WARNING);
            logger.addHandler(this);
        }

        void onMessage(String prefix, Runnable action) {
            triggerAction = action;
            triggerPrefix = prefix;
        }

        long count(String prefix) {
            return messages.stream().filter(message -> message.startsWith(prefix)).count();
        }

        List<Marker> markers() {
            List<Marker> markers = new ArrayList<>();
            for (String message : messages) {
                if (message.contains("NGRID_DUAL_LEADER_TAIL_DISCARDED")) {
                    Matcher matcher = MARKER.matcher(message);
                    assertTrue(matcher.matches(), "linha fora do formato: " + message);
                    markers.add(new Marker(matcher.group(1), matcher.group(2), Long.parseLong(matcher.group(3)),
                            matcher.group(4), Long.parseLong(matcher.group(5)), matcher.group(7),
                            matcher.group(8)));
                }
            }
            return markers;
        }

        Marker onlyMarker() {
            List<Marker> markers = markers();
            assertEquals(1, markers.size(), "esperada uma única linha de descarte: " + markers);
            return markers.get(0);
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel().intValue() < Level.WARNING.intValue() || record.getMessage() == null) {
                return;
            }
            messages.add(record.getMessage());
            String prefix = triggerPrefix;
            if (prefix != null && record.getMessage().startsWith(prefix)) {
                triggerPrefix = null;
                triggerAction.run();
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
