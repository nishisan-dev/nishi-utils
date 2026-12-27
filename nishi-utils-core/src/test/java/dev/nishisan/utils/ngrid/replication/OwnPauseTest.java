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

import dev.nishisan.utils.ngrid.cluster.coordination.LeaseExpiredException;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.HELD;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.HOLD_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.INTERVAL_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.TIMEOUT_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.WAS_PAUSED;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O nó percebe a própria parada (8.16.0): parado por mais que o prazo de batimento, já foi substituído. Ao acordar, não
 * afirma liderança, não aceita escrita e não se elege até ouvir os pares de novo. A parada é simulada segurando o
 * agendador, que ao ser solto dispara de uma vez os batimentos vencidos, como no processo real.
 */
@Timeout(60)
class OwnPauseTest {

    private static final NodeInfo LOCAL = new NodeInfo(NodeId.of("pause-local"), "127.0.0.1", 1, Set.of(), 100);
    private static final NodeInfo SUBSTITUTE = new NodeInfo(NodeId.of("pause-substitute"), "127.0.0.1", 2, Set.of(), 50);
    private static final NodeInfo THIRD = new NodeInfo(NodeId.of("pause-third"), "127.0.0.1", 3, Set.of(), 10);
    /** Acima de qualquer parada daqui: o que se prova é a percepção da parada, não o vencimento do lease. */
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final long LONG_PAUSE_MS = TIMEOUT_MS + 6L * INTERVAL_MS;
    private static final String TOPIC = "map:pause";
    private static final String OTHER_TOPIC = "map:pause-other";

    @TempDir
    Path directory;

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable closeable : closeables) {
            closeable.close();
        }
    }

    @Test
    void nenhumBatimentoDaRajadaAfirmaOMandatoAntigoEOInterinoNaoCede() throws Exception {
        CoordinatorHarness node = leader();
        long oldEpoch = node.coordinator.getLeaderEpoch();
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(LONG_PAUSE_MS);
            node.transport.clearSent();
        }
        Thread.sleep(INTERVAL_MS);
        List<ClusterMessage> burst = node.transport.sentOfType(MessageType.HEARTBEAT);
        assertTrue(burst.size() >= 5, "a parada deveria ter acumulado batimentos: " + burst.size());
        for (ClusterMessage heartbeat : burst) {
            assertFalse(heartbeat.payload(HeartbeatPayload.class).leader(), "a rajada afirmou liderança");
        }
        assertFalse(node.coordinator.isLeader());
        assertEquals(1, node.count(WAS_PAUSED), "uma parada, um aviso");
        assertEquals(1, node.count(HELD), "a rajada não rearma a segura");

        CoordinatorHarness interim = substitute(oldEpoch + 1L);
        burst.forEach(interim.transport::deliver);
        assertTrue(interim.coordinator.isLeader(), "o interino cedeu a quem acordou");

        // No máximo um batimento já estava saindo quando a parada começou, montado ainda como líder. Sozinho não basta.
        CoordinatorHarness other = substitute(oldEpoch + 1L);
        other.hearLate(LOCAL, true, 10L, oldEpoch, LONG_PAUSE_MS);
        burst.forEach(other.transport::deliver);
        assertTrue(other.coordinator.isLeader(), "um batimento preso no envio fez o interino ceder");
    }

    @Test
    void batimentoMontadoAoAcordarNaoAfirmaLideranca() throws Exception {
        CoordinatorHarness node = leader();
        long oldEpoch = node.coordinator.getLeaderEpoch();
        CountDownLatch built = new CountDownLatch(1);
        node.whileBuildingHeartbeat.set(() -> {
            node.transport.clearSent();
            try {
                Thread.sleep(LONG_PAUSE_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            built.countDown();
        });
        assertTrue(built.await(10, TimeUnit.SECONDS));
        await(() -> !node.coordinator.isLeader(), "o batimento seguinte percebe a parada");
        assertTrue(node.transport.sentOfType(MessageType.HEARTBEAT).stream()
                .map(heartbeat -> heartbeat.payload(HeartbeatPayload.class))
                .noneMatch(payload -> payload.leader() && payload.leaderEpoch() == oldEpoch));
    }

    @Test
    void quemAcordouRecusaEscritaAntesMesmoDeDescer() throws Exception {
        CoordinatorHarness node = leader();
        AtomicInteger applies = new AtomicInteger();
        ReplicationManager manager = new ReplicationManager(node.transport, node.coordinator,
                ReplicationConfig.builder(1).strictConsistency(false)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(Duration.ofSeconds(5))
                        .dataDirectory(directory).build());
        closeables.add(0, manager);
        ReplicationHandler handler = new ReplicationHandler() {
            @Override
            public void apply(UUID operationId, Object payload) {
                applies.incrementAndGet();
            }

            @Override
            public byte[] encodePayload(Object payload) {
                return payload.toString().getBytes(StandardCharsets.UTF_8);
            }
        };
        manager.registerHandler(TOPIC, handler);
        manager.registerHandler(OTHER_TOPIC, handler);
        manager.start();
        await(() -> node.coordinator.isLeader() && !manager.isLeaderSyncing(), "deve servir");
        manager.replicate(TOPIC, "antes").get(5, TimeUnit.SECONDS);
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(LONG_PAUSE_MS);
            assertTrue(node.coordinator.isLeader(), "ainda não desceu: quem recusa é o portão");
            assertFalse(node.coordinator.hasValidLease());
            // Escrita do próprio nó, não um pedido de fora: é a primeira coisa que um serviço embutido grava ao acordar.
            for (String topic : List.of(TOPIC, OTHER_TOPIC)) {
                assertThrows(LeaseExpiredException.class, () -> manager.replicate(topic, "depois"));
            }
        }
        Thread.sleep(INTERVAL_MS);
        assertEquals(1, applies.get(), "nada foi gravado");
    }

    @Test
    void seguidorQueParouNaoSeElegeComAFilaNemAntesNemDepoisDePerceber() throws Exception {
        CoordinatorHarness node = harness(LOCAL, false, SUBSTITUTE, THIRD);
        node.coordinator.setAffinityHandbackMode(true);
        node.start();
        node.say(THIRD, true, 10L, 5L);
        node.say(SUBSTITUTE, false, 10L, 5L);
        await(() -> follows(node, THIRD), "deve seguir quem lidera");
        long started = System.nanoTime();
        try (AutoCloseable ignored = node.stall()) {
            node.silence(SUBSTITUTE, THIRD);
            Thread.sleep(LONG_PAUSE_MS);
            // Ao acordar, a fila chega antes da varredura e do batimento: o líder antigo saiu, o novo ainda não assumiu.
            node.depart(THIRD);
            node.hearLate(SUBSTITUTE, false, 9L, 5L, 2L);
            assertFalse(node.ledSince(started), "elegeu-se antes de perceber que tinha parado");
        }
        await(() -> node.count(WAS_PAUSED) == 1, "deve perceber a parada");
        node.hearLate(SUBSTITUTE, false, 10L, 5L, 1L);
        assertFalse(node.ledSince(started), "elegeu-se com a fila depois de perceber a parada");
        node.say(SUBSTITUTE, true, 10L, 6L);
        Thread.sleep(HOLD_MS + INTERVAL_MS);
        assertFalse(node.ledSince(started));
        assertTrue(follows(node, SUBSTITUTE));
    }

    @Test
    void paradaMenorQueOPrazoNaoMudaNada() throws Exception {
        CoordinatorHarness node = leader();
        long epoch = node.coordinator.getLeaderEpoch();
        long started = System.nanoTime();
        for (int pause = 0; pause < 3; pause++) {
            try (AutoCloseable ignored = node.stall()) {
                Thread.sleep(TIMEOUT_MS / 2L);
                assertTrue(node.coordinator.hasValidLease(), "a escrita continua aceita");
            }
            Thread.sleep(2L * INTERVAL_MS);
        }
        assertTrue(node.coordinator.isLeader());
        assertEquals(epoch, node.coordinator.getLeaderEpoch());
        assertTrue(node.views.stream().noneMatch(view -> view.atNanos() > started), "a liderança não mudou");
        assertEquals(0, node.count(WAS_PAUSED));
        assertEquals(0, node.count(HELD));
    }

    @Test
    void suspensaoQueSoORelogioDeParedeViuTambemEParada() throws Exception {
        CoordinatorHarness node = leader();
        try (AutoCloseable ignored = node.stall()) {
            node.moveWallClock(LONG_PAUSE_MS);
            assertTrue(node.coordinator.isLeader(), "ainda não desceu: quem recusa é o portão");
            assertFalse(node.coordinator.hasValidLease());
        }
        await(() -> node.count(HELD) == 1, "deve descer ao voltar");
        assertFalse(node.coordinator.isLeader());
        assertEquals(1, node.count(WAS_PAUSED));
    }

    @Test
    void paradaComORelogioDeParedeAtrasadoAindaEParada() throws Exception {
        CoordinatorHarness node = leader();
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(LONG_PAUSE_MS);
            node.moveWallClock(-LONG_PAUSE_MS);
            assertTrue(node.coordinator.isLeader(), "ainda não desceu: quem recusa é o portão");
            assertFalse(node.coordinator.hasValidLease(), "o relógio de parede escondeu a parada");
        }
        await(() -> node.count(WAS_PAUSED) == 1, "deve perceber a parada pelo relógio monotônico");
        await(() -> !node.coordinator.isLeader(), "deve descer ao acordar");
    }

    @Test
    void relogioDeParedeAtrasadoNaoEParada() throws Exception {
        CoordinatorHarness node = leader();
        long epoch = node.coordinator.getLeaderEpoch();
        try (AutoCloseable ignored = node.stall()) {
            node.moveWallClock(-LONG_PAUSE_MS);
            assertTrue(node.coordinator.hasValidLease());
        }
        Thread.sleep(2L * INTERVAL_MS);
        assertTrue(node.coordinator.isLeader());
        assertEquals(epoch, node.coordinator.getLeaderEpoch());
        assertEquals(0, node.count(WAS_PAUSED));
    }

    @Test
    void erroNaDescidaNaoCancelaOBatimento() throws Exception {
        CoordinatorHarness node = leader();
        AtomicInteger thrown = new AtomicInteger();
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(LONG_PAUSE_MS);
            node.onCoordinatorLog = message -> {
                if (message.startsWith("Leader stepped down") && thrown.getAndIncrement() == 0) {
                    throw new OutOfMemoryError("simulado na descida");
                }
            };
        }
        await(() -> node.count(WAS_PAUSED) == 2, "o batimento seguinte deve rodar e tratar a mesma parada");
        assertEquals(1, thrown.get(), "o erro deveria ter saído da descida");
        await(() -> node.coordinator.isLeader(), "sem substituto, volta a liderar");
        node.transport.clearSent();
        await(() -> node.transport.sentOfType(MessageType.HEARTBEAT).size() >= 5, "o batimento parou");
    }

    /** O coordenador consulta o nó local entre um passo e outro: em nenhum deles o portão pode reabrir antes da descida. */
    @Test
    void oTempoDoBatimentoSoEGravadoDepoisDaDescida() throws Exception {
        CoordinatorHarness node = leader();
        int views = node.views.size();
        ThreadLocal<Boolean> probing = ThreadLocal.withInitial(() -> false);
        AtomicInteger probes = new AtomicInteger();
        AtomicInteger served = new AtomicInteger();
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(LONG_PAUSE_MS);
            node.transport.onLocal = () -> {
                if (probing.get() || node.views.size() != views) {
                    return; // a própria consulta, ou já desceu
                }
                probing.set(true);
                try {
                    probes.incrementAndGet();
                    if (node.coordinator.hasValidLease()) {
                        served.incrementAndGet();
                    }
                } finally {
                    probing.set(false);
                }
            };
        }
        await(() -> !node.coordinator.isLeader(), "deve descer ao acordar");
        node.transport.onLocal = null;
        assertTrue(probes.get() > 0, "a descida deveria ter consultado o nó local");
        assertEquals(0, served.get(), "o nó voltou a dizer que serve antes de descer");
    }

    @Test
    void quemNaoPodeLiderarNaoAnunciaASegura() throws Exception {
        NodeInfo ineligible = new NodeInfo(NodeId.of("pause-ineligible"), "127.0.0.1", 4,
                Set.of(NodeInfo.ROLE_LEADER_INELIGIBLE), 100);
        CoordinatorHarness node = harness(ineligible, false, SUBSTITUTE, THIRD).start();
        node.say(SUBSTITUTE, true, 10L, 5L);
        node.say(THIRD, false, 10L, 5L);
        await(() -> follows(node, SUBSTITUTE), "deve seguir quem lidera");
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(LONG_PAUSE_MS);
        }
        await(() -> node.count(WAS_PAUSED) == 1, "deve perceber a parada");
        Thread.sleep(INTERVAL_MS);
        assertEquals(0, node.count(HELD), "ele nunca se elege: não há o que segurar");
    }

    @Test
    void parQueAcordaSegueQuemAssumiuOuVoltaALiderar() throws Exception {
        CoordinatorHarness replaced = harness(LOCAL, true, SUBSTITUTE);
        replaced.coordinator.setAffinityHandbackMode(true);
        pauseLeader(replaced.start());
        replaced.say(SUBSTITUTE, true, 10L, 9L);
        Thread.sleep(HOLD_MS + INTERVAL_MS);
        assertTrue(follows(replaced, SUBSTITUTE), "o par assumiu: a volta é pela devolução");

        CoordinatorHarness alone = harness(LOCAL, true, SUBSTITUTE);
        pauseLeader(alone.start());
        long woke = System.nanoTime();
        await(() -> alone.coordinator.isLeader(), "sem o par, volta a liderar");
        assertTrue(CoordinatorHarness.millisSince(woke) < HOLD_MS + 2L * INTERVAL_MS);
    }

    @Test
    void todosPararemJuntosCustaSoASegura() throws Exception {
        CoordinatorHarness[] cluster = {harness(LOCAL, false, SUBSTITUTE, THIRD), harness(SUBSTITUTE, false, LOCAL, THIRD),
                harness(THIRD, false, LOCAL, SUBSTITUTE)};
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
        await(() -> agreeOn(cluster, LOCAL), "o de maior afinidade deve liderar");
        List<AutoCloseable> stalls = new ArrayList<>();
        for (CoordinatorHarness node : cluster) {
            stalls.add(node.stall());
        }
        Thread.sleep(LONG_PAUSE_MS);
        for (AutoCloseable stall : stalls) {
            stall.close();
        }
        long woke = System.nanoTime();
        await(() -> !cluster[0].coordinator.isLeader(), "o líder que parou deve descer");
        await(() -> agreeOn(cluster, LOCAL), "o de maior afinidade deve voltar a liderar");
        long tookMs = CoordinatorHarness.millisSince(woke);
        assertTrue(tookMs < HOLD_MS + 2L * INTERVAL_MS, "levou " + tookMs + " ms");
        assertFalse(cluster[1].ledSince(woke) || cluster[2].ledSince(woke), "ninguém disputa enquanto todos esperam");
    }

    // ------------------------------------------------------------------ apoio

    private CoordinatorHarness harness(NodeInfo local, boolean pairMode, NodeInfo... peers) {
        CoordinatorHarness node = new CoordinatorHarness(local, pairMode, LEASE, peers);
        closeables.add(node);
        return node;
    }

    private CoordinatorHarness leader() throws Exception {
        CoordinatorHarness node = harness(LOCAL, false, SUBSTITUTE, THIRD).start();
        node.say(SUBSTITUTE, false, 0L, 1L);
        node.say(THIRD, false, 0L, 1L);
        await(() -> node.coordinator.isLeader(), "deve liderar");
        return node;
    }

    /** O interino, em mandato mais novo que o de quem parou. */
    private CoordinatorHarness substitute(long epoch) throws Exception {
        CoordinatorHarness node = harness(SUBSTITUTE, false, THIRD);
        node.coordinator.setAffinityHandbackMode(true);
        node.start();
        node.say(THIRD, false, 0L, epoch);
        await(() -> node.coordinator.isLeader(), "o interino deve liderar");
        node.transport.connect(LOCAL);
        return node;
    }

    private static void pauseLeader(CoordinatorHarness node) throws Exception {
        node.say(SUBSTITUTE, false, 0L, 1L);
        await(() -> node.coordinator.isLeader(), "deve liderar");
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(LONG_PAUSE_MS);
        }
        await(() -> !node.coordinator.isLeader(), "deve descer ao acordar");
    }

    private static boolean agreeOn(CoordinatorHarness[] cluster, NodeInfo leader) {
        for (CoordinatorHarness node : cluster) {
            if (!follows(node, leader)) {
                return false;
            }
        }
        return true;
    }

    private static boolean follows(CoordinatorHarness node, NodeInfo leader) {
        return node.coordinator.leaderInfo().map(NodeInfo::nodeId).filter(leader.nodeId()::equals).isPresent();
    }
}
