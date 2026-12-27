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

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * Um coordenador com agendador de uma thread só e pares roteirizados. Os pares falam sozinhos a cada meio intervalo, até
 * serem calados; o agendador pode ser parado, o que atrasa batimento e varredura como uma parada do processo.
 */
final class CoordinatorHarness implements AutoCloseable {

    static final long INTERVAL_MS = 200L;
    static final long TIMEOUT_MS = 1_000L;
    static final long HOLD_MS = 2L * INTERVAL_MS;
    static final String HELD = "NGRID_SELF_ELECTION_HELD";
    static final String WAS_PAUSED = "NGRID_NODE_WAS_PAUSED";

    /** O que um par diz nos batimentos dele. */
    record Speech(boolean leader, long watermark, long epoch) {
    }

    /** Troca de líder vista pelo nó local. */
    record View(NodeId leader, long atNanos) {
    }

    final NodeInfo local;
    final ScriptedTransport transport;
    final ClusterCoordinator coordinator;
    final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    final List<View> views = new CopyOnWriteArrayList<>();
    private final ScheduledExecutorService network = Executors.newSingleThreadScheduledExecutor();
    private final Map<NodeInfo, Speech> speeches = new ConcurrentHashMap<>();
    private final List<String> logged = new CopyOnWriteArrayList<>();
    // Referência forte: o LogManager guarda os loggers por referência fraca.
    private final Logger coordinatorLogger = Logger.getLogger(ClusterCoordinator.class.getName());
    private final Handler logCapture;
    private volatile long applied = 10L;
    /** Recebe cada linha do coordenador, na thread que a registra; o que lançar sai de dentro do coordenador. */
    volatile Consumer<String> onCoordinatorLog;
    /** Roda uma vez, enquanto o próximo batimento é montado, antes de ele dizer se o nó lidera. */
    final AtomicReference<Runnable> whileBuildingHeartbeat = new AtomicReference<>();

    CoordinatorHarness(NodeInfo local, boolean pairMode, Duration lease, NodeInfo... peers) {
        this.local = local;
        logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                String message = String.valueOf(record.getMessage());
                if (message.contains(" node=" + local.nodeId() + " ")) {
                    logged.add(message);
                }
                Consumer<String> hook = onCoordinatorLog;
                if (hook != null) {
                    hook.accept(message);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        coordinatorLogger.addHandler(logCapture);
        transport = new ScriptedTransport(local, List.of(peers));
        coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(INTERVAL_MS), Duration.ofMillis(TIMEOUT_MS), lease, 1, null)
                        .withPairMode(pairMode), scheduler);
        coordinator.setReplicationProgressGate(() -> applied, 0L);
        coordinator.setLeaderHighWatermarkSupplier(() -> {
            Runnable hook = whileBuildingHeartbeat.getAndSet(null);
            if (hook != null) {
                hook.run();
            }
            return applied;
        });
        coordinator.addLeadershipListener(leader -> views.add(new View(leader, System.nanoTime())));
    }

    /** Inicia o coordenador e os pares, cada um já conectado e calado até {@link #say}. */
    CoordinatorHarness start() {
        coordinator.start();
        for (NodeInfo peer : transport.peers()) {
            if (!peer.equals(local)) {
                transport.connect(peer);
            }
        }
        network.scheduleAtFixedRate(() -> speeches.forEach(this::hear), 0, INTERVAL_MS / 2, TimeUnit.MILLISECONDS);
        return this;
    }

    void applied(long watermark) {
        applied = watermark;
    }

    /** O par passa a dizer isto a cada meio intervalo; o primeiro batimento sai agora. */
    void say(NodeInfo peer, boolean leader, long watermark, long epoch) {
        Speech speech = new Speech(leader, watermark, epoch);
        speeches.put(peer, speech);
        hear(peer, speech);
    }

    void silence(NodeInfo... peers) {
        for (NodeInfo peer : peers) {
            speeches.remove(peer);
        }
    }

    /** O par anuncia a saída e a conexão dele cai. */
    void depart(NodeInfo peer) {
        silence(peer);
        transport.disconnect(peer.nodeId());
        transport.leave(peer.nodeId());
    }

    private void hear(NodeInfo peer, Speech speech) {
        hearLate(peer, speech.leader(), speech.watermark(), speech.epoch(), 0L);
    }

    /** Um batimento avulso, carimbado {@code ageMs} atrás. */
    void hearLate(NodeInfo peer, boolean leader, long watermark, long epoch, long ageMs) {
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", peer.nodeId(), null,
                new HeartbeatPayload(System.currentTimeMillis() - ageMs, watermark, epoch, leader)));
    }

    /** Para batimento e varredura até o retorno ser fechado. */
    AutoCloseable stall() throws InterruptedException {
        CountDownLatch stalled = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        scheduler.execute(() -> {
            stalled.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        stalled.await();
        return release::countDown;
    }

    /** O relógio de parede anda (ou volta) sem que o monotônico ande junto. Só com o agendador parado. */
    void moveWallClock(long byMs) throws ReflectiveOperationException {
        Field field = ClusterCoordinator.class.getDeclaredField("tickedAtEpochMs");
        field.setAccessible(true);
        field.setLong(coordinator, field.getLong(coordinator) - byMs);
    }

    /**
     * Espera o nó liderar com a replicação já avisada da troca e aceitando escrita. O coordenador troca o líder antes de
     * avisar os ouvintes, e a escrita aceita entre uma coisa e outra é recusada na hora de receber a posição. Os avisos
     * rodam com a trava da liderança, a mesma que o recálculo pega: ele só volta depois deles.
     */
    void awaitServing(ReplicationManager manager, String message) throws InterruptedException {
        await(coordinator::isLeader, message);
        coordinator.reevaluateLeadership();
        await(() -> coordinator.isLeader() && !manager.isLeaderSyncing(), message);
    }

    /** Cala os pares até a descida por isolamento e devolve o instante dela. */
    long loseEveryPeerUntilStepDown(NodeInfo... peers) throws InterruptedException {
        int before = views.size();
        silence(peers);
        await(() -> views.size() > before, "o líder que não ouve ninguém deve descer");
        View stepDown = views.get(before);
        if (stepDown.leader() != null) {
            fail("era para ter descido sem líder: " + stepDown);
        }
        return stepDown.atNanos();
    }

    boolean ledSince(long nanos) {
        return views.stream().anyMatch(view -> view.atNanos() > nanos && local.nodeId().equals(view.leader()));
    }

    long count(String marker) {
        return logged.stream().filter(line -> line.contains(marker)).count();
    }

    static long millisSince(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - nanos);
    }

    static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long limit = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < limit) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(5);
        }
        fail(message);
    }

    @Override
    public void close() throws Exception {
        coordinatorLogger.removeHandler(logCapture);
        network.shutdownNow();
        coordinator.close();
        scheduler.shutdownNow();
    }
}
