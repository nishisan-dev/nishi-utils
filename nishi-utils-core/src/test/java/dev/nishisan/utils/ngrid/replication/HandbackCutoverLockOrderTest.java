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
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ObjectOutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Ordem de locks no corte do handback por afinidade (8.16.0). O candidato termina o install do último tópico exigido
 * pelo GRANT com o lock de ciclo de vida do snapshot ({@code snapshotLifecycleLock}) preso e chama o coordinator
 * ({@code completeHandbackAsCandidate} → {@code assumeLeadershipForHandback}), enquanto uma troca de líder concorrente
 * notifica {@code onLeaderChanged} sob o lock de cálculo de líder do coordinator ({@code leaderComputationLock}).
 *
 * <p>Ao contrário do fim do bootstrap, este caminho ainda chama o coordinator sob o lock do snapshot: a única barreira
 * contra o ciclo é a troca de líder não esperar por esse lock (abandono da cadeia de sync com {@code tryLock} e, se
 * ocupado, adiado para o executor da replicação). Sem ela, as duas threads se esperam para sempre.
 *
 * <p>Não usa gancho de produção: a janela é aberta pelo {@code onSnapshotCommitted} do handler, que roda sob o lock do
 * snapshot entre {@code completeSnapshotCutover} e o corte. O travamento é detectado por
 * {@link ThreadMXBean#findDeadlockedThreads()} com prazo limitado.
 */
class HandbackCutoverLockOrderTest {

    private static final String TOPIC = "map:_ngrid-queue-offsets";
    private static final long WATERMARK = 40L;
    private static final NodeId CANDIDATE = NodeId.of("storage-217");
    private static final NodeId INTERIM = NodeId.of("storage-079");
    private static final NodeId OTHER = NodeId.of("storage-150");
    private static final long INTERIM_EPOCH = 26L;

    @TempDir
    Path directory;

    private ScheduledExecutorService scheduler;
    private ScriptedTransport transport;
    private ClusterCoordinator coordinator;
    private ReplicationManager manager;
    private final AtomicReference<Thread> rival = new AtomicReference<>();
    private final List<NodeId> leadersSetByRival = new CopyOnWriteArrayList<>();
    private volatile Runnable rivalAction;
    /** {@code null} enquanto o corte não chegou à janela; depois, se a rival agiu dentro dela. */
    private volatile Boolean windowOpened;
    /** A ação rival chegou ao fim sem exceção; uma thread que só terminou não prova que agiu. */
    private volatile boolean rivalCompleted;
    private volatile long[] deadlockedThreads;

    @BeforeEach
    void setUp() throws Exception {
        scheduler = Executors.newScheduledThreadPool(2);
        // Estado local atrás do interino: o candidato precisa de snapshot para o handback.
        Map<String, Long> state = new HashMap<>();
        state.put(TOPIC, WATERMARK - 10L + 1L);
        state.put("_topic:" + TOPIC, WATERMARK - 10L);
        state.put("_global", WATERMARK - 10L);
        try (ObjectOutputStream out = new ObjectOutputStream(
                Files.newOutputStream(directory.resolve("sequence-state.dat")))) {
            out.writeObject(new HashMap<>(state));
        }
        transport = new ScriptedTransport(new NodeInfo(CANDIDATE, "127.0.0.1", 1, Set.of(), 100),
                List.of(new NodeInfo(INTERIM, "127.0.0.1", 2, Set.of(), 50),
                        new NodeInfo(OTHER, "127.0.0.1", 3, Set.of(), 40)));
        coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(5),
                        Duration.ofSeconds(60), 2, null), scheduler);
        manager = new ReplicationManager(transport, coordinator,
                ReplicationConfig.builder(1).strictConsistency(false).leaderLocalApply(false)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(Duration.ofSeconds(5))
                        .affinityHandbackMode(true)
                        .handoverRequestTimeout(Duration.ofSeconds(20))
                        .handoverSnapshotTimeout(Duration.ofSeconds(20))
                        .handoverCooldown(Duration.ofSeconds(60))
                        .dataDirectory(directory).build());
        manager.registerHandler(TOPIC, new CutoverWindowHandler());
        manager.start();
        coordinator.start();
        coordinator.addLeadershipListener(newLeader -> {
            if (Thread.currentThread() == rival.get()) {
                leadersSetByRival.add(newLeader);
            }
        });
    }

    @AfterEach
    void tearDown() throws Exception {
        long[] stuck = deadlockedThreads;
        if (stuck != null) {
            // ReentrantLock.lock() não atende interrupção: as threads do ciclo só saem com o fim do fork do surefire
            // (reuseForks=false). Fechar o nó bloquearia o próprio teardown; interrompe o que der e segue.
            Thread.getAllStackTraces().keySet().stream()
                    .filter(thread -> Arrays.stream(stuck).anyMatch(id -> id == thread.threadId()))
                    .forEach(Thread::interrupt);
            scheduler.shutdownNow();
            return;
        }
        Thread closer = new Thread(() -> {
            try {
                manager.close();
                coordinator.close();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }, "test-teardown-close");
        closer.setDaemon(true);
        closer.start();
        closer.join(15_000);
        scheduler.shutdownNow();
        assertFalse(closer.isAlive(), "o fechamento do nó não retornou");
    }

    @Test
    @Timeout(60)
    void trocaDeVisaoDeLiderParaOutroNoNoCorteDoHandbackNaoTravaCoordinatorEReplicacao() throws Exception {
        // B2 × A1: a visão de líder muda para um terceiro nó enquanto o corte segura o lock do snapshot.
        rivalAction = () -> coordinator.acceptHandbackWinner(OTHER, INTERIM_EPOCH + 3);

        runHandbackCutover();

        assertEquals(List.of(OTHER), leadersSetByRival, "a rival deve mudar a visão de líder dentro da janela");
        assertHandbackRefused();
    }

    @Test
    @Timeout(60)
    void promocaoLocalConcorrenteNoCorteDoHandbackNaoTravaCoordinatorEReplicacao() throws Exception {
        // B2 × A2: o próprio nó é promovido por outra thread enquanto o corte segura o lock do snapshot.
        rivalAction = () -> coordinator.assumeLeadershipForHandback(INTERIM_EPOCH);

        runHandbackCutover();

        assertEquals(List.of(CANDIDATE), leadersSetByRival, "a rival deve promover o nó dentro da janela");
        assertHandbackCompleteSent();
    }

    @Test
    @Timeout(60)
    void promocaoSeguidaDeStopDoCoordinatorNoCorteDoHandbackNaoTrava() throws Exception {
        // B2 × (A2 + A3): promovido dentro da janela e, na mesma thread, o coordinator para (step-down notificado sob o
        // lock dele, com o install ainda em voo).
        rivalAction = () -> {
            coordinator.assumeLeadershipForHandback(INTERIM_EPOCH);
            coordinator.stop();
        };

        runHandbackCutover();

        assertEquals(Arrays.asList(CANDIDATE, null), leadersSetByRival,
                "a rival deve promover o nó e parar o coordinator, que notifica a saída da liderança");
        // O corte, que segue depois da rival, não promove um coordinator já parado: ele não segue mais o interino.
        assertHandbackRefused();
    }

    // ------------------------------------------------------------------ apoio

    /**
     * Leva o candidato até o install do único tópico do GRANT e entrega o snapshot; a janela do corte dispara a ação
     * rival. Retorna quando a rival terminou e a tarefa do install saiu do lock do tópico, ou falha se as threads
     * formarem um ciclo de locks.
     */
    private void runHandbackCutover() throws Exception {
        awaitCondition(() -> {
            interimHeartbeat();
            return INTERIM.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null))
                    && coordinator.isAgreedLeaderHealthy();
        }, 10_000, "o candidato deve seguir o interino");
        awaitCondition(() -> {
            interimHeartbeat();
            return !transport.sentOfType(MessageType.HANDBACK_REQUEST).isEmpty();
        }, 15_000, "o candidato deve pedir o handback");
        transport.deliver(ClusterMessage.request(MessageType.HANDBACK_GRANT, "handback", INTERIM, CANDIDATE,
                new HandbackGrantPayload(TOPIC, WATERMARK, INTERIM_EPOCH, Map.of(TOPIC, WATERMARK))));
        awaitCondition(() -> transport.sentOfType(MessageType.SYNC_REQUEST).stream()
                .anyMatch(m -> m.payload(SyncRequestPayload.class).topic().equals(TOPIC)), 10_000,
                "o candidato deve pedir o snapshot");
        transport.deliver(ScriptedTransport.syncResponse(transport.sentOfType(MessageType.SYNC_REQUEST), INTERIM,
                new SyncResponsePayload(TOPIC, WATERMARK, new byte[0])));

        awaitWithoutDeadlock(() -> rivalDone() && installTaskLeft(), 20_000);
        assertWindowOpened();
        assertTrue(rivalCompleted, "a ação rival não chegou ao fim");
    }

    /** O corte passou por {@code completeHandbackAsCandidate}: prova que o caminho B2 rodou. */
    private void assertHandbackCompleteSent() {
        assertFalse(transport.sentOfType(MessageType.HANDBACK_COMPLETE).isEmpty(),
                "o corte do handback deve enviar o HANDBACK_COMPLETE");
    }

    /**
     * O corte passou por {@code completeHandbackAsCandidate} e foi recusado sob o lock do coordinator: a rival tirou o
     * interino da liderança vista pelo candidato, e o GRANT dele deixou de valer.
     */
    private void assertHandbackRefused() {
        assertEquals(1, transport.sentOfType(MessageType.HANDBACK_ABORT).size(),
                "o corte com o GRANT vencido deve avisar o interino");
        assertTrue(transport.sentOfType(MessageType.HANDBACK_COMPLETE).isEmpty(), "e não pode concluir o handback");
        assertFalse(coordinator.isLeader(), "nem assumir a liderança");
    }

    /** Sem isto, uma rival que não age dentro da janela deixaria um verde vazio. */
    private void assertWindowOpened() {
        assertEquals(Boolean.TRUE, windowOpened, "a janela do corte não abriu: a thread rival não terminou nem entrou "
                + "na fila do lock do snapshot enquanto o corte o segurava");
    }

    private void interimHeartbeat() {
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", INTERIM, null,
                HeartbeatPayload.now(WATERMARK, INTERIM_EPOCH, true, Map.of(TOPIC, WATERMARK))));
    }

    private boolean rivalDone() {
        Thread thread = rival.get();
        return thread != null && !thread.isAlive();
    }

    /** A tarefa do install saiu do lock do tópico (concluiu ou desistiu). */
    private boolean installTaskLeft() {
        ReentrantLock lock = installLocks().get(TOPIC);
        if (lock == null || !lock.tryLock()) {
            return false;
        }
        lock.unlock();
        return true;
    }

    private void awaitWithoutDeadlock(BooleanSupplier condition, long timeoutMs) throws Exception {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long limit = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < limit) {
            long[] ids = threads.findDeadlockedThreads();
            Thread mine = rival.get();
            // Só o ciclo deste teste: um ciclo de outro teste da mesma JVM nunca se desfaz.
            if (ids != null && mine != null && Arrays.stream(ids).anyMatch(id -> id == mine.threadId())) {
                deadlockedThreads = ids;
                StringBuilder detail = new StringBuilder("deadlock entre coordinator e replicação no corte do handback:");
                for (ThreadInfo info : threads.getThreadInfo(ids, true, true)) {
                    detail.append("\n  ").append(info.getThreadName()).append(" espera ")
                            .append(info.getLockName()).append(" de ").append(info.getLockOwnerName());
                }
                fail(detail.toString());
            }
            if (windowOpened != null) {
                assertWindowOpened();
            }
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        fail("a condição não se cumpriu em " + timeoutMs + " ms (thread rival terminou: " + rivalDone()
                + ", janela aberta: " + windowOpened + ")");
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs, String message) throws Exception {
        long limit = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < limit) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        fail(message);
    }

    private Object field(String name) {
        try {
            Field field = ReplicationManager.class.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(manager);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private ReentrantLock lifecycleLock() {
        return (ReentrantLock) field("snapshotLifecycleLock");
    }

    @SuppressWarnings("unchecked")
    private Map<String, ReentrantLock> installLocks() {
        return (Map<String, ReentrantLock>) field("snapshotInstallLocks");
    }

    /**
     * Abre a janela do corte: na primeira passagem por {@code onSnapshotCommitted} (lock do snapshot preso pela thread
     * do install, depois de {@code completeSnapshotCutover} e antes do corte do handback), dispara a ação rival em
     * outra thread e só devolve o controle quando ela terminou ou está na fila do lock do snapshot.
     */
    private final class CutoverWindowHandler implements ReplicationHandler {
        @Override
        public void apply(UUID operationId, Object payload) {
        }

        @Override
        public Object getSnapshot() {
            return new byte[] {1};
        }

        @Override
        public void onSnapshotCommitted() {
            Runnable action = rivalAction;
            if (action == null) {
                return;
            }
            rivalAction = null;
            ReentrantLock lifecycle = lifecycleLock();
            assertTrue(lifecycle.isHeldByCurrentThread(), "onSnapshotCommitted roda sob o lock do snapshot");
            Thread thread = new Thread(() -> {
                action.run();
                rivalCompleted = true;
            }, "test-handback-rival");
            thread.setDaemon(true);
            rival.set(thread);
            thread.start();
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (thread.isAlive() && !lifecycle.hasQueuedThread(thread) && System.nanoTime() < limit) {
                Thread.onSpinWait();
            }
            windowOpened = !thread.isAlive() || lifecycle.hasQueuedThread(thread);
        }
    }
}
