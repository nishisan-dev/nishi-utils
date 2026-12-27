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
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Ordem de locks entre o coordinator e a replicação (8.16.0). O lock de cálculo de líder do coordinator
 * ({@code leaderComputationLock}) e o lock de ciclo de vida do snapshot da replicação
 * ({@code snapshotLifecycleLock}) formavam um ciclo: a troca de líder notifica {@code onLeaderChanged} sob o lock do
 * coordinator e o abandono da cadeia de sync pedia o lock do snapshot; o fim do cutover do bootstrap segurava o lock
 * do snapshot e chamava {@code reevaluateLeadership}. O nó travava para sempre (coordinator, replicação e
 * {@code close()}).
 *
 * <p>Os testes forçam a intercalação do incidente com o gancho {@code AFTER_SNAPSHOT_CUTOVER_FOR_TEST}: dentro da
 * janela do cutover (lock do snapshot preso), uma thread rival troca o líder sob o lock do coordinator.
 */
class CoordinatorReplicationLockOrderTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeId LOCAL = NodeId.of("zzz-follower");
    private static final NodeId LEADER = NodeId.of("aaa-leader");
    private static final NodeId OTHER = NodeId.of("mmm-other");

    @TempDir
    Path directory;

    private ScheduledExecutorService scheduler;
    private ScriptedTransport transport;
    private ClusterCoordinator coordinator;
    private ReplicationManager manager;
    private final CountingHandler handler = new CountingHandler();
    private final AtomicReference<Thread> rival = new AtomicReference<>();
    /** {@code null} enquanto o cutover não chegou à janela; depois, se a rival agiu dentro dela. */
    private volatile Boolean windowOpened;
    /** A ação rival chegou ao fim sem exceção; uma thread que só terminou não prova que agiu. */
    private volatile boolean rivalCompleted;
    private final List<NodeId> leadersSetByRival = new CopyOnWriteArrayList<>();
    private volatile boolean deadlocked;

    @BeforeEach
    void setUp() throws Exception {
        scheduler = Executors.newScheduledThreadPool(2);
        transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), 50),
                List.of(new NodeInfo(LEADER, "127.0.0.1", 2, Set.of(), 100)));
        coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(30),
                        Duration.ofSeconds(60), 2, null), scheduler);
        manager = new ReplicationManager(transport, coordinator,
                ReplicationConfig.builder(1).strictConsistency(false).leaderLocalApply(false)
                        .affinityHandbackMode(true).handoverCooldown(Duration.ofSeconds(60))
                        .handoverSnapshotTimeout(Duration.ofSeconds(5)).dataDirectory(directory).build());
        manager.registerHandler(TOPIC, handler);
        manager.start();
        coordinator.start();
        awaitCondition(() -> {
            heartbeat();
            return LEADER.equals(currentLeader());
        }, 5_000);
        coordinator.addLeadershipListener(newLeader -> {
            if (Thread.currentThread() == rival.get()) {
                leadersSetByRival.add(newLeader);
            }
        });
    }

    @AfterEach
    void tearDown() throws Exception {
        ReplicationManager.AFTER_SNAPSHOT_CUTOVER_FOR_TEST = null;
        ReplicationManager.BEFORE_DEFERRED_ABANDON_FOR_TEST = null;
        if (deadlocked) {
            // As threads travadas não saem mais: fechar bloquearia o próprio teardown.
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
    @Timeout(30)
    void promocaoDentroDoCutoverDoBootstrapNaoTravaCoordinatorEReplicacao() throws Exception {
        // A2 × B1 (o dump do incidente): o nó é promovido enquanto o cutover do último bootstrap segura o lock.
        armRivalInsideCutover("test-promotion", () -> coordinator.assumeLeadershipForHandback(7L));

        respond(request(), 0, false, 50L);

        awaitWithoutDeadlock(() -> rivalDone() && installTaskLeft(), 10_000);
        awaitWithoutDeadlock(() -> !snapshotInstalls().containsKey(TOPIC) && physicalInstalls().isEmpty(), 5_000);
        assertEquals(List.of(LOCAL), leadersSetByRival, "a rival deve promover o nó dentro da janela");
        assertEquals(1, handler.resets.get());
    }

    @Test
    @Timeout(30)
    void trocaDeLiderParaOutroNoDentroDoCutoverNaoTravaCoordinatorEReplicacao() throws Exception {
        // A1 × B1: a visão de líder muda para um nó diferente da origem do snapshot durante o cutover.
        armRivalInsideCutover("test-leader-view", () -> coordinator.acceptHandbackWinner(OTHER, 7L));

        respond(request(), 0, false, 50L);

        awaitWithoutDeadlock(() -> rivalDone() && installTaskLeft(), 10_000);
        awaitWithoutDeadlock(() -> !snapshotInstalls().containsKey(TOPIC) && physicalInstalls().isEmpty(), 5_000);
        assertEquals(List.of(OTHER), leadersSetByRival, "a rival deve mudar a visão de líder dentro da janela");
    }

    @Test
    @Timeout(30)
    void closeComInstallEmVooETrocaDeLiderNaJanelaDoCutoverRetorna() throws Exception {
        // A3: promovido dentro da janela, o nó fecha na ordem do NGridNode (coordinator antes da replicação); o
        // step-down do coordinator notifica onLeaderChanged(null) sob o lock dele, com o install ainda em voo.
        armRivalInsideCutover("test-close", () -> {
            coordinator.assumeLeadershipForHandback(7L);
            try {
                coordinator.stop();
                manager.close();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        respond(request(), 0, false, 50L);

        awaitWithoutDeadlock(() -> rivalDone() && installTaskLeft(), 15_000);
        assertEquals(Arrays.asList(LOCAL, null), leadersSetByRival,
                "a rival deve promover o nó e parar o coordinator, que notifica a saída da liderança");
        assertFalse(coordinator.isLeader(), "um coordinator parado não responde como líder");
        assertEquals(false, field("running"), "a rival deve fechar a replicação");
    }

    @Test
    @Timeout(30)
    void abandonoAtrasadoNaoDerrubaCadeiaNovaDoMesmoTopico() throws Exception {
        // A cadeia 1 (parcial) fica obsoleta com a troca de líder enquanto o lock do snapshot está ocupado; o
        // abandono dela, adiado para o executor, só roda depois que a cadeia 2 do mesmo tópico já começou. Ele não
        // pode derrubar a cadeia 2.
        respond(request(), 0, true, 40L);
        awaitCondition(() -> handler.resets.get() == 1 && physicalInstalls().containsKey(TOPIC), 5_000);
        Object first = snapshotInstalls().get(TOPIC);

        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> abandoner = new AtomicReference<>();
        ReplicationManager.BEFORE_DEFERRED_ABANDON_FOR_TEST = () -> {
            ReplicationManager.BEFORE_DEFERRED_ABANDON_FOR_TEST = null;
            abandoner.set(Thread.currentThread());
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        runWhileLifecycleLockIsBusy(() -> coordinator.acceptHandbackWinner(OTHER, 7L));
        awaitCondition(() -> abandoner.get() != null, 5_000);
        assertSame(first, snapshotInstalls().get(TOPIC), "o abandono sai da thread do coordinator");

        awaitCondition(() -> {
            heartbeat();
            coordinator.reevaluateLeadership();
            return LEADER.equals(currentLeader());
        }, 5_000);
        int requestsBefore = transport.sentOfType(MessageType.SYNC_REQUEST).size();
        respond(request(), 0, true, 50L);
        awaitCondition(() -> handler.resets.get() == 2
                && transport.sentOfType(MessageType.SYNC_REQUEST).size() == requestsBefore + 2, 5_000);
        Object second = snapshotInstalls().get(TOPIC);
        assertNotSame(first, second);
        assertSame(second, physicalInstalls().get(TOPIC));

        // Solta o abandono atrasado e espera ele passar pelo lock do snapshot (decisão tomada).
        ReentrantLock lifecycle = lifecycleLock();
        Thread late = abandoner.get();
        assertTrue(lifecycle.tryLock(5, TimeUnit.SECONDS), "o lock do snapshot ficou preso");
        try {
            release.countDown();
            awaitCondition(() -> lifecycle.hasQueuedThread(late), 5_000);
        } finally {
            lifecycle.unlock();
        }
        awaitCondition(() -> !lifecycle.hasQueuedThread(late) && !lifecycle.isLocked(), 5_000);
        assertSame(second, snapshotInstalls().get(TOPIC), "o abandono atrasado derrubou a cadeia nova");

        respond(transport.sentOfType(MessageType.SYNC_REQUEST).getLast(), 1, false, 50L);
        awaitCondition(() -> !snapshotInstalls().containsKey(TOPIC) && installTaskLeft()
                && manager.appliedFrontiers().byTopic().getOrDefault(TOPIC, 0L) == 50L, 5_000);
        assertEquals(1, handler.installed.get(), "só a cadeia nova chega ao checkpoint final");
        assertTrue(physicalInstalls().isEmpty());
    }

    @Test
    @Timeout(30)
    void chunkDeCadeiaInvalidadaNaoInstalaQuandoALiderancaVoltaAOrigemAntesDoAbandono() throws Exception {
        // A liderança sai da origem do snapshot e volta a ela com o abandono ainda adiado: a cadeia antiga segue
        // registrada e a origem é de novo o líder, então só a marca `invalidated` impede o último chunk dela de
        // instalar e fazer o cutover.
        respond(request(), 0, true, 40L);
        awaitCondition(() -> handler.chunks.get() == 1 && physicalInstalls().containsKey(TOPIC)
                && transport.sentOfType(MessageType.SYNC_REQUEST).size() == 2, 5_000);
        Object stale = snapshotInstalls().get(TOPIC);

        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch abandonDeferred = new CountDownLatch(1);
        ReplicationManager.BEFORE_DEFERRED_ABANDON_FOR_TEST = () -> {
            ReplicationManager.BEFORE_DEFERRED_ABANDON_FOR_TEST = null;
            abandonDeferred.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        try {
            runWhileLifecycleLockIsBusy(() -> coordinator.acceptHandbackWinner(OTHER, 7L));
            assertTrue(abandonDeferred.await(5, TimeUnit.SECONDS), "o abandono deve ser adiado para o executor");
            awaitCondition(() -> {
                heartbeat();
                coordinator.reevaluateLeadership();
                return LEADER.equals(currentLeader());
            }, 5_000);
            assertSame(stale, snapshotInstalls().get(TOPIC), "a cadeia obsoleta ainda está registrada");

            deliverAndAwaitInstallTask(() ->
                    respond(transport.sentOfType(MessageType.SYNC_REQUEST).getLast(), 1, false, 40L));

            assertEquals(1, handler.chunks.get(), "chunk de cadeia invalidada não pode ser instalado");
            assertEquals(0, handler.installed.get(), "cadeia invalidada não chega ao checkpoint final");
            assertEquals(0L, manager.appliedFrontiers().byTopic().getOrDefault(TOPIC, 0L), "sem cutover");
        } finally {
            release.countDown();
        }
        awaitCondition(() -> !snapshotInstalls().containsKey(TOPIC) && physicalInstalls().isEmpty()
                && handler.aborted.get() == 1, 5_000);
    }

    @Test
    @Timeout(30)
    void fimDoCutoverDoBootstrapNaoChamaCoordinatorSegurandoLockDoSnapshot() throws Exception {
        // B1: a promoção pós-bootstrap chama o coordinator só depois de soltar o lock do snapshot. Uma thread que
        // segura o lock do coordinator e pede o do snapshot (qualquer caminho L_C → L_S, presente ou futuro) não
        // fecha ciclo com o fim do cutover.
        ReentrantLock coordinatorLock = coordinatorLock();
        ReentrantLock lifecycle = lifecycleLock();
        AtomicBoolean tookBothLocks = new AtomicBoolean();
        armRivalInsideCutover("test-coordinator-lock", () -> {
            coordinatorLock.lock();
            try {
                lifecycle.lock();
                tookBothLocks.set(true);
                lifecycle.unlock();
            } finally {
                coordinatorLock.unlock();
            }
        });

        respond(request(), 0, false, 50L);

        awaitWithoutDeadlock(() -> rivalDone() && installTaskLeft(), 10_000);
        awaitWithoutDeadlock(() -> !snapshotInstalls().containsKey(TOPIC)
                && manager.appliedFrontiers().byTopic().getOrDefault(TOPIC, 0L) == 50L, 5_000);
        assertTrue(tookBothLocks.get(), "a rival deve pegar o lock do snapshot segurando o do coordinator");
    }

    @Test
    @Timeout(30)
    void trocaDeLiderComLockDoSnapshotLivreAbandonaACadeiaNaHora() throws Exception {
        // Sem disputa pelo lock do snapshot, o abandono continua síncrono como antes: um stop() logo depois da troca
        // não pode encontrar a cadeia obsoleta ainda registrada (ele a limparia sem restaurar o estado do handler).
        respond(request(), 0, true, 40L);
        awaitCondition(() -> handler.resets.get() == 1 && physicalInstalls().containsKey(TOPIC), 5_000);

        // Um abandono adiado ficaria retido aqui: a asserção não depende de ele perder a corrida para o executor.
        CountDownLatch release = new CountDownLatch(1);
        ReplicationManager.BEFORE_DEFERRED_ABANDON_FOR_TEST = () -> {
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        try {
            coordinator.acceptHandbackWinner(OTHER, 7L);

            assertFalse(snapshotInstalls().containsKey(TOPIC), "a cadeia obsoleta sai na própria troca de líder");
        } finally {
            release.countDown();
        }
        awaitCondition(() -> physicalInstalls().isEmpty() && handler.aborted.get() == 1, 5_000);
    }

    /**
     * Roda a ação com o lock do snapshot preso por outra thread (a tentativa sem espera falha). A ação roda numa thread
     * auxiliar: {@code ReentrantLock.lock()} não atende à interrupção do {@code @Timeout}, então uma ação que espere
     * pelo lock penduraria a suíte se rodasse na thread do teste. Aqui a espera é detectada, o lock é solto (o que
     * libera a ação) e o teste falha.
     */
    private void runWhileLifecycleLockIsBusy(Runnable action) throws Exception {
        ReentrantLock lifecycle = lifecycleLock();
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch letGo = new CountDownLatch(1);
        Thread holder = new Thread(() -> {
            lifecycle.lock();
            try {
                held.countDown();
                letGo.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                lifecycle.unlock();
            }
        }, "test-lifecycle-holder");
        holder.setDaemon(true);
        holder.start();
        assertTrue(held.await(5, TimeUnit.SECONDS));
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable e) {
                failure.set(e);
            }
        }, "test-busy-lock-caller");
        caller.setDaemon(true);
        boolean waitedForLock = false;
        boolean returned;
        try {
            caller.start();
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (caller.isAlive() && !waitedForLock && System.nanoTime() < limit) {
                waitedForLock = lifecycle.hasQueuedThread(caller);
                Thread.onSpinWait();
            }
            returned = !caller.isAlive();
        } finally {
            letGo.countDown();
        }
        holder.join(5_000);
        caller.join(5_000);
        assertFalse(holder.isAlive());
        assertFalse(waitedForLock, "a ação esperou pelo lock do snapshot em vez de só tentar");
        assertTrue(returned, "a ação não retornou com o lock do snapshot ocupado");
        assertNull(failure.get(), "a ação falhou");
    }

    // ------------------------------------------------------------------ apoio

    /**
     * Entrega um chunk e só retorna quando a tarefa de install dele terminou: com o lock do tópico preso, a tarefa
     * entra na fila; solto o lock, ela o segura até o fim.
     */
    private void deliverAndAwaitInstallTask(Runnable delivery) throws Exception {
        ReentrantLock installLock = installLocks().get(TOPIC);
        assertTrue(installLock.tryLock(5, TimeUnit.SECONDS), "a tarefa do chunk anterior não terminou");
        try {
            delivery.run();
            awaitCondition(installLock::hasQueuedThreads, 5_000);
        } finally {
            installLock.unlock();
        }
        awaitCondition(() -> !installLock.hasQueuedThreads() && installTaskLeft(), 5_000);
    }

    /**
     * Na primeira passagem pela janela do cutover (lock do snapshot preso pela thread do install), dispara a ação
     * rival em outra thread e só devolve o controle quando ela terminou ou está na fila do lock do snapshot.
     */
    private void armRivalInsideCutover(String name, Runnable action) throws Exception {
        ReentrantLock lifecycle = lifecycleLock();
        ReplicationManager.AFTER_SNAPSHOT_CUTOVER_FOR_TEST = () -> {
            ReplicationManager.AFTER_SNAPSHOT_CUTOVER_FOR_TEST = null;
            Thread thread = new Thread(() -> {
                action.run();
                rivalCompleted = true;
            }, name);
            thread.setDaemon(true);
            rival.set(thread);
            thread.start();
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (thread.isAlive() && !lifecycle.hasQueuedThread(thread) && System.nanoTime() < limit) {
                Thread.onSpinWait();
            }
            windowOpened = !thread.isAlive() || lifecycle.hasQueuedThread(thread);
        };
    }

    /** Sem isto, uma rival que não age dentro da janela deixaria um verde vazio. */
    private void assertWindowOpened() {
        assertEquals(Boolean.TRUE, windowOpened, "a janela do cutover não abriu: a thread rival não terminou nem entrou "
                + "na fila do lock do snapshot enquanto o cutover o segurava");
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

    /** Só para os casos de {@link #armRivalInsideCutover}: exige também que a janela do cutover tenha aberto. */
    private void awaitWithoutDeadlock(BooleanSupplier condition, long timeoutMs) throws Exception {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long limit = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < limit) {
            long[] ids = threads.findDeadlockedThreads();
            Thread mine = rival.get();
            // Só o ciclo deste teste: um ciclo de outro teste da mesma JVM nunca se desfaz.
            if (ids != null && mine != null && Arrays.stream(ids).anyMatch(id -> id == mine.threadId())) {
                deadlocked = true;
                StringBuilder detail = new StringBuilder("deadlock entre coordinator e replicação:");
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
                assertWindowOpened();
                assertTrue(rivalCompleted, "a ação rival não chegou ao fim");
                return;
            }
            Thread.sleep(10);
        }
        fail("a condição não se cumpriu em " + timeoutMs + " ms (thread rival terminou: " + rivalDone()
                + ", janela aberta: " + windowOpened + ")");
    }

    private void heartbeat() {
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                HeartbeatPayload.now(50, 7, true, Map.of(TOPIC, 50L))));
    }

    private NodeId currentLeader() {
        return coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
    }

    private ClusterMessage request() throws Exception {
        syncingTopics().add(TOPIC);
        Method requestSync = ReplicationManager.class.getDeclaredMethod("requestSync", String.class);
        requestSync.setAccessible(true);
        assertEquals(true, requestSync.invoke(manager, TOPIC));
        return transport.sentOfType(MessageType.SYNC_REQUEST).getLast();
    }

    private void respond(ClusterMessage request, int chunk, boolean more, long watermark) {
        transport.deliver(new ClusterMessage(UUID.randomUUID(), request.messageId(), MessageType.SYNC_RESPONSE,
                "sync", LEADER, LOCAL, new SyncResponsePayload(request.payload(SyncRequestPayload.class).topic(),
                watermark, chunk, more, new byte[0]), 5));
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

    private ReentrantLock coordinatorLock() {
        try {
            Field field = ClusterCoordinator.class.getDeclaredField("leaderComputationLock");
            field.setAccessible(true);
            return (ReentrantLock) field.get(coordinator);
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

    @SuppressWarnings("unchecked")
    private Map<String, Object> snapshotInstalls() {
        return (Map<String, Object>) field("snapshotInstalls");
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> physicalInstalls() {
        return (Map<String, Object>) field("physicalSnapshotInstalls");
    }

    @SuppressWarnings("unchecked")
    private Set<String> syncingTopics() {
        return (Set<String>) field("syncingTopics");
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs) throws Exception {
        long limit = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < limit) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        fail("condição não se cumpriu em " + timeoutMs + " ms");
    }

    /** Handler transacional que conta resets, chunks instalados, instalações concluídas e abortos. */
    private static final class CountingHandler implements ReplicationHandler {
        final AtomicInteger resets = new AtomicInteger();
        final AtomicInteger chunks = new AtomicInteger();
        final AtomicInteger installed = new AtomicInteger();
        final AtomicInteger aborted = new AtomicInteger();

        @Override
        public boolean usesTransactionalSnapshotInstallation() {
            return true;
        }

        @Override
        public boolean onSnapshotAborted() {
            aborted.incrementAndGet();
            return true;
        }

        @Override
        public void apply(UUID operationId, Object payload) {
        }

        @Override
        public void resetState() {
            resets.incrementAndGet();
        }

        @Override
        public void installSnapshot(Object snapshot) {
            chunks.incrementAndGet();
        }

        @Override
        public void onSnapshotInstalled() {
            installed.incrementAndGet();
        }
    }
}
