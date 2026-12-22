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
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Apoio dos testes de ordem de aplicação no líder (8.16.0): um nó sozinho, líder, com transporte em memória e um
 * handler por tópico cujo {@code apply} o teste segura, libera ou faz falhar por valor.
 */
final class LeaderApplyTestNode implements AutoCloseable {

    static final NodeId LOCAL = NodeId.of("aaa-leader");
    static final NodeId REQUESTER = NodeId.of("mmm-requester");

    final ScriptedTransport transport;
    final ClusterCoordinator coordinator;
    final ReplicationManager manager;
    private final Map<String, GatedHandler> handlers;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    private LeaderApplyTestNode(Path data, Duration operationTimeout, boolean leaderLocalApply,
            Map<String, GatedHandler> handlers) {
        this.handlers = handlers;
        this.transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1), List.of());
        this.coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(5),
                        Duration.ofSeconds(60), 1, null).withPairMode(true), scheduler);
        this.manager = new ReplicationManager(transport, coordinator,
                ReplicationConfig.builder(1).strictConsistency(false).leaderLocalApply(leaderLocalApply)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(operationTimeout).dataDirectory(data).build());
        handlers.forEach(manager::registerHandler);
    }

    /** Sobe o nó com um handler por tópico e espera ele liderar e aceitar escritas. */
    static LeaderApplyTestNode start(Path data, Duration operationTimeout, boolean leaderLocalApply,
            String... topics) throws InterruptedException {
        Map<String, GatedHandler> handlers = new ConcurrentHashMap<>();
        for (String topic : topics) {
            handlers.put(topic, new GatedHandler());
        }
        LeaderApplyTestNode node = new LeaderApplyTestNode(data, operationTimeout, leaderLocalApply, handlers);
        node.manager.start();
        node.coordinator.start();
        TopicHoldTestSupport.awaitCondition(
                () -> node.coordinator.isLeader() && !node.manager.isLeaderSyncing(), 15_000,
                "o nó sozinho deve liderar e aceitar escritas");
        return node;
    }

    static LeaderApplyTestNode start(Path data, Duration operationTimeout, String... topics)
            throws InterruptedException {
        return start(data, operationTimeout, true, topics);
    }

    GatedHandler handler(String topic) {
        return handlers.get(topic);
    }

    CompletableFuture<ReplicationResult> write(String topic, String value) {
        return manager.replicate(topic, value.getBytes(StandardCharsets.UTF_8));
    }

    /** Fronteira aplicada do tópico. */
    long frontier(String topic) {
        return TopicHoldTestSupport.frontier(manager, topic);
    }

    /** Rótulo com que o nó serve um snapshot do tópico agora. */
    long snapshotLabel(String topic) throws InterruptedException {
        transport.clearSent();
        transport.deliver(ClusterMessage.request(MessageType.SYNC_REQUEST, "sync", REQUESTER, LOCAL,
                new SyncRequestPayload(topic, 0)));
        TopicHoldTestSupport.awaitCondition(
                () -> !transport.sentOfType(MessageType.SYNC_RESPONSE).isEmpty(), 5_000, "snapshot não servido");
        return transport.sentOfType(MessageType.SYNC_RESPONSE).get(0).payload(SyncResponsePayload.class).sequence();
    }

    /** Se alguma aplicação local do líder está registrada como em voo. */
    @SuppressWarnings("unchecked")
    boolean hasTrackedApplies() throws ReflectiveOperationException {
        Field field = ReplicationManager.class.getDeclaredField("localAppliesInFlightByTopic");
        field.setAccessible(true);
        Map<String, NavigableSet<Long>> tracked = (Map<String, NavigableSet<Long>>) field.get(manager);
        return tracked.values().stream().anyMatch(sequences -> !sequences.isEmpty());
    }

    @Override
    public void close() throws Exception {
        handlers.values().forEach(GatedHandler::releaseAll);
        try {
            manager.close();
        } finally {
            coordinator.close();
            scheduler.shutdownNow();
        }
    }

    /** Barreira de uma aplicação: {@code entered} abre quando o {@code apply} do valor começa. */
    static final class Gate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void awaitEntered() throws InterruptedException {
            assertTrue(entered.await(10, TimeUnit.SECONDS), "o apply do valor não começou");
        }

        void release() {
            released.countDown();
        }
    }

    /** Handler de lista: guarda os valores na ordem em que o {@code apply} terminou. */
    static final class GatedHandler implements ReplicationHandler {
        final List<String> applied = new CopyOnWriteArrayList<>();
        /** Threads que rodaram {@code apply}, pelo nome. */
        final Set<String> applyThreads = ConcurrentHashMap.newKeySet();
        /** Chamado em {@code encodePayload}, sob o lock de emissão do tópico e antes de gravar no op-log. */
        volatile Runnable onEncode;
        /** Recebe cada valor codificado, no mesmo ponto de {@link #onEncode}. */
        volatile Consumer<String> onEncodedValue;
        private final Map<String, Gate> gates = new ConcurrentHashMap<>();
        private final Map<String, ConcurrentLinkedQueue<Throwable>> failures = new ConcurrentHashMap<>();
        private final Map<String, Exception> brokenValues = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();

        /** Segura o {@code apply} do valor até o teste liberar. */
        Gate gate(String value) {
            return gates.computeIfAbsent(value, ignored -> new Gate());
        }

        /** Faz as próximas aplicações do valor lançarem estes erros, um por tentativa. */
        void failNext(String value, Throwable... errors) {
            failures.computeIfAbsent(value, ignored -> new ConcurrentLinkedQueue<>()).addAll(List.of(errors));
        }

        /** Faz toda aplicação do valor lançar este erro, até {@link #heal}. */
        void breakOn(String value, Exception error) {
            brokenValues.put(value, error);
        }

        void heal(String value) {
            brokenValues.remove(value);
        }

        /** Quantas vezes o {@code apply} do valor começou. */
        int attempts(String value) {
            AtomicInteger count = attempts.get(value);
            return count == null ? 0 : count.get();
        }

        void releaseAll() {
            gates.values().forEach(Gate::release);
        }

        @Override
        public byte[] encodePayload(Object payload) {
            Runnable hook = onEncode;
            if (hook != null) {
                hook.run();
            }
            Consumer<String> observer = onEncodedValue;
            if (observer != null) {
                observer.accept(new String((byte[]) payload, StandardCharsets.UTF_8));
            }
            return (byte[]) payload;
        }

        @Override
        public void apply(UUID operationId, Object payload) throws Exception {
            String value = new String((byte[]) payload, StandardCharsets.UTF_8);
            applyThreads.add(Thread.currentThread().getName());
            attempts.computeIfAbsent(value, ignored -> new AtomicInteger()).incrementAndGet();
            Gate gate = gates.get(value);
            if (gate != null) {
                gate.entered.countDown();
                gate.released.await();
            }
            ConcurrentLinkedQueue<Throwable> pending = failures.get(value);
            Throwable failure = pending == null ? null : pending.poll();
            if (failure instanceof Error error) {
                throw error;
            }
            if (failure instanceof Exception exception) {
                throw exception;
            }
            Exception broken = brokenValues.get(value);
            if (broken != null) {
                throw broken;
            }
            applied.add(value);
        }

        @Override
        public Object getSnapshot() {
            return List.copyOf(applied);
        }

        @Override
        public void resetState() {
            applied.clear();
        }

        @Override
        public void installSnapshot(Object snapshot) {
            if (snapshot instanceof List<?> values) {
                values.forEach(value -> applied.add(String.valueOf(value)));
            }
        }
    }
}
