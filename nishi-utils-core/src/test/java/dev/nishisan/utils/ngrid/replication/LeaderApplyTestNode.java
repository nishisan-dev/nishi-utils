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
import dev.nishisan.utils.ngrid.common.HandbackRequestPayload;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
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
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Apoio dos testes de ordem de aplicação no líder (8.16.0): um nó sozinho, líder, com transporte em memória e um
 * handler por tópico cujo {@code apply} o teste segura, libera ou faz falhar por valor.
 */
final class LeaderApplyTestNode implements AutoCloseable {

    static final NodeId LOCAL = NodeId.of("aaa-leader");
    static final NodeId REQUESTER = NodeId.of("mmm-requester");
    /** Par de maior afinidade: lidera no lugar deste nó quando anuncia estar à frente. */
    static final NodeId RIVAL = NodeId.of("zzz-rival");
    /** Fronteira anunciada pelo rival depois de tomar a liderança. */
    static final long RIVAL_WATERMARK = 1_000L;

    final ScriptedTransport transport;
    final ClusterCoordinator coordinator;
    final ReplicationManager manager;
    private final Map<String, GatedHandler> handlers;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    /** Último líder de que o {@link ReplicationManager} já foi avisado, e não só o que o coordenador escolheu. */
    private volatile NodeId announcedLeader;
    private volatile long rivalWatermark;
    private volatile boolean rivalLeads;
    private volatile ScheduledFuture<?> rivalHeartbeats;

    private LeaderApplyTestNode(Path data, Duration operationTimeout, boolean leaderLocalApply,
            UnaryOperator<ReplicationConfig.Builder> settings, Map<String, GatedHandler> handlers) {
        this.handlers = handlers;
        this.transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), 50), List.of());
        this.coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(5),
                        Duration.ofSeconds(60), 1, null).withPairMode(true), scheduler);
        this.manager = new ReplicationManager(transport, coordinator,
                settings.apply(ReplicationConfig.builder(1).strictConsistency(false)
                        .leaderLocalApply(leaderLocalApply)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(operationTimeout).dataDirectory(data)).build());
        handlers.forEach(manager::registerHandler);
    }

    /** Sobe o nó com um handler por tópico e espera ele liderar e aceitar escritas. */
    static LeaderApplyTestNode start(Path data, Duration operationTimeout, boolean leaderLocalApply,
            String... topics) throws InterruptedException {
        return start(data, operationTimeout, leaderLocalApply, UnaryOperator.identity(), topics);
    }

    /** Como {@link #start(Path, Duration, String...)}, com o handback por afinidade ligado. */
    static LeaderApplyTestNode startWithHandback(Path data, Duration operationTimeout, String... topics)
            throws InterruptedException {
        return start(data, operationTimeout, true, builder -> builder.affinityHandbackMode(true), topics);
    }

    /** Sobe o nó com ajustes próprios na configuração de replicação. */
    static LeaderApplyTestNode start(Path data, Duration operationTimeout, boolean leaderLocalApply,
            UnaryOperator<ReplicationConfig.Builder> settings, String... topics) throws InterruptedException {
        Map<String, GatedHandler> handlers = new ConcurrentHashMap<>();
        for (String topic : topics) {
            handlers.put(topic, new GatedHandler());
        }
        LeaderApplyTestNode node = new LeaderApplyTestNode(data, operationTimeout, leaderLocalApply, settings,
                handlers);
        node.manager.start();
        // Depois do manager, que se registra ao iniciar: quando este aviso chega, ele já tratou a mudança.
        node.coordinator.addLeadershipListener(leader -> node.announcedLeader = leader);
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

    /** Conecta o rival, atrás deste nó: ele não toma a liderança. */
    void connectRivalBehind() throws InterruptedException {
        rivalWatermark = 0L;
        rivalLeads = false;
        transport.connect(new NodeInfo(RIVAL, "127.0.0.1", 2, Set.of(), 100));
        rivalHeartbeats = scheduler.scheduleAtFixedRate(this::deliverRivalHeartbeat, 0, 50, TimeUnit.MILLISECONDS);
    }

    private void deliverRivalHeartbeat() {
        deliverRivalHeartbeat(coordinator.getLeaderEpoch());
    }

    private void deliverRivalHeartbeat(long epoch) {
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", RIVAL, null,
                HeartbeatPayload.now(rivalWatermark, epoch, rivalLeads)));
    }

    /** O rival, ainda líder, anuncia uma época acima da que este nó conhece. */
    void raiseRivalEpoch() throws InterruptedException {
        long epoch = coordinator.getLeaderEpoch() + 1;
        TopicHoldTestSupport.awaitCondition(() -> {
            deliverRivalHeartbeat(epoch);
            return coordinator.getLeaderEpoch() == epoch;
        }, 10_000, "o nó deve adotar a época do rival");
    }

    /** Rebaixa este nó: o rival anuncia estar à frente e passa a liderar. */
    void demote() throws InterruptedException {
        if (rivalHeartbeats == null) {
            connectRivalBehind();
        }
        rivalWatermark = RIVAL_WATERMARK;
        TopicHoldTestSupport.awaitCondition(() -> !coordinator.isLeader()
                && RIVAL.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null))
                && RIVAL.equals(announcedLeader), 15_000,
                "o nó deve ceder a liderança ao rival que está à frente");
        rivalLeads = true;
    }

    /** Derruba o rival e espera este nó liderar de novo, com a replicação já avisada e o portão dela decidido. */
    void promoteAgain() throws InterruptedException {
        rivalHeartbeats.cancel(true);
        rivalHeartbeats = null;
        transport.disconnect(RIVAL);
        TopicHoldTestSupport.awaitCondition(() -> coordinator.isLeader() && LOCAL.equals(announcedLeader), 20_000,
                "o nó sozinho deve voltar a liderar");
    }

    /** O rival pede o handback até o nó congelar a produção. */
    void requestHandbackUntilFrozen() throws InterruptedException {
        TopicHoldTestSupport.awaitCondition(() -> {
            transport.deliver(ClusterMessage.request(MessageType.HANDBACK_REQUEST, "handback", RIVAL, LOCAL,
                    new HandbackRequestPayload(RIVAL, 0L, 0L)));
            return manager.isHandoverFreezing();
        }, 10_000, "o pedido de handback deve congelar a produção");
    }

    /** Entrega um lote do stream do rival com as sequências {@code first..last} do tópico. */
    void deliverRivalFrames(String topic, int first, int last, String prefix) {
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", RIVAL, LOCAL,
                new RelayStreamBatchPayload(topic, first,
                        TopicHoldTestSupport.frames(topic, coordinator.getLeaderEpoch(), RIVAL, first, last, prefix),
                        RIVAL_WATERMARK, 1L, false)));
    }

    /** O rival responde que o pedido está abaixo da retenção: o nó tem de pedir um snapshot. */
    void deliverNeedSnapshot(String topic) {
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", RIVAL, LOCAL,
                new RelayStreamBatchPayload(topic, 1L, List.of(), RIVAL_WATERMARK, 500L, true)));
    }

    /** Quadros do op-log deste líder para o tópico, como um seguidor os recebe, a partir da sequência 1. */
    List<byte[]> streamFrames(String topic) throws InterruptedException {
        transport.clearSent();
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_FETCH, "stream", REQUESTER, LOCAL,
                new RelayStreamFetchPayload(topic, 1L, 100)));
        TopicHoldTestSupport.awaitCondition(
                () -> !transport.sentOfType(MessageType.RELAY_STREAM_BATCH).isEmpty(), 5_000, "stream não servido");
        return transport.sentOfType(MessageType.RELAY_STREAM_BATCH).get(0).payload(RelayStreamBatchPayload.class)
                .frames();
    }

    /** Entrega estes quadros como o começo do stream do rival. */
    void deliverRivalStream(String topic, List<byte[]> frames) {
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", RIVAL, LOCAL,
                new RelayStreamBatchPayload(topic, 1L, frames, RIVAL_WATERMARK, 1L, false)));
    }

    /** Pedidos de stream enviados para o tópico. */
    long fetches(String topic) {
        return transport.sentOfType(MessageType.RELAY_STREAM_FETCH).stream()
                .filter(message -> message.payload(RelayStreamFetchPayload.class).topic().equals(topic)).count();
    }

    /** Pedidos de stream do tópico a partir desta sequência. */
    long fetchesFrom(String topic, long from) {
        return transport.sentOfType(MessageType.RELAY_STREAM_FETCH).stream()
                .map(message -> message.payload(RelayStreamFetchPayload.class))
                .filter(fetch -> fetch.topic().equals(topic) && fetch.fromSequence() == from).count();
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

    /** Pista de aplicação do tópico. */
    @SuppressWarnings("unchecked")
    TopicApplyLane lane(String topic) {
        try {
            Field field = ReplicationManager.class.getDeclaredField("applyLanes");
            field.setAccessible(true);
            return ((Map<String, TopicApplyLane>) field.get(manager)).get(topic);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /** Se alguma aplicação local do líder está registrada como em voo. */
    @SuppressWarnings("unchecked")
    boolean hasTrackedApplies() {
        try {
            Field field = ReplicationManager.class.getDeclaredField("localAppliesInFlightByTopic");
            field.setAccessible(true);
            Map<String, NavigableSet<Long>> tracked = (Map<String, NavigableSet<Long>>) field.get(manager);
            return tracked.values().stream().anyMatch(sequences -> !sequences.isEmpty());
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Quem escreveu recebe o resultado pouco antes de a operação sair das contas do nó. */
    void awaitNothingPending() throws InterruptedException {
        TopicHoldTestSupport.awaitCondition(() -> manager.getPendingOperationsCount() == 0 && !hasTrackedApplies(),
                10_000, "nenhuma operação deve ficar pendente");
    }

    @Override
    public void close() throws Exception {
        handlers.values().forEach(GatedHandler::releaseAll);
        ScheduledFuture<?> heartbeats = rivalHeartbeats;
        if (heartbeats != null) {
            heartbeats.cancel(true);
        }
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
        /** Chamado logo depois da virada de uma instalação de snapshot, na mesma thread. */
        volatile Runnable onCutover;
        private final Map<String, Gate> gates = new ConcurrentHashMap<>();
        private final Map<String, ConcurrentLinkedQueue<Throwable>> failures = new ConcurrentHashMap<>();
        private final Map<String, Callable<?>> actions = new ConcurrentHashMap<>();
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

        /** Roda esta ação em cada {@code apply} do valor, antes de guardá-lo; o que ela lança sai do {@code apply}. */
        void during(String value, Callable<?> action) {
            actions.put(value, action);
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
            Callable<?> action = actions.get(value);
            if (action != null) {
                action.call();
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

        @Override
        public void onSnapshotCommitted() {
            Runnable hook = onCutover;
            if (hook != null) {
                hook.run();
            }
        }
    }
}
