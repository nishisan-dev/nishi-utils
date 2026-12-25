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

package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.LeadershipListener;
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.QueueNotifyPayload;
import dev.nishisan.utils.ngrid.common.QueueSubscribePayload;
import dev.nishisan.utils.ngrid.common.QueueUnsubscribePayload;
import dev.nishisan.utils.ngrid.queue.QueueClusterService;
import dev.nishisan.utils.ngrid.metrics.NGridMetrics;
import dev.nishisan.utils.ngrid.queue.QueueConsumerCursor;
import dev.nishisan.utils.queue.NQueueHeaders;
import dev.nishisan.utils.stats.StatsUtils;

import java.io.Closeable;
import java.io.IOException;

import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * Public facing distributed queue API.
 *
 * <p>Distributed consumption is consumer-first: callers should prefer
 * {@link #openConsumer(String, String)} whenever reads may cross nodes or need a
 * stable cursor. The queue-style {@link #poll()} and {@link #peek()} helpers are
 * still available as convenience operations, but they are not the primary
 * replicated-consumption contract.
 *
 * @param <T> the element type
 */
public final class DistributedQueue<T>
        implements TransportListener, LeadershipListener, Closeable {
    private static final Logger LOGGER = Logger.getLogger(DistributedQueue.class.getName());
    private static final String COMMAND_PREFIX_OFFER = "queue.offer:";
    private static final String COMMAND_PREFIX_POLL = "queue.poll:";
    private static final String COMMAND_PREFIX_PEEK = "queue.peek:";
    private static final int MAX_LEADER_ATTEMPTS = 3;
    private static final String NOT_THE_LEADER = "Not the leader";
    /** Text of the check that opens every read of {@link QueueClusterService}, before anything is touched. */
    private static final String LEADER_SYNCING = "Leader sync in progress";
    /**
     * Up to 8.15, a leader deposed in the middle of a poll could answer {@link #NOT_THE_LEADER} too, coming from
     * the write of the consumer offset, which only gives up after 3 s of retries.
     */
    private static final Duration IMMEDIATE_REFUSAL_LIMIT = Duration.ofSeconds(2);

    private final Transport transport;
    private final ClusterCoordinator coordinator;
    private final QueueClusterService<T> queueService;
    private final String queueName;
    private final String queueOfferCommand;
    private final String queuePollCommand;
    private final String queuePeekCommand;
    private final StatsUtils stats;
    private final NodeId localNodeId;
    private final Set<NodeId> subscribers = ConcurrentHashMap.newKeySet();
    private final Object notificationMonitor = new Object();
    private final AtomicBoolean notified = new AtomicBoolean(false);
    private volatile NodeId subscribedLeader;

    /**
     * Creates a distributed queue with no stats tracking.
     *
     * @param transport    the cluster transport
     * @param coordinator  the cluster coordinator
     * @param queueService the underlying queue cluster service
     * @param queueName    the queue name
     */
    public DistributedQueue(Transport transport,
            ClusterCoordinator coordinator,
            QueueClusterService<T> queueService,
            String queueName) {
        this(transport, coordinator, queueService, queueName, null);
    }

    /**
     * Creates a distributed queue with optional stats tracking.
     *
     * @param transport    the cluster transport
     * @param coordinator  the cluster coordinator
     * @param queueService the underlying queue cluster service
     * @param queueName    the queue name
     * @param stats        stats utility, or {@code null}
     */
    public DistributedQueue(Transport transport,
            ClusterCoordinator coordinator,
            QueueClusterService<T> queueService,
            String queueName,
            StatsUtils stats) {
        this.transport = transport;
        this.coordinator = coordinator;
        this.queueService = queueService;
        this.queueName = queueName;
        this.queueOfferCommand = COMMAND_PREFIX_OFFER + queueName;
        this.queuePollCommand = COMMAND_PREFIX_POLL + queueName;
        this.queuePeekCommand = COMMAND_PREFIX_PEEK + queueName;
        this.stats = stats;
        this.localNodeId = transport.local().nodeId();
        transport.addListener(this);
        coordinator.addLeadershipListener(this);
        subscribeIfLeaderPresent();
    }

    /**
     * Returns the underlying {@link QueueClusterService}.
     *
     * <p>
     * <b>For testing only.</b> Do not use in production code.
     */
    public QueueClusterService<T> queueService() {
        return queueService;
    }

    /**
     * Offers an element to the distributed queue without key or headers. Delivery is best effort, as described
     * in {@link #offer(byte[], NQueueHeaders, Object)}.
     *
     * @param value the element to offer
     */
    public void offer(T value) {
        offer(null, NQueueHeaders.empty(), value);
    }

    /**
     * Offers an element with a routing key. Delivery is best effort, as described in
     * {@link #offer(byte[], NQueueHeaders, Object)}.
     *
     * @param key   optional routing/partitioning key
     * @param value the element to offer
     */
    public void offer(byte[] key, T value) {
        offer(key, NQueueHeaders.empty(), value);
    }

    /**
     * Offers an element with a routing key and custom headers.
     *
     * <p>Delivery is best effort. On a follower, the call is sent to the leader and repeated, up to three times,
     * when the answer is lost: the element may end up in the queue more than once, so consumers have to
     * tolerate repeated elements. After an exception the outcome is unknown: the element may be in the queue, or
     * still enter it after a timeout, and offering it again may duplicate it.
     *
     * <p>The write is confirmed by the leader and replicated asynchronously: a confirmed element may be lost
     * if the leader goes down before a follower receives it.
     *
     * @param key     optional routing/partitioning key
     * @param headers record headers
     * @param value   the element to offer
     */
    public void offer(byte[] key, NQueueHeaders headers, T value) {
        recordIngressWrite();
        if (coordinator.isLeader()) {
            recordQueueOffer();
            queueService.offer(key, headers, value);
            notifySubscribers();
        } else {
            // Forward to leader with full metadata via OfferPayload envelope.
            invokeLeader(queueOfferCommand, new OfferPayload<>(key, headers, value));
        }
    }

    /**
     * Polls the next element using queue-style semantics.
     *
     * <p>For replicated consumption with a stable cursor across nodes, prefer
     * {@link #openConsumer(String, String)}.
     *
     * <p>In a {@code TIME_BASED} queue, this is the consumer of the local node, with the same guarantee as
     * {@link DistributedQueueConsumer#poll()}. In a {@code DELETE_ON_CONSUME} queue the element is removed, and:
     * <ul>
     *   <li>the call only works on the leader; on a follower it is always refused with an
     *       {@link IllegalStateException}, and nothing is removed;</li>
     *   <li>delivery is best effort. If the call fails because the time ran out, the leader keeps the element
     *       and hands it to the next poll. If another node becomes the leader before that, or the process
     *       ends, that element may have been removed without reaching the application: at most one per
     *       call;</li>
     *   <li>several consumers may poll at the same time: they are served one at a time, in order of arrival.
     *       The wait counts towards the operation timeout, and a call whose time runs out before its turn
     *       fails without removing anything.</li>
     * </ul>
     *
     * @return the next element, or empty if the queue is empty
     * @throws IllegalStateException if the call was refused or its outcome is unknown
     */
    @SuppressWarnings("unchecked")
    public Optional<T> poll() {
        return poll(QueueConsumerCursor.legacy(localNodeId));
    }

    Optional<T> poll(QueueConsumerCursor cursor) {
        recordIngressWrite();
        if (coordinator.isLeader()) {
            return queueService.poll(cursor); // no hint: read before its turn, it could undo a seek
        }
        queueService.syncOffsetsIfNeeded();
        Long offsetHint = queueService.getCurrentOffset(cursor.offsetStoreKey());
        Object result = pollLeader(new QueueReadRequestPayload(cursor.offsetStoreKey(), offsetHint));
        if (result instanceof SerializableOptional) {
            SerializableOptional<?> opt = (SerializableOptional<?>) result;
            if (opt.isPresent()) {
                Object val = opt.value();
                if (val instanceof QueueClusterService.QueueRecord) {
                    QueueClusterService.QueueRecord<T> record = (QueueClusterService.QueueRecord<T>) val;
                    queueService.updateLocalOffset(cursor.offsetStoreKey(), record.offset() + 1);
                    return Optional.of(record.value());
                }
                // Fallback: Jackson may deserialize QueueRecord as Map when type info is lost
                if (val instanceof java.util.Map<?,?> mapVal) {
                    Object rawOffset = mapVal.get("offset");
                    Object rawValue = mapVal.get("value");
                    if (rawOffset instanceof Number && rawValue != null) {
                        long offset = ((Number) rawOffset).longValue();
                        queueService.updateLocalOffset(cursor.offsetStoreKey(), offset + 1);
                        return Optional.of((T) rawValue);
                    }
                }
                return Optional.of((T) val);
            }
            return Optional.empty();
        }
        return Optional.empty();
    }

    /**
     * Peeks at the head of the distributed queue without removing it.
     *
     * <p>For cursor-aware distributed reads, prefer a logical consumer opened via
     * {@link #openConsumer(String, String)}.
     *
     * @return the head element, or empty if the queue is empty
     */
    @SuppressWarnings("unchecked")
    public Optional<T> peek() {
        if (coordinator.isLeader()) {
            return queueService.peek();
        }
        SerializableOptional<T> result = (SerializableOptional<T>) invokeLeader(queuePeekCommand, (Object) null);
        return result.toOptional();
    }

    Optional<T> peek(QueueConsumerCursor cursor) {
        if (coordinator.isLeader()) {
            return queueService.peek(cursor);
        }
        queueService.syncOffsetsIfNeeded();
        SerializableOptional<T> result = (SerializableOptional<T>) invokeLeader(queuePeekCommand,
                new QueueReadRequestPayload(cursor.offsetStoreKey(), null));
        return result.toOptional();
    }

    /**
     * Opens a logical consumer bound to a stable {@code groupId}/{@code consumerId}
     * pair. This is the primary API for distributed queue consumption on
     * TIME_BASED queues.
     *
     * @param groupId logical consumer group
     * @param consumerId stable consumer identity
     * @return the consumer handle
     */
    public DistributedQueueConsumer<T> openConsumer(String groupId, String consumerId) {
        return new DistributedQueueConsumer<>(this, QueueConsumerCursor.of(groupId, consumerId));
    }

    long position(QueueConsumerCursor cursor) {
        queueService.syncOffsetsIfNeeded();
        return queueService.position(cursor);
    }

    void seek(QueueConsumerCursor cursor, long offset) {
        queueService.seek(cursor, offset);
    }

    /**
     * Polls when an element becomes available, blocking up to the given timeout.
     *
     * @param timeout the maximum duration to wait
     * @return the next element, or empty if the timeout expired
     */
    public Optional<T> pollWhenAvailable(Duration timeout) {
        return pollWhenAvailable(QueueConsumerCursor.legacy(localNodeId), timeout);
    }

    Optional<T> pollWhenAvailable(QueueConsumerCursor cursor, Duration timeout) {
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            return poll(cursor);
        }
        if (coordinator.isLeader()) {
            return poll(cursor);
        }
        Optional<T> immediate = poll(cursor);
        if (immediate.isPresent()) {
            return immediate;
        }
        subscribeIfLeaderPresent();
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (consumeNotification()) {
                return poll(cursor);
            }
            long remaining = deadline - System.currentTimeMillis();
            if (remaining <= 0) {
                break;
            }
            waitForNotification(remaining);
        }
        return Optional.empty();
    }

    /**
     * Subscribes to queue notifications from the current leader.
     */
    public void subscribe() {
        subscribeIfLeaderPresent();
    }

    /**
     * Unsubscribes from queue notifications.
     */
    public void unsubscribe() {
        NodeInfo leaderInfo = coordinator.leaderInfo().orElse(null);
        if (leaderInfo == null || leaderInfo.nodeId().equals(localNodeId)) {
            return;
        }
        QueueUnsubscribePayload payload = new QueueUnsubscribePayload(queueName);
        ClusterMessage request = ClusterMessage.request(MessageType.QUEUE_UNSUBSCRIBE,
                "queue-unsubscribe",
                localNodeId,
                leaderInfo.nodeId(),
                payload);
        transport.send(request);
        subscribedLeader = null;
    }

    /**
     * Forwards a poll to the leader. A poll that executed has already moved the group past the item, so unlike
     * the other commands it is repeated only when the answer proves that it did not execute. After a timeout, a
     * lost connection or any other error the outcome is unknown, and repeating would skip one more item.
     */
    private Object pollLeader(QueueReadRequestPayload body) {
        for (int attempt = 1;; attempt++) {
            NodeInfo leaderInfo = coordinator.leaderInfo()
                    .orElseThrow(() -> new IllegalStateException("No leader available"));
            if (leaderInfo.nodeId().equals(localNodeId)) {
                return executeLocal(queuePollCommand, body, localNodeId);
            }
            ClusterMessage request = ClusterMessage.request(MessageType.CLIENT_REQUEST,
                    queuePollCommand,
                    localNodeId,
                    leaderInfo.nodeId(),
                    new ClientRequestPayload(UUID.randomUUID(), queuePollCommand, body));
            long sentAt = System.nanoTime();
            ClientResponsePayload response = transport.sendAndAwait(request).join()
                    .payload(ClientResponsePayload.class);
            if (response.success()) {
                return response.body();
            }
            if (attempt == MAX_LEADER_ATTEMPTS
                    || !provesNotExecuted(response.error(), System.nanoTime() - sentAt)) {
                throw new IllegalStateException(response.error());
            }
            LOGGER.info(() -> "Leader refused the poll of queue " + queueName + " (" + response.error()
                    + "); retrying from " + localNodeId);
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted during retry", e);
            }
        }
    }

    /** A closed list: each text is only answered before the poll touches the queue or the consumer offset. */
    private static boolean provesNotExecuted(String error, long elapsedNanos) {
        return LEADER_SYNCING.equals(error)
                || NOT_THE_LEADER.equals(error) && elapsedNanos < IMMEDIATE_REFUSAL_LIMIT.toNanos();
    }

    private Object invokeLeader(String command, Object body) {
        int attempts = 0;
        while (attempts < 3) {
            attempts++;
            NodeInfo leaderInfo = coordinator.leaderInfo()
                    .orElseThrow(() -> new IllegalStateException("No leader available"));
            if (leaderInfo.nodeId().equals(transport.local().nodeId())) {
                return executeLocal(command, body, transport.local().nodeId());
            }
            ClientRequestPayload payload = new ClientRequestPayload(UUID.randomUUID(), command, body);
            ClusterMessage request = ClusterMessage.request(MessageType.CLIENT_REQUEST,
                    command,
                    transport.local().nodeId(),
                    leaderInfo.nodeId(),
                    payload);
            try {
                CompletableFuture<ClusterMessage> future = transport.sendAndAwait(request);
                ClusterMessage response = future.join();
                ClientResponsePayload responsePayload = response.payload(ClientResponsePayload.class);
                if (!responsePayload.success()) {
                    if (NOT_THE_LEADER.equals(responsePayload.error()) && attempts < 3) {
                        LOGGER.info(() -> "Leader rejected request; retrying " + command + " from "
                                + transport.local().nodeId());
                        try {
                            Thread.sleep(100);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException("Interrupted during retry", e);
                        }
                        continue;
                    }
                    throw new IllegalStateException(responsePayload.error());
                }
                return (Object) responsePayload.body();
            } catch (Exception e) {
                if (attempts >= 3) {
                    throw e;
                }
                try {
                    Thread.sleep(100);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted during retry", ie);
                }
            }
        }
        throw new IllegalStateException("Failed to invoke leader after retries");
    }

    @SuppressWarnings("unchecked")
    private Object executeLocal(String command, Object body, NodeId requestingNode) {
        if (queueOfferCommand.equals(command)) {
            recordQueueOffer();
            if (body instanceof OfferPayload<?>) {
                OfferPayload<T> payload = (OfferPayload<T>) body;
                queueService.offer(payload.key(), payload.headers(), payload.value());
            } else {
                // Legacy path: plain value without key/headers
                queueService.offer((T) body);
            }
            notifySubscribers();
            return Boolean.TRUE;
        }
        if (queuePollCommand.equals(command)) {
            String consumerKey;
            Long hintOffset;
            if (body instanceof QueueReadRequestPayload readPayload) {
                consumerKey = readPayload.consumerKey();
                hintOffset = readPayload.hintOffset();
            } else {
                consumerKey = QueueConsumerCursor.legacy(requestingNode).offsetStoreKey();
                hintOffset = body instanceof Long ? (Long) body : null;
            }
            Optional<QueueClusterService.QueueRecord<T>> recordOpt = queueService.pollRecord(consumerKey, hintOffset);
            if (recordOpt.isPresent()) {
                recordQueuePoll();
                return SerializableOptional.of(recordOpt.get());
            }
            return SerializableOptional.empty();
        }
        if (queuePeekCommand.equals(command)) {
            if (body instanceof QueueReadRequestPayload readPayload) {
                return (Object) queueService.peek(QueueConsumerCursor.fromOffsetStoreKey(readPayload.consumerKey()))
                        .map(SerializableOptional::of)
                        .orElseGet(SerializableOptional::empty);
            }
            return (Object) queueService.peek()
                    .map(SerializableOptional::of)
                    .orElseGet(SerializableOptional::empty);
        }
        throw new IllegalArgumentException("Unknown command: " + command);
    }

    /** {@inheritDoc} */
    @Override
    public void onPeerConnected(NodeInfo peer) {
        // no-op
    }

    /** {@inheritDoc} */
    @Override
    public void onPeerDisconnected(NodeId peerId) {
        subscribers.remove(peerId);
        if (peerId != null && peerId.equals(subscribedLeader)) {
            subscribedLeader = null;
        }
    }

    /** {@inheritDoc} */
    @Override
    public void onMessage(ClusterMessage message) {
        if (message.type() == MessageType.QUEUE_NOTIFY) {
            QueueNotifyPayload payload = message.payload(QueueNotifyPayload.class);
            if (queueName.equals(payload.queueName())) {
                markNotified();
            }
            return;
        }
        if (message.type() == MessageType.QUEUE_SUBSCRIBE) {
            if (!coordinator.isLeader()) {
                return;
            }
            QueueSubscribePayload payload = message.payload(QueueSubscribePayload.class);
            if (!queueName.equals(payload.queueName())) {
                return;
            }
            subscribers.add(message.source());
            if (queueService.peek().isPresent()) {
                notifySubscriber(message.source());
            }
            return;
        }
        if (message.type() == MessageType.QUEUE_UNSUBSCRIBE) {
            if (!coordinator.isLeader()) {
                return;
            }
            QueueUnsubscribePayload payload = message.payload(QueueUnsubscribePayload.class);
            if (!queueName.equals(payload.queueName())) {
                return;
            }
            subscribers.remove(message.source());
            return;
        }
        if (message.type() != MessageType.CLIENT_REQUEST) {
            return;
        }
        ClientRequestPayload payload = message.payload(ClientRequestPayload.class);
        if (!Set.of(queueOfferCommand, queuePollCommand, queuePeekCommand).contains(payload.command())) {
            return;
        }
        LOGGER.fine(() -> "Received client request " + payload.command() + " for queue " + queueName + " from "
                + message.source() + " (leader=" + coordinator.isLeader() + ")");
        ClientResponsePayload responsePayload;
        if (!coordinator.isLeader()) {
            LOGGER.fine(() -> "Rejecting client request (not leader) for " + payload.command() + " from "
                    + message.source());
            responsePayload = new ClientResponsePayload(payload.requestId(), false, null, NOT_THE_LEADER);
        } else {
            try {
                Object result = executeLocal(payload.command(), payload.body(), message.source());
                if (queuePollCommand.equals(payload.command())) {
                    subscribers.add(message.source());
                }
                responsePayload = new ClientResponsePayload(payload.requestId(), true, result, null);
            } catch (RuntimeException e) {
                String messageText = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                if (queuePollCommand.equals(payload.command()) && NOT_THE_LEADER.equals(messageText)) {
                    // Leadership was lost with the poll under way: the bare text would tell the caller that
                    // nothing executed.
                    messageText = "Leadership lost during the poll; its outcome is unknown";
                }
                responsePayload = new ClientResponsePayload(payload.requestId(), false, null, messageText);
            }
        }
        ClusterMessage response = ClusterMessage.response(message, responsePayload);
        transport.send(response);
    }

    /** {@inheritDoc} */
    @Override
    public void close() throws IOException {
        transport.removeListener(this);
        coordinator.removeLeadershipListener(this);
        unsubscribe();
        queueService.close();
    }

    private void recordQueueOffer() {
        if (stats == null) {
            return;
        }
        stats.notifyHitCounter(NGridMetrics.writeNode(localNodeId));
        stats.notifyHitCounter(NGridMetrics.queueOffer(localNodeId));
    }

    /** {@inheritDoc} */
    @Override
    public void onLeaderChanged(NodeId newLeader) {
        if (localNodeId.equals(newLeader)) {
            subscribedLeader = null;
            return;
        }
        subscribedLeader = null;
        if (newLeader != null) {
            queueService.onLeadershipLost();
        }
        queueService.syncOffsetsIfNeeded();
        subscribeIfLeaderPresent();
    }

    private void subscribeIfLeaderPresent() {
        NodeInfo leaderInfo = coordinator.leaderInfo().orElse(null);
        if (leaderInfo == null) {
            return;
        }
        if (leaderInfo.nodeId().equals(localNodeId)) {
            return;
        }
        if (leaderInfo.nodeId().equals(subscribedLeader)) {
            return;
        }
        queueService.syncOffsetsIfNeeded();
        QueueSubscribePayload payload = new QueueSubscribePayload(queueName);
        ClusterMessage request = ClusterMessage.request(MessageType.QUEUE_SUBSCRIBE,
                "queue-subscribe",
                localNodeId,
                leaderInfo.nodeId(),
                payload);
        transport.send(request);
        markNotified();
        subscribedLeader = leaderInfo.nodeId();
    }

    private void notifySubscribers() {
        if (!coordinator.isLeader()) {
            return;
        }
        for (NodeId subscriber : subscribers) {
            notifySubscriber(subscriber);
        }
    }

    private void notifySubscriber(NodeId subscriber) {
        if (subscriber == null || subscriber.equals(localNodeId)) {
            return;
        }
        QueueNotifyPayload payload = new QueueNotifyPayload(queueName);
        ClusterMessage notify = ClusterMessage.request(MessageType.QUEUE_NOTIFY,
                "queue-notify",
                localNodeId,
                subscriber,
                payload);
        transport.send(notify);
    }

    private void markNotified() {
        notified.set(true);
        synchronized (notificationMonitor) {
            notificationMonitor.notifyAll();
        }
    }

    private boolean consumeNotification() {
        return notified.getAndSet(false);
    }

    private void waitForNotification(long millis) {
        synchronized (notificationMonitor) {
            if (notified.get()) {
                return;
            }
            try {
                notificationMonitor.wait(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void recordQueuePoll() {
        if (stats == null) {
            return;
        }
        stats.notifyHitCounter(NGridMetrics.writeNode(localNodeId));
        stats.notifyHitCounter(NGridMetrics.queuePoll(localNodeId));
    }

    private void recordIngressWrite() {
        if (stats == null) {
            return;
        }
        stats.notifyHitCounter(NGridMetrics.ingressWrite(localNodeId));
    }
}
