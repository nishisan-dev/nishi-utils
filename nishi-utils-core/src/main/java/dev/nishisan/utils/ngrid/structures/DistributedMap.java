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
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.map.EncodedCommand;
import dev.nishisan.utils.ngrid.map.MapReplicationCodec;
import dev.nishisan.utils.ngrid.map.MapReplicationCommand;
import dev.nishisan.utils.ngrid.metrics.NGridMetrics;
import dev.nishisan.utils.stats.StatsUtils;

import java.io.Closeable;
import java.io.IOException;

import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Distributed map facade exposing a subset of {@link java.util.Map} operations
 * with
 * leader based replication.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public final class DistributedMap<K, V>
        implements java.util.Map<K, V>, TransportListener, Closeable {
    private static final String COMMAND_PREFIX_PUT = "map.put:";
    private static final String COMMAND_PREFIX_REMOVE = "map.remove:";
    private static final String COMMAND_PREFIX_GET = "map.get:";
    private static final String COMMAND_PREFIX_DESTROY = "map.destroy:";
    private static final String COMMAND_PREFIX_CLEAR = "map.clear:";

    private final Transport transport;
    private final ClusterCoordinator coordinator;
    private final MapClusterService<K, V> mapService;
    private final String mapName;
    private final String mapPutCommand;
    private final String mapRemoveCommand;
    private final String mapGetCommand;
    private final String mapDestroyCommand;
    private final String mapClearCommand;
    private final StatsUtils stats;
    private final dev.nishisan.utils.ngrid.replication.ReplicationManager replicationManager;
    private final NodeId localNodeId;
    private volatile boolean closed;
    private volatile Runnable onDestroyCallback;

    /**
     * Creates a distributed map with default name and no stats or replication
     * manager.
     *
     * @param transport   the cluster transport
     * @param coordinator the cluster coordinator
     * @param mapService  the underlying map cluster service
     */
    public DistributedMap(Transport transport, ClusterCoordinator coordinator, MapClusterService<K, V> mapService) {
        this(transport, coordinator, mapService, MapClusterService.DEFAULT_MAP_NAME, null, null);
    }

    /**
     * Creates a distributed map with a custom name and no stats or replication
     * manager.
     *
     * @param transport   the cluster transport
     * @param coordinator the cluster coordinator
     * @param mapService  the underlying map cluster service
     * @param mapName     the map name
     */
    public DistributedMap(Transport transport, ClusterCoordinator coordinator, MapClusterService<K, V> mapService,
            String mapName) {
        this(transport, coordinator, mapService, mapName, null, null);
    }

    /**
     * Creates a distributed map with optional stats.
     *
     * @param transport   the cluster transport
     * @param coordinator the cluster coordinator
     * @param mapService  the underlying map cluster service
     * @param mapName     the map name
     * @param stats       stats utility, or {@code null}
     */
    public DistributedMap(Transport transport,
            ClusterCoordinator coordinator,
            MapClusterService<K, V> mapService,
            String mapName,
            StatsUtils stats) {
        this(transport, coordinator, mapService, mapName, stats, null);
    }

    /**
     * Creates a distributed map with all configuration options.
     *
     * @param transport          the cluster transport
     * @param coordinator        the cluster coordinator
     * @param mapService         the underlying map cluster service
     * @param mapName            the map name
     * @param stats              stats utility, or {@code null}
     * @param replicationManager the replication manager for bounded reads, or
     *                           {@code null}
     */
    public DistributedMap(Transport transport,
            ClusterCoordinator coordinator,
            MapClusterService<K, V> mapService,
            String mapName,
            StatsUtils stats,
            dev.nishisan.utils.ngrid.replication.ReplicationManager replicationManager) {
        this.transport = transport;
        this.coordinator = coordinator;
        this.mapService = mapService;
        this.mapName = mapName;
        this.stats = stats;
        this.replicationManager = replicationManager;
        this.localNodeId = transport.local().nodeId();
        if (this.mapName == null || this.mapName.isBlank()) {
            throw new IllegalArgumentException("mapName cannot be blank");
        }
        this.mapPutCommand = COMMAND_PREFIX_PUT + this.mapName;
        this.mapRemoveCommand = COMMAND_PREFIX_REMOVE + this.mapName;
        this.mapGetCommand = COMMAND_PREFIX_GET + this.mapName;
        this.mapDestroyCommand = COMMAND_PREFIX_DESTROY + this.mapName;
        this.mapClearCommand = COMMAND_PREFIX_CLEAR + this.mapName;
        transport.addListener(this);
    }

    /**
     * Sets a callback invoked when this map is destroyed or closed.
     * Used by {@link NGridNode} to remove the map from its internal registry.
     *
     * @param callback the callback to invoke on destroy
     */
    void setOnDestroyCallback(Runnable callback) {
        this.onDestroyCallback = callback;
    }

    /**
     * Returns {@code true} if this map has been closed or destroyed.
     *
     * @return whether the map is closed
     */
    public boolean isClosed() {
        return closed;
    }

    /**
     * Puts a key-value pair into the distributed map, returning the previous
     * value associated with the key, or {@code null} if there was none.
     * This is the {@link java.util.Map} contract method; use {@link #putOptional}
     * for the {@link Optional}-based variant.
     *
     * @param key   the key
     * @param value the value
     * @return the previous value, or {@code null}
     * @throws IllegalStateException if the write fails or its outcome is unknown, see {@link #putOptional}
     */
    @Override
    public V put(K key, V value) {
        return putOptional(key, value).orElse(null);
    }

    /**
     * Puts a key-value pair into the distributed map.
     * <p>
     * If the calling thread is interrupted while this node, as leader, waits for the write to be
     * confirmed, this method throws {@code IllegalStateException("Replication operation interrupted")}
     * and keeps the interrupt flag set. That means the outcome is <b>unknown</b>, not that the write was
     * refused: it may already be recorded, and is then applied and replicated as usual. Putting
     * the same value again is a second write and may overwrite a newer value.
     *
     * @param key   the key
     * @param value the value
     * @return the previous value, or empty
     * @throws IllegalStateException if the write fails or its outcome is unknown
     */
    @SuppressWarnings("unchecked")
    public Optional<V> putOptional(K key, V value) {
        recordIngressWrite();
        if (coordinator.isLeader()) {
            if (!coordinator.hasValidLease()) {
                throw new IllegalStateException("Leader lease expired, cannot accept writes");
            }
            recordMapPut();
            return mapService.put(key, value);
        }
        // Follower path: encode the command via MapReplicationCodec (preserves concrete
        // POJO types) and wrap in EncodedCommand so that Jackson does not flatten the
        // byte[] to a Base64 String. @JsonTypeInfo(CLASS) on ClientRequestPayload.body
        // writes the @class discriminator, allowing the leader to deserialize the body
        // back as EncodedCommand instead of String.
        byte[] encoded = MapReplicationCodec.encode(MapReplicationCommand.put(key, value));
        SerializableOptional<V> result = (SerializableOptional<V>) invokeLeader(mapPutCommand, new EncodedCommand(encoded));
        return result.toOptional();
    }

    /**
     * Removes the entry for a key from the distributed map, returning the
     * previous value, or {@code null} if there was none.
     * This is the {@link java.util.Map} contract method; use {@link #removeOptional}
     * for the {@link Optional}-based variant.
     *
     * @param key the key to remove
     * @return the previous value, or {@code null}
     * @throws IllegalStateException if the removal fails or its outcome is unknown, see
     *                               {@link #removeOptional}
     */
    @Override
    @SuppressWarnings("unchecked")
    public V remove(Object key) {
        return removeOptional((K) key).orElse(null);
    }

    /**
     * Removes the entry for a key from the distributed map.
     * <p>
     * If the calling thread is interrupted while this node, as leader, waits for the removal to be
     * confirmed, this method throws {@code IllegalStateException("Replication operation interrupted")}
     * and keeps the interrupt flag set. That means the outcome is <b>unknown</b>, not that the removal
     * was refused: it may already be recorded, and the entry may still disappear. Removing the key again
     * is a second removal and may drop a value written in between.
     *
     * @param key the key to remove
     * @return the previous value, or empty
     * @throws IllegalStateException if the removal fails or its outcome is unknown
     */
    @SuppressWarnings("unchecked")
    public Optional<V> removeOptional(K key) {
        recordIngressWrite();
        if (coordinator.isLeader()) {
            if (!coordinator.hasValidLease()) {
                throw new IllegalStateException("Leader lease expired, cannot accept writes");
            }
            recordMapRemove();
            return mapService.remove(key);
        }
        // Follower path: same rationale as put() — wrap encoded bytes in EncodedCommand.
        byte[] encoded = MapReplicationCodec.encode(MapReplicationCommand.remove(key));
        SerializableOptional<V> result = (SerializableOptional<V>) invokeLeader(mapRemoveCommand, new EncodedCommand(encoded));
        return result.toOptional();
    }

    /**
     * Removes all entries whose string key starts with {@code prefix} from the
     * local in-memory state, persisting tombstones to disk if enabled.
     * No Raft replication is triggered — safe to call during snapshot install.
     *
     * <p>
     * Used by {@link dev.nishisan.utils.ngrid.queue.DistributedOffsetStore#reset()}
     * to clear stale consumer offsets after a queue snapshot install.
     *
     * @param prefix the key prefix (must not be null)
     */
    public void removeByPrefix(String prefix) {
        mapService.clearLocalByPrefix(prefix);
    }

    /**
     * Retrieves the value for a key using {@link Consistency#STRONG}, returning
     * the value or {@code null} if absent. This is the {@link java.util.Map}
     * contract method; use {@link #getOptional} for the {@link Optional}-based
     * variant or {@link #getOptional(Object, Consistency)} to pick a consistency
     * level.
     *
     * @param key the key
     * @return the value, or {@code null}
     */
    @Override
    @SuppressWarnings("unchecked")
    public V get(Object key) {
        return getOptional((K) key, Consistency.STRONG).orElse(null);
    }

    /**
     * Retrieves the value for a key using {@link Consistency#STRONG}, wrapped in
     * an {@link Optional}.
     *
     * @param key the key
     * @return the value, or empty
     */
    public Optional<V> getOptional(K key) {
        return getOptional(key, Consistency.STRONG);
    }

    /**
     * Returns an unmodifiable view of the keys in the local replica.
     * This is an eventually-consistent snapshot — no replication or
     * leader routing is involved.
     *
     * @return an unmodifiable set of keys
     */
    @Override
    public Set<K> keySet() {
        return mapService.keySet();
    }

    /**
     * Returns {@code true} if the local replica contains a mapping for the
     * specified key. This is an eventually-consistent check — no replication
     * or leader routing is involved.
     *
     * @param key the key to check
     * @return {@code true} if the key is present in the local replica
     */
    @Override
    @SuppressWarnings("unchecked")
    public boolean containsKey(Object key) {
        return mapService.get((K) key).isPresent();
    }

    /**
     * Returns {@code true} if the local replica maps one or more keys to the
     * specified value. This is an eventually-consistent linear scan — no
     * replication or leader routing is involved.
     *
     * @param value the value to search for
     * @return {@code true} if the value is present in the local replica
     */
    @Override
    public boolean containsValue(Object value) {
        return mapService.containsValue(value);
    }

    /**
     * Returns an unmodifiable snapshot of the values in the local replica.
     * Eventually-consistent and safe to iterate under concurrent writes
     * (no {@link java.util.ConcurrentModificationException}).
     *
     * @return an unmodifiable collection of values
     */
    @Override
    public java.util.Collection<V> values() {
        return mapService.values();
    }

    /**
     * Returns an unmodifiable snapshot of the entries in the local replica.
     * Eventually-consistent and safe to iterate under concurrent writes
     * (no {@link java.util.ConcurrentModificationException}).
     *
     * @return an unmodifiable set of entries
     */
    @Override
    public Set<java.util.Map.Entry<K, V>> entrySet() {
        return mapService.entrySet();
    }

    /**
     * Returns the number of entries in the local replica.
     * This is an eventually-consistent value — no replication or
     * leader routing is involved.
     *
     * @return the number of entries
     */
    @Override
    public int size() {
        return mapService.size();
    }

    /**
     * Returns {@code true} if the local replica contains no entries.
     * This is an eventually-consistent value — no replication or
     * leader routing is involved.
     *
     * @return {@code true} if empty
     */
    @Override
    public boolean isEmpty() {
        return mapService.size() == 0;
    }

    /**
     * Puts all entries from the given map into the distributed map,
     * replicating each entry individually. Each put is a separate
     * replicated operation.
     *
     * @param entries the entries to put
     */
    @Override
    public void putAll(java.util.Map<? extends K, ? extends V> entries) {
        java.util.Objects.requireNonNull(entries, "entries");
        for (java.util.Map.Entry<? extends K, ? extends V> entry : entries.entrySet()) {
            put(entry.getKey(), entry.getValue());
        }
    }

    /**
     * Removes all entries from the distributed map, keeping it reusable.
     * The CLEAR is replicated across the cluster (leader-based): the leader
     * applies it locally and replicates to followers, which empty their local
     * replica while keeping persistence alive. Followers route the request to
     * the leader (same path as {@link #put}/{@link #remove}).
     * <p>
     * If the calling thread is interrupted while this node, as leader, waits for the clear to be
     * confirmed, this method throws {@code IllegalStateException("Replication operation interrupted")}
     * and keeps the interrupt flag set. That means the outcome is <b>unknown</b>, not that the clear was
     * refused: it may already be recorded, and the map may still be emptied. Clearing again is a second
     * clear and may drop entries written in between.
     *
     * @throws IllegalStateException if the clear fails or its outcome is unknown
     */
    @Override
    public void clear() {
        recordIngressWrite();
        if (coordinator.isLeader()) {
            if (!coordinator.hasValidLease()) {
                throw new IllegalStateException("Leader lease expired, cannot accept writes");
            }
            mapService.clearReplicated();
            return;
        }
        byte[] encoded = MapReplicationCodec.encode(MapReplicationCommand.clear());
        invokeLeader(mapClearCommand, new EncodedCommand(encoded));
    }

    /**
     * Replaces each entry's value with the result of the given function,
     * issuing a <em>replicated</em> {@code put} per entry. Overrides the
     * {@link java.util.Map} default, whose {@code entry.setValue} would mutate
     * only the throwaway local snapshot returned by {@link #entrySet()} without
     * replicating. Iterates over the local replica snapshot.
     *
     * @param function the function computing the new value for each entry
     */
    @Override
    public void replaceAll(java.util.function.BiFunction<? super K, ? super V, ? extends V> function) {
        java.util.Objects.requireNonNull(function, "function");
        for (java.util.Map.Entry<K, V> entry : entrySet()) {
            put(entry.getKey(), function.apply(entry.getKey(), entry.getValue()));
        }
    }

    // equals()/hashCode() are intentionally NOT overridden — identity semantics
    // (inherited from Object) are required and content-based equality is unsafe here:
    //   1. DistributedMap registers itself as a TransportListener, which the transport
    //      keeps in a CopyOnWriteArraySet (dedup by equals). Content-based equality would
    //      make two empty maps "equal", so registering a second empty map on a node would
    //      be silently dropped — that map would never receive onMessage and its routed
    //      reads/writes would hang. Identity keeps every map a distinct listener.
    //   2. The content is mutable and may hold hundreds of thousands of entries, so a
    //      Map-contract equals/hashCode would be O(n) and change as the map mutates —
    //      breaking any hash-based container the map is placed in.
    // This matches distributed-map implementations like Hazelcast IMap, which also use
    // identity rather than content equality.

    /**
     * Retrieves the value for a key with the specified consistency level,
     * wrapped in an {@link Optional}.
     *
     * @param key         the key
     * @param consistency the desired consistency
     * @return the value, or empty
     */
    public Optional<V> getOptional(K key, Consistency consistency) {
        if (coordinator.isLeader()) {
            return mapService.get(key);
        }

        boolean canReadLocally = false;
        if (consistency.level() == ConsistencyLevel.EVENTUAL) {
            canReadLocally = true;
        } else if (consistency.level() == ConsistencyLevel.BOUNDED) {
            // Issue #178: bound the lag of THIS map's topic (leader HWM per topic, learned from the
            // stream) rather than the aggregate across every replicated topic — the aggregate could
            // be inflated by a busy unrelated topic or read zero while this map was still behind.
            String topic = "map:" + mapName;
            if (replicationManager != null && replicationManager.getLeaderHighWatermark(topic) > 0L) {
                canReadLocally = replicationManager.getReplicationLag(topic) <= consistency.maxLag();
            } else {
                long leaderWatermark = coordinator.getTrackedLeaderHighWatermark();
                if (leaderWatermark < 0) {
                    // Leader watermark unknown: conservatively route to the leader.
                    canReadLocally = false;
                } else {
                    long localSequence = replicationManager != null ? replicationManager.getLastAppliedSequence() : 0;
                    long lag = leaderWatermark - localSequence;
                    if (lag <= consistency.maxLag()) {
                        canReadLocally = true;
                    }
                }
            }
        }

        if (canReadLocally) {
            return mapService.get(key);
        }

        try {
            SerializableOptional<V> result = (SerializableOptional<V>) invokeLeader(mapGetCommand, key);
            return result.toOptional();
        } catch (IllegalStateException e) {
            // If the leader's map was destroyed locally, fall back to local read
            // rather than propagating the error — the local replica may still have data.
            if (e.getMessage() != null && e.getMessage().startsWith("Map not found:")) {
                return mapService.get(key);
            }
            throw e;
        }
    }

    private Object invokeLeader(String command, Object body) {
        int maxAttempts = 5;
        long backoffMs = 200;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            NodeInfo leaderInfo = coordinator.leaderInfo().orElse(null);
            if (leaderInfo == null) {
                if (attempt >= maxAttempts) {
                    throw new IllegalStateException("No leader available after " + maxAttempts + " attempts");
                }
                sleep(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 2000);
                continue;
            }
            if (leaderInfo.nodeId().equals(transport.local().nodeId())) {
                return executeLocal(command, body);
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
                    if ("Not the leader".equals(responsePayload.error()) && attempt < maxAttempts) {
                        sleep(backoffMs);
                        backoffMs = Math.min(backoffMs * 2, 2000);
                        continue;
                    }
                    throw new IllegalStateException(responsePayload.error());
                }
                return responsePayload.body();
            } catch (Exception e) {
                if (attempt >= maxAttempts) {
                    throw e;
                }
                sleep(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 2000);
            }
        }
        throw new IllegalStateException("Failed to invoke leader after retries");
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during retry backoff", e);
        }
    }

    @SuppressWarnings("unchecked")
    private Object executeLocal(String command, Object body) {
        if (command.equals(mapPutCommand)) {
            // When routed via the network (follower → leader) the body arrives as
            // EncodedCommand — a POJO wrapper around the MapReplicationCodec bytes.
            // When the leader calls executeLocal() directly (leader path), the body
            // is still a raw MapEntry. Decode accordingly.
            K key;
            V value;
            if (body instanceof EncodedCommand ec) {
                MapReplicationCommand cmd = MapReplicationCodec.decode(ec.payload());
                key   = (K) cmd.key();
                value = (V) cmd.value();
            } else {
                MapEntry<K, V> entry = (MapEntry<K, V>) body;
                key   = entry.key();
                value = entry.value();
            }
            recordMapPut();
            return mapService.put(key, value)
                    .map(SerializableOptional::of)
                    .orElseGet(SerializableOptional::empty);
        }
        if (command.equals(mapRemoveCommand)) {
            K key;
            if (body instanceof EncodedCommand ec) {
                MapReplicationCommand cmd = MapReplicationCodec.decode(ec.payload());
                key = (K) cmd.key();
            } else {
                key = (K) body;
            }
            recordMapRemove();
            return mapService.remove(key)
                    .map(SerializableOptional::of)
                    .orElseGet(SerializableOptional::empty);
        }
        if (command.equals(mapGetCommand)) {
            return mapService.get((K) body)
                    .map(SerializableOptional::of)
                    .orElseGet(SerializableOptional::empty);
        }
        if (command.equals(mapDestroyCommand)) {
            mapService.destroyReplicated();
            return Boolean.TRUE;
        }
        if (command.equals(mapClearCommand)) {
            mapService.clearReplicated();
            return Boolean.TRUE;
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
        // no-op
    }

    /** {@inheritDoc} */
    @Override
    public void onMessage(ClusterMessage message) {
        if (closed) {
            return;
        }
        if (message.type() != MessageType.CLIENT_REQUEST) {
            return;
        }
        ClientRequestPayload payload = message.payload(ClientRequestPayload.class);
        if (!Set.of(mapPutCommand, mapRemoveCommand, mapGetCommand, mapDestroyCommand, mapClearCommand).contains(payload.command())) {
            return;
        }
        ClientResponsePayload responsePayload;
        if (!coordinator.isLeader()) {
            responsePayload = new ClientResponsePayload(payload.requestId(), false, null, "Not the leader");
        } else {
            try {
                Object result = executeLocal(payload.command(), payload.body());
                responsePayload = new ClientResponsePayload(payload.requestId(), true, result, null);
            } catch (RuntimeException e) {
                String messageText = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                responsePayload = new ClientResponsePayload(payload.requestId(), false, null, messageText);
            }
        }
        ClusterMessage response = ClusterMessage.response(message, responsePayload);
        transport.send(response);
    }

    /** {@inheritDoc} */
    @Override
    public void close() throws IOException {
        closed = true;
        Runnable cb = onDestroyCallback;
        if (cb != null) {
            cb.run();
        }
        transport.removeListener(this);
        // Note: mapService is NOT closed here because it may be shared by multiple
        // DistributedMap instances.
        // The owner (NGridNode) is responsible for closing MapClusterService instances.
    }

    /**
     * Destrói o mapa distribuído replicando o comando DESTROY para todos os nós
     * do cluster via pipeline de replicação leader-based.
     *
     * Fluxo Negocial
     * 1. Se o nó local é o líder com lease válido, invoca
     *    {@link MapClusterService#destroyReplicated()} diretamente.
     * 2. Se o nó local é follower, encaminha a requisição ao líder via
     *    {@code CLIENT_REQUEST} (mesmo mecanismo de {@code put}/{@code remove}).
     * 3. O líder replica o comando DESTROY para todos os nós — cada nó, ao
     *    aplicar, limpa os dados em memória e apaga os arquivos de persistência.
     * 4. Após a confirmação, remove o listener de transporte via {@link #close()}.
     * <p>
     * Se a thread que chama for interrompida enquanto este nó, como líder, espera a confirmação, o
     * método lança {@code IllegalStateException("Replication operation interrupted")} e mantém a flag de
     * interrupção ligada. O resultado é <b>desconhecido</b>, não uma recusa: o DESTROY pode já estar
     * gravado, e nesse caso os dados e os arquivos de persistência ainda são apagados em cada nó. O passo
     * 4 não acontece: esta instância continua aberta, e {@link #isClosed()} devolve {@code false}.
     * Chamar o método de novo replica outro DESTROY, que apaga também o que tiver sido gravado no
     * intervalo.
     *
     * @throws IllegalStateException se a destruição falhar ou se o resultado dela for desconhecido
     * @throws IOException se ocorrer erro de I/O ao remover o listener de transporte
     */
    public void destroy() throws IOException {
        if (coordinator.isLeader()) {
            if (!coordinator.hasValidLease()) {
                throw new IllegalStateException("Leader lease expired, cannot accept writes");
            }
            mapService.destroyReplicated();
        } else {
            byte[] encoded = MapReplicationCodec.encode(MapReplicationCommand.destroy());
            invokeLeader(mapDestroyCommand, new EncodedCommand(encoded));
        }
        close();
    }

    /**
     * Destrói o mapa apenas no nó local, sem replicação para o cluster.
     *
     * Remove todos os dados em memória e apaga os arquivos de persistência
     * do nó local. Útil em cenários de shutdown ou cleanup onde a replicação
     * não é possível ou desejada.
     *
     * @throws IOException se ocorrer erro de I/O ao remover arquivos de persistência
     */
    public void destroyLocal() throws IOException {
        mapService.destroy();
        close();
    }

    private void recordMapPut() {
        if (stats == null) {
            return;
        }
        stats.notifyHitCounter(NGridMetrics.writeNode(localNodeId));
        stats.notifyHitCounter(NGridMetrics.mapPut(mapName, localNodeId));
    }

    private void recordMapRemove() {
        if (stats == null) {
            return;
        }
        stats.notifyHitCounter(NGridMetrics.writeNode(localNodeId));
        stats.notifyHitCounter(NGridMetrics.mapRemove(mapName, localNodeId));
    }

    private void recordIngressWrite() {
        if (stats == null) {
            return;
        }
        stats.notifyHitCounter(NGridMetrics.ingressWrite(localNodeId));
    }

    private record MapEntry<K, V>(K key, V value) {
    }
}
