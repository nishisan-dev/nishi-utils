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

package dev.nishisan.utils.map;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * A standalone persistent map backed by a pluggable storage strategy plus an
 * optional WAL + snapshot engine. Analogous to
 * {@link dev.nishisan.utils.queue.NQueue}, {@code NMap} can be used
 * <b>independently</b> of NGrid.
 *
 * <h2>Quick start (in-memory, default)</h2>
 * 
 * <pre>{@code
 * try (NMap<String, String> map = NMap.open(Path.of("/data"), "mymap")) {
 *     map.put("key", "value");
 *     System.out.println(map.get("key")); // prints "value"
 * }
 * }</pre>
 *
 * <h2>Disk offloading</h2>
 * 
 * <pre>{@code
 * NMapConfig cfg = NMapConfig.builder()
 *         .mode(NMapPersistenceMode.DISABLED) // WAL not needed
 *         .offloadStrategyFactory(DiskOffloadStrategy::new)
 *         .build();
 * try (NMap<String, String> map = NMap.open(Path.of("/data"), "offloaded", cfg)) {
 *     map.put("key", "value");
 *     // Entry is stored on disk, not in heap
 * }
 * }</pre>
 *
 * <h2>In-memory mode</h2>
 * 
 * <pre>{@code
 * try (NMap<String, String> map = NMap.open(Path.of("/tmp"), "ephemeral", NMapConfig.inMemory())) {
 *     map.put("k", "v");
 * }
 * }</pre>
 *
 * @param <K> the key type (must be {@link Serializable})
 * @param <V> the value type (must be {@link Serializable})
 */
public final class NMap<K, V> implements Closeable {

    private final NMapOffloadStrategy<K, V> storage;
    private final NMapPersistence<K, V> persistence;
    private final Map<K, V> persistenceData;
    private final java.util.concurrent.locks.ReentrantLock stateLock = new java.util.concurrent.locks.ReentrantLock();
    private final NMapConfig config;
    private final String name;
    private final AtomicLong lastMutationTimestamp = new AtomicLong();

    private NMap(Path baseDir, String name, NMapConfig config) {
        this.name = Objects.requireNonNull(name, "name");
        this.config = Objects.requireNonNull(config, "config");

        // Instantiate storage strategy
        this.storage = buildStrategy(baseDir, name, config);

        this.persistenceData = storage.asMap();

        // Persistence engine: only for non-inherently-persistent strategies
        if (config.mode() != NMapPersistenceMode.DISABLED && !storage.isInherentlyPersistent()) {
            this.persistence = new NMapPersistence<>(config, persistenceData, baseDir, name, stateLock);
        } else {
            this.persistence = null;
        }
    }

    /**
     * Builds the offload strategy for the given configuration. A custom
     * {@link NMapConfig#offloadStrategyFactory()} takes precedence; otherwise
     * the declarative {@link OffloadMode} drives the choice.
     */
    private static <K, V> NMapOffloadStrategy<K, V> buildStrategy(
            Path baseDir, String name, NMapConfig config) {
        if (config.offloadStrategyFactory() != null) {
            return config.offloadStrategyFactory().create(baseDir, name);
        }
        return switch (config.offloadMode()) {
            case IN_MEMORY -> new InMemoryStrategy<>();
            case DISK -> new DiskOffloadStrategy<>(baseDir, name,
                    config.shardDepth(), config.shardWidth(), config.hotCacheMaxEntries());
            case HYBRID -> HybridOffloadStrategy.<K, V>builder(baseDir, name)
                    .evictionPolicy(config.evictionPolicy())
                    .maxInMemoryEntries(Math.max(1, config.hotCacheMaxEntries()))
                    .build();
            case SEGMENT -> new SegmentOffloadStrategy<>(baseDir, name,
                    config.numSegments(), config.compressionEnabled(), config.hotCacheMaxEntries(),
                    config.compactionThreshold(),
                    config.mode() == NMapPersistenceMode.ASYNC_WITH_FSYNC);
        };
    }

    // ── Factory Methods ─────────────────────────────────────────────────

    /**
     * Opens (or creates) a persistent map with default configuration
     * ({@link NMapPersistenceMode#ASYNC_WITH_FSYNC}).
     *
     * @param baseDir the directory where the map data will be stored
     * @param name    the map name (used as subdirectory)
     * @param <K>     the key type
     * @param <V>     the value type
     * @return the opened map
     */
    public static <K, V> NMap<K, V> open(Path baseDir, String name) {
        return open(baseDir, name, NMapConfig.defaults(NMapPersistenceMode.ASYNC_WITH_FSYNC));
    }

    /**
     * Opens (or creates) a map with custom configuration.
     *
     * @param baseDir the directory where the map data will be stored
     * @param name    the map name (used as subdirectory)
     * @param config  the configuration
     * @param <K>     the key type
     * @param <V>     the value type
     * @return the opened map
     */
    public static <K, V> NMap<K, V> open(
            Path baseDir, String name, NMapConfig config) {
        Objects.requireNonNull(baseDir, "baseDir");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(config, "config");

        NMap<K, V> map = new NMap<>(baseDir, name, config);
        if (map.persistence != null) {
            map.persistence.load();
            if (map.persistence.failureCount() == 0) map.persistence.start();
            if (map.persistence.failureCount() != 0) {
                try { map.persistence.close(); } catch (IOException ignored) { }
                throw new IllegalStateException("Failed to initialize map persistence: " + name);
            }
            map.lastMutationTimestamp.set(map.persistence.lastMutationTimestamp());
        }
        return map;
    }

    // ── Mutating Operations ─────────────────────────────────────────────

    /**
     * Inserts or updates an entry, returning the previous value if any.
     *
     * @param key   the key
     * @param value the value
     * @return the previous value, or {@code empty}
     */
    public Optional<V> put(K key, V value) {
        if (persistence == null) return putLocked(key, value);
        stateLock.lock();
        try {
            return putLocked(key, value);
        } finally {
            stateLock.unlock();
        }
    }

    private Optional<V> putLocked(K key, V value) {
        if (persistence != null) persistence.ensureWritable();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        V prev = storage.put(key, value);
        long mutationTimestamp = markMutation();
        if (persistence != null) {
            persistence.appendAsync(mutationTimestamp, NMapOperationType.PUT, key, value);
        }
        return Optional.ofNullable(prev);
    }

    /**
     * Removes an entry by key, returning the previous value if any.
     *
     * @param key the key
     * @return the previous value, or {@code empty}
     */
    public Optional<V> remove(K key) {
        if (persistence == null) return removeLocked(key);
        stateLock.lock();
        try {
            return removeLocked(key);
        } finally {
            stateLock.unlock();
        }
    }

    private Optional<V> removeLocked(K key) {
        if (persistence != null) persistence.ensureWritable();
        Objects.requireNonNull(key, "key");
        V prev = storage.remove(key);
        if (prev != null) {
            long mutationTimestamp = markMutation();
            if (persistence != null) {
                persistence.appendAsync(mutationTimestamp, NMapOperationType.REMOVE, key, null);
            }
        }
        return Optional.ofNullable(prev);
    }

    /**
     * Puts all entries from the given map.
     *
     * @param entries the entries to put
     */
    public void putAll(Map<? extends K, ? extends V> entries) {
        Objects.requireNonNull(entries, "entries");
        entries.forEach(this::put);
    }

    /**
     * Removes all entries from this map.
     */
    public void clear() {
        if (persistence == null) { clearLocked(); return; }
        stateLock.lock();
        try {
            clearLocked();
        } finally {
            stateLock.unlock();
        }
    }

    private void clearLocked() {
        if (persistence != null) persistence.ensureWritable();
        if (storage.isEmpty()) {
            // Repeating a clear whose sync failed must redo the disk part, not just report success.
            if (storage instanceof SegmentOffloadStrategy<K, V> segments && segments.clearUnfinished()) {
                segments.clear();
            }
            return;
        }
        long mutationTimestamp = markMutation();
        if (persistence != null) {
            storage.keySet().forEach(k -> persistence.appendAsync(mutationTimestamp, NMapOperationType.REMOVE, k, null));
        }
        storage.clear();
    }

    // ── Read Operations ─────────────────────────────────────────────────

    /**
     * Returns the value for the given key, or {@code empty}.
     *
     * @param key the key
     * @return the value
     */
    public Optional<V> get(K key) {
        Objects.requireNonNull(key, "key");
        return Optional.ofNullable(storage.get(key));
    }

    /**
     * Returns whether the map contains the given key.
     *
     * @param key the key
     * @return true if the key exists
     */
    public boolean containsKey(K key) {
        Objects.requireNonNull(key, "key");
        return storage.containsKey(key);
    }

    /**
     * Returns the size of the map.
     *
     * @return the number of entries
     */
    public int size() {
        return storage.size();
    }

    /**
     * Returns whether the map is empty.
     *
     * @return true if the map is empty
     */
    public boolean isEmpty() {
        return storage.isEmpty();
    }

    /**
     * Returns an unmodifiable view of the key set.
     *
     * @return the keys
     */
    public Set<K> keySet() {
        return Collections.unmodifiableSet(storage.keySet());
    }

    /**
     * Returns an unmodifiable view of the entry set.
     *
     * @return the entries
     */
    public Set<Map.Entry<K, V>> entrySet() {
        return Collections.unmodifiableSet(storage.entrySet());
    }

    /**
     * Iterates all entries.
     *
     * @param action the action to run on each entry
     */
    public void forEach(BiConsumer<? super K, ? super V> action) {
        storage.forEach(action);
    }

    /**
     * Returns an unmodifiable snapshot of the current map state.
     *
     * <p>
     * <b>Performance note:</b> When using a disk-backed strategy
     * ({@link DiskOffloadStrategy}, {@link HybridOffloadStrategy}), this
     * method iterates all entries from disk and may perform N synchronous
     * I/O operations — potentially slow for large maps. Use with caution
     * in latency-sensitive paths.
     *
     * @return an immutable copy of the map
     */
    public Map<K, V> snapshot() {
        return Collections.unmodifiableMap(new ConcurrentHashMap<>(storage.asMap()));
    }

    /**
     * Returns the map name.
     *
     * @return the name
     */
    public String name() {
        return name;
    }

    /**
     * Returns the number of persistence failures since this map was opened.
     *
     * @return the failure count, or 0 if persistence is disabled
     */
    public long persistenceFailureCount() {
        return persistence != null ? persistence.failureCount() : 0;
    }

    /**
     * Returns the timestamp of the last successful map mutation.
     *
     * <p>
     * This value is updated by mutating operations such as {@link #put(Object, Object)},
     * {@link #remove(Object)} and {@link #clear()}. Returns {@code 0} when the map
     * has not been mutated since it was created or loaded.
     *
     * @return the last mutation timestamp in epoch millis, or {@code 0}
     */
    public long lastMutationTimestamp() {
        return lastMutationTimestamp.get();
    }

    // ── Internal Access (for NGrid integration) ─────────────────────────

    /**
     * Provides direct access to the underlying map for NGrid's
     * {@code MapClusterService}. Package-private.
     *
     * @return the underlying concurrent map (only valid for in-memory strategy)
     */
    ConcurrentHashMap<K, V> internalMap() {
        if (storage instanceof InMemoryStrategy<K, V> inMem) {
            return inMem.internalMap();
        }
        throw new UnsupportedOperationException(
                "internalMap() is only supported with InMemoryStrategy");
    }

    /**
     * Provides direct access to the persistence engine for NGrid's
     * {@code MapClusterService}. Package-private.
     *
     * @return the persistence engine, or {@code null} if disabled
     */
    NMapPersistence<K, V> internalPersistence() {
        return persistence;
    }

    private long markMutation() {
        long now = System.currentTimeMillis();
        return lastMutationTimestamp.accumulateAndGet(now, Math::max);
    }

    /**
     * Returns the active offload strategy. Package-private.
     *
     * @return the strategy
     */
    NMapOffloadStrategy<K, V> strategy() {
        return storage;
    }

    // ── Lifecycle ───────────────────────────────────────────────────────

    /**
     * Encerra o mapa, limpa todos os dados em memória e remove os arquivos de
     * persistência associados (WAL, snapshot, metadados e diretórios de offload).
     *
     * Após a chamada, o mapa fica em estado inutilizável — comportamento análogo
     * ao {@link #close()}, porém com destruição irreversível dos dados persistidos.
     *
     * Fluxo Negocial
     * 1. Invoca {@code destroy()} na estratégia de storage, limpando entradas em
     *    memória e removendo arquivos de offload (quando aplicável).
     * 2. Se a persistência WAL/snapshot estiver habilitada, invoca
     *    {@code destroy()} na engine de persistência para remover WAL, snapshot,
     *    metadados e o diretório do mapa.
     *
     * @throws IOException se ocorrer erro de I/O durante a destruição
     */
    public void destroy() throws IOException {
        storage.destroy();
        if (persistence != null) {
            persistence.destroy();
        }
    }

    @Override
    public void close() throws IOException {
        try {
            if (persistence != null) {
                persistence.close();
            }
        } finally {
            // The persistence close may now fail (writer not drained in time); the storage still closes.
            storage.close();
        }
    }
}
