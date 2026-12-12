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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Storage node de um só processo, sem transporte, para testes de ponta a ponta com o cliente de outro pacote: o
 * {@link StorageRequestHandler} real sobre registro, journal, repositório de definições e commit em grupo reais. O
 * nó é dono de toda série que {@link #place} posiciona, e o líder concorda. Expõe os ganchos de teste do pacote
 * (commit preso, leitura do vínculo, falha de fsync) como métodos públicos.
 */
public final class InProcessStorageNode implements AutoCloseable {

    /** Identidade deste nó. */
    public static final String SELF = "node-self";
    private static final NodeId SOURCE = NodeId.of("node-client");

    private final Map<String, SeriesPlacement> placements = new ConcurrentHashMap<>();
    private final BlobVolumeRegistry volumes;
    private final SeriesHandleRegistry registry;
    private final SeriesLifecycleJournal journal;
    private final DefinitionStore store;
    private final BindingCommitter committer;
    private final StorageRequestHandler handler;

    /**
     * @param base diretório do nó (volume, journal e definições)
     */
    public InProcessStorageNode(Path base) throws IOException {
        Clock clock = Clock.fixed(Instant.parse("2026-11-26T10:00:00Z"), ZoneOffset.UTC);
        volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
        BlobVolume volume = volumes.require("ngrrd");
        registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 2, 10_000, clock);
        journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
        registry.lifecycle(new SeriesLifecycleService(journal, volume, catalog(), registry, SELF, "series", clock,
                3_600_000L));
        store = new DefinitionStore(base.resolve("definitions"), DefinitionStore.Settings.defaults(), clock,
                registry::cachedYamlByHash);
        committer = new BindingCommitter(journal, Duration.ofHours(1));
        registry.definitions(store, committer, Durability.FSYNC);
        handler = new StorageRequestHandler(new LocalTransport(), new Lookup(), registry, volume, "series",
                NodeId.of(SELF), Durability.FSYNC, OnGeometryChange.FAIL, clock);
    }

    /**
     * Posiciona a série neste nó.
     *
     * @return a geração do placement
     */
    public String place(String seriesKey) {
        SeriesPlacement placement = SeriesPlacement.active(SELF, 0L);
        placements.put(seriesKey, placement);
        return placement.generationId();
    }

    /** Atende um comando do protocolo como o transporte entregaria. */
    public Object handle(String command, Object body) {
        return handler.handle(command, body, SOURCE);
    }

    /**
     * Prende o próximo commit em grupo dos vínculos com a janela já montada, até {@code release}.
     *
     * @return latch que abre quando o commit chega à janela
     */
    public CountDownLatch holdNextBindingCommit(CountDownLatch release) {
        CountDownLatch held = new CountDownLatch(1);
        AtomicBoolean once = new AtomicBoolean();
        committer.beforeCommitWindow = () -> {
            if (once.compareAndSet(false, true)) {
                held.countDown();
                try {
                    if (!release.await(30, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("janela do commit não foi liberada");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        };
        return held;
    }

    /**
     * Arma um sinal para a próxima leitura do vínculo pendente da série (OPEN, reabertura ou migração).
     *
     * @return latch que abre nessa leitura
     */
    public CountDownLatch armNextBindingRead() {
        CountDownLatch read = new CountDownLatch(1);
        registry.afterBindingPendingRead = () -> {
            registry.afterBindingPendingRead = null;
            read.countDown();
        };
        return read;
    }

    /** Toma e solta o stripe da série: volta depois de o comando que o segura agora terminar a parte sob ele. */
    public void awaitStripe(String seriesKey) {
        try (var stripe = CoordinationLocks.acquire(registry.operationLock(seriesKey))) {
            // Só a barreira.
        }
    }

    /** A próxima gravação do journal falha no {@code fsync}. */
    public void failNextJournalForce() {
        journal.failNextForceForTests();
    }

    /** Aplica agora os vínculos pendentes. */
    public void flushBindings() {
        committer.flushNow();
    }

    /** Hash do vínculo durável da série no journal, ou {@code null}. */
    public String durableHash(String seriesKey) {
        SeriesLifecycleJournal.Entry entry = journal.get(seriesKey);
        return entry == null || entry.definition() == null ? null : entry.definition().definitionHash();
    }

    /** Hash da definição com que a série seria servida agora (memória, depois o vínculo), ou {@code null}. */
    public String servedHash(String seriesKey) {
        return registry.definitionRef(seriesKey).map(SeriesHandleRegistry.DefinitionRef::hash).orElse(null);
    }

    /** Métricas de handles do registro ({@code reopen.fromJournal}, {@code notOpen.*}). */
    public Map<String, Long> handleMetrics() {
        return registry.handleMetrics();
    }

    @Override
    public void close() {
        committer.close();
        registry.close();
        store.close();
        volumes.close();
    }

    private CatalogView catalog() {
        return (CatalogView) Proxy.newProxyInstance(CatalogView.class.getClassLoader(), new Class<?>[]{CatalogView.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "placementStrong", "placementLocal" -> Optional.ofNullable(placements.get(args[0]));
                    case "placementLock" -> placements;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    /** Réplica local e líder com a mesma visão. */
    private final class Lookup implements StorageRequestHandler.PlacementLookup {
        @Override public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            return Optional.ofNullable(placements.get(seriesKey));
        }

        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return Optional.ofNullable(placements.get(seriesKey));
        }

        @Override public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys,
                Duration maxWait) {
            Map<String, SeriesPlacement> found = new LinkedHashMap<>();
            seriesKeys.forEach(key -> {
                SeriesPlacement placement = placements.get(key);
                if (placement != null) found.put(key, placement);
            });
            return found;
        }

        @Override public boolean leaderKnown() {
            return true;
        }
    }

    private static final class LocalTransport implements Transport {
        private final NodeInfo local = new NodeInfo(NodeId.of(SELF), "127.0.0.1", 0);

        @Override public void start() { }
        @Override public NodeInfo local() { return local; }
        @Override public Collection<NodeInfo> peers() { return List.of(); }
        @Override public void addListener(TransportListener listener) { }
        @Override public void removeListener(TransportListener listener) { }
        @Override public void broadcast(ClusterMessage message) { }
        @Override public void send(ClusterMessage message) { }
        @Override public CompletableFuture<ClusterMessage> sendAndAwait(ClusterMessage message) {
            return new CompletableFuture<>();
        }
        @Override public boolean isConnected(NodeId nodeId) { return false; }
        @Override public boolean isReachable(NodeId nodeId) { return false; }
        @Override public void addPeer(NodeInfo peer) { }
        @Override public void close() { }
    }
}
