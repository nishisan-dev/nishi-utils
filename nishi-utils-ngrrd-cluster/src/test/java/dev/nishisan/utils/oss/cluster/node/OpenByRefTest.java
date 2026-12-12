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
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OPEN por referência de definição no nó (8.17, §6.3): o YAML vem do repositório antes do stripe (D9), hash
 * desconhecido responde {@code DEFINITION_UNKNOWN} sem tocar a série, hash divergente ou inválido responde
 * {@code ERROR}, e um hash coletado entre a carga e o vínculo é regravado.
 */
class OpenByRefTest {

    private static final String SELF = "node-self";
    private static final NodeId SOURCE = NodeId.of("node-client");

    @TempDir Path base;
    private String yaml;
    private String hash;
    private final Map<String, SeriesPlacement> leader = new ConcurrentHashMap<>();
    private DefinitionStore.Settings storeSettings = DefinitionStore.Settings.defaults();
    private Node node;

    @BeforeEach
    void setUp() throws IOException {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        hash = DefinitionHash.hex(yaml);
        node = new Node(true);
    }

    @AfterEach
    void tearDown() {
        if (node != null) node.close();
    }

    @Test
    void hashConhecidoAbreSemYamlInclusiveDepoisDoRestart() throws IOException {
        place("with-yaml");
        assertEquals(SeriesStatus.OK, open(new OpenRequest("with-yaml", yaml, Map.of(), null, null, null, null, null,
                hash)).status());
        node.committer.flushNow();
        place("by-ref-memory");
        assertEquals(SeriesStatus.OK, openByRef("by-ref-memory", hash).status());
        assertTrue(node.registry.isOpen("by-ref-memory"));

        restart(true);
        place("by-ref-disk");
        assertEquals(SeriesStatus.OK, openByRef("by-ref-disk", hash).status(), "memória vazia: carga do disco");
        assertTrue(node.registry.isOpen("by-ref-disk"));
        node.committer.flushNow();
        assertEquals(hash, node.journal.get("by-ref-disk").definition().definitionHash());
        assertEquals(1L, node.registry.handleMetrics().get("open.byRef"));
        assertEquals(0L, node.registry.handleMetrics().get("open.definitionUnknown"));
    }

    @Test
    void hashDesconhecidoRespondeDefinitionUnknownSemTocarJournalNemRegistry() {
        place("unknown");

        SeriesStatusResponse response = openByRef("unknown", hash);

        assertEquals(SeriesStatus.DEFINITION_UNKNOWN, response.status());
        assertEquals(SELF, response.ownerNodeId());
        assertNull(node.journal.get("unknown"), "nenhuma entrada criada no journal");
        assertFalse(node.registry.isOpen("unknown"));
        assertEquals(1L, node.registry.handleMetrics().get("open.definitionUnknown"));
        assertEquals(0L, node.registry.handleMetrics().get("open.byRef"));

        // O reenvio com o YAML abre normalmente.
        assertEquals(SeriesStatus.OK, open(new OpenRequest("unknown", yaml, Map.of(), null, null, null, null, null,
                hash)).status());
    }

    @Test
    void semPersistenciaUsaSoAMemoriaDoProcesso() throws IOException {
        restart(false);
        place("a");
        assertEquals(SeriesStatus.DEFINITION_UNKNOWN, openByRef("a", hash).status());
        assertEquals(SeriesStatus.OK, open(new OpenRequest("a", yaml, Map.of(), null, null, null)).status());
        place("b");
        assertEquals(SeriesStatus.OK, openByRef("b", hash).status(), "o YAML está na memória do registry");
    }

    @Test
    void yamlComHashDivergenteRespondeError() {
        place("divergent");

        SeriesStatusResponse response = open(new OpenRequest("divergent", yaml, Map.of(), null, null, null, null,
                null, "0".repeat(64)));

        assertEquals(SeriesStatus.ERROR, response.status());
        assertTrue(response.message().contains("hash da definição não confere"), response.message());
        assertNull(node.journal.get("divergent"));
        assertFalse(node.registry.isOpen("divergent"));
    }

    @Test
    void hashInvalidoOuAusenteSemYamlRespondeError() {
        place("invalid");

        assertEquals(SeriesStatus.ERROR, openByRef("invalid", hash.toUpperCase()).status());
        assertEquals(SeriesStatus.ERROR, openByRef("invalid", "abc").status());
        assertEquals(SeriesStatus.ERROR, openByRef("invalid", null).status());
        assertNull(node.journal.get("invalid"));
        assertEquals(0L, node.registry.handleMetrics().get("open.definitionUnknown"));
    }

    @Test
    void cargaDoYamlAconteceAntesDoStripe() {
        node.store.ensure(hash, yaml, null, null);
        place("stripe");
        AtomicInteger loads = new AtomicInteger();
        node.handler.definitionLoader(h -> {
            loads.incrementAndGet();
            // Outra thread consegue o stripe da série enquanto a carga roda: ele não está tomado.
            CompletableFuture<Void> other = CompletableFuture.runAsync(() -> {
                try (var guard = CoordinationLocks.acquire(node.registry.operationLock("stripe"))) {
                    assertNotNull(guard);
                }
            });
            try {
                other.get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new AssertionError("o stripe estava tomado durante a carga do YAML", e);
            }
            return node.store.load(h);
        });

        assertEquals(SeriesStatus.OK, openByRef("stripe", hash).status());
        assertEquals(1, loads.get());
    }

    @Test
    void hashColetadoEntreACargaEOVinculoEhRegravado() throws IOException {
        storeSettings = new DefinitionStore.Settings(DefinitionStore.Settings.defaults().maxEntries(),
                DefinitionStore.Settings.defaults().maxYamlBytes(), Duration.ZERO);
        restart(true);
        node.store.ensure(hash, yaml, null, null);
        place("collected");
        node.handler.definitionLoader(h -> {
            Optional<String> loaded = node.store.load(h);
            // A coleta roda entre a carga e o vínculo: nada referencia o hash ainda.
            assertEquals(1, node.store.collectGarbage(x -> false, node.registry::onDefinitionCollected));
            assertTrue(node.store.load(h).isEmpty(), "o hash saiu do repositório");
            return loaded;
        });

        assertEquals(SeriesStatus.OK, openByRef("collected", hash).status());

        assertTrue(node.store.load(hash).isPresent(), "o vínculo regravou a definição com o texto do OPEN");
        assertTrue(Files.exists(base.resolve("definitions").resolve(hash + ".yaml")));
        node.committer.flushNow();
        assertEquals(hash, node.journal.get("collected").definition().definitionHash());
    }

    // ------------------------------------------------------------------ helpers

    private void restart(boolean persist) throws IOException {
        node.close();
        node = null;
        node = new Node(persist);
    }

    private void place(String key) {
        leader.put(key, SeriesPlacement.active(SELF, System.currentTimeMillis()));
    }

    private SeriesStatusResponse openByRef(String key, String definitionHash) {
        return open(new OpenRequest(key, null, Map.of(), null, null, null, null, null, definitionHash));
    }

    private SeriesStatusResponse open(OpenRequest request) {
        return (SeriesStatusResponse) node.handler.handle(Commands.OPEN, request, SOURCE);
    }

    private CatalogView catalog() {
        return (CatalogView) Proxy.newProxyInstance(CatalogView.class.getClassLoader(), new Class<?>[]{CatalogView.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "placementStrong", "placementLocal" -> Optional.ofNullable(leader.get(args[0]));
                    case "placementLock" -> leader;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    /** Um "processo" do storage node sobre os diretórios de {@link #base}. */
    private final class Node {
        final BlobVolumeRegistry volumes;
        final SeriesHandleRegistry registry;
        final SeriesLifecycleJournal journal;
        final DefinitionStore store;
        final BindingCommitter committer;
        final StorageRequestHandler handler;

        Node(boolean persist) throws IOException {
            Clock clock = Clock.systemUTC();
            volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
            BlobVolume volume = volumes.require("ngrrd");
            registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 2, 10_000, clock);
            journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
            registry.lifecycle(new SeriesLifecycleService(journal, volume, catalog(), registry, SELF, "series", clock,
                    3_600_000L));
            if (persist) {
                store = new DefinitionStore(base.resolve("definitions"), storeSettings, clock,
                        registry::cachedYamlByHash);
                committer = new BindingCommitter(journal, Duration.ofHours(1));
                registry.definitions(store, committer, Durability.FSYNC);
            } else {
                store = null;
                committer = null;
            }
            handler = new StorageRequestHandler(new FakeTransport(NodeId.of(SELF)), new LeaderLookup(), registry,
                    volume, "series", NodeId.of(SELF), Durability.FSYNC, OnGeometryChange.FAIL, clock);
        }

        void close() {
            if (committer != null) committer.close();
            registry.close();
            if (store != null) store.close();
            volumes.close();
        }
    }

    /** Réplica local e líder iguais: {@link #leader} do teste. */
    private final class LeaderLookup implements StorageRequestHandler.PlacementLookup {
        @Override public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            return Optional.ofNullable(leader.get(seriesKey));
        }

        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return Optional.ofNullable(leader.get(seriesKey));
        }

        @Override public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys,
                Duration maxWait) {
            Map<String, SeriesPlacement> found = new java.util.LinkedHashMap<>();
            seriesKeys.forEach(key -> {
                SeriesPlacement placement = leader.get(key);
                if (placement != null) found.put(key, placement);
            });
            return found;
        }

        @Override public boolean leaderKnown() {
            return true;
        }
    }

    private static final class FakeTransport implements Transport {
        private final NodeInfo local;

        FakeTransport(NodeId id) {
            this.local = new NodeInfo(id, "127.0.0.1", 0);
        }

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
