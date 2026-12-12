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
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Equivalência da barreira de dono em lote ({@code StorageRequestHandler#ownerBarrier}) com a saída cedo do caso comum:
 * para todas as combinações alcançáveis dos predicados de {@link SeriesHandleRegistry#needsOwnerBarrier} (série aberta,
 * confirmada após restart, esquecida, custódia bloqueando, vínculo persistido), em lotes com a série que precisa da
 * barreira em qualquer posição, a decisão (consultar o líder ou não, e com quais séries, na ordem do lote) e o resultado
 * (recusas por série) são os da fórmula anterior ({@link #reference}): filtrar as séries pelos predicados e consultar
 * o líder só com elas.
 */
class StorageRequestHandlerOwnerBarrierTest {

    private static final String SELF = "node-self";
    private static final String OTHER = "node-other";
    private static final String GENERATION = "g1";
    private static final long HOUR = 3_600_000L;
    /** Séries a mais na única combinação que precisa da barreira. */
    private static final int EXTRA_NEEDING = 3;

    @TempDir Path base;
    private String yaml;
    private BlobVolumeRegistry volumes;
    private SeriesHandleRegistry registry;
    private SeriesLifecycleJournal journal;
    private DefinitionStore store;
    private BindingCommitter committer;
    private StorageRequestHandler handler;
    private Method ownerBarrier;
    private final Map<String, SeriesPlacement> leader = new ConcurrentHashMap<>();
    private final LookupFake lookup = new LookupFake();
    /** Resposta da fórmula anterior por série: se a reabertura exige a barreira. */
    private final Map<String, Boolean> needs = new LinkedHashMap<>();

    @BeforeEach
    void setUp() throws Exception {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
        BlobVolume volume = volumes.require("ngrrd");
        registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 2, 10_000, Clock.systemUTC());
        journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
        registry.lifecycle(new SeriesLifecycleService(journal, volume, catalog(), registry, SELF, "series",
                Clock.systemUTC(), HOUR));
        store = new DefinitionStore(base.resolve("definitions"), DefinitionStore.Settings.defaults(),
                Clock.systemUTC(), registry::cachedYamlByHash);
        committer = new BindingCommitter(journal, Duration.ofHours(1));
        registry.definitions(store, committer, Durability.FSYNC);
        handler = new StorageRequestHandler(new FakeTransport(NodeId.of(SELF)), lookup, registry, volume, "series",
                NodeId.of(SELF), Durability.FSYNC, OnGeometryChange.FAIL, Clock.systemUTC());
        ownerBarrier = StorageRequestHandler.class.getDeclaredMethod("ownerBarrier", Collection.class);
        ownerBarrier.setAccessible(true);
        prepareAllCombinations();
    }

    @AfterEach
    void tearDown() {
        committer.close();
        try {
            registry.close();
        } catch (IllegalStateException ignored) {
            // Sem relevância para a barreira.
        }
        store.close();
        volumes.close();
    }

    @Test
    void loteEmQualquerOrdemTemAMesmaDecisaoEOMesmoResultadoDaFormulaAnterior() throws Exception {
        // Líder com outro dono para todas: quem passa pela barreira é recusado e o estado não muda entre os lotes.
        needs.keySet().forEach(key -> leader.put(key, placement(OTHER)));
        List<String> all = new ArrayList<>(needs.keySet());
        List<String> needing = all.stream().filter(needs::get).toList();
        List<String> notNeeding = all.stream().filter(key -> !needs.get(key)).toList();
        assertEquals(24 + EXTRA_NEEDING, all.size());
        assertEquals(1 + EXTRA_NEEDING, needing.size());
        assertTrue(notNeeding.size() > 2);

        List<List<String>> batches = new ArrayList<>();
        all.forEach(key -> batches.add(List.of(key)));
        batches.add(all);
        batches.add(all.reversed());
        batches.add(notNeeding);
        batches.add(List.of());
        // A série que precisa da barreira no começo, no meio e no fim de um lote de séries que não precisam.
        for (String key : needing) {
            for (int position : new int[]{0, notNeeding.size() / 2, notNeeding.size()}) {
                List<String> batch = new ArrayList<>(notNeeding);
                batch.add(position, key);
                batches.add(batch);
            }
        }
        // Duas que precisam, separadas pelas que não precisam; e todas as que precisam intercaladas com as que não.
        List<String> pair = new ArrayList<>(notNeeding);
        pair.addFirst(needing.getFirst());
        pair.addLast(needing.getLast());
        batches.add(pair);
        List<String> interleaved = new ArrayList<>(notNeeding);
        for (int i = 0; i < needing.size(); i++) {
            interleaved.add(Math.min(interleaved.size(), 1 + i * 3), needing.get(i));
        }
        batches.add(interleaved);

        List<String> mismatches = new ArrayList<>();
        for (List<String> batch : batches) {
            lookup.batches.clear();
            Map<String, String> actual = barrier(batch);
            Reference expected = reference(batch, SeriesStatus.WRONG_OWNER, OTHER);
            if (!expected.queries().equals(lookup.batches) || !expected.refusals().equals(actual)) {
                mismatches.add("lote " + batch + ": consultas esperadas " + expected.queries() + ", obtidas "
                        + lookup.batches + "; recusas esperadas " + expected.refusals() + ", obtidas " + actual);
            }
        }
        assertTrue(mismatches.isEmpty(), String.join("\n", mismatches));
    }

    @Test
    void semLiderConhecidoRecusaComNotOpenSoAsQuePrecisamDaBarreira() throws Exception {
        lookup.leaderKnown = false;
        List<String> all = new ArrayList<>(needs.keySet());

        Map<String, String> actual = barrier(all);

        assertEquals(List.of(), lookup.batches, "sem líder não há consulta");
        assertEquals(reference(all, SeriesStatus.NOT_OPEN, null).refusals(), actual);
        // Lote só com séries que não precisam: nem consulta, nem recusa.
        assertEquals(Map.of(), barrier(all.stream().filter(key -> !needs.get(key)).toList()));
    }

    @Test
    void liderQueConfirmaMarcaSoAsQuePrecisavamEOProximoLoteNaoConsulta() throws Exception {
        needs.keySet().forEach(key -> leader.put(key, placement(SELF)));
        List<String> all = new ArrayList<>(needs.keySet()).reversed();
        List<String> needing = all.stream().filter(needs::get).toList();
        // As combinações "confirmada" já contam uma confirmação cada (markOwnerConfirmed no preparo).
        long confirmationsBefore = registry.handleMetrics().get("reopen.ownerConfirmations");

        assertEquals(Map.of(), barrier(all));

        assertEquals(List.of(needing), lookup.batches, "uma consulta, só com as que precisavam, na ordem do lote");
        assertEquals(confirmationsBefore + needing.size(), registry.handleMetrics().get("reopen.ownerConfirmations"));
        all.forEach(key -> assertFalse(registry.needsOwnerBarrier(key), key));
        lookup.batches.clear();
        assertEquals(Map.of(), barrier(all));
        assertEquals(List.of(), lookup.batches);
    }

    // ------------------------------------------------------------------ helpers

    /** Consultas e recusas esperadas pela fórmula anterior: filtra pelos predicados e consulta só com elas. */
    private Reference reference(List<String> batch, SeriesStatus refusal, String owner) {
        List<String> needing = batch.stream().filter(needs::get).toList();
        Map<String, String> refusals = new LinkedHashMap<>();
        needing.forEach(key -> refusals.put(key, refusal + "/" + owner));
        boolean queries = !needing.isEmpty() && lookup.leaderKnown;
        return new Reference(queries ? List.of(needing) : List.of(), refusals);
    }

    private record Reference(List<List<String>> queries, Map<String, String> refusals) { }

    /** Chama a barreira e devolve as recusas como {@code status/dono}, na ordem do mapa devolvido. */
    private Map<String, String> barrier(List<String> batch) throws Exception {
        Map<?, ?> refusals = (Map<?, ?>) ownerBarrier.invoke(handler, batch);
        Map<String, String> described = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : refusals.entrySet()) {
            Object ownership = entry.getValue();
            Method status = ownership.getClass().getDeclaredMethod("status");
            Method owner = ownership.getClass().getDeclaredMethod("owner");
            status.setAccessible(true);
            owner.setAccessible(true);
            described.put((String) entry.getKey(), status.invoke(ownership) + "/" + owner.invoke(ownership));
        }
        return described;
    }

    /** As 24 combinações alcançáveis dos predicados, uma série por combinação, mais {@link #EXTRA_NEEDING}. */
    private void prepareAllCombinations() {
        for (int mask = 0; mask < 32; mask++) {
            boolean open = (mask & 1) != 0;
            boolean confirmed = (mask & 2) != 0;
            boolean custody = (mask & 4) != 0;
            boolean binding = (mask & 8) != 0;
            boolean forgotten = (mask & 16) != 0;
            if (open && forgotten) {
                continue; // esquecer fecha a série: combinação inalcançável
            }
            String key = "s-" + mask;
            prepare(key, open, confirmed, custody, binding, forgotten);
            needs.put(key, oldFormula(open, confirmed, custody, binding, forgotten));
            assertEquals(needs.get(key), registry.needsOwnerBarrier(key), key);
        }
        // Só uma combinação precisa da barreira (fechada, com vínculo, sem marca): mais séries nela para os lotes com
        // várias séries que precisam.
        for (int extra = 0; extra < EXTRA_NEEDING; extra++) {
            String key = "x-" + extra;
            prepare(key, false, false, false, true, false);
            needs.put(key, true);
            assertTrue(registry.needsOwnerBarrier(key), key);
        }
    }

    /** A fórmula da barreira: custódia recusa antes; depois a conjunção dos demais predicados. */
    private static boolean oldFormula(boolean open, boolean confirmed, boolean custody, boolean binding,
            boolean forgotten) {
        if (custody) {
            return false;
        }
        return !open && !confirmed && !forgotten && binding;
    }

    private void prepare(String key, boolean open, boolean confirmed, boolean custody, boolean binding,
            boolean forgotten) {
        DefinitionBinding definition = binding ? new DefinitionBinding(DefinitionHash.hex(yaml), null) : null;
        SeriesLifecycleJournal.Entry entry = new SeriesLifecycleJournal.Entry(GENERATION, 0L,
                SeriesLifecycleJournal.Phase.ACTIVE, null, definition, 0L);
        journal.put(key, entry);
        if (custody) {
            assertTrue(journal.cede(key, entry, GENERATION, 7L, OTHER, 1L, 1L, 1L, 1L));
        }
        if (open) {
            registry.open(key, yaml, Ngrrd.OpenOptions.defaults());
        }
        if (confirmed) {
            registry.markOwnerConfirmed(key);
        }
        if (forgotten) {
            registry.forget(key);
        }
    }

    private static SeriesPlacement placement(String owner) {
        long now = System.currentTimeMillis();
        return new SeriesPlacement(owner, null, PlacementState.ACTIVE, null, now, now, null, false, null, GENERATION,
                null);
    }

    private static CatalogView catalog() {
        return (CatalogView) Proxy.newProxyInstance(CatalogView.class.getClassLoader(),
                new Class<?>[]{CatalogView.class}, (proxy, method, args) -> {
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    /** Líder em {@link #leader}; registra cada consulta em lote. */
    private final class LookupFake implements StorageRequestHandler.PlacementLookup {
        final List<List<String>> batches = new CopyOnWriteArrayList<>();
        volatile boolean leaderKnown = true;

        @Override public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            return Optional.ofNullable(leader.get(seriesKey));
        }

        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return Optional.ofNullable(leader.get(seriesKey));
        }

        @Override public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys,
                Duration maxWait) {
            batches.add(List.copyOf(seriesKeys));
            Map<String, SeriesPlacement> found = new LinkedHashMap<>();
            seriesKeys.forEach(key -> {
                SeriesPlacement placement = leader.get(key);
                if (placement != null) found.put(key, placement);
            });
            return found;
        }

        @Override public boolean leaderKnown() {
            return leaderKnown;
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
