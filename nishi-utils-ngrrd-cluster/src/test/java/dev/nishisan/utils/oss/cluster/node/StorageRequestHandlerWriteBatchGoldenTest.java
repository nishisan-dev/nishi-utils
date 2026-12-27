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
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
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
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Resultado fixado ("golden") do {@code WRITE_BATCH} com lotes mistos, para o gating do lote numa passada só: cada
 * série recusada pelo gate de lifecycle (fase, geração morta, quarentena, marca "cedida"), cercada pela época do
 * escritor, recusada pela barreira de dono, redirecionada pelo dono, aceita (com e sem adoção de época) ou recusada
 * em bloco por falha de {@code receipts()} tem o mesmo status, dono, erro, eco {@code writerEpochsHonored}, consultas ao
 * líder (e a ordem delas), métricas e estado do journal antes e depois da mudança. A resposta copia os mapas
 * ({@code Map.copyOf}), sem ordem: as entradas são comparadas ordenadas pela chave.
 */
class StorageRequestHandlerWriteBatchGoldenTest {

    private static final String SELF = "node-self";
    private static final String OTHER = "node-other";
    private static final NodeId SOURCE = NodeId.of("node-client");
    private static final long HOUR = 3_600_000L;
    private static final long T0 = 1_700_000_100_000L;
    private static final String DS = "in_octets";

    @TempDir Path base;
    private String yaml;
    private long now = Instant.parse("2026-11-26T10:00:00Z").toEpochMilli();
    private final Clock clock = new Clock() {
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(now); }
    };
    /** Visão do líder e do catálogo do lifecycle; a réplica local do handler fica em {@link LookupFake#local}. */
    private final Map<String, SeriesPlacement> leader = new ConcurrentHashMap<>();
    private final LookupFake lookup = new LookupFake();
    private Node node;

    @BeforeEach
    void setUp() throws IOException {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        node = new Node();
    }

    @AfterEach
    void tearDown() {
        if (node != null) node.close();
    }

    @Test
    void loteMistoComGateCercaBarreiraDonoEAceitasTemOResultadoFixado() throws Exception {
        prepareMixedSeries();
        long barrierReceived = node.journal.get("d-barrier").receivedThrough();
        Map<SeriesStatus, Long> errorsBefore = node.handler.metricsSnapshot().errorsByStatus();
        Map<String, Long> handleBefore = node.registry.handleMetrics();
        long writtenBefore = node.handler.metricsSnapshot().samplesWritten();
        long failedBefore = node.handler.metricsSnapshot().samplesFailed();
        lookup.batches.clear();

        List<SeriesWrite> writes = new ArrayList<>();
        writes.add(new SeriesWrite("a-ok", DS, T0, 1d));
        writes.add(new SeriesWrite("b-prepared", DS, T0, 1d));
        writes.add(new SeriesWrite("c-fenced", DS, T0, 1d));
        writes.add(new SeriesWrite("d-barrier", DS, T0, 1d));
        writes.add(new SeriesWrite("e-wrong-owner", DS, T0, 1d));
        writes.add(new SeriesWrite("f-dead-gen", DS, T0, 1d));
        writes.add(new SeriesWrite("f-dead-gen", DS, T0 + 1_000L, 1d, "geracao-morta"));
        writes.add(new SeriesWrite("g-plain", DS, T0, 1d));
        writes.add(new SeriesWrite("h-new", DS, T0, 1d));
        writes.add(new SeriesWrite("i-quarantined", DS, T0, 1d));
        writes.add(new SeriesWrite("j-ceded", DS, T0, 1d));
        // Segunda amostra de séries já vistas, fora de ordem: o lote agrupa por série na ordem da 1ª aparição.
        writes.add(new SeriesWrite("a-ok", DS, T0 + 300_000L, 2d));
        writes.add(new SeriesWrite("c-fenced", DS, T0 + 300_000L, 2d));
        Map<String, Long> epochs = Map.of("a-ok", 6L, "c-fenced", 4L, "h-new", 3L);

        WriteBatchResponse response = writeBatch(writes, epochs);

        // f-dead-gen: o processo reiniciou e a posse da geração local ainda não foi confirmada; nada prova que a outra
        // geração foi apagada, e a escrita é retentável.
        String live = node.journal.get("f-dead-gen").generationId();
        assertEquals(List.of(
                "a-ok=OK", "b-prepared=MIGRATING", "c-fenced=FENCED", "d-barrier=WRONG_OWNER",
                "e-wrong-owner=WRONG_OWNER", "f-dead-gen=MIGRATING", "g-plain=OK", "h-new=NOT_OPEN",
                "i-quarantined=QUARANTINED", "j-ceded=WRONG_OWNER"), entries(response.statusBySeries()));
        assertEquals(List.of("d-barrier=" + OTHER, "e-wrong-owner=" + OTHER, "j-ceded=" + OTHER),
                entries(response.ownerBySeries()));
        assertEquals(List.of(
                "b-prepared=MIGRATING série=b-prepared nó=" + SELF,
                "c-fenced=FENCED série=c-fenced epoch=4 atual=5",
                "f-dead-gen=MIGRATING série=f-dead-gen nó=" + SELF + ": exclusão da geração geracao-morta não "
                        + "confirmada (geração local=" + live + ", fase=ACTIVE, decisão=OK(" + SELF + ", geração="
                        + live + "))",
                "i-quarantined=QUARANTINED série=i-quarantined nó=" + SELF + "; execute ngrrd-admin reconcile "
                        + SELF + " --adopt",
                "j-ceded=WRONG_OWNER série=j-ceded nó=" + SELF), entries(response.errorBySeries()));
        assertEquals(Boolean.TRUE, response.writerEpochsHonored());

        // Redirecionamento confirmado no líder (dono), depois a barreira de dono em lote só com as que precisam.
        assertEquals(List.of(List.of("e-wrong-owner"), List.of("a-ok", "d-barrier", "g-plain")), lookup.batches);
        assertEquals(Map.of(SeriesStatus.MIGRATING, 2L, SeriesStatus.FENCED, 1L, SeriesStatus.WRONG_OWNER, 3L,
                SeriesStatus.QUARANTINED, 1L, SeriesStatus.NOT_OPEN, 1L),
                delta(errorsBefore, node.handler.metricsSnapshot().errorsByStatus()));
        assertEquals(3L, node.handler.metricsSnapshot().samplesWritten() - writtenBefore);
        // As duas amostras de f-dead-gen não falharam: o cliente vai reenviá-las.
        assertEquals(5L, node.handler.metricsSnapshot().samplesFailed() - failedBefore);
        Map<String, Long> handleDelta = delta(handleBefore, node.registry.handleMetrics());
        assertEquals(2L, handleDelta.getOrDefault("reopen.fromJournal", 0L));
        assertEquals(2L, handleDelta.getOrDefault("reopen.ownerConfirmations", 0L));
        assertEquals(1L, handleDelta.getOrDefault("reopen.ownerRefused", 0L));
        assertEquals(1L, notOpenTotal(handleDelta));
        Map<String, Long> lifecycle = node.lifecycle.metrics();
        assertEquals(1L, lifecycle.get("fencing.rejectedWrites"));
        assertEquals(2L, lifecycle.get("fencing.epochAdoptedOnWrite"));
        // Adoção no putAll de receipts() só para as admitidas; a recusada pela barreira não avança receivedThrough.
        assertEquals(6L, node.journal.get("a-ok").writerEpoch());
        assertEquals(3L, node.journal.get("h-new").writerEpoch());
        assertEquals(5L, node.journal.get("c-fenced").writerEpoch());
        assertEquals(barrierReceived, node.journal.get("d-barrier").receivedThrough());
    }

    @Test
    void falhaDeReceiptsRecusaTodasAsAdmitidasComErroEAsDemaisPeloProprioMotivo() throws Exception {
        prepareMixedSeries();
        // Reabre a-ok neste processo (barreira confirmada) para o lote seguinte.
        assertEquals(SeriesStatus.OK, writeBatch(List.of(new SeriesWrite("a-ok", DS, T0, 1d)), Map.of("a-ok", 6L))
                .statusBySeries().get("a-ok"));
        // Série com dono local, sem entrada no journal e sem placement no líder: receipts() falha ao criar a entrada.
        lookup.local.put("m-no-placement", SeriesPlacement.active(SELF, now));
        long received = node.journal.get("a-ok").receivedThrough();
        long barrierReceived = node.journal.get("d-barrier").receivedThrough();
        Map<SeriesStatus, Long> errorsBefore = node.handler.metricsSnapshot().errorsByStatus();
        long failedBefore = node.handler.metricsSnapshot().samplesFailed();
        long writtenBefore = node.handler.metricsSnapshot().samplesWritten();
        lookup.batches.clear();
        now += 3 * HOUR;

        WriteBatchResponse response = writeBatch(List.of(
                new SeriesWrite("b-prepared", DS, T0, 1d),
                new SeriesWrite("c-fenced", DS, T0, 1d),
                new SeriesWrite("d-barrier", DS, T0, 1d),
                new SeriesWrite("a-ok", DS, T0 + 300_000L, 1d),
                new SeriesWrite("m-no-placement", DS, T0, 1d),
                new SeriesWrite("a-ok", DS, T0 + 600_000L, 1d)), Map.of("c-fenced", 4L, "a-ok", 6L));

        String failure = "IllegalStateException: no placement: m-no-placement";
        // A recusada pela barreira não é admitida: fica com a recusa dela, não com o ERROR de receipts().
        assertEquals(List.of("a-ok=ERROR", "b-prepared=MIGRATING", "c-fenced=FENCED", "d-barrier=WRONG_OWNER",
                "m-no-placement=ERROR"), entries(response.statusBySeries()));
        assertEquals(List.of("d-barrier=" + OTHER), entries(response.ownerBySeries()));
        assertEquals(List.of("a-ok=" + failure, "b-prepared=MIGRATING série=b-prepared nó=" + SELF,
                "c-fenced=FENCED série=c-fenced epoch=4 atual=5", "m-no-placement=" + failure),
                entries(response.errorBySeries()));
        assertEquals(Boolean.TRUE, response.writerEpochsHonored());
        assertEquals(List.of(List.of("d-barrier")), lookup.batches);
        assertEquals(Map.of(SeriesStatus.MIGRATING, 1L, SeriesStatus.FENCED, 1L, SeriesStatus.ERROR, 2L,
                SeriesStatus.WRONG_OWNER, 1L),
                delta(errorsBefore, node.handler.metricsSnapshot().errorsByStatus()));
        assertEquals(5L, node.handler.metricsSnapshot().samplesFailed() - failedBefore);
        assertEquals(0L, node.handler.metricsSnapshot().samplesWritten() - writtenBefore);
        assertEquals(received, node.journal.get("a-ok").receivedThrough(), "putAll de receipts() não rodou");
        assertEquals(null, node.journal.get("m-no-placement"));
        assertEquals(barrierReceived, node.journal.get("d-barrier").receivedThrough());
    }

    @Test
    void loteSemEpochDeClienteSemCercaNaoTemEcoEAceitaAsSeriesSemEpoch() throws Exception {
        prepareMixedSeries();
        lookup.batches.clear();

        WriteBatchResponse response = writeBatch(List.of(
                new SeriesWrite("g-plain", DS, T0, 1d),
                new SeriesWrite("a-ok", DS, T0, 1d),
                new SeriesWrite("b-prepared", DS, T0, 1d)), null);

        // a-ok tem epoch 5: um cliente 8.15 (sem writerEpochs) recebe ERROR com a mensagem da cerca.
        assertEquals(List.of("a-ok=ERROR", "b-prepared=MIGRATING", "g-plain=OK"), entries(response.statusBySeries()));
        assertEquals(List.of(), entries(response.ownerBySeries()));
        assertEquals(List.of("a-ok=FENCED série=a-ok epoch=0 atual=5",
                "b-prepared=MIGRATING série=b-prepared nó=" + SELF), entries(response.errorBySeries()));
        assertEquals(null, response.writerEpochsHonored());
        assertEquals(List.of(List.of("g-plain")), lookup.batches);
        assertEquals(1L, node.lifecycle.metrics().get("fencing.legacyRejected"));
    }

    @Test
    void serieRepetidaForaDeSequenciaNaoDesalinhaODonoDasSeguintes() throws Exception {
        prepareMixedSeries();
        lookup.batches.clear();

        // a-ok reaparece depois de g-plain: o lote tem 3 séries e 4 escritas; o dono de e-wrong-owner (3ª série) não
        // pode sair da 3ª escrita (a-ok).
        WriteBatchResponse response = writeBatch(List.of(
                new SeriesWrite("a-ok", DS, T0, 1d),
                new SeriesWrite("g-plain", DS, T0, 1d),
                new SeriesWrite("a-ok", DS, T0 + 300_000L, 2d),
                new SeriesWrite("e-wrong-owner", DS, T0, 1d)), Map.of("a-ok", 6L));

        assertEquals(List.of("a-ok=OK", "e-wrong-owner=WRONG_OWNER", "g-plain=OK"),
                entries(response.statusBySeries()));
        assertEquals(List.of("e-wrong-owner=" + OTHER), entries(response.ownerBySeries()));
        assertEquals(null, node.journal.get("e-wrong-owner"));
    }

    @Test
    void serieRecusadaPelaBarreiraComEpochNaoAdotaNemContaAdocao() throws Exception {
        prepareMixedSeries();
        long adoptedBefore = node.lifecycle.metrics().getOrDefault("fencing.epochAdoptedOnWrite", 0L);
        long barrierEpoch = node.journal.get("d-barrier").writerEpoch();

        WriteBatchResponse response = writeBatch(List.of(
                new SeriesWrite("a-ok", DS, T0, 1d),
                new SeriesWrite("d-barrier", DS, T0, 1d)), Map.of("a-ok", 6L, "d-barrier", 9L));

        assertEquals(List.of("a-ok=OK", "d-barrier=WRONG_OWNER"), entries(response.statusBySeries()));
        assertEquals(1L, node.lifecycle.metrics().getOrDefault("fencing.epochAdoptedOnWrite", 0L) - adoptedBefore);
        assertEquals(barrierEpoch, node.journal.get("d-barrier").writerEpoch());
    }

    // ------------------------------------------------------------------ helpers

    /**
     * Séries com vínculo persistido e o processo reiniciado (a reabertura passa pela barreira de dono), mais o estado
     * de cada recusa: fase PREPARED, quarentena, marca "cedida", dono no líder divergente e dono local redirecionado.
     */
    private void prepareMixedSeries() throws IOException {
        for (String key : List.of("a-ok", "c-fenced")) {
            place(key);
            assertEquals(SeriesStatus.OK, open(key, 5L).status());
        }
        for (String key : List.of("b-prepared", "d-barrier", "f-dead-gen", "g-plain", "i-quarantined", "j-ceded")) {
            place(key);
            assertEquals(SeriesStatus.OK, open(key, null).status());
        }
        place("h-new");
        SeriesPlacement other = SeriesPlacement.active(OTHER, now);
        leader.put("e-wrong-owner", other);
        lookup.local.put("e-wrong-owner", other);
        node.committer.flushNow();
        restart();

        var prepared = node.journal.get("b-prepared");
        node.journal.put("b-prepared", new SeriesLifecycleJournal.Entry(prepared.generationId(),
                prepared.receivedThrough(), SeriesLifecycleJournal.Phase.PREPARED, leader.get("b-prepared")));
        var quarantined = node.journal.get("i-quarantined");
        node.journal.put("i-quarantined", new SeriesLifecycleJournal.Entry(quarantined.generationId(),
                quarantined.receivedThrough(), SeriesLifecycleJournal.Phase.QUARANTINED,
                leader.get("i-quarantined")));
        var ceded = node.journal.get("j-ceded");
        node.journal.cede("j-ceded", ceded, ceded.generationId(), 7L, OTHER, 1L, 1L, 1L, 1L);
        leader.put("j-ceded", placement(OTHER, ceded.generationId()));
        leader.put("d-barrier", placement(OTHER, leader.get("d-barrier").generationId()));
    }

    /** Entradas {@code chave=valor} ordenadas pela chave (a resposta não guarda ordem). */
    private static List<String> entries(Map<String, ?> map) {
        List<String> entries = new ArrayList<>();
        new TreeMap<>(map).forEach((key, value) -> entries.add(key + "=" + value));
        return entries;
    }

    private static <K extends Comparable<K>> Map<K, Long> delta(Map<K, Long> before, Map<K, Long> after) {
        Map<K, Long> delta = new TreeMap<>();
        after.forEach((key, value) -> {
            long change = value - before.getOrDefault(key, 0L);
            if (change != 0) delta.put(key, change);
        });
        return delta;
    }

    private static long notOpenTotal(Map<String, Long> delta) {
        long total = 0;
        for (var entry : delta.entrySet()) if (entry.getKey().startsWith("notOpen.")) total += entry.getValue();
        return total;
    }

    private void restart() throws IOException {
        node.close();
        node = null;
        node = new Node();
    }

    private void place(String key) {
        SeriesPlacement placement = SeriesPlacement.active(SELF, now);
        leader.put(key, placement);
        lookup.local.put(key, placement);
    }

    private SeriesPlacement placement(String owner, String generationId) {
        return new SeriesPlacement(owner, null, PlacementState.ACTIVE, null, now, now, null, false, null,
                generationId, null);
    }

    private SeriesStatusResponse open(String key, Long epoch) {
        return (SeriesStatusResponse) node.handler.handle(Commands.OPEN,
                new OpenRequest(key, yaml, Map.of(), null, null, null, null, epoch), SOURCE);
    }

    private WriteBatchResponse writeBatch(List<SeriesWrite> writes, Map<String, Long> epochs) {
        return (WriteBatchResponse) node.handler.handle(Commands.WRITE_BATCH, new WriteBatchRequest(writes, epochs),
                SOURCE);
    }

    private CatalogView catalog() {
        return (CatalogView) Proxy.newProxyInstance(CatalogView.class.getClassLoader(), new Class<?>[]{CatalogView.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "placementStrong", "placementLocal" -> Optional.ofNullable(leader.get(args[0]));
                    case "placementLock" -> leader;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    /** Um "processo" do storage node sobre os diretórios de {@link #base}: vínculo persistido e cerca ligada. */
    private final class Node {
        final BlobVolumeRegistry volumes;
        final SeriesHandleRegistry registry;
        final SeriesLifecycleJournal journal;
        final SeriesLifecycleService lifecycle;
        final DefinitionStore store;
        final BindingCommitter committer;
        final StorageRequestHandler handler;

        Node() throws IOException {
            volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
            BlobVolume volume = volumes.require("ngrrd");
            registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 2, 10_000, clock);
            journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
            lifecycle = new SeriesLifecycleService(journal, volume, catalog(), registry, SELF, "series", clock, HOUR);
            registry.lifecycle(lifecycle);
            store = new DefinitionStore(base.resolve("definitions"), DefinitionStore.Settings.defaults(), clock,
                    registry::cachedYamlByHash);
            committer = new BindingCommitter(journal, Duration.ofHours(1));
            lifecycle.fencing(new WriterFencing(journal, committer, WriterFencing.UnfencedWrites.REJECT));
            registry.definitions(store, committer, Durability.FSYNC);
            handler = new StorageRequestHandler(new FakeTransport(NodeId.of(SELF)), lookup, registry, volume,
                    "series", NodeId.of(SELF), Durability.FSYNC, OnGeometryChange.FAIL, clock);
        }

        void close() {
            committer.close();
            try {
                registry.close();
            } catch (IllegalStateException ignored) {
                // Sem relevância para o resultado do lote.
            }
            store.close();
            volumes.close();
        }
    }

    /** Réplica local em {@link #local}; o líder é {@link #leader} do teste. Registra cada consulta em lote. */
    private final class LookupFake implements StorageRequestHandler.PlacementLookup {
        final Map<String, SeriesPlacement> local = new ConcurrentHashMap<>();
        final List<List<String>> batches = new CopyOnWriteArrayList<>();

        @Override public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            return Optional.ofNullable(local.get(seriesKey));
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
