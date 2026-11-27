package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.DeleteControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.*;
import static org.junit.jupiter.api.Assertions.*;

/** Herança D3 do vínculo e do epoch em cada transição de {@link SeriesLifecycleService}. */
class SeriesLifecycleJournalTransitionTest {
    private static final long HOUR = 3_600_000L;
    private static final DefinitionBinding BINDING = new DefinitionBinding(DefinitionHash.hex("definition: transition"), null);
    private static final long EPOCH = 42L;
    @TempDir Path base;
    private final Map<String, SeriesPlacement> placements = new HashMap<>();
    private final CatalogView catalog = (CatalogView) Proxy.newProxyInstance(CatalogView.class.getClassLoader(),
            new Class<?>[]{CatalogView.class}, (proxy, method, args) -> switch (method.getName()) {
                case "placementStrong", "placementLocal" -> Optional.ofNullable(placements.get(args[0]));
                case "placementsLocal" -> Map.copyOf(placements);
                default -> throw new UnsupportedOperationException(method.getName());
            });
    private BlobVolumeRegistry volumes;
    private BlobVolume volume;
    private SeriesHandleRegistry handles;
    private SeriesLifecycleJournal journal;
    private SeriesLifecycleService service;
    private String yaml;
    private long now = Instant.parse("2026-10-04T10:05:00Z").toEpochMilli();
    private final Clock clock = new Clock() {
        public ZoneId getZone() { return ZoneOffset.UTC; }
        public Clock withZone(ZoneId zone) { return this; }
        public Instant instant() { return Instant.ofEpochMilli(now); }
    };

    @BeforeEach
    void setup() throws Exception {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        volumes = NgrrdBlob.registry().basePath(base).volume("ngrrd").build();
        volume = volumes.require("ngrrd");
        handles = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 1000, clock);
        journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
        service = new SeriesLifecycleService(journal, volume, catalog, handles, "owner", "series", clock, HOUR);
        handles.lifecycle(service);
    }

    @AfterEach
    void cleanup() throws Exception {
        handles.close();
        volumes.close();
        journal.close();
    }

    /** Série com arquivo no volume, entrada ACTIVE, vínculo e epoch. */
    private SeriesPlacement boundSeries(String key, long lastWrite) {
        placements.put(key, SeriesPlacement.active("owner", now - HOUR));
        var handle = handles.open(key, yaml, Ngrrd.OpenOptions.defaults());
        handle.write("in_octets", new Sample(lastWrite, 42));
        handle.checkpoint();
        handles.close(key);
        var placement = placements.get(key);
        service.initialize(key, placement);
        assertTrue(journal.bindDefinitions(Map.of(key,
                new SeriesLifecycleJournal.BindingUpdate(placement.generationId(), BINDING, EPOCH))).isEmpty());
        return placement;
    }

    private void assertInherited(String key, SeriesLifecycleJournal.Phase phase) {
        var entry = journal.get(key);
        assertEquals(phase, entry.phase());
        assertEquals(BINDING, entry.definition(), "binding lost in " + phase);
        assertEquals(EPOCH, entry.writerEpoch(), "writerEpoch lost in " + phase);
    }

    @Test
    void receiptsMantemVinculoEEpoch() {
        boundSeries("s", now - HOUR);
        now += 2 * HOUR;
        service.receipts(List.of("s"));
        assertInherited("s", ACTIVE);
        assertEquals(SeriesLifecycleJournal.upperBound(now, HOUR), journal.get("s").receivedThrough());
    }

    @Test
    void exclusaoCompletaMantemVinculoEEpochEmCadaFase() {
        boundSeries("s", now - Duration.ofDays(40).toMillis());
        var p = placements.get("s").withDeletion(
                new SeriesDeletion("op", now - Duration.ofDays(30).toMillis(), List.of("owner"), false), now);
        placements.put("s", p);
        assertEquals(DeleteStatus.DELETED, service.prepare(new DeleteControlRequest("s", p)).status());
        assertInherited("s", PREPARED);
        p = p.withDeletion(p.deletion().commit(), now);
        placements.put("s", p);
        service.commit(new DeleteControlRequest("s", p));
        assertInherited("s", COMMITTED);
        service.apply(new DeleteControlRequest("s", p));
        assertInherited("s", DELETED);
        service.finish(new DeleteControlRequest("s", p));
        assertInherited("s", FINISHED);
        assertEquals(1, journal.definitionReferences(BINDING.definitionHash()));
    }

    @Test
    void abortDaExclusaoVoltaParaActiveComVinculoEEpoch() {
        boundSeries("s", now - Duration.ofDays(40).toMillis());
        var original = placements.get("s");
        var p = original.withDeletion(new SeriesDeletion("op", now - Duration.ofDays(30).toMillis(), List.of("owner"), false), now);
        placements.put("s", p);
        service.prepare(new DeleteControlRequest("s", p));
        placements.put("s", original);
        service.abort(new DeleteControlRequest("s", p));
        assertInherited("s", ACTIVE);
    }

    @Test
    void quarentenaEAdocaoComPlacementExistenteMantemVinculoEEpoch() {
        boundSeries("s", now - HOUR);
        service.quarantine("s", journal.get("s"));
        assertInherited("s", QUARANTINED);
        var adopted = service.reconcile(new ReconcileRequest(ReconcileRequest.Action.ADOPT, "s"), null);
        assertEquals("ADOPTED", adopted.results().get("s"));
        assertInherited("s", ACTIVE);
    }

    @Test
    void quarentenaPorInspectSemPlacementEPurgeMantemVinculoEEpoch() {
        boundSeries("s", now - HOUR);
        placements.clear();
        assertTrue(service.inspect("s").quarantined());
        assertInherited("s", QUARANTINED);
        var purged = service.reconcile(new ReconcileRequest(ReconcileRequest.Action.PURGE, "s"), null);
        assertEquals("PURGED", purged.results().get("s"));
        assertFalse(volume.storage().exists("series/s.ngrr"));
        assertInherited("s", DELETED);
        assertEquals(1, journal.definitionReferences(BINDING.definitionHash()));
    }

    @Test
    void adocaoSemPlacementCriaGeracaoNovaEZeraVinculoEEpoch() {
        boundSeries("s", now - HOUR);
        placements.clear();
        assertTrue(service.inspect("s").quarantined());
        var placed = SeriesPlacement.active("owner", now);
        ClusterRpc rpc = (ClusterRpc) Proxy.newProxyInstance(ClusterRpc.class.getClassLoader(),
                new Class<?>[]{ClusterRpc.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "leaderId" -> Optional.of(NodeId.of("leader"));
                    case "call" -> new PlaceResponse(SeriesStatus.OK, placed, null, "leader");
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        var adopted = service.reconcile(new ReconcileRequest(ReconcileRequest.Action.ADOPT, "s"), rpc);
        assertEquals("ADOPTED", adopted.results().get("s"));
        var entry = journal.get("s");
        assertEquals(ACTIVE, entry.phase());
        assertEquals(placed.generationId(), entry.generationId());
        assertNull(entry.definition(), "o PLACE cria outra geração: o vínculo não é herdado");
        assertEquals(0L, entry.writerEpoch());
        assertEquals(0, journal.definitionReferences(BINDING.definitionHash()));
    }

    @Test
    void quarentenaPorInspectComGeracaoDivergenteMantemVinculoEEpochDaGeracaoLocal() {
        var local = boundSeries("s", now - HOUR);
        // O catálogo aponta outra geração; a entrada local vai para a quarentena com a geração dela.
        placements.put("s", SeriesPlacement.active("owner", now));
        assertTrue(service.inspect("s").quarantined());
        assertInherited("s", QUARANTINED);
        assertEquals(local.generationId(), journal.get("s").generationId());
    }

    @Test
    void openNumaGeracaoNovaZeraVinculoEEpoch() {
        // Sem objeto no volume: a geração nova é inicializada em vez de ir para a quarentena.
        placements.put("n", SeriesPlacement.active("owner", now - HOUR));
        service.initialize("n", placements.get("n"));
        journal.bindDefinitions(Map.of("n", new SeriesLifecycleJournal.BindingUpdate(
                placements.get("n").generationId(), BINDING, EPOCH)));
        var fresh = SeriesPlacement.active("owner", now);
        placements.put("n", fresh);
        assertNull(service.beforeOpen("n", null));
        var entry = journal.get("n");
        assertEquals(fresh.generationId(), entry.generationId());
        assertNull(entry.definition());
        assertEquals(0L, entry.writerEpoch());
        assertEquals(0, journal.definitionReferences(BINDING.definitionHash()));
    }
}
