package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.*;
import static org.junit.jupiter.api.Assertions.*;

class SeriesLifecycleJournalDefinitionTest {
    private static final long HOUR = 3_600_000L;
    private static final String WAL = "series-lifecycle.wal";
    private static final DefinitionBinding V1 = new DefinitionBinding(DefinitionHash.hex("definition: v1"), null);
    private static final DefinitionBinding V2 = new DefinitionBinding(DefinitionHash.hex("definition: v2"), Durability.OS_CACHE);
    @TempDir Path base;

    // Exact 8.15 record shape: four components, unknown fields ignored by the 8.15 mapper.
    record LegacyEntry(String generationId, long receivedThrough,
                       SeriesLifecycleJournal.Phase phase, SeriesPlacement placement) { }
    record LegacyUpdate(String key, LegacyEntry entry) { }

    private static SeriesLifecycleJournal.Entry active(String generation, long receipt) {
        return new SeriesLifecycleJournal.Entry(generation, receipt, ACTIVE, null);
    }

    private static SeriesLifecycleJournal.Entry bound(String generation, long receipt, DefinitionBinding binding, long epoch) {
        return new SeriesLifecycleJournal.Entry(generation, receipt, ACTIVE, null, binding, epoch);
    }

    @Test
    void phaseFicaCongeladoNosSeisValoresDaVersaoAnterior() {
        // D35: the previous release rejects unknown Phase values on replay; any change breaks rollback.
        assertEquals(List.of("ACTIVE", "PREPARED", "COMMITTED", "DELETED", "FINISHED", "QUARANTINED"),
                Arrays.stream(SeriesLifecycleJournal.Phase.values()).map(Enum::name).toList());
    }

    @Test
    void entradaSemCamposNovosEGravadaByteAByteIgualAoFormatoAnterior() throws Exception {
        var placement = SeriesPlacement.active("storage-1", 1_790_000_000_000L)
                .withDeletion(new SeriesDeletion("op", HOUR, List.of("storage-1"), true), 42);
        Map<String, LegacyEntry> legacy = new LinkedHashMap<>();
        legacy.put("active", new LegacyEntry("generation", HOUR, ACTIVE, null));
        legacy.put("prepared", new LegacyEntry(placement.generationId(), HOUR, PREPARED, placement));
        try (var journal = new SeriesLifecycleJournal(base)) {
            legacy.forEach((key, entry) -> journal.put(key, new SeriesLifecycleJournal.Entry(
                    entry.generationId(), entry.receivedThrough(), entry.phase(), entry.placement())));
        }
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(expected)) {
            ObjectMapper legacyMapper = new ObjectMapper();
            for (var entry : legacy.entrySet()) {
                byte[] payload = legacyMapper.writeValueAsBytes(new LegacyUpdate(entry.getKey(), entry.getValue()));
                CRC32 crc = new CRC32(); crc.update(payload);
                out.writeInt(payload.length); out.writeInt((int) crc.getValue()); out.write(payload);
            }
        }
        assertArrayEquals(expected.toByteArray(), Files.readAllBytes(base.resolve(WAL)));
        String json = new String(Files.readAllBytes(base.resolve(WAL)), StandardCharsets.UTF_8);
        assertFalse(json.contains("\"definition\":"));
        assertFalse(json.contains("\"writerEpoch\":"));
    }

    @Test
    void registrosDoFormatoAnteriorSaoLidosSemVinculoEOFormatoAnteriorLeOsNovos() throws Exception {
        try (var out = new DataOutputStream(Files.newOutputStream(base.resolve(WAL)))) {
            byte[] payload = new ObjectMapper().writeValueAsBytes(new LegacyUpdate("legacy", new LegacyEntry("g", HOUR, ACTIVE, null)));
            CRC32 crc = new CRC32(); crc.update(payload);
            out.writeInt(payload.length); out.writeInt((int) crc.getValue()); out.write(payload);
        }
        try (var journal = new SeriesLifecycleJournal(base)) {
            var legacyEntry = journal.get("legacy");
            assertNull(legacyEntry.definition());
            assertEquals(0L, legacyEntry.writerEpoch());
            assertEquals(1L, journal.unboundActiveSeries());
            journal.put("bound", bound("g", HOUR, V2, 1_790_000_000_000_000L));
        }
        // The previous release reads with FAIL_ON_UNKNOWN_PROPERTIES=false and the four-component record.
        ObjectMapper reader815 = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        Map<String, LegacyEntry> read = new LinkedHashMap<>();
        try (var input = new DataInputStream(Files.newInputStream(base.resolve(WAL)))) {
            while (input.available() > 0) {
                int length = input.readInt(); input.readInt();
                var update = reader815.readValue(input.readNBytes(length), LegacyUpdate.class);
                read.put(update.key(), update.entry());
            }
        }
        assertEquals(new LegacyEntry("g", HOUR, ACTIVE, null), read.get("bound"));
        assertEquals(new LegacyEntry("g", HOUR, ACTIVE, null), read.get("legacy"));
    }

    @Test
    void putAllHerdaVinculoEEpochNaMesmaGeracaoEZeraNumaGeracaoNova() throws Exception {
        try (var journal = new SeriesLifecycleJournal(base)) {
            journal.put("s", bound("g1", HOUR, V1, 5));
            // A transition built with the four classic fields keeps binding and epoch.
            journal.put("s", active("g1", 2 * HOUR));
            assertEquals(bound("g1", 2 * HOUR, V1, 5), journal.get("s"));
            // The epoch never goes down within the generation.
            journal.put("s", bound("g1", 2 * HOUR, null, 3));
            assertEquals(5L, journal.get("s").writerEpoch());
            journal.put("s", bound("g1", 2 * HOUR, null, 9));
            assertEquals(9L, journal.get("s").writerEpoch());
            // A new binding in the same generation replaces the old one.
            journal.put("s", bound("g1", 2 * HOUR, V2, 0));
            assertEquals(bound("g1", 2 * HOUR, V2, 9), journal.get("s"));
            // Other phases of the same generation keep the reference.
            journal.put("s", new SeriesLifecycleJournal.Entry("g1", 2 * HOUR, DELETED, null));
            assertEquals(V2, journal.get("s").definition());
            assertEquals(9L, journal.get("s").writerEpoch());
            // A new generation drops both.
            journal.put("s", active("g2", 3 * HOUR));
            assertNull(journal.get("s").definition());
            assertEquals(0L, journal.get("s").writerEpoch());
        }
    }

    @Test
    void putIgualAoHerdadoNaoFazFsync() throws Exception {
        try (var journal = new SeriesLifecycleJournal(base)) {
            journal.put("s", bound("g", HOUR, V1, 4));
            long forces = journal.fsyncCount();
            journal.put("s", active("g", HOUR));
            journal.put("s", bound("g", HOUR, null, 2));
            assertEquals(forces, journal.fsyncCount());
        }
    }

    @Test
    void normalizePreservaOsCamposNovosNoReplayNaCompactacaoENaEntradaDoDestinoDeMigracao() throws Exception {
        var placement = new SeriesPlacement("target", null, PlacementState.ACTIVE, null, 1L, 1L,
                "geometry", true, "definition", "g", null);
        try (var journal = new SeriesLifecycleJournal(base, 1)) {
            // An ACTIVE entry with placement and the new fields: placement is dropped, the fields stay.
            journal.put("full", new SeriesLifecycleJournal.Entry("g", HOUR, ACTIVE, placement, V1, 7));
            assertEquals(bound("g", HOUR, V1, 7), journal.get("full"));
            // The migration destination writes ACTIVE with placement and four fields (inheritance + normalize).
            journal.put("migrated", bound("g", HOUR, V2, 11));
            journal.put("migrated", new SeriesLifecycleJournal.Entry("g", 2 * HOUR, ACTIVE, placement));
            assertEquals(bound("g", 2 * HOUR, V2, 11), journal.get("migrated"));
            // minCompactBytes=1: every mutation crosses the threshold and rewrites the file.
            journal.put("other", active("g", HOUR));
            assertTrue(journal.compactionCount() > 0);
            assertEquals(bound("g", HOUR, V1, 7), journal.get("full"));
        }
        try (var replayed = new SeriesLifecycleJournal(base)) {
            assertEquals(bound("g", HOUR, V1, 7), replayed.get("full"));
            assertEquals(bound("g", 2 * HOUR, V2, 11), replayed.get("migrated"));
            assertEquals(active("g", HOUR), replayed.get("other"));
        }
    }

    @Test
    void putWithDefinitionGravaOVinculoDoPedidoInclusiveNuloEMantemOEpochMaximo() throws Exception {
        try (var journal = new SeriesLifecycleJournal(base)) {
            journal.put("s", bound("g", HOUR, V1, 8));
            journal.putWithDefinition("s", bound("g", HOUR, null, 3));
            assertNull(journal.get("s").definition());
            assertEquals(8L, journal.get("s").writerEpoch());
            assertEquals(0, journal.definitionReferences(V1.definitionHash()));
            journal.putWithDefinition("s", bound("g", HOUR, V2, 12));
            assertEquals(bound("g", HOUR, V2, 12), journal.get("s"));
        }
    }

    @Test
    void bindDefinitionsAplicaSoEmEntradaAtivaDaMesmaGeracaoComUmFsync() throws Exception {
        try (var journal = new SeriesLifecycleJournal(base)) {
            journal.putAll(Map.of(
                    "active", active("g", HOUR),
                    "other-generation", active("g-new", HOUR),
                    "deleted", new SeriesLifecycleJournal.Entry("g", HOUR, DELETED, null),
                    "quarantined", new SeriesLifecycleJournal.Entry("g", HOUR, QUARANTINED, null)));
            long forces = journal.fsyncCount();
            Map<String, SeriesLifecycleJournal.BindingUpdate> updates = new LinkedHashMap<>();
            updates.put("active", new SeriesLifecycleJournal.BindingUpdate("g", V1, 0));
            updates.put("other-generation", new SeriesLifecycleJournal.BindingUpdate("g", V1, 0));
            updates.put("deleted", new SeriesLifecycleJournal.BindingUpdate("g", V1, 0));
            updates.put("quarantined", new SeriesLifecycleJournal.BindingUpdate("g", V1, 0));
            updates.put("missing", new SeriesLifecycleJournal.BindingUpdate("g", V1, 0));
            Set<String> stale = journal.bindDefinitions(updates);
            assertEquals(Set.of("other-generation", "deleted", "quarantined", "missing"), stale);
            assertEquals(4L, journal.staleBindings());
            assertEquals(forces + 1, journal.fsyncCount());
            assertEquals(bound("g", HOUR, V1, 0), journal.get("active"));
            assertNull(journal.get("other-generation").definition());
            assertNull(journal.get("deleted").definition());

            // Epoch-only update keeps the binding; a lower epoch changes nothing and costs no fsync.
            assertTrue(journal.bindDefinitions(Map.of("active", new SeriesLifecycleJournal.BindingUpdate("g", null, 6))).isEmpty());
            assertEquals(bound("g", HOUR, V1, 6), journal.get("active"));
            forces = journal.fsyncCount();
            journal.bindDefinitions(Map.of("active", new SeriesLifecycleJournal.BindingUpdate("g", V1, 2)));
            assertEquals(forces, journal.fsyncCount());
            assertEquals(6L, journal.get("active").writerEpoch());
        }
        assertThrows(IllegalArgumentException.class, () -> new SeriesLifecycleJournal.BindingUpdate("g", null, 0));
        assertThrows(IllegalArgumentException.class, () -> new SeriesLifecycleJournal.BindingUpdate("g", V1, -1));
        assertThrows(NullPointerException.class, () -> new SeriesLifecycleJournal.BindingUpdate(null, V1, 1));
    }

    @Test
    void vinculosIguaisSaoCanonicalizadosNaGravacaoENoReplay() throws Exception {
        String hash = DefinitionHash.hex("definition: shared");
        try (var journal = new SeriesLifecycleJournal(base)) {
            journal.put("a", bound("g", HOUR, new DefinitionBinding(new String(hash.toCharArray()), null), 0));
            journal.putAll(Map.of(
                    "b", bound("g", HOUR, new DefinitionBinding(new String(hash.toCharArray()), null), 0),
                    "c", bound("g", HOUR, new DefinitionBinding(new String(hash.toCharArray()), null), 0)));
            assertSame(journal.get("a").definition(), journal.get("b").definition());
            assertSame(journal.get("a").definition(), journal.get("c").definition());
            journal.bindDefinitions(Map.of("a", new SeriesLifecycleJournal.BindingUpdate("g",
                    new DefinitionBinding(new String(hash.toCharArray()), null), 3)));
            assertSame(journal.get("b").definition(), journal.get("a").definition());
        }
        try (var replayed = new SeriesLifecycleJournal(base)) {
            assertSame(replayed.get("a").definition(), replayed.get("b").definition());
            assertSame(replayed.get("a").definition(), replayed.get("c").definition());
        }
    }

    @Test
    void contagemDeReferenciasEDeSeriesSemVinculoAcompanhaAsTrocasEOReplay() throws Exception {
        try (var journal = new SeriesLifecycleJournal(base, 1)) {
            journal.putAll(Map.of("a", active("g", HOUR), "b", active("g", HOUR), "c", active("g", HOUR)));
            assertEquals(3L, journal.unboundActiveSeries());
            assertEquals(0, journal.referencedDefinitions());
            journal.bindDefinitions(Map.of(
                    "a", new SeriesLifecycleJournal.BindingUpdate("g", V1, 0),
                    "b", new SeriesLifecycleJournal.BindingUpdate("g", V1, 0)));
            assertEquals(2, journal.definitionReferences(V1.definitionHash()));
            assertEquals(1L, journal.unboundActiveSeries());
            journal.put("b", bound("g", HOUR, V2, 0));
            assertEquals(1, journal.definitionReferences(V1.definitionHash()));
            assertEquals(1, journal.definitionReferences(V2.definitionHash()));
            // DELETED keeps the reference but is not an unbound ACTIVE series.
            journal.put("c", new SeriesLifecycleJournal.Entry("g", HOUR, DELETED, null));
            assertEquals(0L, journal.unboundActiveSeries());
            journal.put("a", new SeriesLifecycleJournal.Entry("g", HOUR, DELETED, null));
            assertEquals(1, journal.definitionReferences(V1.definitionHash()));
            // A new generation releases the reference.
            journal.put("a", active("g2", HOUR));
            assertEquals(0, journal.definitionReferences(V1.definitionHash()));
            assertEquals(1, journal.referencedDefinitions());
            assertEquals(1L, journal.unboundActiveSeries());
        }
        try (var replayed = new SeriesLifecycleJournal(base)) {
            assertEquals(0, replayed.definitionReferences(V1.definitionHash()));
            assertEquals(1, replayed.definitionReferences(V2.definitionHash()));
            assertEquals(1, replayed.referencedDefinitions());
            assertEquals(1L, replayed.unboundActiveSeries());
        }
    }

    @Test
    void transicoesConcorrentesNaoPerdemVinculoNemEpoch() throws Exception {
        int series = 64, rounds = 200;
        try (var journal = new SeriesLifecycleJournal(base)) {
            Map<String, SeriesLifecycleJournal.Entry> initial = new LinkedHashMap<>();
            for (int i = 0; i < series; i++) initial.put("s" + i, active("g", HOUR));
            journal.putAll(initial);
            ExecutorService pool = Executors.newFixedThreadPool(2);
            CountDownLatch start = new CountDownLatch(1);
            try {
                // Receipts rebuild the entry with four fields, concurrently with binding/epoch updates.
                Future<?> receipts = pool.submit(() -> {
                    start.await();
                    for (int round = 1; round <= rounds; round++) {
                        Map<String, SeriesLifecycleJournal.Entry> batch = new LinkedHashMap<>();
                        for (int i = 0; i < series; i++) batch.put("s" + i, active("g", HOUR * (round + 1)));
                        journal.putAll(batch);
                    }
                    return null;
                });
                Future<?> bindings = pool.submit(() -> {
                    start.await();
                    for (int round = 1; round <= rounds; round++) {
                        Map<String, SeriesLifecycleJournal.BindingUpdate> batch = new LinkedHashMap<>();
                        for (int i = 0; i < series; i++)
                            batch.put("s" + i, new SeriesLifecycleJournal.BindingUpdate("g", round % 2 == 0 ? V2 : V1, round));
                        journal.bindDefinitions(batch);
                    }
                    return null;
                });
                start.countDown();
                receipts.get(60, TimeUnit.SECONDS);
                bindings.get(60, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
            }
            for (int i = 0; i < series; i++) {
                var entry = journal.get("s" + i);
                assertEquals(HOUR * (rounds + 1), entry.receivedThrough());
                assertEquals(V2, entry.definition());
                assertEquals(rounds, entry.writerEpoch());
            }
            assertEquals(series, journal.definitionReferences(V2.definitionHash()));
            assertEquals(0, journal.definitionReferences(V1.definitionHash()));
        }
    }

    @Test
    void vinculoRejeitaHashForaDoFormatoEEntradaRejeitaEpochNegativo() {
        assertThrows(IllegalArgumentException.class, () -> new DefinitionBinding("../../etc/passwd", null));
        assertThrows(IllegalArgumentException.class, () -> new DefinitionBinding(V1.definitionHash().toUpperCase(Locale.ROOT), null));
        assertThrows(NullPointerException.class, () -> new DefinitionBinding(null, null));
        assertThrows(IllegalArgumentException.class, () -> bound("g", HOUR, V1, -1));
    }

    @Test
    void tamanhoDoRegistroComVinculoEEpochEMedido() throws Exception {
        // Representative key and generation (same shape as SeriesLifecycleJournalSizingBenchmarkTest).
        String key = "device:dev-123456/iface:int-TenGigE0_0_0_17/group:optical-lane-0-v1";
        String generation = "9a41d271-f3c0-4000-8000-000000123456";
        long receipt = 1_790_002_800_000L;
        long epoch = 1_790_002_800_000_000L; // floor now x 1000 of the lib-provided epoch
        ObjectMapper mapper = new ObjectMapper();
        long legacy = mapper.writeValueAsBytes(new LegacyUpdate(key, new LegacyEntry(generation, receipt, ACTIVE, null))).length + 8L;
        long slim = recordBytes(key, active(generation, receipt));
        long withBinding = recordBytes(key, bound(generation, receipt, V1, 0));
        long withDurability = recordBytes(key, bound(generation, receipt, V2, 0));
        long full = recordBytes(key, bound(generation, receipt, V1, epoch));
        assertEquals(legacy, slim, "an entry without the new fields must keep the previous size");
        System.out.printf(Locale.ROOT,
                "JOURNAL_SIZING legacyBytes=%d slimBytes=%d boundBytes=%d boundWithDurabilityBytes=%d boundWithEpochBytes=%d%n",
                legacy, slim, withBinding, withDurability, full);
        // Sizing of the 8.16 record (stdout goes to the surefire report file, so the figures are pinned here):
        // 215 bytes for this key without the new fields; the binding adds 99 bytes (64-char hash plus names),
        // a non-null durability 24 more, and a 16-digit writer epoch 31 more.
        assertEquals(215L, slim);
        assertEquals(99L, withBinding - slim);
        assertEquals(24L, withDurability - withBinding);
        assertEquals(130L, full - slim);
    }

    private long recordBytes(String key, SeriesLifecycleJournal.Entry entry) throws Exception {
        Path dir = Files.createTempDirectory(base, "sizing");
        try (var journal = new SeriesLifecycleJournal(dir)) {
            journal.put(key, entry);
        }
        return Files.size(dir.resolve(WAL));
    }
}
