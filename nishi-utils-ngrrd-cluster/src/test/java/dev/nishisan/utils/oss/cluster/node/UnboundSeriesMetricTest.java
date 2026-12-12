package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * 8.17 (§7.7): {@code definitions.unboundSeries} só conta entrada {@code ACTIVE} sem vínculo cuja série tem objeto no
 * volume do nó; {@code definitions.staleActiveEntries} conta as entradas {@code ACTIVE} sem objeto. O fim da migração de
 * saída e o ciclo do reconciliador local alimentam o conjunto; uma entrada nova para a chave o esvazia.
 */
class UnboundSeriesMetricTest {
    private static final String SELF = MigrationCommitDurabilityTest.SELF.value();
    private static final String OTHER = "storage-other";
    private static final String LEFT = "left";
    private static final String STAYS = "stays";

    @TempDir Path base;
    private final MigrationCommitDurabilityTest.Catalog catalog = new MigrationCommitDurabilityTest.Catalog();
    private Node node;

    /** Um "processo" do nó sobre {@link #base}: volume, journal, executor de migração e reconciliador local. */
    final class Node implements AutoCloseable {
        final BlobVolumeRegistry volumes;
        final BlobVolume volume;
        final SeriesHandleRegistry registry;
        final SeriesLifecycleJournal journal;
        final MigrationExecutor executor;
        final LocalReconciler reconciler;

        Node() throws Exception {
            volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
            volume = volumes.require("ngrrd");
            registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 10_000, Clock.systemUTC());
            journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
            registry.lifecycle(new SeriesLifecycleService(journal, volume, catalog, registry, SELF, "series",
                    Clock.systemUTC(), 3_600_000L));
            executor = new MigrationExecutor(new MigrationCommitDurabilityTest.FakeTransport(), registry, volume,
                    new MigrationCommitDurabilityTest.NoRpc(), catalog, MigrationCommitDurabilityTest.SELF, 4_096L,
                    64L * 1024 * 1024, Clock.systemUTC());
            reconciler = new LocalReconciler(volume, catalog, new MigrationCommitDurabilityTest.NoRpc(), registry, SELF,
                    "series", Duration.ofHours(1), Duration.ofHours(1), () -> false, Clock.systemUTC());
        }

        long unbound() {
            return registry.handleMetrics().get("definitions.unboundSeries");
        }

        long stale() {
            return registry.handleMetrics().get("definitions.staleActiveEntries");
        }

        @Override public void close() throws Exception {
            reconciler.close();
            executor.close();
            registry.close();
            journal.close();
            volumes.close();
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        node = new Node();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (node != null) node.close();
    }

    @Test
    void origemDepoisDaMigracaoDeSaidaNaoContaASerieQueSaiu() {
        SeriesPlacement left = seriesWithObject(LEFT);
        seriesWithObject(STAYS);
        assertEquals(2L, node.unbound());
        assertEquals(0L, node.stale());

        catalog.placements.put(LEFT, SeriesPlacement.completed(
                SeriesPlacement.migrating(left, OTHER, "m1", 2L), 3L));
        MigrateResponse finished = (MigrateResponse) node.executor.handleLocal(Commands.MIGRATE_FINISH,
                new MigrateControlRequest(LEFT, "m1"));

        assertEquals(MigrateStatus.OK, finished.status());
        assertFalse(node.volume.storage().exists(objectKey(LEFT)), "o FINISH apagou a cópia da origem");
        assertEquals(SeriesLifecycleJournal.Phase.ACTIVE, node.journal.get(LEFT).phase(), "a fase não muda");
        assertEquals(1L, node.unbound(), "só a série que ficou conta");
        assertEquals(1L, node.stale(), "a entrada da série que saiu vira resíduo");
    }

    @Test
    void residuoSemObjetoSaiDaMetricaNoCicloSeguinteDoReconciliador() {
        residue(LEFT);
        seriesWithObject(STAYS);
        assertEquals(2L, node.unbound(), "antes do ciclo o resíduo ainda conta");

        node.reconciler.reconcileOnce();

        assertEquals(1L, node.unbound());
        assertEquals(1L, node.stale());
        assertNotNull(node.journal.get(LEFT), "o journal não remove a entrada");
    }

    @Test
    void serieQueVoltaPorMigracaoDeChegadaVoltaAContarEnquantoNaoTiverVinculo() {
        SeriesPlacement placement = residue(LEFT);
        node.reconciler.reconcileOnce();
        assertEquals(0L, node.unbound());
        assertEquals(1L, node.stale());

        // Chegada de migração na mesma geração (A → B → A): commit-in sem custódia e sem vínculo.
        node.volume.storage().put(objectKey(LEFT), new byte[] {1, 2, 3});
        node.journal.putWithDefinition(LEFT, new SeriesLifecycleJournal.Entry(placement.generationId(), 0L,
                SeriesLifecycleJournal.Phase.ACTIVE, null));

        assertEquals(1L, node.unbound());
        assertEquals(0L, node.stale());
    }

    @Test
    void serieRecriadaPorOpenVoltaAContarEnquantoNaoTiverVinculo() {
        residue(LEFT);
        node.reconciler.reconcileOnce();
        assertEquals(0L, node.unbound());

        // OPEN que cria: geração nova para a chave.
        SeriesPlacement recreated = SeriesPlacement.active(SELF, 5L);
        catalog.placements.put(LEFT, recreated);
        node.volume.storage().put(objectKey(LEFT), new byte[] {1, 2, 3});
        node.journal.put(LEFT, new SeriesLifecycleJournal.Entry(recreated.generationId(), 0L,
                SeriesLifecycleJournal.Phase.ACTIVE, null));

        assertEquals(1L, node.unbound());
        assertEquals(0L, node.stale());
    }

    @Test
    void objetoQueVoltaAoVolumeSaiDoConjuntoNoCicloSeguinte() {
        SeriesPlacement placement = residue(LEFT);
        node.reconciler.reconcileOnce();
        assertEquals(1L, node.stale());

        node.volume.storage().put(objectKey(LEFT), new byte[] {1, 2, 3});
        catalog.placements.put(LEFT, SeriesPlacement.reassigned(placement, SELF, 6L));
        node.reconciler.reconcileOnce();

        assertEquals(0L, node.stale());
        assertEquals(1L, node.unbound());
    }

    @Test
    void vinculoGravadoEmEntradaSemObjetoNaoMexeNaMetrica() {
        SeriesPlacement placement = residue(LEFT);
        node.reconciler.reconcileOnce();
        assertEquals(0L, node.unbound());

        String hash = "a".repeat(64);
        node.journal.bindDefinitions(java.util.Map.of(LEFT, new SeriesLifecycleJournal.BindingUpdate(
                placement.generationId(), new DefinitionBinding(hash, null), 0L)));
        assertEquals(0L, node.unbound());
        node.journal.bindDefinitions(java.util.Map.of(LEFT,
                SeriesLifecycleJournal.BindingUpdate.revoke(placement.generationId())));
        assertEquals(0L, node.unbound());
        assertEquals(1L, node.stale());
    }

    @Test
    void depoisDoRestartAMetricaContaOResiduoAteOPrimeiroCiclo() throws Exception {
        residue(LEFT);
        seriesWithObject(STAYS);
        node.reconciler.reconcileOnce();
        assertEquals(1L, node.unbound());

        node.close();
        node = new Node();

        assertEquals(2L, node.unbound(), "o conjunto não é persistido");
        assertEquals(0L, node.stale());
        node.reconciler.reconcileOnce();
        assertEquals(1L, node.unbound());
        assertEquals(1L, node.stale());
    }

    /** Série deste nó, com objeto no volume e entrada {@code ACTIVE} sem vínculo. */
    private SeriesPlacement seriesWithObject(String key) {
        SeriesPlacement placement = SeriesPlacement.active(SELF, 1L);
        catalog.placements.put(key, placement);
        node.volume.storage().put(objectKey(key), new byte[] {1, 2, 3});
        node.journal.put(key, new SeriesLifecycleJournal.Entry(placement.generationId(), 0L,
                SeriesLifecycleJournal.Phase.ACTIVE, null));
        return placement;
    }

    /** Resíduo de uma migração antiga: entrada {@code ACTIVE} sem vínculo, sem objeto, série em outro nó. */
    private SeriesPlacement residue(String key) {
        SeriesPlacement placement = SeriesPlacement.active(OTHER, 1L);
        catalog.placements.put(key, placement);
        node.journal.put(key, new SeriesLifecycleJournal.Entry(placement.generationId(), 0L,
                SeriesLifecycleJournal.Phase.ACTIVE, null));
        return placement;
    }

    private static String objectKey(String key) {
        return SeriesObjectKeys.objectKey("series", key);
    }
}
