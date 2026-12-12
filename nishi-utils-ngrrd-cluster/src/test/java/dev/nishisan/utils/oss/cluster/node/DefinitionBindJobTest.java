package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.cluster.transport.codec.JacksonMessageCodec;
import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindRequest;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse.GroupReport;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse.Outcome;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse.State;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import dev.nishisan.utils.oss.config.NgrrdYamlLoader;
import dev.nishisan.utils.oss.format.DefinitionHash;
import dev.nishisan.utils.oss.format.SeriesGeometry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.17 (§7.2, §7.5): o trabalho de vinculação em lote do nó, de ponta a ponta pelo handler, sobre volume, journal,
 * repositório de definições e commit em grupo reais. O líder é um mapa de placements.
 */
class DefinitionBindJobTest {
    private static final String SELF = MigrationCommitDurabilityTest.SELF.value();
    private static final String OTHER = "storage-other";
    private static final NodeId SOURCE = NodeId.of("admin");
    private static final long JOB_WAIT_MS = 30_000L;
    /** Espera do {@code close()} do handler nos testes em que a thread fica presa além dela. */
    private static final long SHORT_CLOSE_WAIT_MS = 200L;
    /** Maior arquivo cujo conteúdo entra na comparação de {@link #files}. */
    private static final long MAX_HASHED_BYTES = 1L << 20;

    @TempDir Path base;
    private final MigrationCommitDurabilityTest.Catalog catalog = new MigrationCommitDurabilityTest.Catalog();
    /** Visão do líder. */
    private final Map<String, SeriesPlacement> leader = new ConcurrentHashMap<>();
    private volatile Function<List<String>, Map<String, SeriesPlacement>> lookup = this::leaderPlacements;
    private DefinitionStore.Settings storeSettings = DefinitionStore.Settings.defaults();

    private String yaml;
    private String yamlSameGeometry;
    private String yamlOtherName;
    private String yamlOtherGeometry;
    private BlobVolumeRegistry volumes;
    private BlobVolume volume;
    private SeriesHandleRegistry registry;
    private SeriesLifecycleJournal journal;
    private DefinitionStore store;
    private BindingCommitter committer;
    private DefinitionBindHandler handler;

    @BeforeEach
    void setUp() throws Exception {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        yamlSameGeometry = yaml.replace("description: Variante", "description: Outra variante");
        yamlOtherName = yaml.replace("name: iface-traffic-blob", "name: iface-traffic-other");
        yamlOtherGeometry = yaml.replace("rows: 8640", "rows: 8000");
    }

    private void start() throws Exception {
        volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
        volume = volumes.require("ngrrd");
        registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 10_000, Clock.systemUTC());
        journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
        registry.lifecycle(new SeriesLifecycleService(journal, volume, catalog, registry, SELF, "series",
                Clock.systemUTC(), 3_600_000L));
        store = new DefinitionStore(base.resolve("definitions"), storeSettings, Clock.systemUTC(),
                registry::cachedYamlByHash);
        committer = new BindingCommitter(journal, Duration.ofMillis(20));
        registry.definitions(store, committer, Durability.FSYNC);
        handler = new DefinitionBindHandler(new MigrationCommitDurabilityTest.FakeTransport(), SELF, registry,
                () -> store, committer, volume, "series", keys -> lookup.apply(keys));
    }

    @AfterEach
    void tearDown() throws Exception {
        if (handler != null) handler.close();
        if (committer != null) committer.close();
        if (registry != null) registry.close();
        if (store != null) store.close();
        if (journal != null) journal.close();
        if (volumes != null) volumes.close();
    }

    // ------------------------------------------------------------------ desfechos de §7.2

    @Test
    void serieSemVinculoComUmCandidatoEVinculadaSemAbrirASerie() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(State.DONE, report.state());
        assertEquals(Map.of(Outcome.BOUND, 1L), report.outcomes());
        assertEquals(DefinitionHash.hex(yaml), journal.get("s1").definition().definitionHash());
        assertNull(journal.get("s1").definition().durability(), "durabilidade nula: padrão do nó");
        assertEquals(0L, journal.get("s1").writerEpoch(), "a época da cerca não muda");
        assertTrue(store.meta(DefinitionHash.hex(yaml)).isPresent());
        assertFalse(registry.isOpen("s1"), "vincular não abre a série");
        assertEquals(0L, unboundMetric());
        assertEquals(1L, handler.metrics().get("definitions.bindJob.bound"));
        assertEquals(0L, handler.metrics().get("definitions.bindJob.running"));
    }

    @Test
    void nenhumYamlComONomeEAGeometriaDoPlacementDaNoCandidate() throws Exception {
        start();
        unboundSeries("s1", yaml, "iface-desconhecida", geometryId(yaml));

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.NO_CANDIDATE, 1L), report.outcomes());
        assertNull(journal.get("s1").definition());
        assertTrue(store.meta(DefinitionHash.hex(yaml)).isEmpty(), "YAML que não vincula nenhuma série não entra");
    }

    @Test
    void doisYamlsComONomeEAGeometriaDoPlacementDaoAmbiguous() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));

        DefinitionBindResponse report = runJob(List.of(yaml, yamlSameGeometry, yamlOtherName), true, false);

        assertEquals(Map.of(Outcome.AMBIGUOUS, 1L), report.outcomes());
        GroupReport group = group(report, name(yaml));
        assertEquals(List.of(DefinitionHash.hex(yaml), DefinitionHash.hex(yamlSameGeometry)).stream().sorted().toList(),
                group.candidateHashes());
        assertEquals(List.of("s1"), group.sampleKeys());
        assertNull(journal.get("s1").definition());
    }

    @Test
    void placementSemNomeSoVinculaComAllowMissingNameEUmCandidatoPorGeometria() throws Exception {
        start();
        unboundSeries("s1", yaml, null, geometryId(yaml));

        DefinitionBindResponse refused = runJob(List.of(yaml), true, false);
        assertEquals(Map.of(Outcome.UNKNOWN_NAME, 1L), refused.outcomes());
        assertNull(journal.get("s1").definition());

        DefinitionBindResponse ambiguous = runJob(List.of(yaml, yamlOtherName), true, true);
        assertEquals(Map.of(Outcome.AMBIGUOUS, 1L), ambiguous.outcomes());

        DefinitionBindResponse bound = runJob(List.of(yaml, yamlOtherGeometry), true, true);
        assertEquals(Map.of(Outcome.BOUND, 1L), bound.outcomes());
        assertEquals(DefinitionHash.hex(yaml), journal.get("s1").definition().definitionHash());
    }

    @Test
    void cabecalhoDoObjetoComOutraGeometriaDaGeometryMismatch() throws Exception {
        start();
        // O objeto foi criado com outra geometria, mas o placement diz a do candidato.
        unboundSeries("s1", yamlOtherGeometry, name(yaml), geometryId(yaml));

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.GEOMETRY_MISMATCH, 1L), report.outcomes());
        assertNull(journal.get("s1").definition());
    }

    @Test
    void entradaSemObjetoNoVolumeDaObjectMissing() throws Exception {
        start();
        SeriesPlacement placement = placement(SELF, name(yaml), geometryId(yaml));
        leader.put("s1", placement);
        activeEntry("s1", placement.generationId());

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.OBJECT_MISSING, 1L), report.outcomes());
    }

    @Test
    void serieEmMigracaoComExclusaoOuComMarcaDaBusy() throws Exception {
        start();
        unboundSeries("migrating-local", yaml, name(yaml), geometryId(yaml));
        registry.markMigrating("migrating-local");
        SeriesPlacement source = unboundSeries("migrating-leader", yaml, name(yaml), geometryId(yaml));
        leader.put("migrating-leader", SeriesPlacement.migrating(source, OTHER, "m1", 2L));
        SeriesPlacement deleting = unboundSeries("deleting", yaml, name(yaml), geometryId(yaml));
        leader.put("deleting", deleting.withDeletion(new SeriesDeletion("op", 1L, List.of(SELF), false), 2L));
        SeriesPlacement marked = unboundSeries("marked", yaml, name(yaml), geometryId(yaml));
        assertTrue(journal.cede("marked", null, marked.generationId(), 7L, OTHER, 1L, 1L, 1L, 1L));

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.BUSY, 4L), report.outcomes());
        for (String key : List.of("migrating-local", "migrating-leader", "deleting", "marked")) {
            assertNull(journal.get(key).definition(), key);
        }
    }

    @Test
    void liderSemPlacementComOutroDonoOuOutraGeracaoDaNotOwner() throws Exception {
        start();
        unboundSeries("no-placement", yaml, name(yaml), geometryId(yaml));
        leader.remove("no-placement");
        unboundSeries("other-owner", yaml, name(yaml), geometryId(yaml));
        leader.put("other-owner", placement(OTHER, name(yaml), geometryId(yaml)));
        unboundSeries("other-generation", yaml, name(yaml), geometryId(yaml));
        leader.put("other-generation", placement(SELF, name(yaml), geometryId(yaml)));

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.NOT_OWNER, 3L), report.outcomes());
        GroupReport withoutPlacement = report.groups().stream()
                .filter(group -> group.definitionName() == null && group.geometryId() == null).findFirst().orElseThrow();
        assertEquals(List.of("no-placement"), withoutPlacement.sampleKeys());
    }

    @Test
    void falhaDaConsultaAoLiderDaErrorParaOLote() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        lookup = keys -> {
            throw new IllegalStateException("líder fora");
        };

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(State.DONE, report.state());
        assertEquals(Map.of(Outcome.ERROR, 1L), report.outcomes());
        assertNull(journal.get("s1").definition());
    }

    // ------------------------------------------------------------------ concorrência sob o stripe

    @Test
    void commitDeVinculoConcorrenteEntreALeituraDoPendenteEADoJournalViraAlreadyBound() throws Exception {
        start();
        SeriesPlacement placement = unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        String otherHash = DefinitionHash.hex(yamlSameGeometry);
        store.ensure(otherHash, yamlSameGeometry, name(yaml), geometryId(yaml));
        AtomicBoolean fired = new AtomicBoolean();
        // O commit em grupo de um OPEN concorrente termina depois da leitura do pendente e antes da do journal.
        registry.afterBindingPendingRead = () -> {
            if (fired.compareAndSet(false, true)) {
                committer.submit("s1", new SeriesLifecycleJournal.BindingUpdate(placement.generationId(),
                        new DefinitionBinding(otherHash, null), 0L), false);
                committer.flushNow();
            }
        };

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertTrue(fired.get());
        assertEquals(Map.of(Outcome.ALREADY_BOUND, 1L), report.outcomes());
        assertEquals(otherHash, journal.get("s1").definition().definitionHash(), "o vínculo do OPEN fica");
    }

    @Test
    void vinculoPendenteDepoisDaEnumeracaoViraAlreadyBound() throws Exception {
        start();
        committer.close();
        committer = new BindingCommitter(journal, Duration.ofHours(1));
        registry.definitions(store, committer, Durability.FSYNC);
        handler = new DefinitionBindHandler(new MigrationCommitDurabilityTest.FakeTransport(), SELF, registry,
                () -> store, committer, volume, "series", keys -> lookup.apply(keys));
        SeriesPlacement placement = unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        String otherHash = DefinitionHash.hex(yamlSameGeometry);
        store.ensure(otherHash, yamlSameGeometry, name(yaml), geometryId(yaml));
        // Um OPEN concorrente submete o vínculo dele depois da enumeração (aqui, na consulta ao líder).
        lookup = keys -> {
            committer.submit("s1", new SeriesLifecycleJournal.BindingUpdate(placement.generationId(),
                    new DefinitionBinding(otherHash, null), 0L), false);
            return leaderPlacements(keys);
        };

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.ALREADY_BOUND, 1L), report.outcomes());
        committer.flushNow();
        assertEquals(otherHash, journal.get("s1").definition().definitionHash());
    }

    @Test
    void reconferenciaSobOStripeRecusaSerieQueSaiuDepoisDaConsultaAoLider() throws Exception {
        start();
        SeriesPlacement forgotten = unboundSeries("forgotten", yaml, name(yaml), geometryId(yaml));
        SeriesPlacement deleted = unboundSeries("deleted", yaml, name(yaml), geometryId(yaml));
        String hash = DefinitionHash.hex(yaml);
        // Fim de uma migração de saída entre a consulta ao líder e o stripe (série esquecida), e órfã apagada no ciclo
        // corrente do reconciliador, ainda fora do conjunto de entradas sem objeto.
        registry.forget("forgotten");
        volume.storage().delete(objectKey("deleted"));
        assertFalse(journal.isAbsent("deleted"));

        SeriesHandleRegistry.ColdBind notOwner = registry.bindColdDefinition("forgotten", objectKey("forgotten"),
                forgotten.generationId(), hash, yaml, name(yaml), geometryId(yaml), true, () -> false);
        SeriesHandleRegistry.ColdBind missing = registry.bindColdDefinition("deleted", objectKey("deleted"),
                deleted.generationId(), hash, yaml, name(yaml), geometryId(yaml), true, () -> false);

        assertEquals(Outcome.NOT_OWNER, notOwner.outcome());
        assertEquals(Outcome.OBJECT_MISSING, missing.outcome(), "o volume decide, não o conjunto do journal");
        assertNull(notOwner.commit());
        assertNull(missing.commit());
        assertEquals(0, committer.pendingCount(), "nada submetido");
        assertTrue(store.meta(hash).isEmpty(), "nada guardado no repositório");
        assertNull(journal.get("deleted").definition(), "a entrada residual não ganha vínculo");
    }

    @Test
    void serieMarcadaSemObjetoComObjetoNoVolumeEVinculadaESaiDoConjunto() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        // OPEN que criou a série durante um ciclo do reconciliador: entrada marcada sem objeto, objeto presente.
        assertTrue(journal.markAbsent("s1"));
        assertEquals(0L, unboundMetric());

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.BOUND, 1L), report.outcomes());
        assertEquals(DefinitionHash.hex(yaml), journal.get("s1").definition().definitionHash());
        assertFalse(journal.isAbsent("s1"), "a reconferência no volume tira a chave do conjunto");
        assertEquals(0L, registry.handleMetrics().get("definitions.staleActiveEntries"));
    }

    @Test
    void serieAbertaComOutraGeometriaDaGeometryMismatchSobOStripe() throws Exception {
        start();
        SeriesPlacement placement = unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        registry.open("s1", yaml, Ngrrd.OpenOptions.defaults());

        SeriesHandleRegistry.ColdBind bind = registry.bindColdDefinition("s1", objectKey("s1"),
                placement.generationId(), DefinitionHash.hex(yamlOtherGeometry), yamlOtherGeometry,
                name(yamlOtherGeometry), geometryId(yamlOtherGeometry), true, () -> false);

        assertEquals(Outcome.GEOMETRY_MISMATCH, bind.outcome());
        assertNull(bind.commit());
        assertNull(journal.get("s1").definition());
        assertEquals(0, committer.pendingCount());
    }

    @Test
    void geracaoTrocadaDepoisDaConsultaAoLiderDaBusy() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        // A série é reinstalada noutra geração depois da enumeração (aqui, na consulta ao líder, que ainda responde a
        // geração antiga).
        lookup = keys -> {
            activeEntry("s1", "g-recreated");
            return leaderPlacements(keys);
        };

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.BUSY, 1L), report.outcomes());
        assertNull(journal.get("s1").definition());
        assertEquals("g-recreated", journal.get("s1").generationId());
    }

    @Test
    void vinculoNaoMudaAEpocaDaCercaJaGravada() throws Exception {
        start();
        SeriesPlacement placement = unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        journal.put("s1", new SeriesLifecycleJournal.Entry(placement.generationId(), 0L,
                SeriesLifecycleJournal.Phase.ACTIVE, null, null, 7L));

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.BOUND, 1L), report.outcomes());
        assertEquals(DefinitionHash.hex(yaml), journal.get("s1").definition().definitionHash());
        assertEquals(7L, journal.get("s1").writerEpoch(), "D15: a época da cerca continua a mesma");
    }

    @Test
    void serieComVinculoSoEmMemoriaEVinculadaENaoDadaPorAlreadyBound() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        // Aberta neste processo (vínculo em memória), sem vínculo gravado: a gravação anterior falhou.
        registry.open("s1", yaml, Ngrrd.OpenOptions.defaults());
        assertTrue(registry.definitionRef("s1").isPresent());

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.BOUND, 1L), report.outcomes());
        assertEquals(DefinitionHash.hex(yaml), journal.get("s1").definition().definitionHash());
    }

    // ------------------------------------------------------------------ métrica, conferência e simulação

    @Test
    void trabalhoLimpoZeraAMetricaMesmoComEntradasDeSeriesQueSairam() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        unboundSeries("s2", yaml, name(yaml), geometryId(yaml));
        SeriesPlacement gone = placement(OTHER, name(yaml), geometryId(yaml));
        leader.put("gone", gone);
        activeEntry("gone", gone.generationId());
        journal.markAbsent("gone");
        assertEquals(2L, unboundMetric());

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.BOUND, 2L, Outcome.NOT_OWNER, 1L), report.outcomes());
        assertEquals(3L, report.total(), "a ferramenta enxerga o resíduo que a métrica não conta");
        assertEquals(0L, unboundMetric());
        assertEquals(1L, registry.handleMetrics().get("definitions.staleActiveEntries"));
    }

    @Test
    void conferenciaDoJournalContraOVolumeListaAsDivergenciasSemAlterarNada() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        volume.storage().put(SeriesObjectKeys.objectKey("series", "without-entry"), new byte[] {1});
        volume.storage().put(SeriesObjectKeys.objectKey("series", "transient"), new byte[] {1});
        SeriesPlacement gone = placement(OTHER, name(yaml), geometryId(yaml));
        activeEntry("entry-without-series", gone.generationId());
        // A divergência de "transient" some antes da reconferência: o reconcile --adopt chegou entre as leituras.
        handler.beforeConsistencyRecheck = () -> activeEntry("transient", "g-transient");

        DefinitionBindResponse report = runJob(List.of(yaml), false, false);

        DefinitionBindResponse.JournalConsistency consistency = report.journalConsistency();
        assertNotNull(consistency);
        assertEquals(1L, consistency.seriesWithoutEntry());
        assertEquals(List.of("without-entry"), consistency.seriesWithoutEntrySample());
        assertEquals(1L, consistency.activeEntriesWithoutSeries());
        assertEquals(List.of("entry-without-series"), consistency.activeEntriesWithoutSeriesSample());
        assertNull(journal.get("without-entry"), "a ferramenta só relata: não cria entrada");
        assertTrue(volume.storage().exists(SeriesObjectKeys.objectKey("series", "without-entry")));
        assertNotNull(journal.get("entry-without-series"), "nem remove entrada");
        assertEquals(Map.of(Outcome.BOUND, 1L, Outcome.NOT_OWNER, 1L), report.outcomes(),
                "a entrada sem série sai no relatório como NOT_OWNER");
    }

    @Test
    void simulacaoNaoGrava() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));

        DefinitionBindResponse report = runJob(List.of(yaml), false, false);

        assertEquals(Map.of(Outcome.BOUND, 1L), report.outcomes());
        assertNotNull(report.journalConsistency(), "a conferência roda também na simulação");
        assertNull(journal.get("s1").definition());
        assertTrue(store.meta(DefinitionHash.hex(yaml)).isEmpty());
        assertEquals(0, committer.pendingCount());
        assertEquals(1L, unboundMetric());
        assertEquals(0L, handler.metrics().get("definitions.bindJob.bound"));
        assertEquals(1L, handler.metrics().get("definitions.bindJob.skipped"));
    }

    @Test
    void simulacaoComChaveMarcadaAusenteCorrigeSoAMetrica() throws Exception {
        start();
        unboundSeries("present", yaml, name(yaml), geometryId(yaml));
        unboundSeries("gone", yaml, name(yaml), geometryId(yaml));
        volume.storage().delete(objectKey("gone"));
        assertTrue(journal.markAbsent("present"));
        assertTrue(journal.markAbsent("gone"));
        assertEquals(0L, unboundMetric());
        assertEquals(2L, staleMetric());
        Map<String, String> lifecycleBefore = files("lifecycle");
        Map<String, String> definitionsBefore = files("definitions");
        long forces = journal.fsyncCount();

        DefinitionBindResponse report = runJob(List.of(yaml), false, false);

        assertEquals(Map.of(Outcome.BOUND, 1L, Outcome.OBJECT_MISSING, 1L), report.outcomes());
        assertEquals(1L, unboundMetric(), "a métrica passa ao valor real");
        assertEquals(1L, staleMetric());
        assertFalse(journal.isAbsent("present"));
        assertTrue(journal.isAbsent("gone"));
        assertEquals(0, committer.pendingCount());
        committer.flushNow();
        assertEquals(0L, committer.committedCount());
        assertEquals(forces, journal.fsyncCount());
        assertEquals(lifecycleBefore, files("lifecycle"), "nada gravado no journal");
        assertEquals(definitionsBefore, files("definitions"), "nada gravado no repositório");
        assertEquals(0, store.stored());
        // O valor corrigido é o que o reconciliador local calcularia.
        journal.reconcileAbsent(Set.of("present"), key -> volume.storage().exists(objectKey(key)));
        assertEquals(1L, unboundMetric());
        assertEquals(1L, staleMetric());
    }

    @Test
    void segundaExecucaoEIdempotente() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        unboundSeries("s2", yaml, name(yaml), geometryId(yaml));

        DefinitionBindResponse first = runJob(List.of(yaml), true, false);
        String bound = journal.get("s1").definition().definitionHash();
        DefinitionBindResponse second = runJob(List.of(yaml), true, false);

        assertEquals(Map.of(Outcome.BOUND, 2L), first.outcomes());
        assertEquals(State.DONE, second.state());
        assertEquals(0L, second.total(), "nada mais a vincular");
        assertEquals(Map.of(), second.outcomes());
        assertEquals(bound, journal.get("s1").definition().definitionHash());
        assertEquals(1, store.stored());
    }

    // ------------------------------------------------------------------ vazão, cancelamento e recusas

    @Test
    void limiteDeVazaoEspacaAsSeries() throws Exception {
        start();
        for (int i = 0; i < 6; i++) residueEntry("r" + i);

        long started = System.nanoTime();
        DefinitionBindResponse report = runJob(List.of(yaml), true, false, 5);
        long elapsedMs = (System.nanoTime() - started) / 1_000_000L;

        assertEquals(6L, report.processed());
        assertTrue(elapsedMs >= 900L, "6 séries a 5/s levam ao menos 1 s: " + elapsedMs + " ms");
    }

    @Test
    void cancelamentoParaEntreSeriesESemConferencia() throws Exception {
        start();
        for (int i = 0; i < 20; i++) residueEntry("r" + i);
        DefinitionBindResponse started = start(List.of(yaml), true, false, 2);
        Thread.sleep(300L);

        DefinitionBindResponse cancelling = call(DefinitionBindRequest.cancel(started.jobId(), "teste"));
        assertEquals(SeriesStatus.OK, cancelling.status());
        assertTrue(handler.awaitJob(JOB_WAIT_MS));
        DefinitionBindResponse report = call(DefinitionBindRequest.status(started.jobId()));

        assertEquals(State.CANCELLED, report.state());
        assertTrue(report.processed() < report.total(), report.processed() + " de " + report.total());
        assertNull(report.journalConsistency());
    }

    @Test
    void cancelamentoDuranteAConferenciaTerminaCancelled() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        for (int i = 0; i < 3; i++) volume.storage().put(objectKey("without-entry" + i), new byte[] {1});
        List<String> visited = new CopyOnWriteArrayList<>();
        handler.onConsistencyKey = visited::add;
        handler.beforeConsistencyRecheck = () -> {
            assertEquals(4, visited.size(), "a listagem visitou todos os objetos");
            visited.clear();
            call(DefinitionBindRequest.cancel(null, "teste"));
        };

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(State.CANCELLED, report.state());
        assertNull(report.journalConsistency(), "conferência interrompida não vira relatório");
        assertEquals(Map.of(Outcome.BOUND, 1L), report.outcomes(), "o que já foi vinculado fica");
        assertEquals(List.of(), visited, "o laço das séries sem entrada para no cancelamento");
    }

    @Test
    void cancelamentoAntesDaReconferenciaDasEntradasSemSerieParaOLaco() throws Exception {
        start();
        for (int i = 0; i < 3; i++) residueEntry("r" + i);
        List<String> visited = new CopyOnWriteArrayList<>();
        AtomicBoolean reached = new AtomicBoolean();
        handler.onConsistencyKey = visited::add;
        handler.beforeConsistencyRecheck = () -> {
            reached.set(true);
            call(DefinitionBindRequest.cancel(null, "teste"));
        };

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertTrue(reached.get());
        assertEquals(State.CANCELLED, report.state());
        assertEquals(List.of(), visited, "o laço das entradas sem série para no cancelamento");
    }

    @Test
    void cancelamentoDuranteAListagemDoVolumeParaNaChaveSeguinte() throws Exception {
        start();
        for (int i = 0; i < 3; i++) volume.storage().put(objectKey("without-entry" + i), new byte[] {1});
        List<String> visited = new CopyOnWriteArrayList<>();
        handler.onConsistencyKey = key -> {
            visited.add(key);
            call(DefinitionBindRequest.cancel(null, "teste"));
        };

        DefinitionBindResponse report = runJob(List.of(yaml), true, false);

        assertEquals(State.CANCELLED, report.state());
        assertEquals(1, visited.size(), "só a chave em que o cancelamento chegou: " + visited);
    }

    @Test
    void fechamentoDoHandlerComTrabalhoEmCursoCancelaEEsperaAThread() throws Exception {
        start();
        for (int i = 0; i < 20; i++) residueEntry("r" + i);
        DefinitionBindResponse started = start(List.of(yaml), true, false, 2);
        assertEquals(1L, handler.metrics().get("definitions.bindJob.running"));

        long closeStarted = System.nanoTime();
        handler.close();
        long closeMs = (System.nanoTime() - closeStarted) / 1_000_000L;

        assertTrue(handler.awaitJob(1L), "a thread do trabalho terminou dentro do close()");
        assertTrue(closeMs < 5_000L, "o cancelamento para entre séries: " + closeMs + " ms");
        DefinitionBindResponse report = call(DefinitionBindRequest.status(started.jobId()));
        assertEquals(State.CANCELLED, report.state());
        assertEquals(0L, handler.metrics().get("definitions.bindJob.running"));
        assertEquals(SeriesStatus.ERROR,
                call(DefinitionBindRequest.start(List.of(yaml), true, false, 0, "teste")).status(),
                "nó encerrando não aceita trabalho novo");
    }

    @Test
    void fechamentoComAThreadPresaRetornaNoPrazoComAvisoESemInterromper() throws Exception {
        start();
        residueEntry("r0");
        handler.closeJoinMillis = SHORT_CLOSE_WAIT_MS;
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        lookup = keys -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                interrupted.set(true);
                Thread.currentThread().interrupt();
            }
            return leaderPlacements(keys);
        };
        List<LogRecord> warnings = new CopyOnWriteArrayList<>();
        Handler capture = new Handler() {
            @Override public void publish(LogRecord record) {
                if (record.getLevel() == Level.WARNING && record.getMessage().contains("não terminou em")) {
                    warnings.add(record);
                }
            }

            @Override public void flush() { }

            @Override public void close() { }
        };
        Logger logger = Logger.getLogger(DefinitionBindHandler.class.getName());
        logger.addHandler(capture);
        long closeMs;
        DefinitionBindResponse started;
        try {
            started = start(List.of(yaml), true, false, 0);
            assertTrue(entered.await(JOB_WAIT_MS, TimeUnit.MILLISECONDS));
            long closeStarted = System.nanoTime();
            handler.close();
            closeMs = (System.nanoTime() - closeStarted) / 1_000_000L;
            assertFalse(handler.awaitJob(1L), "a thread continua presa");
        } finally {
            release.countDown();
            logger.removeHandler(capture);
        }

        assertTrue(closeMs >= SHORT_CLOSE_WAIT_MS - 10L && closeMs < 5_000L, "close() em " + closeMs + " ms");
        assertEquals(1, warnings.size());
        assertTrue(handler.awaitJob(JOB_WAIT_MS));
        assertFalse(interrupted.get(), "o close() não interrompe a thread");
        assertEquals(State.CANCELLED, call(DefinitionBindRequest.status(started.jobId())).state());
    }

    /**
     * Regressão: a thread do trabalho passou da primeira checagem de {@code closed} em {@code submit} quando o
     * committer fecha, e por isso faz o último commit ela mesma. Uma interrupção no {@code close()} do handler fecharia
     * o canal do journal nesse commit.
     */
    @Test
    void corridaDoSubmitComOFechamentoDoCommitterNaoFechaOJournal() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        handler.closeJoinMillis = SHORT_CLOSE_WAIT_MS;
        AtomicReference<Thread> jobThread = captureJobThread();
        List<Boolean> interruptedAtCommit = new CopyOnWriteArrayList<>();
        committer.beforeCommitWindow = () -> {
            if (Thread.currentThread() == jobThread.get()) {
                interruptedAtCommit.add(Thread.currentThread().isInterrupted());
            }
        };
        closeWithJobInsideSubmit(jobThread, () -> { });

        assertFalse(journal.isFailed(), "o journal não entra em falha fechada");
        assertEquals(List.of(false), interruptedAtCommit, "o commit rodou na thread do trabalho, sem a flag");
        activeEntry("later", "g-later");
        assertNotNull(journal.get("later"), "o journal continua utilizável");
        assertEquals(DefinitionHash.hex(yaml), journal.get("s1").definition().definitionHash());
        DefinitionBindResponse report = call(DefinitionBindRequest.status(null));
        assertEquals(State.CANCELLED, report.state());
        assertEquals(Map.of(Outcome.BOUND, 1L), report.outcomes());
    }

    @Test
    void submitQueTerminaDepoisDeTudoFechadoDaErrorSemGravar() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        handler.closeJoinMillis = SHORT_CLOSE_WAIT_MS;
        AtomicReference<Thread> jobThread = captureJobThread();
        AtomicReference<Map<String, String>> before = new AtomicReference<>();
        closeWithJobInsideSubmit(jobThread, () -> {
            closeResources();
            before.set(files("."));
        });

        DefinitionBindResponse report = call(DefinitionBindRequest.status(null));
        assertEquals(State.CANCELLED, report.state());
        assertEquals(Map.of(Outcome.ERROR, 1L), report.outcomes(), "o journal fechado recusa o commit");
        assertEquals(before.get(), files("."), "journal, repositório e volume iguais aos do fechamento");
        try (SeriesLifecycleJournal reopened = new SeriesLifecycleJournal(base.resolve("lifecycle"))) {
            assertNotNull(reopened.get("s1"));
            assertNull(reopened.get("s1").definition());
        }
    }

    @Test
    void threadPresaNoStripeESoltaDepoisDeTudoFechadoNaoGravaNada() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        handler.closeJoinMillis = SHORT_CLOSE_WAIT_MS;
        AtomicReference<Thread> jobThread = captureJobThread();
        Map<String, String> before;
        CoordinationLocks.Guard stripe = CoordinationLocks.acquire(registry.operationLock("s1"));
        try {
            start(List.of(yaml), true, false, 0);
            awaitCondition(() -> waitingIn(jobThread.get(), "bindColdDefinition"));
            handler.close();
            assertFalse(handler.awaitJob(1L), "a thread continua presa no stripe");
            closeResources();
            before = files(".");
        } finally {
            stripe.close();
        }
        assertTrue(handler.awaitJob(JOB_WAIT_MS));

        assertEquals(before, files("."), "nenhum arquivo novo no repositório; journal e volume iguais");
        assertEquals(0, store.stored());
        DefinitionBindResponse report = call(DefinitionBindRequest.status(null));
        assertEquals(State.CANCELLED, report.state());
        assertEquals(Map.of(), report.outcomes(), "a série não ganha desfecho");
        assertEquals(0L, report.processed());
        assertNull(journal.get("s1").definition());
    }

    @Test
    void leituraDoVolumeDepoisDoFechamentoContinuaValida() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        byte[] before = volume.storage().seriesStaticSection(objectKey("s1")).orElseThrow();

        volumes.close();

        // Os segmentos mapeados não são desfeitos no close(): a leitura não toca memória desmapeada.
        assertArrayEquals(before, volume.storage().seriesStaticSection(objectKey("s1")).orElseThrow());
        assertTrue(volume.storage().exists(objectKey("s1")));
    }

    @Test
    void repositorioQueEncheDuranteOTrabalhoDaErrorSemVinculo() throws Exception {
        storeSettings = new DefinitionStore.Settings(2, DefinitionStore.Settings.DEFAULT_MAX_YAML_BYTES,
                DefinitionStore.Settings.DEFAULT_GC_GRACE);
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        // Mesma geometria, outro nome: o grupo de s2 só casa com yamlOtherName.
        unboundSeries("s2", yaml, name(yamlOtherName), geometryId(yamlOtherName));
        // Um OPEN concorrente guarda outra definição depois da validação: sobra uma vaga para as duas novas.
        lookup = keys -> {
            store.ensure(DefinitionHash.hex(yamlOtherGeometry), yamlOtherGeometry, name(yamlOtherGeometry),
                    geometryId(yamlOtherGeometry));
            return leaderPlacements(keys);
        };

        DefinitionBindResponse report = runJob(List.of(yaml, yamlOtherName), true, false);

        assertEquals(Map.of(Outcome.BOUND, 1L, Outcome.ERROR, 1L), report.outcomes());
        assertEquals(DefinitionHash.hex(yaml), journal.get("s1").definition().definitionHash());
        assertNull(journal.get("s2").definition(), "sem definição durável, sem vínculo");
        assertTrue(store.meta(DefinitionHash.hex(yamlOtherName)).isEmpty());
        assertEquals(1L, registry.handleMetrics().get("definitions.bindFailed.ceiling"));
    }

    @Test
    void segundoStartComTrabalhoEmCursoERecusado() throws Exception {
        start();
        for (int i = 0; i < 20; i++) residueEntry("r" + i);
        DefinitionBindResponse first = start(List.of(yaml), true, false, 2);
        assertEquals(1L, handler.metrics().get("definitions.bindJob.running"));

        DefinitionBindResponse second = call(DefinitionBindRequest.start(List.of(yaml), true, false, 0, "teste"));

        assertEquals(SeriesStatus.ERROR, second.status());
        assertEquals(first.jobId(), second.jobId());
        call(DefinitionBindRequest.cancel(first.jobId(), "teste"));
        assertTrue(handler.awaitJob(JOB_WAIT_MS));
    }

    @Test
    void repositorioCheioRecusaOTrabalho() throws Exception {
        storeSettings = new DefinitionStore.Settings(1, DefinitionStore.Settings.DEFAULT_MAX_YAML_BYTES,
                DefinitionStore.Settings.DEFAULT_GC_GRACE);
        start();
        assertTrue(store.ensure(DefinitionHash.hex(yamlOtherName), yamlOtherName, name(yamlOtherName),
                geometryId(yamlOtherName)));
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));

        DefinitionBindResponse refused = call(DefinitionBindRequest.start(List.of(yaml), true, false, 0, "teste"));
        DefinitionBindResponse known = call(DefinitionBindRequest.start(List.of(yamlOtherName), false, false, 0,
                "teste"));

        assertEquals(SeriesStatus.ERROR, refused.status());
        assertTrue(refused.message().contains("cheio"), refused.message());
        assertNull(refused.jobId());
        assertEquals(SeriesStatus.OK, known.status(), "hash já guardado não conta como novo");
        assertTrue(handler.awaitJob(JOB_WAIT_MS));
    }

    @Test
    void pedidoInvalidoERecusadoNaValidacao() throws Exception {
        start();
        assertEquals(SeriesStatus.ERROR, call(DefinitionBindRequest.start(List.of(), true, false, 0, "t")).status());
        assertEquals(SeriesStatus.ERROR,
                call(DefinitionBindRequest.start(List.of(yaml, yaml), true, false, 0, "t")).status(), "duplicata");
        assertEquals(SeriesStatus.ERROR,
                call(DefinitionBindRequest.start(List.of(yaml), true, false, 20_001, "t")).status(), "vazão");
        assertEquals(SeriesStatus.ERROR,
                call(DefinitionBindRequest.start(List.of("não é yaml: ["), true, false, 0, "t")).status());
        assertEquals(SeriesStatus.NOT_FOUND, call(DefinitionBindRequest.status("desconhecido")).status());
    }

    @Test
    void pedidoERelatorioSobrevivemAoCodecDoTransporte() throws Exception {
        start();
        unboundSeries("s1", yaml, name(yaml), geometryId(yaml));
        residueEntry("residue");
        DefinitionBindResponse report = runJob(List.of(yaml), false, false);
        DefinitionBindRequest request = DefinitionBindRequest.start(List.of(yaml), true, true, 0, "admin@host");

        JacksonMessageCodec codec = new JacksonMessageCodec();
        ClientRequestPayload requestPayload = new ClientRequestPayload(UUID.randomUUID(),
                Commands.ADMIN_DEFINITIONS_BIND, request);
        ClusterMessage requestMessage = ClusterMessage.request(MessageType.CLIENT_REQUEST,
                Commands.ADMIN_DEFINITIONS_BIND, SOURCE, NodeId.of(SELF), requestPayload);
        ClusterMessage decodedRequest = codec.decode(codec.encode(requestMessage));
        ClusterMessage responseMessage = ClusterMessage.response(requestMessage,
                new ClientResponsePayload(requestPayload.requestId(), true, report, null));
        ClusterMessage decodedResponse = codec.decode(codec.encode(responseMessage));

        assertEquals(request, decodedRequest.payload(ClientRequestPayload.class).body());
        assertEquals(DefinitionBindRequest.DEFAULT_SERIES_PER_SECOND, request.effectiveSeriesPerSecond());
        assertEquals(report, decodedResponse.payload(ClientResponsePayload.class).body());
    }

    // ------------------------------------------------------------------ apoio

    /** Referência à thread do trabalho, preenchida na consulta ao líder. */
    private AtomicReference<Thread> captureJobThread() {
        AtomicReference<Thread> jobThread = new AtomicReference<>();
        lookup = keys -> {
            jobThread.set(Thread.currentThread());
            return leaderPlacements(keys);
        };
        return jobThread;
    }

    /**
     * Prende o trabalho dentro de {@code submit}, entre as duas checagens de {@code closed}, fecha o handler e o
     * committer, roda {@code afterClose}, solta a thread e espera o fim dela.
     */
    private void closeWithJobInsideSubmit(AtomicReference<Thread> jobThread, Runnable afterClose) throws Exception {
        Field field = BindingCommitter.class.getDeclaredField("pendingLock");
        field.setAccessible(true);
        ReentrantLock pendingLock = (ReentrantLock) field.get(committer);
        pendingLock.lock();
        try {
            start(List.of(yaml), true, false, 0);
            awaitCondition(() -> jobThread.get() != null && pendingLock.hasQueuedThread(jobThread.get()));
            handler.close();
            assertFalse(handler.awaitJob(1L), "a thread continua presa no submit");
            committer.close();
            afterClose.run();
        } finally {
            pendingLock.unlock();
        }
        assertTrue(handler.awaitJob(JOB_WAIT_MS));
    }

    /** Fecha committer, registry (com o journal), repositório e volume, na ordem do nó. */
    private void closeResources() {
        committer.close();
        registry.close();
        store.close();
        volumes.close();
    }

    private static boolean waitingIn(Thread thread, String method) {
        return thread != null && thread.getState() == Thread.State.WAITING
                && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    private static void awaitCondition(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(JOB_WAIT_MS);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "condição não atingida");
            Thread.sleep(5L);
        }
    }

    /**
     * Estado de cada arquivo sob o diretório relativo à base: tamanho, data de modificação e, até
     * {@link #MAX_HASHED_BYTES}, o hash do conteúdo. Os shards do volume passam do limite e ficam só com os dois
     * primeiros.
     */
    private Map<String, String> files(String relative) {
        Path directory = base.resolve(relative);
        Map<String, String> found = new TreeMap<>();
        try (Stream<Path> paths = Files.walk(directory)) {
            for (Path path : paths.filter(Files::isRegularFile).toList()) {
                long size = Files.size(path);
                String content = size <= MAX_HASHED_BYTES
                        ? DefinitionHash.hex(HexFormat.of().formatHex(Files.readAllBytes(path))) : "-";
                found.put(directory.relativize(path).toString(),
                        size + "/" + Files.getLastModifiedTime(path) + "/" + content);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return found;
    }

    private long staleMetric() {
        return registry.handleMetrics().get("definitions.staleActiveEntries");
    }

    private DefinitionBindResponse runJob(List<String> yamls, boolean confirm, boolean allowMissingName)
            throws Exception {
        return runJob(yamls, confirm, allowMissingName, DefinitionBindRequest.MAX_SERIES_PER_SECOND);
    }

    private DefinitionBindResponse runJob(List<String> yamls, boolean confirm, boolean allowMissingName, int rate)
            throws Exception {
        DefinitionBindResponse started = start(yamls, confirm, allowMissingName, rate);
        assertTrue(handler.awaitJob(JOB_WAIT_MS), "trabalho não terminou");
        DefinitionBindResponse report = call(DefinitionBindRequest.status(started.jobId()));
        assertEquals(SeriesStatus.OK, report.status(), report.message());
        return report;
    }

    private DefinitionBindResponse start(List<String> yamls, boolean confirm, boolean allowMissingName, int rate) {
        DefinitionBindResponse started = call(DefinitionBindRequest.start(yamls, confirm, allowMissingName, rate,
                "teste"));
        assertEquals(SeriesStatus.OK, started.status(), started.message());
        assertNotNull(started.jobId());
        return started;
    }

    private DefinitionBindResponse call(DefinitionBindRequest request) {
        return (DefinitionBindResponse) handler.handle(Commands.ADMIN_DEFINITIONS_BIND, request, SOURCE);
    }

    private Map<String, SeriesPlacement> leaderPlacements(List<String> keys) {
        Map<String, SeriesPlacement> found = new java.util.HashMap<>();
        for (String key : keys) {
            SeriesPlacement placement = leader.get(key);
            if (placement != null) found.put(key, placement);
        }
        return found;
    }

    /** Série deste nó criada antes da 8.16: objeto em disco, entrada {@code ACTIVE} sem vínculo, nada em memória. */
    private SeriesPlacement unboundSeries(String key, String objectYaml, String definitionName, String geometryId) {
        registry.open(key, objectYaml, Ngrrd.OpenOptions.defaults());
        registry.close(key);
        SeriesPlacement placement = placement(SELF, definitionName, geometryId);
        leader.put(key, placement);
        catalog.placements.put(key, placement);
        activeEntry(key, placement.generationId());
        return placement;
    }

    /** Entrada {@code ACTIVE} sem vínculo, sem placement e sem objeto. */
    private void residueEntry(String key) {
        activeEntry(key, "g-" + key);
    }

    private void activeEntry(String key, String generationId) {
        journal.put(key, new SeriesLifecycleJournal.Entry(generationId, 0L, SeriesLifecycleJournal.Phase.ACTIVE,
                null));
    }

    private static SeriesPlacement placement(String owner, String definitionName, String geometryId) {
        SeriesPlacement placement = SeriesPlacement.active(owner, 1L);
        if (geometryId != null) placement = placement.withGeometry(geometryId, true, 1L);
        return placement.withDefinitionName(definitionName, 1L);
    }

    private static GroupReport group(DefinitionBindResponse report, String definitionName) {
        List<GroupReport> matching = new ArrayList<>();
        for (GroupReport group : report.groups()) {
            if (definitionName.equals(group.definitionName())) matching.add(group);
        }
        assertEquals(1, matching.size());
        return matching.get(0);
    }

    private static String objectKey(String key) {
        return SeriesObjectKeys.objectKey("series", key);
    }

    private long unboundMetric() {
        return registry.handleMetrics().get("definitions.unboundSeries");
    }

    private static String name(String yaml) {
        return NgrrdYamlLoader.parse(yaml, System::getenv).metadata().name();
    }

    private static String geometryId(String yaml) {
        return GeometryDescriptor.from(new SeriesGeometry(NgrrdYamlLoader.parse(yaml, System::getenv))).id();
    }
}
