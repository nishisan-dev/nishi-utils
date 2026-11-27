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

package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.BindingCommitter;
import dev.nishisan.utils.oss.cluster.node.DefinitionBinding;
import dev.nishisan.utils.oss.cluster.node.DefinitionStore;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.node.SeriesHandleRegistry;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleService;
import dev.nishisan.utils.oss.cluster.node.WriterFencing;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateChunkRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateCommitRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigratePrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStartRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.format.DefinitionHash;
import dev.nishisan.utils.oss.writer.WriterAbandonedException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Migração com definição persistida e cerca por escritor (spec 8.16, §2.3.6, T4): o {@code MIGRATE_COMMIT} leva o
 * vínculo (memória primeiro, depois o journal), o YAML e o epoch da origem; no destino o vínculo do pedido é a fonte de
 * verdade (D28) e o epoch fica no máximo; um writer abandonado no corte (D-8.15-9) falha a migração antes de o destino
 * receber qualquer coisa. Dois nós reais (volume, registry, journal, repositório e committer) e um {@link ClusterRpc}
 * fake que despacha entre os executores e guarda os commits enviados.
 */
class MigrationDefinitionTransferTest {

    private static final NodeId SRC = NodeId.of("storage-src");
    private static final NodeId DST = NodeId.of("storage-dst");
    private static final long HOUR = 3_600_000L;
    private static final long MAX_SERIES_BYTES = 64L * 1024L * 1024L;
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration FAST_COMMIT = Duration.ofMillis(50);
    private static final Duration SLOW_COMMIT = Duration.ofHours(1);

    @TempDir
    Path base;

    private final FakeCatalog catalog = new FakeCatalog();
    private final RecordingRpc rpc = new RecordingRpc();
    private String yaml;
    private String oldYaml;
    private Side src;
    private Side dst;

    @BeforeEach
    void setUp() throws IOException {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        // Mesma geometria, outro hash: a "versão antiga" da definição numa ida e volta.
        oldYaml = yaml + "\n# versão anterior da definição\n";
    }

    @AfterEach
    void tearDown() {
        if (src != null) src.close();
        if (dst != null) dst.close();
    }

    @Test
    void migracaoLevaVinculoEEpochEODestinoReabrePeloJournalAposRestartSemOpen() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "carries-binding";
        SeriesPlacement placement = openAtSource(key, Durability.OS_CACHE);
        awaitTrue("vínculo durável na origem", () -> src.journal.get(key).definition() != null);
        raiseEpoch(src, key, 7L);

        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "move"));

        MigrateCommitRequest sent = rpc.onlyCommit();
        assertEquals(yaml, sent.definitionYaml());
        assertEquals(Durability.OS_CACHE, sent.durability());
        assertEquals(7L, sent.writerEpoch());
        String hash = DefinitionHash.hex(yaml);
        SeriesLifecycleJournal.Entry entry = dst.journal.get(key);
        assertEquals(new DefinitionBinding(hash, Durability.OS_CACHE), entry.definition());
        assertEquals(7L, entry.writerEpoch());
        assertEquals(placement.generationId(), entry.generationId());
        assertEquals(Optional.of(yaml), dst.store.load(hash), "o YAML fica durável no repositório do destino");

        // Restart do destino depois do FINISH: a série reabre pelo journal, sem OPEN do cliente, após a barreira.
        catalog.put(key, SeriesPlacement.completed(catalog.placementStrong(key).orElseThrow(), 2L));
        dst.close();
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        assertEquals(hash, dst.registry.definitionRef(key).orElseThrow().hash());
        assertEquals(7L, dst.journal.get(key).writerEpoch(), "o epoch sobrevive ao restart do destino");
        assertTrue(dst.registry.needsOwnerBarrier(key), "reabertura pelo journal exige a barreira de dono");
        dst.registry.markOwnerConfirmed(key);
        assertTrue(dst.registry.reopenIfKnown(key).isPresent());
        assertEquals(1L, dst.registry.handleMetrics().get("reopen.fromJournal"));
    }

    @Test
    void vinculoEmMemoriaAindaNaoGravadoVaiNoCommit() throws Exception {
        src = new Side(SRC, "src", SLOW_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "pending-binding";
        SeriesPlacement placement = openAtSource(key, Durability.OS_CACHE);
        assertNull(src.journal.get(key).definition(), "o commit em grupo da origem ainda não rodou");

        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "move"));

        MigrateCommitRequest sent = rpc.onlyCommit();
        assertEquals(yaml, sent.definitionYaml(), "a memória vem antes do journal");
        assertEquals(Durability.OS_CACHE, sent.durability());
        assertNull(sent.writerEpoch(), "sem epoch visto, o campo vai nulo");
        SeriesLifecycleJournal.Entry entry = dst.journal.get(key);
        assertEquals(new DefinitionBinding(DefinitionHash.hex(yaml), Durability.OS_CACHE), entry.definition());
        assertEquals(0L, entry.writerEpoch());
    }

    @Test
    void vinculoSoNoJournalVaiNoCommitDepoisDoCloseDoCliente() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "journal-binding";
        SeriesPlacement placement = openAtSource(key, null);
        awaitTrue("vínculo durável na origem", () -> src.journal.get(key).definition() != null);
        // CLOSE do cliente: sai o vínculo em memória, fica o do journal (D4).
        src.registry.close(key);

        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "move"));

        MigrateCommitRequest sent = rpc.onlyCommit();
        assertEquals(yaml, sent.definitionYaml());
        assertNull(sent.durability());
        assertEquals(new DefinitionBinding(DefinitionHash.hex(yaml), null), dst.journal.get(key).definition());
    }

    @Test
    void origemSemVinculoGravaVinculoNuloNoDestinoSemHerancaEMantemOEpochLocal() throws Exception {
        // Origem com a definição persistida desligada: nada a levar, como uma origem 8.15.
        src = new Side(SRC, "src", FAST_COMMIT, false);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "unbound-source";
        SeriesPlacement placement = openAtSource(key, null);
        seedOldDestinationEntry(key, placement, 9L);

        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "move"));

        MigrateCommitRequest sent = rpc.onlyCommit();
        assertNull(sent.definitionYaml());
        assertNull(sent.durability());
        SeriesLifecycleJournal.Entry entry = dst.journal.get(key);
        assertNull(entry.definition(), "D28: sem vínculo no pedido, o destino não herda o vínculo antigo dele");
        assertEquals(9L, entry.writerEpoch(), "o epoch fica no máximo entre o local e o recebido");
        assertTrue(dst.registry.definitionRef(key).isEmpty(), "nem o vínculo em memória do destino sobra");
    }

    @Test
    void idaEVoltaNaoHerdaVinculoVelhoEEpochFicaNoMaximo() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "round-trip";
        SeriesPlacement placement = openAtSource(key, null);
        awaitTrue("vínculo durável na origem", () -> src.journal.get(key).definition() != null);
        raiseEpoch(src, key, 4L);
        // O destino já serviu a série antes (A → B → A): entrada antiga com o vínculo velho e epoch 9.
        seedOldDestinationEntry(key, placement, 9L);

        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "move"));

        String hash = DefinitionHash.hex(yaml);
        SeriesLifecycleJournal.Entry entry = dst.journal.get(key);
        assertEquals(new DefinitionBinding(hash, null), entry.definition());
        assertEquals(9L, entry.writerEpoch(), "max(local=9, recebido=4)");
        assertEquals(hash, dst.registry.definitionRef(key).orElseThrow().hash(),
                "o vínculo em memória antigo do destino não vale mais que o do pedido");
        assertEquals(1, dst.journal.definitionReferences(hash));
        assertEquals(0, dst.journal.definitionReferences(DefinitionHash.hex(oldYaml)));
    }

    @Test
    void epochRecebidoMaiorQueOLocalSobeNoDestino() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "higher-epoch";
        SeriesPlacement placement = openAtSource(key, null);
        raiseEpoch(src, key, 12L);
        seedOldDestinationEntry(key, placement, 3L);

        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "move"));

        assertEquals(12L, rpc.onlyCommit().writerEpoch());
        assertEquals(12L, dst.journal.get(key).writerEpoch(), "max(local=3, recebido=12)");
    }

    @Test
    void writerAbandonadoNoCorteFalhaAMigracaoSemVinculoNemEpochNoDestino() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "abandoned-cutover";
        SeriesPlacement placement = openAtSource(key, Durability.OS_CACHE);
        awaitTrue("vínculo durável na origem", () -> src.journal.get(key).definition() != null);
        raiseEpoch(src, key, 5L);
        SeriesLifecycleJournal.Entry before = src.journal.get(key);
        abandonOnClose(src.registry, key);

        assertEquals(MigrateStatus.ERROR, migrate(key, placement, "move"));

        assertTrue(rpc.commits.isEmpty(), "o abandono no corte falha antes do MIGRATE_COMMIT");
        assertNull(dst.journal.get(key), "o destino não recebe vínculo nem epoch");
        assertTrue(dst.store.load(DefinitionHash.hex(yaml)).isEmpty(), "nem o YAML");
        assertEquals(before, src.journal.get(key), "a entrada da origem fica igual");
        assertEquals(1L, src.registry.handleMetrics().get("handles.writerAbandoned"));
    }

    @Test
    void vinculoPendenteDoDestinoComCommitterPresoESubstituidoPeloDaMigracaoEOEpochPendenteFica() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "supersede-pending";
        SeriesPlacement placement = openAtSource(key, null);
        byte[] image = src.volume.storage().get(objectKey(key)).orElseThrow();
        seedOldDestinationEntry(key, placement, 0L);
        String x = yaml + "\n# variante X\n";
        String y = yaml + "\n# variante Y\n";
        String hashY = DefinitionHash.hex(y);
        catalog.put(key, SeriesPlacement.migrating(placement, DST.value(), "move", 1L));

        var commitLock = (ReentrantLock) committerField(dst.committer, "commitLock");
        CompletableFuture<Void> pendingX;
        CompletableFuture<Void> pendingEpoch;
        // Committer do destino preso (fsync lento): o OPEN local com X e um epoch 8 ficam pendentes.
        commitLock.lock();
        try {
            dst.registry.discard(key);
            dst.registry.open(key, x, Ngrrd.OpenOptions.defaults());
            pendingX = dst.registry.bindDefinition(key, null).orElseThrow(
                    () -> new AssertionError("troca de hash na mesma geração é síncrona"));
            pendingEpoch = dst.lifecycle.fencing().onOpen(key, 8L).durable();
            assertNotNull(pendingEpoch);
            assertEquals(1, dst.committer.pendingCount());

            // A migração grava Y na mesma thread: o commitLock é reentrante, e assim a escrita direta roda com o
            // committer ainda preso.
            assertEquals(MigrateStatus.COMMITTED, commitDirect(key, "move", image, y, null, 3L).status());

            CompletableFuture<Void> stalePending = pendingX;
            ExecutionException stale = assertThrows(ExecutionException.class,
                    () -> stalePending.get(5, TimeUnit.SECONDS));
            assertInstanceOf(BindingCommitter.StaleBindingException.class, stale.getCause(),
                    "o OPEN cujo vínculo foi descartado nunca recebe OK");
            assertFalse(pendingEpoch.isDone(), "o epoch pendente segue esperando o próximo commit");
            assertEquals(hashY, dst.journal.get(key).definition().definitionHash());
            assertTrue(dst.journal.get(key).writerEpoch() >= 3L,
                    "o epoch recebido é gravado na escrita direta, sem esperar o commit em grupo");
        } finally {
            commitLock.unlock();
        }
        pendingEpoch.get(10, TimeUnit.SECONDS);
        SeriesLifecycleJournal.Entry entry = dst.journal.get(key);
        assertEquals(hashY, entry.definition().definitionHash(), "o commit em grupo seguinte não reaplica X");
        assertEquals(8L, entry.writerEpoch(), "max(pendente=8, recebido=3)");

        // A reabertura pelo journal usa Y.
        catalog.put(key, SeriesPlacement.completed(catalog.placementStrong(key).orElseThrow(), 2L));
        dst.registry.markOwnerConfirmed(key);
        assertTrue(dst.registry.reopenIfKnown(key).isPresent());
        assertEquals(Optional.of(y), dst.registry.cachedYaml(key));
    }

    @Test
    void idaEVoltaComOutraDefinicaoDaMesmaGeometriaReabreNaOrigemComOUltimoPedido() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "a-b-a";
        String v1Hash = DefinitionHash.hex(yaml);
        // A (src) serve a série com v1; o vínculo v1 fica no journal de A, que a origem não apaga.
        SeriesPlacement placement = openAtSource(key, null);
        awaitTrue("vínculo v1 durável em A", () -> src.journal.get(key).definition() != null);
        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "out"));
        SeriesPlacement onB = SeriesPlacement.completed(catalog.placementStrong(key).orElseThrow(), 2L);
        catalog.put(key, onB);
        src.executor.handleLocal(Commands.MIGRATE_FINISH, new MigrateControlRequest(key, "out"));
        assertEquals(v1Hash, src.journal.get(key).definition().definitionHash(), "a entrada de A guarda o vínculo v1");
        src.registry.pruneForgotten(k -> !catalog.placementStrong(k).orElseThrow().isOwnedBy(SRC.value()));

        // Em B, o cliente reabre com v2: mesma geometria, outra lateSamplePolicy.
        String v2 = yaml.replace("maxLatenessSec: 600", "maxLatenessSec: 300");
        String v2Hash = DefinitionHash.hex(v2);
        assertFalse(v2Hash.equals(v1Hash), "a variante precisa mudar a lateSamplePolicy");
        dst.registry.discard(key);
        dst.registry.open(key, v2, Ngrrd.OpenOptions.defaults());
        dst.registry.bindDefinition(key, null).orElseThrow().get(10, TimeUnit.SECONDS);
        assertEquals(v2Hash, dst.journal.get(key).definition().definitionHash());

        // B → A: vale o último pedido (v2), não o vínculo v1 que A ainda guarda.
        catalog.put(key, SeriesPlacement.migrating(onB, SRC.value(), "back", 3L));
        MigrateResponse start = (MigrateResponse) dst.executor.handleLocal(Commands.MIGRATE_START,
                new MigrateStartRequest(key, "back", SRC.value()));
        assertEquals(MigrateStatus.OK, start.status(), start.message());
        assertEquals(MigrateStatus.COMMITTED, awaitOutcome(dst.executor, key, "back"));
        assertEquals(v2, rpc.commits.get(rpc.commits.size() - 1).definitionYaml());
        assertEquals(v2Hash, src.journal.get(key).definition().definitionHash());
        assertEquals(1, src.journal.definitionReferences(v2Hash));
        assertEquals(0, src.journal.definitionReferences(v1Hash));

        catalog.put(key, SeriesPlacement.completed(catalog.placementStrong(key).orElseThrow(), 4L));
        assertTrue(src.registry.needsOwnerBarrier(key));
        src.registry.markOwnerConfirmed(key);
        assertTrue(src.registry.reopenIfKnown(key).isPresent());
        assertEquals(Optional.of(v2), src.registry.cachedYaml(key), "A reabre com v2");
    }

    @Test
    void yamlIlegivelNoCommitConcluiAMigracaoSemVinculoEASerieReabrePeloCliente() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "garbled-yaml";
        SeriesPlacement placement = openAtSource(key, null);
        byte[] image = src.volume.storage().get(objectKey(key)).orElseThrow();
        seedOldDestinationEntry(key, placement, 0L);
        catalog.put(key, SeriesPlacement.migrating(placement, DST.value(), "move", 1L));
        String garbled = "spec: [isto não fecha\n  metadata: {\n";

        assertEquals(MigrateStatus.COMMITTED, commitDirect(key, "move", image, garbled, null, null).status());

        assertNull(dst.journal.get(key).definition(), "D28: YAML ilegível grava vínculo nulo, sem herdar o antigo");
        assertTrue(dst.store.load(DefinitionHash.hex(garbled)).isEmpty(), "o YAML ilegível não vai ao repositório");
        assertEquals(1L, dst.registry.handleMetrics().get("definitions.bindFailed.migrateYaml"));

        catalog.put(key, SeriesPlacement.completed(catalog.placementStrong(key).orElseThrow(), 2L));
        dst.registry.markOwnerConfirmed(key);
        assertTrue(dst.registry.reopenIfKnown(key).isEmpty(), "sem vínculo, a série não reabre sozinha");
        // O cliente reabre pelo OPEN normal, e a série volta a ganhar vínculo.
        assertNotNull(dst.registry.open(key, yaml, Ngrrd.OpenOptions.defaults()));
        dst.registry.bindDefinition(key, null);
        awaitTrue("vínculo novo pelo OPEN", () -> dst.journal.get(key).definition() != null);
        assertEquals(DefinitionHash.hex(yaml), dst.journal.get(key).definition().definitionHash());
    }

    @Test
    void vinculoXJaEmFsyncNoDestinoTerminaOkEAMigracaoGravaYDepoisDele() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "x-in-fsync";
        SeriesPlacement placement = openAtSource(key, null);
        byte[] image = src.volume.storage().get(objectKey(key)).orElseThrow();
        seedOldDestinationEntry(key, placement, 0L);
        String oldHash = DefinitionHash.hex(oldYaml);
        String x = yaml + "\n# variante X\n";
        String y = yaml + "\n# variante Y\n";
        String hashY = DefinitionHash.hex(y);
        catalog.put(key, SeriesPlacement.migrating(placement, DST.value(), "move", 1L));
        var commitLock = (ReentrantLock) committerField(dst.committer, "commitLock");

        // O gancho prende a thread do committer com X já na janela (fsync lento), segurando o commitLock.
        CountDownLatch inWindow = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean armed = new AtomicBoolean(true);
        NodeTestHooks.beforeCommitWindow(dst.committer, () -> {
            if (armed.compareAndSet(true, false)) {
                inWindow.countDown();
                awaitLatch(release);
            }
        });
        ExecutorService migration = Executors.newSingleThreadExecutor();
        try {
            dst.registry.discard(key);
            dst.registry.open(key, x, Ngrrd.OpenOptions.defaults());
            CompletableFuture<Void> pendingX = dst.registry.bindDefinition(key, null).orElseThrow(
                    () -> new AssertionError("troca de hash na mesma geração é síncrona"));
            assertTrue(inWindow.await(10, TimeUnit.SECONDS), "o committer não pegou a janela com X");

            // Outra thread grava Y pela migração: ela tem de esperar o commitLock da janela em voo.
            AtomicReference<Thread> migrationThread = new AtomicReference<>();
            Future<MigrateResponse> committed = migration.submit(() -> {
                migrationThread.set(Thread.currentThread());
                return commitDirect(key, "move", image, y, null, 3L);
            });
            long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
            while (migrationThread.get() == null || !commitLock.hasQueuedThread(migrationThread.get())) {
                assertFalse(committed.isDone(), "a escrita direta não pode correr com a janela de X em voo");
                assertTrue(System.nanoTime() < deadline, "a migração não chegou ao commitLock");
                Thread.onSpinWait();
            }
            assertEquals(oldHash, dst.journal.get(key).definition().definitionHash(), "Y ainda não foi gravado");

            release.countDown();
            assertEquals(MigrateStatus.COMMITTED, committed.get(10, TimeUnit.SECONDS).status());
            pendingX.get(10, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            NodeTestHooks.beforeCommitWindow(dst.committer, null);
            migration.shutdownNow();
        }
        assertEquals(hashY, dst.journal.get(key).definition().definitionHash(), "a migração é a última escrita");
        assertEquals(3L, dst.journal.get(key).writerEpoch());

        catalog.put(key, SeriesPlacement.completed(catalog.placementStrong(key).orElseThrow(), 2L));
        dst.registry.markOwnerConfirmed(key);
        assertTrue(dst.registry.reopenIfKnown(key).isPresent());
        assertEquals(Optional.of(y), dst.registry.cachedYaml(key), "a reabertura usa Y");

        // Replay: o journal relido do disco também termina em Y.
        dst.close();
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        assertEquals(hashY, dst.journal.get(key).definition().definitionHash());
    }

    @Test
    void vinculoPendenteNaOrigemDepoisDoCloseVaiNoCommitNoLugarDoDuravel() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "pending-after-close";
        SeriesPlacement placement = openAtSource(key, null);
        awaitTrue("vínculo P durável na origem", () -> src.journal.get(key).definition() != null);
        String x = yaml + "\n# variante X\n";
        var commitLock = (ReentrantLock) committerField(src.committer, "commitLock");
        commitLock.lock();
        try {
            // OPEN com X cujo commit não fica pronto (o OK estoura o prazo); depois o CLOSE do cliente tira X da memória.
            src.registry.discard(key);
            src.registry.open(key, x, Ngrrd.OpenOptions.defaults());
            assertTrue(src.registry.bindDefinition(key, null).isPresent());
            src.registry.close(key);
            assertEquals(DefinitionHash.hex(yaml), src.journal.get(key).definition().definitionHash());

            assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "move"));
        } finally {
            commitLock.unlock();
        }
        assertEquals(x, rpc.onlyCommit().definitionYaml(), "o pendente X é mais novo que o P durável");
        assertEquals(DefinitionHash.hex(x), dst.journal.get(key).definition().definitionHash());
    }

    @Test
    void yamlIlegivelDoVinculoEmMemoriaLevaVinculoNuloSemCairNoDoJournal() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "unreadable-memory-yaml";
        SeriesPlacement placement = openAtSource(key, null);
        awaitTrue("vínculo da memória durável na origem", () -> src.journal.get(key).definition() != null);
        String memoryHash = DefinitionHash.hex(yaml);
        assertEquals(memoryHash, src.registry.definitionRef(key).orElseThrow().hash());
        // O journal aponta para um P mais velho e legível; nenhum vínculo fica pendente no committer.
        String oldHash = DefinitionHash.hex(oldYaml);
        assertTrue(src.store.ensure(oldHash, oldYaml, null, null));
        SeriesLifecycleJournal.Entry current = src.journal.get(key);
        src.journal.put(key, new SeriesLifecycleJournal.Entry(current.generationId(), current.receivedThrough(),
                SeriesLifecycleJournal.Phase.ACTIVE, current.placement(), new DefinitionBinding(oldHash, null),
                current.writerEpoch()));
        assertTrue(src.committer.pendingDefinition(key, current.generationId()).isEmpty());
        // O YAML do vínculo em memória some do cache do registry e do repositório de definições.
        Field byHash = SeriesHandleRegistry.class.getDeclaredField("definitionByHash");
        byHash.setAccessible(true);
        ((Map<?, ?>) byHash.get(src.registry)).remove(memoryHash);
        Files.delete(base.resolve("src").resolve("definitions").resolve(memoryHash + ".yaml"));
        assertTrue(src.store.load(memoryHash).isEmpty());
        assertTrue(src.store.load(oldHash).isPresent(), "o P do journal continua legível");

        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "move"));

        assertNull(rpc.onlyCommit().definitionYaml(), "YAML da memória ilegível: modo seguro, sem vínculo");
        assertNull(rpc.onlyCommit().durability());
        assertNull(dst.journal.get(key).definition(), "o destino não herda o P velho do journal");
    }

    @Test
    void idaEVoltaMaisRapidaQueOReconciliadorEsperaOOpenDoClienteQueLimpaAMarcaEVaiComV2() throws Exception {
        src = new Side(SRC, "src", FAST_COMMIT, true);
        dst = new Side(DST, "dst", FAST_COMMIT, true);
        String key = "fast-round-trip";
        SeriesPlacement placement = openAtSource(key, null);
        awaitTrue("vínculo v1 durável em A", () -> src.journal.get(key).definition() != null);
        assertEquals(MigrateStatus.COMMITTED, migrate(key, placement, "out"));
        SeriesPlacement onB = SeriesPlacement.completed(catalog.placementStrong(key).orElseThrow(), 2L);
        catalog.put(key, onB);
        src.executor.handleLocal(Commands.MIGRATE_FINISH, new MigrateControlRequest(key, "out"));
        assertTrue(src.registry.isForgotten(key), "A fica com a marca de esquecida depois do FINISH");

        String v2 = yaml.replace("maxLatenessSec: 600", "maxLatenessSec: 300");
        String v2Hash = DefinitionHash.hex(v2);
        dst.registry.discard(key);
        dst.registry.open(key, v2, Ngrrd.OpenOptions.defaults());
        dst.registry.bindDefinition(key, null).orElseThrow().get(10, TimeUnit.SECONDS);

        // Volta antes de qualquer ciclo do reconciliador: a marca de esquecida de A continua lá.
        catalog.put(key, SeriesPlacement.migrating(onB, SRC.value(), "back", 3L));
        MigrateResponse start = (MigrateResponse) dst.executor.handleLocal(Commands.MIGRATE_START,
                new MigrateStartRequest(key, "back", SRC.value()));
        assertEquals(MigrateStatus.OK, start.status(), start.message());
        assertEquals(MigrateStatus.COMMITTED, awaitOutcome(dst.executor, key, "back"));
        catalog.put(key, SeriesPlacement.completed(catalog.placementStrong(key).orElseThrow(), 4L));
        assertEquals(v2Hash, src.journal.get(key).definition().definitionHash(), "o vínculo do pedido (v2) é gravado");
        assertTrue(src.registry.isForgotten(key));

        // A recusa a reabertura automática (a escrita responderia NOT_OPEN), mesmo com o dono confirmado.
        assertFalse(src.registry.needsOwnerBarrier(key));
        src.registry.markOwnerConfirmed(key);
        assertTrue(src.registry.reopenIfKnown(key).isEmpty());

        // O cliente reabre pelo OPEN: a marca sai e v2 vale.
        assertNotNull(src.registry.open(key, v2, Ngrrd.OpenOptions.defaults()));
        assertFalse(src.registry.isForgotten(key));
        assertTrue(src.registry.bindDefinition(key, null).isEmpty(), "mesmo hash do journal: nada a regravar");
        assertEquals(v2Hash, src.registry.definitionRef(key).orElseThrow().hash());
        assertEquals(Optional.of(v2), src.registry.cachedYaml(key));
    }

    // ------------------------------------------------------------------ apoio

    /** {@code MIGRATE_PREPARE}, {@code MIGRATE_CHUNK} e {@code MIGRATE_COMMIT} direto no destino, na thread do teste. */
    private MigrateResponse commitDirect(String key, String migrationId, byte[] image, String definitionYaml,
            Durability durability, Long writerEpoch) {
        MigrateResponse prepared = (MigrateResponse) dst.executor.handleLocal(Commands.MIGRATE_PREPARE,
                new MigratePrepareRequest(key, migrationId, objectKey(key), image.length));
        assertEquals(MigrateStatus.OK, prepared.status(), prepared.message());
        MigrateResponse chunk = (MigrateResponse) dst.executor.handleLocal(Commands.MIGRATE_CHUNK,
                new MigrateChunkRequest(key, migrationId, 0, 1, image));
        assertEquals(MigrateStatus.OK, chunk.status(), chunk.message());
        return (MigrateResponse) dst.executor.handleLocal(Commands.MIGRATE_COMMIT, new MigrateCommitRequest(key,
                migrationId, sha256Hex(image), image.length, objectKey(key), null, definitionYaml, durability,
                writerEpoch));
    }

    private static String objectKey(String key) {
        return "series/" + key + ".ngrr";
    }

    private static String sha256Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                throw new AssertionError("latch não liberado a tempo");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static Object committerField(BindingCommitter committer, String name) throws ReflectiveOperationException {
        Field field = BindingCommitter.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(committer);
    }

    /** Abre a série na origem como o OPEN faria: entrada {@code ACTIVE} no journal, imagem gravada e vínculo. */
    private SeriesPlacement openAtSource(String key, Durability durability) {
        SeriesPlacement placement = SeriesPlacement.active(SRC.value(), 1L);
        catalog.put(key, placement);
        src.lifecycle.initialize(key, placement);
        NgrrdHandle handle = src.registry.open(key, yaml, Ngrrd.OpenOptions.defaults());
        long baseStepMs = 300_000L;
        long t0 = 1_700_000_000_000L - (1_700_000_000_000L % baseStepMs);
        for (int i = 0; i < 5; i++) {
            handle.write("in_octets", new Sample(t0 + i * baseStepMs, 1_000d + i));
            handle.write("out_octets", new Sample(t0 + i * baseStepMs, 500d + i));
        }
        handle.checkpoint();
        src.registry.bindDefinition(key, durability);
        return placement;
    }

    /** OPEN com epoch maior: o gate publica o epoch e o committer o torna durável. */
    private static void raiseEpoch(Side side, String key, long epoch) throws Exception {
        WriterFencing.OpenDecision decision = side.lifecycle.fencing().onOpen(key, epoch);
        assertFalse(decision.fenced(), "epoch " + epoch + " não pode ser cercado");
        if (decision.durable() != null) decision.durable().get();
        assertEquals(epoch, side.journal.get(key).writerEpoch());
    }

    /** Entrada antiga do destino na mesma geração, com o vínculo velho (em disco e em memória) e o epoch dado. */
    private void seedOldDestinationEntry(String key, SeriesPlacement placement, long epoch) {
        String oldHash = DefinitionHash.hex(oldYaml);
        assertTrue(dst.store.ensure(oldHash, oldYaml, null, null));
        dst.journal.put(key, new SeriesLifecycleJournal.Entry(placement.generationId(), 0L,
                SeriesLifecycleJournal.Phase.ACTIVE, null, new DefinitionBinding(oldHash, null), epoch));
        dst.registry.open(key, oldYaml, Ngrrd.OpenOptions.defaults());
        assertEquals(oldHash, dst.registry.definitionRef(key).orElseThrow().hash());
    }

    /** Publica a migração no catálogo, dispara na origem e espera o desfecho dela ({@code COMMITTED} ou {@code ERROR}). */
    private MigrateStatus migrate(String key, SeriesPlacement placement, String migrationId) throws InterruptedException {
        catalog.put(key, SeriesPlacement.migrating(placement, DST.value(), migrationId, 1L));
        MigrateResponse start = (MigrateResponse) src.executor.handleLocal(Commands.MIGRATE_START,
                new MigrateStartRequest(key, migrationId, DST.value()));
        assertEquals(MigrateStatus.OK, start.status(), start.message());
        return awaitOutcome(src.executor, key, migrationId);
    }

    /** Espera o desfecho da migração na origem dada: {@code COMMITTED} ou {@code ERROR}. */
    private static MigrateStatus awaitOutcome(MigrationExecutor source, String key, String migrationId)
            throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            MigrateStatus status = ((MigrateResponse) source.handleLocal(Commands.MIGRATE_STATUS,
                    new MigrateControlRequest(key, migrationId))).status();
            if (status == MigrateStatus.COMMITTED || status == MigrateStatus.ERROR) {
                return status;
            }
            Thread.sleep(20L);
        }
        fail("migração sem desfecho a tempo");
        return null;
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20L);
        }
        fail("Condição não satisfeita a tempo: " + description);
    }

    /** O próximo {@code close()} do handle lança {@link WriterAbandonedException} (force preso), como na 8.15. */
    private static void abandonOnClose(SeriesHandleRegistry registry, String key) throws ReflectiveOperationException {
        Field entriesField = SeriesHandleRegistry.class.getDeclaredField("entries");
        entriesField.setAccessible(true);
        Object entry = ((Map<?, ?>) entriesField.get(registry)).get(key);
        Field handleField = entry.getClass().getDeclaredField("handle");
        handleField.setAccessible(true);
        NgrrdHandle original = (NgrrdHandle) handleField.get(entry);
        handleField.set(entry, Proxy.newProxyInstance(NgrrdHandle.class.getClassLoader(),
                new Class<?>[]{NgrrdHandle.class}, (proxy, method, args) -> {
                    if (method.getName().equals("close")) {
                        original.close();
                        throw new WriterAbandonedException("force preso", new IllegalStateException("force em voo"));
                    }
                    try {
                        return method.invoke(original, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }));
    }

    /** Um storage node sobre {@code base/<dir>}: volume, registry, journal, repositório, committer e executor. */
    private final class Side {
        final BlobVolumeRegistry volumes;
        final BlobVolume volume;
        final SeriesHandleRegistry registry;
        final SeriesLifecycleJournal journal;
        final SeriesLifecycleService lifecycle;
        final DefinitionStore store;
        final BindingCommitter committer;
        final MigrationExecutor executor;

        Side(NodeId id, String dir, Duration commitInterval, boolean persist) throws IOException {
            Path root = base.resolve(dir);
            volumes = NgrrdBlob.registry().basePath(root.resolve("volume")).volume("ngrrd").build();
            volume = volumes.require("ngrrd");
            registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 10_000, Clock.systemUTC());
            journal = new SeriesLifecycleJournal(root.resolve("lifecycle"));
            lifecycle = new SeriesLifecycleService(journal, volume, catalog, registry, id.value(), "series",
                    Clock.systemUTC(), HOUR);
            registry.lifecycle(lifecycle);
            committer = new BindingCommitter(journal, commitInterval);
            lifecycle.fencing(new WriterFencing(journal, committer, WriterFencing.UnfencedWrites.REJECT));
            store = persist ? new DefinitionStore(root.resolve("definitions"), DefinitionStore.Settings.defaults(),
                    Clock.systemUTC(), registry::cachedYamlByHash) : null;
            registry.definitions(store, committer, Durability.FSYNC);
            executor = new MigrationExecutor(new FakeTransport(id), registry, volume, rpc, catalog, id, 4_096L,
                    MAX_SERIES_BYTES, Clock.systemUTC());
            rpc.register(id, executor);
        }

        void close() {
            executor.close();
            committer.close();
            try {
                registry.close();
            } catch (IllegalStateException ignored) {
                // Writer abandonado no teste do corte: o agregado da 8.15 não interessa aqui.
            }
            // O registry fecha o journal.
            if (store != null) store.close();
            volumes.close();
        }
    }

    /** Catálogo único (a visão do líder) compartilhado pelos dois nós. */
    private static final class FakeCatalog implements CatalogView {
        private final Map<String, SeriesPlacement> placements = new ConcurrentHashMap<>();

        void put(String seriesKey, SeriesPlacement placement) {
            placements.put(seriesKey, placement);
        }

        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return Optional.ofNullable(placements.get(seriesKey));
        }

        @Override public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) {
            return Optional.empty();
        }

        @Override public void putNodeStatus(StorageNodeStatus status) {
            // Sem estado de nó neste teste.
        }

        @Override public Collection<StorageNodeStatus> nodesLocal() {
            return List.of();
        }

        @Override public Map<String, SeriesPlacement> placementsLocal() {
            return Map.copyOf(placements);
        }

        @Override public void putPlacement(String seriesKey, SeriesPlacement placement) {
            placements.put(seriesKey, placement);
        }
    }

    /** Despacha {@code MIGRATE_*} ao executor do alvo, sem rede, e guarda os {@code MIGRATE_COMMIT} enviados. */
    private static final class RecordingRpc implements ClusterRpc {
        private final Map<NodeId, MigrationExecutor> executors = new ConcurrentHashMap<>();
        private final List<MigrateCommitRequest> commits = new CopyOnWriteArrayList<>();

        void register(NodeId id, MigrationExecutor executor) {
            executors.put(id, executor);
        }

        MigrateCommitRequest onlyCommit() {
            assertEquals(1, commits.size(), "commits enviados: " + commits);
            return commits.get(0);
        }

        @Override
        @SuppressWarnings("unchecked")
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            if (Commands.MIGRATE_COMMIT.equals(command)) {
                commits.add((MigrateCommitRequest) body);
            }
            MigrationExecutor executor = executors.get(target);
            if (executor == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "nó desconhecido: " + target);
            }
            return (R) executor.handleLocal(command, body);
        }

        @Override public NodeId localId() {
            return NodeId.of("test-rpc");
        }

        @Override public Optional<NodeId> leaderId() {
            return Optional.empty();
        }
    }

    /** {@link Transport} mínimo: só {@code local()} é usado por {@code RequestHandlerSupport}. */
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
        @Override public boolean isConnected(NodeId nodeId) { return true; }
        @Override public boolean isReachable(NodeId nodeId) { return true; }
        @Override public void addPeer(NodeInfo peer) { }
        @Override public void close() { }
    }
}
