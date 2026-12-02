package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.SeriesHandleRegistry;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleService;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateChunkRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateCommitRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigratePrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Q1 (8.16.0): no destino, o {@code MIGRATE_COMMIT} não pode deixar o objeto trocado sem a entrada do journal. O
 * placement forte é conferido antes da troca, e uma falha depois dela, quando é certo que o journal não registrou o
 * commit-in, devolve a imagem anterior (A1: com o journal em falha, a imagem recebida fica).
 */
class MigrationCommitRestoreTest {
    private static final NodeId SELF = NodeId.of("storage-dst");
    private static final String KEY = "restore";
    private static final String STORAGE_KEY = "series/" + KEY + ".ngrr";
    @TempDir Path base;

    private final Catalog catalog = new Catalog();
    private BlobVolumeRegistry volumes;
    private BlobVolume volume;
    private SeriesHandleRegistry registry;
    private SeriesLifecycleJournal journal;
    private MigrationExecutor executor;
    private SeriesPlacement placement;

    @BeforeEach
    void setUp() throws Exception {
        volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
        volume = volumes.require("ngrrd");
        registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 10_000, Clock.systemUTC());
        journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
        registry.lifecycle(new SeriesLifecycleService(journal, volume, catalog, registry, SELF.value(), "series",
                Clock.systemUTC(), 3_600_000L));
        executor = new MigrationExecutor(new FakeTransport(), registry, volume, new NoRpc(), catalog, SELF, 4_096L,
                64L * 1024 * 1024, Clock.systemUTC());
        // O destino guarda uma imagem anterior da série (volta A → B → A).
        placement = SeriesPlacement.active("storage-src", 1L);
        volume.storage().put(STORAGE_KEY, image(5_000, 1));
        journal.put(KEY, new SeriesLifecycleJournal.Entry(placement.generationId(), 3_600_000L,
                SeriesLifecycleJournal.Phase.ACTIVE, null));
        catalog.placements.put(KEY, SeriesPlacement.migrating(placement, SELF.value(), "x", 2L));
    }

    @AfterEach
    void tearDown() {
        executor.close();
        try {
            registry.close();
        } catch (RuntimeException ignored) {
            // O journal pode ter sido fechado pelo teste.
        }
        volumes.close();
    }

    private MigrateResponse prepareAndChunk(byte[] incoming) {
        MigrateResponse prepared = (MigrateResponse) executor.handleLocal(Commands.MIGRATE_PREPARE,
                new MigratePrepareRequest(KEY, "x", STORAGE_KEY, incoming.length));
        assertEquals(MigrateStatus.OK, prepared.status(), prepared.message());
        return (MigrateResponse) executor.handleLocal(Commands.MIGRATE_CHUNK,
                new MigrateChunkRequest(KEY, "x", 0, 1, incoming));
    }

    private MigrateCommitRequest commit(byte[] incoming) throws Exception {
        String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(incoming));
        return new MigrateCommitRequest(KEY, "x", sha, incoming.length, STORAGE_KEY);
    }

    @Test
    void falhaAntesDoJournalDepoisDaTrocaRestauraAImagemAnterior() throws Exception {
        byte[] previous = volume.storage().get(STORAGE_KEY).orElseThrow();
        byte[] incoming = image(5_000, 2);
        assertEquals(MigrateStatus.OK, prepareAndChunk(incoming).status());
        executor.custodyHooks(new MigrationExecutor.CustodyHooks() {
            @Override public void afterCommitSwap(String seriesKey, String migrationId) {
                throw new IllegalStateException("falha entre a troca e o journal");
            }
        });
        MigrateResponse response = (MigrateResponse) executor.handleLocal(Commands.MIGRATE_COMMIT, commit(incoming));
        assertNotEquals(MigrateStatus.COMMITTED, response.status());
        assertArrayEquals(previous, volume.storage().get(STORAGE_KEY).orElseThrow(),
                "sem a entrada do journal, o objeto volta à imagem anterior");
    }

    /**
     * A1: com o journal em falha, o registro do commit-in pode ter chegado ao disco; a imagem recebida fica e o journal
     * decide no restart (a durabilidade está em {@code MigrationCommitDurabilityTest}).
     */
    @Test
    void journalEmFalhaDepoisDaTrocaMantemAImagemRecebida() throws Exception {
        byte[] incoming = image(5_000, 5);
        assertEquals(MigrateStatus.OK, prepareAndChunk(incoming).status());
        journal.close(); // o journal falha na gravação do commit-in
        MigrateResponse response = (MigrateResponse) executor.handleLocal(Commands.MIGRATE_COMMIT, commit(incoming));
        assertNotEquals(MigrateStatus.COMMITTED, response.status());
        assertTrue(journal.isFailed());
        assertArrayEquals(incoming, volume.storage().get(STORAGE_KEY).orElseThrow());
    }

    @Test
    void falhaDaLeituraFortePosAutorizacaoNuncaDeixaOObjetoTrocadoSemOJournal() throws Exception {
        byte[] previous = volume.storage().get(STORAGE_KEY).orElseThrow();
        byte[] incoming = image(5_000, 3);
        assertEquals(MigrateStatus.OK, prepareAndChunk(incoming).status());
        // A primeira leitura forte do commit (a autorização) responde; qualquer outra falha.
        catalog.failFrom = catalog.reads.get() + 2;
        MigrateResponse response;
        try {
            response = (MigrateResponse) executor.handleLocal(Commands.MIGRATE_COMMIT, commit(incoming));
        } catch (NgrrdClusterException e) {
            response = MigrateResponse.of(MigrateStatus.ERROR, e.getMessage());
        }
        byte[] now = volume.storage().get(STORAGE_KEY).orElseThrow();
        if (response.status() == MigrateStatus.COMMITTED) {
            assertArrayEquals(incoming, now);
            assertEquals(placement.generationId(), journal.get(KEY).generationId());
        } else {
            assertArrayEquals(previous, now, "commit recusado deixou o objeto trocado: " + response.message());
        }
    }

    @Test
    void falhaDaLeituraForteAntesDaTrocaNaoMexeNoObjeto() throws Exception {
        byte[] previous = volume.storage().get(STORAGE_KEY).orElseThrow();
        byte[] incoming = image(5_000, 4);
        assertEquals(MigrateStatus.OK, prepareAndChunk(incoming).status());
        catalog.failFrom = catalog.reads.get() + 1;
        MigrateCommitRequest request = commit(incoming);
        assertThrows(NgrrdClusterException.class, () -> executor.handleLocal(Commands.MIGRATE_COMMIT, request));
        assertArrayEquals(previous, volume.storage().get(STORAGE_KEY).orElseThrow());
    }

    private static byte[] image(int size, int seed) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) bytes[i] = (byte) (seed * 31 + i);
        return bytes;
    }

    private static final class Catalog implements CatalogView {
        final Map<String, SeriesPlacement> placements = new ConcurrentHashMap<>();
        final AtomicInteger reads = new AtomicInteger();
        volatile int failFrom;

        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            int read = reads.incrementAndGet();
            if (failFrom > 0 && read >= failFrom) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "líder indisponível");
            }
            return Optional.ofNullable(placements.get(seriesKey));
        }
        @Override public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) { return Optional.empty(); }
        @Override public void putNodeStatus(StorageNodeStatus status) { }
        @Override public Collection<StorageNodeStatus> nodesLocal() { return List.of(); }
        @Override public Map<String, SeriesPlacement> placementsLocal() { return Map.copyOf(placements); }
        @Override public void putPlacement(String seriesKey, SeriesPlacement placement) { placements.put(seriesKey, placement); }
    }

    private static final class NoRpc implements ClusterRpc {
        @Override public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "sem rede neste teste");
        }
        @Override public NodeId localId() { return SELF; }
        @Override public Optional<NodeId> leaderId() { return Optional.empty(); }
    }

    private static final class FakeTransport implements Transport {
        private final NodeInfo local = new NodeInfo(SELF, "127.0.0.1", 0);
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
