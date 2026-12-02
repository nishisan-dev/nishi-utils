package dev.nishisan.utils.oss.cluster.node;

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
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.CustodyOutcome;
import dev.nishisan.utils.oss.cluster.protocol.MigrateChunkRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateCommitRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigratePrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyResponse;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationExecutor;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * A1 (8.16.0, depois do Refuter da trilha A): o Q1 só restaura a imagem anterior quando é certo que o commit-in não
 * ficou durável. Se o registro com {@code inTag = tag(X)} pode ter chegado ao disco (compactação que falha depois do
 * fsync, ou {@code force} que falha depois do write), a imagem de X fica no lugar e o journal decide no restart: o
 * destino nunca prova X segurando a imagem velha.
 */
class MigrationCommitDurabilityTest {
    static final NodeId SELF = NodeId.of("storage-dst");
    static final String KEY = "probe-q1";
    static final String STORAGE_KEY = "series/" + KEY + ".ngrr";
    @TempDir Path base;

    /** Um "processo" do destino sobre {@link #base}. */
    final class Node implements AutoCloseable {
        final BlobVolumeRegistry volumes;
        final BlobVolume volume;
        final SeriesHandleRegistry registry;
        final SeriesLifecycleJournal journal;
        final MigrationExecutor executor;

        Node(Catalog catalog, long minCompactBytes) throws Exception {
            volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
            volume = volumes.require("ngrrd");
            registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 10_000, Clock.systemUTC());
            journal = new SeriesLifecycleJournal(base.resolve("lifecycle"), minCompactBytes);
            registry.lifecycle(new SeriesLifecycleService(journal, volume, catalog, registry, SELF.value(), "series",
                    Clock.systemUTC(), 3_600_000L));
            executor = new MigrationExecutor(new FakeTransport(), registry, volume, new NoRpc(), catalog, SELF, 4_096L,
                    64L * 1024 * 1024, Clock.systemUTC());
        }

        MigrateResponse commit(byte[] incoming) throws Exception {
            MigrateResponse prepared = (MigrateResponse) executor.handleLocal(Commands.MIGRATE_PREPARE,
                    new MigratePrepareRequest(KEY, "x", STORAGE_KEY, incoming.length));
            assertEquals(MigrateStatus.OK, prepared.status(), prepared.message());
            assertEquals(MigrateStatus.OK, ((MigrateResponse) executor.handleLocal(Commands.MIGRATE_CHUNK,
                    new MigrateChunkRequest(KEY, "x", 0, 1, incoming))).status());
            String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(incoming));
            return (MigrateResponse) executor.handleLocal(Commands.MIGRATE_COMMIT,
                    new MigrateCommitRequest(KEY, "x", sha, incoming.length, STORAGE_KEY, null, null, null, null,
                            Boolean.TRUE, 123L));
        }

        byte[] object() {
            return volume.storage().get(STORAGE_KEY).orElse(null);
        }

        @Override public void close() {
            executor.close();
            try { registry.close(); } catch (RuntimeException ignored) { /* journal em falha no teste */ }
            try { journal.close(); } catch (Exception ignored) { /* já fechado pelo registry */ }
            volumes.close();
        }
    }

    private final Catalog catalog = new Catalog();
    private final byte[] stale = image(5_000, 1);
    private final byte[] incoming = image(5_000, 2);
    private SeriesPlacement active;

    /** O destino guarda uma imagem anterior da série (volta A → B → A) e recebe a migração X. */
    private Node seededNode(long minCompactBytes) throws Exception {
        Node node = new Node(catalog, minCompactBytes);
        active = SeriesPlacement.active("storage-src", 1L);
        node.volume.storage().put(STORAGE_KEY, stale);
        node.journal.put(KEY, new SeriesLifecycleJournal.Entry(active.generationId(), 3_600_000L,
                SeriesLifecycleJournal.Phase.ACTIVE, null));
        catalog.placements.put(KEY, SeriesPlacement.migrating(active, SELF.value(), "x", 2L));
        return node;
    }

    /** Depois do restart, o destino que prova X (RECEIVED ou COMMITTED) tem de segurar a imagem de X. */
    private void assertRestartNeverClaimsXWithStaleImage() throws Exception {
        try (Node restarted = new Node(catalog, 16L * 1024 * 1024)) {
            SeriesCustodyResponse custody = (SeriesCustodyResponse) restarted.executor.handleLocal(Commands.SERIES_CUSTODY,
                    new SeriesCustodyRequest(KEY, active.generationId(), MigrationTag.of("x")));
            MigrateResponse status = (MigrateResponse) restarted.executor.handleLocal(Commands.MIGRATE_STATUS,
                    new MigrateControlRequest(KEY, "x"));
            byte[] now = restarted.object();
            boolean claimsX = custody.outcome() == CustodyOutcome.RECEIVED || status.status() == MigrateStatus.COMMITTED;
            assertFalse(claimsX && !Arrays.equals(incoming, now),
                    "destino prova X (" + custody.outcome() + "/" + status.status() + ") com a imagem anterior");
            assertTrue(Arrays.equals(incoming, now), "a imagem de X fica no lugar");
        }
    }

    @Test
    void compactacaoQueFalhaDepoisDoFsyncDoCommitInMantemAImagemDeX() throws Exception {
        Node node = seededNode(1L);
        // A compactação depois do append (já com fsync) falha: o .tmp é um diretório.
        Path tmp = base.resolve("lifecycle").resolve("series-lifecycle.wal.tmp");
        Files.createDirectories(tmp);
        MigrateResponse committed = node.commit(incoming);
        assertNotEquals(MigrateStatus.COMMITTED, committed.status());
        assertTrue(Arrays.equals(incoming, node.object()), "o registro pode estar durável: nada de restaurar");
        node.close();
        Files.delete(tmp);
        assertRestartNeverClaimsXWithStaleImage();
    }

    @Test
    void forceQueFalhaDepoisDoWriteDoCommitInMantemAImagemDeX() throws Exception {
        Node node = seededNode(16L * 1024 * 1024);
        node.journal.failNextForceForTests();
        MigrateResponse committed = node.commit(incoming);
        assertNotEquals(MigrateStatus.COMMITTED, committed.status());
        assertTrue(node.journal.isFailed());
        assertTrue(Arrays.equals(incoming, node.object()), "o write pode ter chegado ao disco: nada de restaurar");
        node.close();
        assertRestartNeverClaimsXWithStaleImage();
    }

    @Test
    void falhaCertamenteNaoDuravelDepoisDaTrocaAindaRestauraAImagemAnterior() throws Exception {
        Node node = seededNode(16L * 1024 * 1024);
        node.executor.custodyHooks(new MigrationExecutor.CustodyHooks() {
            @Override public void afterCommitSwap(String seriesKey, String migrationId) {
                throw new IllegalStateException("falha antes do journal");
            }
        });
        MigrateResponse committed = node.commit(incoming);
        assertNotEquals(MigrateStatus.COMMITTED, committed.status());
        assertFalse(node.journal.isFailed());
        assertTrue(Arrays.equals(stale, node.object()), "sem registro do commit-in: a imagem anterior volta");
        node.close();
        try (Node restarted = new Node(catalog, 16L * 1024 * 1024)) {
            SeriesCustodyResponse custody = (SeriesCustodyResponse) restarted.executor.handleLocal(Commands.SERIES_CUSTODY,
                    new SeriesCustodyRequest(KEY, active.generationId(), 0L));
            assertNotEquals(MigrationTag.of("x"), custody.inTag(), "nenhuma reivindicação de X");
            assertTrue(Arrays.equals(stale, restarted.object()));
        }
    }

    static byte[] image(int size, int seed) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) bytes[i] = (byte) (seed * 31 + i);
        return bytes;
    }

    static final class Catalog implements CatalogView {
        final Map<String, SeriesPlacement> placements = new ConcurrentHashMap<>();
        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return Optional.ofNullable(placements.get(seriesKey));
        }
        @Override public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) { return Optional.empty(); }
        @Override public void putNodeStatus(StorageNodeStatus status) { }
        @Override public Collection<StorageNodeStatus> nodesLocal() { return List.of(); }
        @Override public Map<String, SeriesPlacement> placementsLocal() { return Map.copyOf(placements); }
        @Override public void putPlacement(String seriesKey, SeriesPlacement placement) { placements.put(seriesKey, placement); }
    }

    static final class NoRpc implements ClusterRpc {
        @Override public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "sem rede");
        }
        @Override public NodeId localId() { return SELF; }
        @Override public Optional<NodeId> leaderId() { return Optional.empty(); }
    }

    static final class FakeTransport implements Transport {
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
