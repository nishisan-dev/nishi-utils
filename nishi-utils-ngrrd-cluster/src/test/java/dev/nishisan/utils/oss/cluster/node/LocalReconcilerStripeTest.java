package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * E4 (8.16.0): o delete da cópia órfã do {@link LocalReconciler} roda sob o stripe da série e reconfere o placement
 * forte antes de apagar. Sem isso, uma volta da série para este nó (reflip ou commit-in) entre a confirmação no dono e
 * o delete apagava a cópia que acabou de virar a ativa. Usa só a API que já existia, para provar o defeito na base.
 */
class LocalReconcilerStripeTest {
    private static final String SELF = "storage-a";
    private static final String KEY = "orphan";
    private static final String OBJECT = "series/" + KEY + ".ngrr";
    @TempDir Path base;

    private final Map<String, SeriesPlacement> placements = new ConcurrentHashMap<>();
    private volatile Runnable onExists = () -> { };
    private BlobVolumeRegistry volumes;
    private BlobVolume volume;
    private SeriesHandleRegistry registry;
    private LocalReconciler reconciler;
    private SeriesPlacement onSelf;

    @BeforeEach
    void setUp() {
        volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
        volume = volumes.require("ngrrd");
        registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 10_000, Clock.systemUTC());
        volume.storage().put(OBJECT, new byte[] {1, 2, 3});
        onSelf = SeriesPlacement.active(SELF, 1L);
        placements.put(KEY, SeriesPlacement.migrating(onSelf, "storage-b", "m", 1L));
        placements.put(KEY, SeriesPlacement.completed(placements.get(KEY), 1L)); // ACTIVE(B), antigo
        reconciler = new LocalReconciler(volume, catalog(), rpc(), registry, SELF, "series", Duration.ZERO,
                Duration.ofHours(1), () -> false, Clock.systemUTC());
        reconciler.reconcileOnce(); // o primeiro ciclo nunca apaga
    }

    @AfterEach
    void tearDown() {
        reconciler.close();
        registry.close();
        volumes.close();
    }

    @Test
    void serieQueVoltouParaEsteNoDepoisDaConfirmacaoNoDonoNaoEApagada() {
        onExists = () -> placements.put(KEY, onSelf); // reflip para cá entre o SERIES_EXISTS e o delete
        reconciler.reconcileOnce();
        assertTrue(volume.storage().exists(OBJECT), "o placement forte é reconferido antes do delete");
    }

    @Test
    void deleteEsperaOStripeDaSerieEReconfereDepoisDele() throws Exception {
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> holder = CompletableFuture.runAsync(() -> {
            try (var guard = CoordinationLocks.acquire(registry.operationLock(KEY))) {
                holding.countDown();
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertTrue(holding.await(5, TimeUnit.SECONDS));
        CountDownLatch confirmed = new CountDownLatch(1);
        onExists = confirmed::countDown;
        CompletableFuture<LocalReconciler.ReconcileReport> cycle = CompletableFuture.supplyAsync(reconciler::reconcileOnce);
        assertTrue(confirmed.await(5, TimeUnit.SECONDS));
        Thread.sleep(300L);
        assertTrue(volume.storage().exists(OBJECT), "com o stripe ocupado (ex.: commit-in em curso), o delete espera");
        placements.put(KEY, onSelf); // o que segurava o stripe trouxe a série de volta
        release.countDown();
        holder.get(5, TimeUnit.SECONDS);
        assertEquals(0, cycle.get(10, TimeUnit.SECONDS).orphansDeleted());
        assertTrue(volume.storage().exists(OBJECT));
    }

    @Test
    void semMudancaNoPlacementAOrfaContinuaSendoColetada() {
        reconciler.reconcileOnce();
        assertFalse(volume.storage().exists(OBJECT));
    }

    private CatalogView catalog() {
        return new CatalogView() {
            @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
                return Optional.ofNullable(placements.get(seriesKey));
            }
            @Override public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) { return Optional.empty(); }
            @Override public void putNodeStatus(StorageNodeStatus status) { }
            @Override public Collection<StorageNodeStatus> nodesLocal() { return List.of(); }
            @Override public Map<String, SeriesPlacement> placementsLocal() { return Map.copyOf(placements); }
            @Override public void putPlacement(String seriesKey, SeriesPlacement placement) { placements.put(seriesKey, placement); }
        };
    }

    private ClusterRpc rpc() {
        return new ClusterRpc() {
            @Override
            @SuppressWarnings("unchecked")
            public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
                assertEquals(Commands.SERIES_EXISTS, command);
                onExists.run();
                return (R) new SeriesExistsResponse(true, -1L);
            }
            @Override public NodeId localId() { return NodeId.of(SELF); }
            @Override public Optional<NodeId> leaderId() { return Optional.of(NodeId.of("storage-b")); }
        };
    }
}
