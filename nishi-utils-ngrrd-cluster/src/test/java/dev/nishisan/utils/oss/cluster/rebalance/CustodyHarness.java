package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.BindingCommitter;
import dev.nishisan.utils.oss.cluster.node.CustodyWorker;
import dev.nishisan.utils.oss.cluster.node.LocalReconciler;
import dev.nishisan.utils.oss.cluster.node.PlacementRequestHandler;
import dev.nishisan.utils.oss.cluster.node.SeriesHandleRegistry;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleService;
import dev.nishisan.utils.oss.cluster.node.WriterFencing;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStartRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import dev.nishisan.utils.oss.cluster.rpc.LocalRequestHandler;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Nós de storage reais em memória para os testes da custódia (8.16.0): volume, registry, journal (com o arquivo de
 * cercamentos), lifecycle, executor de migração e {@link CustodyWorker} por nó, sobre um catálogo único (a visão do
 * líder) e uma RPC que despacha direto ao handler do nó alvo, com interceptação por comando.
 */
final class CustodyHarness implements AutoCloseable {

    static final long HOUR = 3_600_000L;
    static final long MAX_SERIES_BYTES = 64L * 1024L * 1024L;
    static final Duration AWAIT = Duration.ofSeconds(15);

    final Path base;
    final FakeCatalog catalog = new FakeCatalog();
    final HookRpc rpc = new HookRpc();
    final Map<String, Side> sides = new LinkedHashMap<>();
    final ExecutorService async = Executors.newCachedThreadPool();
    volatile CustodyReconciler leader;
    volatile String leaderId;

    CustodyHarness(Path base) {
        this.base = base;
    }

    Side add(String id) throws IOException {
        Side side = new Side(id);
        sides.put(id, side);
        return side;
    }

    Side side(String id) {
        return sides.get(id);
    }

    /** Liga um {@link CustodyReconciler} no nó {@code id}, que passa a responder como líder. */
    CustodyReconciler leaderAt(String id) {
        leaderId = id;
        leader = new CustodyReconciler(new FakeTransport(NodeId.of(id)), catalog, rpc, alwaysLeader(id),
                Clock.systemUTC(), Duration.ofSeconds(5));
        return leader;
    }

    static PlacementRequestHandler.LeaderView alwaysLeader(String id) {
        return leaderView(id, () -> true);
    }

    static PlacementRequestHandler.LeaderView leaderView(String id, BooleanSupplier leader) {
        return new PlacementRequestHandler.LeaderView() {
            @Override public boolean isLeader() { return leader.getAsBoolean(); }
            @Override public Optional<String> leaderId() { return Optional.of(id); }
            @Override public Set<String> reachableNodeIds() { return Set.of(); }
        };
    }

    /** Reinicia o nó: fecha e abre de novo sobre os mesmos diretórios (journal, cercamentos e volume persistem). */
    Side restart(String id) throws IOException {
        sides.remove(id).close();
        return add(id);
    }

    /** Cria a série em {@code owner}: placement {@code ACTIVE}, entrada no journal e uma imagem de {@code bytes}. */
    SeriesPlacement seed(String key, String owner, byte[] image) {
        SeriesPlacement placement = SeriesPlacement.active(owner, 1L);
        catalog.put(key, placement);
        Side side = side(owner);
        side.lifecycle.initialize(key, placement);
        side.volume.storage().put(objectKey(key), image);
        return placement;
    }

    static byte[] image(int size, int seed) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) bytes[i] = (byte) (seed * 31 + i);
        return bytes;
    }

    static String objectKey(String key) {
        return "series/" + key + ".ngrr";
    }

    /** Publica {@code MIGRATING} no catálogo e dispara o START na origem. */
    MigrateResponse start(String key, String src, String dst, String migrationId) {
        SeriesPlacement current = catalog.placementStrong(key).orElseThrow();
        catalog.put(key, SeriesPlacement.migrating(current, dst, migrationId, System.currentTimeMillis()));
        return (MigrateResponse) side(src).executor.handleLocal(Commands.MIGRATE_START,
                new MigrateStartRequest(key, migrationId, dst));
    }

    /** START e espera o desfecho na origem ({@code COMMITTED} ou {@code ERROR}). */
    MigrateStatus migrate(String key, String src, String dst, String migrationId) throws InterruptedException {
        MigrateResponse started = start(key, src, dst, migrationId);
        assertEquals(MigrateStatus.OK, started.status(), started.message());
        return awaitOutcome(src, key, migrationId);
    }

    MigrateStatus awaitOutcome(String src, String key, String migrationId) throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT.toNanos();
        while (System.nanoTime() < deadline) {
            MigrateStatus status = status(src, key, migrationId).status();
            if (status == MigrateStatus.COMMITTED || status == MigrateStatus.ERROR) return status;
            Thread.sleep(10L);
        }
        fail("migração sem desfecho a tempo");
        return null;
    }

    MigrateResponse status(String node, String key, String migrationId) {
        return (MigrateResponse) side(node).executor.handleLocal(Commands.MIGRATE_STATUS,
                new MigrateControlRequest(key, migrationId));
    }

    /** Flip do catálogo para {@code ACTIVE(dst)} e FINISH na origem, como o coordenador. */
    MigrateResponse complete(String key, String src, String migrationId) {
        SeriesPlacement migrating = catalog.placementStrong(key).orElseThrow();
        catalog.put(key, SeriesPlacement.completed(migrating, System.currentTimeMillis()));
        return finish(src, key, migrationId);
    }

    MigrateResponse finish(String node, String key, String migrationId) {
        return (MigrateResponse) side(node).executor.handleLocal(Commands.MIGRATE_FINISH,
                new MigrateControlRequest(key, migrationId));
    }

    /** Reverte o catálogo para {@code ACTIVE(src)} e manda ABORT aos dois lados, como o coordenador. */
    MigrateResponse[] abort(String key, String src, String dst, String migrationId) {
        SeriesPlacement migrating = catalog.placementStrong(key).orElseThrow();
        catalog.put(key, SeriesPlacement.aborted(migrating, System.currentTimeMillis()));
        MigrateResponse atSource = (MigrateResponse) side(src).executor.handleLocal(Commands.MIGRATE_ABORT,
                new MigrateControlRequest(key, migrationId));
        MigrateResponse atTarget = (MigrateResponse) side(dst).executor.handleLocal(Commands.MIGRATE_ABORT,
                new MigrateControlRequest(key, migrationId));
        return new MigrateResponse[] {atSource, atTarget};
    }

    SeriesCustodyResponse custody(String node, String key, String generation, long fenceTag) {
        return (SeriesCustodyResponse) side(node).executor.handleLocal(Commands.SERIES_CUSTODY,
                new SeriesCustodyRequest(key, generation, fenceTag));
    }

    /**
     * Confere, a partir de outra thread, se o stripe da chave no nó está livre (nenhuma RPC pode sair segurando-o).
     * Chamado de dentro de um interceptor, cuja thread chamadora está parada na RPC.
     */
    boolean stripeFree(String node, String key) {
        Object stripe = side(node).registry.operationLock(key);
        CompletableFuture<Boolean> probe = CompletableFuture.supplyAsync(() -> {
            try (var guard = CoordinationLocks.acquire(stripe)) {
                return true;
            }
        }, async);
        try {
            return probe.get(500, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException | ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Duas chaves diferentes no mesmo índice de stripe (256 faixas). */
    static String[] sameStripeKeys(String prefix) {
        Map<Integer, String> seen = new java.util.HashMap<>();
        for (int i = 0; ; i++) {
            String key = prefix + "-" + i;
            int stripe = Math.floorMod(key.hashCode(), 256);
            String other = seen.putIfAbsent(stripe, key);
            if (other != null) return new String[] {other, key};
        }
    }

    static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(10L);
        }
        fail("Condição não satisfeita a tempo: " + description);
    }

    @Override
    public void close() {
        for (Side side : new ArrayList<>(sides.values())) side.close();
        sides.clear();
        if (leader != null) leader.close();
        async.shutdownNow();
    }

    // ------------------------------------------------------------------ nó

    final class Side {
        final String id;
        final NodeId nodeId;
        final BlobVolumeRegistry volumes;
        final BlobVolume volume;
        final SeriesHandleRegistry registry;
        final SeriesLifecycleJournal journal;
        final SeriesLifecycleService lifecycle;
        final BindingCommitter committer;
        final MigrationExecutor executor;
        final CustodyWorker worker;
        final List<String> resolutions = new CopyOnWriteArrayList<>();
        private boolean closed;

        Side(String id) throws IOException {
            this.id = id;
            this.nodeId = NodeId.of(id);
            Path root = base.resolve(id);
            volumes = NgrrdBlob.registry().basePath(root.resolve("volume")).volume("ngrrd").build();
            volume = volumes.require("ngrrd");
            registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 10_000, Clock.systemUTC());
            journal = new SeriesLifecycleJournal(root.resolve("lifecycle"));
            lifecycle = new SeriesLifecycleService(journal, volume, catalog, registry, id, "series",
                    Clock.systemUTC(), HOUR);
            registry.lifecycle(lifecycle);
            committer = new BindingCommitter(journal, Duration.ofMillis(50));
            lifecycle.fencing(new WriterFencing(journal, committer, WriterFencing.UnfencedWrites.REJECT));
            registry.definitions(null, committer, Durability.FSYNC);
            executor = new MigrationExecutor(new FakeTransport(nodeId), registry, volume, rpc, catalog, nodeId, 4_096L,
                    MAX_SERIES_BYTES, Clock.systemUTC());
            worker = new CustodyWorker(registry, volume, catalog, rpc, id, "series", Clock.systemUTC());
            worker.rpcTimeout(Duration.ofSeconds(5));
            // Nos testes o resolvedor roda só quando o teste manda (resolveOnce): a fila fica registrada.
            lifecycle.custodyResolver(resolutions::add);
            worker.hold(true);
            executor.custodyWorker(worker);
            rpc.register(nodeId, executor);
        }

        SeriesLifecycleJournal.Entry entry(String key) {
            return journal.get(key);
        }

        byte[] object(String key) {
            return volume.storage().get(objectKey(key)).orElse(null);
        }

        boolean hasObject(String key) {
            return volume.storage().exists(objectKey(key));
        }

        /**
         * Se a série aparece no volume aberto a partir do que está gravado agora, como depois de uma queda: o volume atual
         * não é fechado, porque o fechamento grava o catálogo inteiro e esconderia uma gravação que faltou.
         */
        boolean hasObjectAfterCrash(String key) throws IOException {
            Path source = base.resolve(id).resolve("volume");
            Path copy = Files.createTempDirectory(base, "crash-");
            try (Stream<Path> files = Files.walk(source)) {
                for (Path file : files.toList()) {
                    Path target = copy.resolve(source.relativize(file).toString());
                    if (Files.isDirectory(file)) Files.createDirectories(target);
                    else if (Files.size(file) <= (1L << 20)) Files.copy(file, target);
                    else {
                        // Shards são esparsos (64 de 1 GiB): bastam o superblock e o tamanho, o conteúdo não é lido aqui.
                        try (var in = Files.newInputStream(file); var sparse = new RandomAccessFile(target.toFile(), "rw")) {
                            sparse.write(in.readNBytes(1 << 16));
                            sparse.setLength(Files.size(file));
                        }
                    }
                }
            }
            try (BlobVolumeRegistry reopened = NgrrdBlob.registry().basePath(copy).volume("ngrrd").build()) {
                return reopened.require("ngrrd").storage().exists(objectKey(key));
            }
        }

        private dev.nishisan.utils.oss.cluster.node.StorageRequestHandler storageHandler;

        /** {@code StorageRequestHandler} real deste nó, com a réplica local e o forte do catálogo do harness. */
        dev.nishisan.utils.oss.cluster.node.StorageRequestHandler storageHandler() {
            if (storageHandler == null) {
                storageHandler = new dev.nishisan.utils.oss.cluster.node.StorageRequestHandler(new FakeTransport(nodeId),
                        new dev.nishisan.utils.oss.cluster.node.StorageRequestHandler.PlacementLookup() {
                            @Override public Optional<SeriesPlacement> placementLocal(String seriesKey) {
                                return catalog.placementLocal(seriesKey);
                            }
                            @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
                                return catalog.placementStrong(seriesKey);
                            }
                            @Override public Map<String, SeriesPlacement> placementsAtLeader(
                                    Collection<String> seriesKeys, Duration maxWait) {
                                Map<String, SeriesPlacement> found = new LinkedHashMap<>();
                                seriesKeys.forEach(key -> catalog.placementStrong(key).ifPresent(p -> found.put(key, p)));
                                return found;
                            }
                        }, registry, volume, "series", nodeId, Durability.FSYNC,
                        dev.nishisan.utils.oss.api.OnGeometryChange.FAIL, Clock.systemUTC());
            }
            return storageHandler;
        }

        LocalReconciler reconciler(Duration orphanGrace) {
            return reconciler(orphanGrace, Clock.systemUTC());
        }

        /** Reconciliador com relógio próprio (idade das cópias marcadas retidas). */
        LocalReconciler reconciler(Duration orphanGrace, Clock clock) {
            LocalReconciler reconciler = new LocalReconciler(volume, catalog, rpc, registry, id, "series", orphanGrace,
                    Duration.ofHours(1), () -> false, clock);
            reconciler.custodyWorker(worker);
            return reconciler;
        }

        void close() {
            if (closed) return;
            closed = true;
            rpc.unregister(nodeId);
            worker.close();
            executor.close();
            committer.close();
            try {
                registry.close();
            } catch (IllegalStateException ignored) {
                // Fechamento com falhas agregadas não interessa aqui.
            }
            volumes.close();
        }
    }

    // ------------------------------------------------------------------ catálogo e RPC

    /** Catálogo único (a visão do líder) compartilhado pelos nós; leitura forte pode ser forçada a falhar. */
    static final class FakeCatalog implements CatalogView {
        final Map<String, SeriesPlacement> placements = new ConcurrentHashMap<>();
        final AtomicInteger strongReads = new AtomicInteger();
        /** Leitura forte de número {@code n} (1 = primeira) passa a lançar; {@code 0} desliga. */
        volatile int failStrongFrom;
        /** Roda no começo de cada leitura forte, na thread que lê. */
        volatile Runnable beforeStrongRead = () -> { };
        /** Réplica local que diverge do forte (null = igual ao forte). */
        final Map<String, SeriesPlacement> localOverride = new ConcurrentHashMap<>();
        private final Object lock = new Object();

        void put(String seriesKey, SeriesPlacement placement) {
            placements.put(seriesKey, placement);
        }

        @Override public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            int read = strongReads.incrementAndGet();
            beforeStrongRead.run();
            if (failStrongFrom > 0 && read >= failStrongFrom) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "leitura forte indisponível");
            }
            return Optional.ofNullable(placements.get(seriesKey));
        }

        @Override public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            SeriesPlacement local = localOverride.get(seriesKey);
            return Optional.ofNullable(local != null ? local : placements.get(seriesKey));
        }

        @Override public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) { return Optional.empty(); }
        @Override public void putNodeStatus(StorageNodeStatus status) { }
        @Override public Collection<StorageNodeStatus> nodesLocal() { return List.of(); }
        @Override public Map<String, SeriesPlacement> placementsLocal() { return Map.copyOf(placements); }
        @Override public void putPlacement(String seriesKey, SeriesPlacement placement) { placements.put(seriesKey, placement); }
        @Override public void removePlacement(String seriesKey) { placements.remove(seriesKey); }
        @Override public Object placementLock(String seriesKey) { return lock; }

        boolean isActive(String key, String owner) {
            SeriesPlacement placement = placements.get(key);
            return placement != null && placement.state() == PlacementState.ACTIVE && placement.isOwnedBy(owner);
        }
    }

    /** Uma chamada registrada pela RPC. */
    record Call(NodeId target, String command, Object body, String thread) {
    }

    /** Chamada feita pela sobrecarga com prazo explícito. */
    record TimedCall(String command, Duration timeout, String thread) {
    }

    /** Intercepção de uma chamada: pode atrasar, falhar ou observar; devolve normalmente para seguir. */
    interface Interceptor {
        void before(NodeId target, String command, Object body) throws Exception;
    }

    /** Resposta no lugar do nó alvo (para destinos que recusam com status, sem exceção). */
    interface Stub {
        Object respond(NodeId target, String command, Object body);
    }

    /** Despacha ao handler do nó alvo (executor, ou o reconciliador no líder), sem rede. */
    final class HookRpc implements ClusterRpc {
        private final Map<NodeId, MigrationExecutor> executors = new ConcurrentHashMap<>();
        final List<Call> calls = new CopyOnWriteArrayList<>();
        /** Chamadas com prazo explícito (a sobrecarga com {@code timeout}), para conferir qual prazo cada uma usou. */
        final List<TimedCall> timedCalls = new CopyOnWriteArrayList<>();
        volatile Interceptor interceptor = (target, command, body) -> { };
        /** Responde no lugar do nó alvo, sem despachar ({@code null} = despacha normalmente). */
        volatile Stub stub = (target, command, body) -> null;
        /** Reescreve a resposta (simula um par 8.15 que não devolve os campos de custódia, por exemplo). */
        volatile java.util.function.BiFunction<String, Object, Object> rewriter = (command, response) -> response;

        void register(NodeId id, MigrationExecutor executor) {
            executors.put(id, executor);
        }

        void unregister(NodeId id) {
            executors.remove(id);
        }

        long count(String command) {
            return calls.stream().filter(call -> call.command().equals(command)).count();
        }

        List<Call> calls(String command) {
            return calls.stream().filter(call -> call.command().equals(command)).toList();
        }

        @Override
        @SuppressWarnings("unchecked")
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            calls.add(new Call(target, command, body, Thread.currentThread().getName()));
            try {
                interceptor.before(target, command, body);
            } catch (NgrrdClusterException e) {
                throw e;
            } catch (Exception e) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "interceptado: " + e.getMessage(), e);
            }
            Object stubbed = stub.respond(target, command, body);
            if (stubbed != null) {
                return (R) stubbed;
            }
            if (Commands.SERIES_EXISTS.equals(command)) {
                // Mesma resposta do StorageRequestHandler: presença física, exceto série com marca (E2).
                Side side = sides.get(target.value());
                if (side == null) throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "nó inalcançável: " + target);
                String key = ((dev.nishisan.utils.oss.cluster.protocol.SeriesExistsRequest) body).seriesKey();
                boolean exists = side.hasObject(key) && !side.lifecycle.custodyBlocks(key);
                return (R) new dev.nishisan.utils.oss.cluster.protocol.SeriesExistsResponse(exists, exists ? -1L : 0L);
            }
            LocalRequestHandler handler;
            if (Commands.CUSTODY_RECONCILE.equals(command) || Commands.ADMIN_CUSTODY_RELEASE.equals(command)) {
                handler = leader;
            } else {
                handler = executors.get(target);
            }
            if (handler == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "nó inalcançável: " + target + " " + command);
            }
            try {
                return (R) rewriter.apply(command, handler.handleLocal(command, body));
            } catch (Error crash) {
                // Queda simulada do nó alvo no meio do handler: quem chamou vê uma falha de transporte.
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "queda do nó " + target + ": " + crash);
            }
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType, Duration timeout) {
            timedCalls.add(new TimedCall(command, timeout, Thread.currentThread().getName()));
            return call(target, command, body, responseType);
        }

        @Override public NodeId localId() { return NodeId.of("harness"); }

        @Override public Optional<NodeId> leaderId() {
            return leaderId == null ? Optional.empty() : Optional.of(NodeId.of(leaderId));
        }
    }

    /**
     * A RPC vista do nó {@code self}, como no {@code TransportClusterRpc}: a chamada ao próprio nó roda o handler na thread
     * de quem chama. {@link #local} atende o que o executor de migração do nó não atende.
     */
    final class NodeRpc implements ClusterRpc {
        private final NodeId self;
        final List<LocalRequestHandler> local = new CopyOnWriteArrayList<>();

        NodeRpc(String self) {
            this.self = NodeId.of(self);
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            if (target.equals(self)) {
                for (LocalRequestHandler handler : local) {
                    if (!handler.handles(command)) continue;
                    try {
                        rpc.interceptor.before(target, command, body);
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                    return responseType.cast(handler.handleLocal(command, body));
                }
            }
            return rpc.call(target, command, body, responseType);
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType, Duration timeout) {
            return call(target, command, body, responseType);
        }

        @Override public NodeId localId() { return self; }
        @Override public Optional<NodeId> leaderId() { return rpc.leaderId(); }
    }

    /** {@link Transport} mínimo: só {@code local()} é usado por {@code RequestHandlerSupport}. */
    static final class FakeTransport implements Transport {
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

    static String describe(byte[] bytes) {
        return bytes == null ? "null" : bytes.length + " bytes " + Arrays.hashCode(bytes);
    }
}
