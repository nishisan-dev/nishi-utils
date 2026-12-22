package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.rebalance.ThreadGate;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code close()} do {@link WriterEpochRequestHandler} com uma onda em curso: o pedido ao próprio nó grava o registrador em
 * disco na thread da onda, e interrompê-la o deixaria em falha até reiniciar.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class WriterEpochRequestHandlerCloseTest {
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final Duration SHORT = Duration.ofMillis(50);
    private static final Duration PROMPT = Duration.ofSeconds(10);

    @TempDir Path base;
    private final AtomicLong incarnations = new AtomicLong(500);
    private final AtomicInteger writes = new AtomicInteger();
    private final ThreadGate gate = new ThreadGate();
    private volatile Runnable beforeWrite = () -> { };
    private volatile Runnable beforePeer = () -> { };
    private WriterEpochState state;
    private WriterEpochRequestHandler handler;

    /** Disco de produção com um ponto de parada antes de cada gravação. */
    private final WriterEpochState.Disk disk = new WriterEpochState.Disk() {
        @Override
        public void writeFile(Path file, byte[] bytes) throws IOException {
            beforeWrite.run();
            writes.incrementAndGet();
            WriterEpochState.FILE_DISK.writeFile(file, bytes);
        }

        @Override
        public void forceFile(Path file) throws IOException {
            WriterEpochState.FILE_DISK.forceFile(file);
        }

        @Override
        public void forceDirectory(Path directory) throws IOException {
            WriterEpochState.FILE_DISK.forceDirectory(directory);
        }
    };

    /** Registrador formado por {@code a} (este nó, em disco) e {@code b} (par, em memória). */
    @BeforeEach
    void setUp() throws Exception {
        state = WriterEpochState.open(base, "a", disk, incarnations::incrementAndGet);
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("a", "b");
        ClusterRpc rpc = new ClusterRpc() {
            @Override
            public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
                beforePeer.run();
                return responseType.cast(cluster.deliver(target.value(), command, body));
            }
            @Override public NodeId localId() { return NodeId.of("a"); }
            @Override public Optional<NodeId> leaderId() { return Optional.of(localId()); }
        };
        PlacementRequestHandler.LeaderView leader = new PlacementRequestHandler.LeaderView() {
            @Override public boolean isLeader() { return true; }
            @Override public Optional<String> leaderId() { return Optional.of("a"); }
            @Override public Set<String> reachableNodeIds() { return Set.of("b"); }
        };
        handler = new WriterEpochRequestHandler(new MigrationCommitDurabilityTest.FakeTransport(),
                NodeId.of("a"), state, rpc, leader,
                cluster.new LeaderView("a", List.of("a", "b")).environment("a"), LONG);
        handler.allocator().init(Set.of("a", "b"), Set.of(), LONG);
        assertTrue(handler.capabilities().contains(
                StorageCapabilities.WRITER_EPOCH_PROVIDER));
    }

    @AfterEach
    void tearDown() {
        gate.open();
        handler.close();
    }

    private CompletableFuture<Long> acquire() {
        return CompletableFuture.supplyAsync(() -> handler.allocator().acquire("test", LONG));
    }

    private static void assertRefused(CompletableFuture<Long> epoch) {
        ExecutionException failure = assertThrows(ExecutionException.class, () -> epoch.get(15, TimeUnit.SECONDS));
        assertInstanceOf(NgrrdClusterException.class, failure.getCause());
    }

    @Test
    void fecharDuranteAGravacaoDoVotoNaoDeixaORegistradorEmFalha() throws Exception {
        long before = state.ceiling();
        beforeWrite = gate;
        CompletableFuture<Long> epoch = acquire();
        gate.awaitHolder();
        Thread closer = ThreadGate.closing(handler::close);
        gate.open();
        ThreadGate.join(closer);
        epoch.handle((value, failure) -> null).get(15, TimeUnit.SECONDS);

        boolean failed = state.failed();
        WriterEpochState reopened = WriterEpochState.open(base, "a", WriterEpochState.FILE_DISK,
                incarnations::incrementAndGet);
        assertAll(
                () -> assertFalse(failed, "registrador em falha até reiniciar"),
                () -> assertTrue(reopened.ceiling() > before, "o voto em curso se perdeu: teto " + reopened.ceiling()),
                () -> assertFalse(reopened.failed()));
    }

    @Test
    void votoQuePassaDoLimiteTerminaSemDeixarORegistradorEmFalha() throws Exception {
        long before = state.ceiling();
        handler.closeTimeoutForTests(SHORT);
        beforeWrite = gate;
        CompletableFuture<Long> epoch = acquire();
        Thread voter = gate.awaitHolder();
        handler.close(); // o prazo vence com o voto na gravação
        gate.open();
        ThreadGate.join(voter);
        epoch.handle((value, failure) -> null).get(15, TimeUnit.SECONDS);
        assertFalse(state.failed(), "a espera vencida interrompeu a gravação");
        assertTrue(state.ceiling() > before, "o voto em curso terminou");
    }

    @Test
    void fecharAcordaAOndaQueEsperaUmPar() throws Exception {
        CountDownLatch waiting = new CountDownLatch(1);
        beforePeer = () -> {
            waiting.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        };
        handler.closeTimeoutForTests(LONG);
        CompletableFuture<Long> epoch = acquire();
        assertTrue(waiting.await(15, TimeUnit.SECONDS), "a onda não chegou ao par");
        assertTimeoutPreemptively(PROMPT, handler::close);
        assertRefused(epoch);
        assertFalse(state.failed());
    }

    @Test
    void pedidoLocalQueNaoTinhaComecadoNaoGravaDepoisDoClose() throws Exception {
        handler.peerHooks(new WriterEpochRequestHandler.PeerHooks() {
            @Override
            public void beforePeerCall(String command, String nodeId) {
                if (nodeId.equals("a") && !Commands.WRITER_EPOCH_READ.equals(command)) gate.run();
            }
        });
        handler.closeTimeoutForTests(SHORT);
        CompletableFuture<Long> epoch = acquire();
        Thread pending = gate.awaitHolder();
        int written = writes.get();
        assertTimeoutPreemptively(PROMPT, handler::close);
        gate.open();
        ThreadGate.join(pending);
        assertRefused(epoch);
        assertEquals(written, writes.get(), "gravação começada depois do close()");
        assertFalse(state.failed());
    }
}
