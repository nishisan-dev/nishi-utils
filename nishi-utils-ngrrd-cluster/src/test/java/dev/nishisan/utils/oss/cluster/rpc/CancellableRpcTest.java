package dev.nishisan.utils.oss.cluster.rpc;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

/** A interrupção de {@link CancellableRpc#cancel()} só alcança a espera por outro nó e nunca sai da chamada. */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class CancellableRpcTest {
    private static final NodeId SELF = NodeId.of("a");
    private static final NodeId PEER = NodeId.of("b");

    private final CountDownLatch entered = new CountDownLatch(1);

    private static CancellableRpc rpc(Supplier<String> call) {
        return new CancellableRpc(new ClusterRpc() {
            @Override public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
                return responseType.cast(call.get());
            }
            @Override public NodeId localId() { return SELF; }
            @Override public Optional<NodeId> leaderId() { return Optional.empty(); }
        });
    }

    /** Roda {@code action} noutra thread e devolve o resultado, com a flag de interrupção que sobrou nela. */
    private static CompletableFuture<Boolean> interruptedAfter(Runnable action) {
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                action.run();
                result.complete(Thread.currentThread().isInterrupted());
            } catch (Throwable e) {
                result.completeExceptionally(e);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return result;
    }

    @Test
    void cancelarAcordaAEsperaRemotaEAFlagNaoSaiDaChamada() throws Exception {
        CancellableRpc rpc = rpc(() -> {
            entered.countDown();
            try {
                new CountDownLatch(1).await();
                throw new AssertionError("a espera não termina sozinha");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "interrompido", e);
            }
        });
        CompletableFuture<Boolean> leaked = interruptedAfter(() -> assertThrows(NgrrdClusterException.class,
                () -> rpc.call(PEER, "c", null, String.class)));
        entered.await();
        rpc.cancel();
        assertFalse(leaked.get(), "a interrupção vazou para depois da chamada");
    }

    @Test
    void respostaQueChegaJuntoComOCancelamentoNaoLevaAFlagEmbora() throws Exception {
        CancellableRpc rpc = rpc(() -> {
            entered.countDown();
            while (!Thread.currentThread().isInterrupted()) Thread.onSpinWait();
            return "ok"; // a resposta chegou: a chamada devolve normalmente, com a flag ligada
        });
        CompletableFuture<Boolean> leaked = interruptedAfter(
                () -> assertEquals("ok", rpc.call(PEER, "c", null, String.class)));
        entered.await();
        rpc.cancel();
        assertFalse(leaked.get(), "a interrupção vazou para depois da chamada");
    }

    @Test
    void chamadaAoProprioNoNuncaEInterrompida() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CancellableRpc rpc = rpc(() -> {
            entered.countDown();
            try {
                release.await(); // o handler local pode estar gravando em disco
                return "ok";
            } catch (InterruptedException e) {
                throw new AssertionError("handler local interrompido", e);
            }
        });
        CompletableFuture<Boolean> leaked = interruptedAfter(
                () -> assertEquals("ok", rpc.call(SELF, "c", null, String.class)));
        entered.await();
        rpc.cancel();
        release.countDown();
        assertFalse(leaked.get());
    }

    @Test
    void depoisDeCanceladoAChamadaRemotaERecusadaSemSair() {
        CancellableRpc rpc = rpc(() -> fail("a chamada não pode sair"));
        rpc.cancel();
        rpc.cancel();
        NgrrdClusterException refused = assertThrows(NgrrdClusterException.class,
                () -> rpc.call(PEER, "c", null, String.class));
        assertEquals(ErrorCode.CLOSED, refused.code());
    }

    @Test
    void depoisDeCanceladoAChamadaAoProprioNoTambemERecusadaSemRodarOHandler() {
        CancellableRpc rpc = rpc(() -> fail("o handler local não pode começar"));
        rpc.cancel();
        assertEquals(ErrorCode.CLOSED, assertThrows(NgrrdClusterException.class,
                () -> rpc.call(SELF, "c", null, String.class)).code());
    }
}
