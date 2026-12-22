package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.oss.cluster.rebalance.ThreadGate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Quem chama {@link NgrrdStorageNode#close()} e em que condições: os recursos só fecham depois de quem grava neles. */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class NgrrdStorageNodeCloseTest {
    /** Folga para um fechamento indevido chegar ao journal; menor que o prazo comum (10 s) que segura o devido. */
    private static final Duration OBSERVED = Duration.ofSeconds(4);

    @TempDir Path base;
    private NgrrdStorageNode node;
    private FileChannel journal;
    private final ThreadGate gate = new ThreadGate();

    @BeforeEach
    void setUp() throws Exception {
        node = NgrrdStorageNode.start(StorageNodeConfig.builder()
                .nodeId("storage-solo").port(freePort())
                .dataDir(base.resolve("data")).volumeDir(base.resolve("volume"))
                .shardCount(2).segmentBytes(1L << 20).initialShardCapacityBytes(1L << 20)
                .bootDiscoveryWindow(Duration.ZERO).build());
        journal = (FileChannel) read(node.registry().lifecycle().journal(), "channel");
    }

    @AfterEach
    void tearDown() {
        gate.open();
        node.close();
    }

    /** Prende a thread da recuperação de exclusões, a primeira que o fechamento espera, até o portão abrir. */
    private void holdDurableWriter() throws Exception {
        SeriesDeleteHandler deleteHandler = (SeriesDeleteHandler) read(node, "deleteHandler");
        deleteHandler.closeTimeoutForTests(Duration.ofSeconds(60)); // vale o prazo comum
        ((ExecutorService) read(deleteHandler, "recovery")).execute(gate);
        gate.awaitHolder();
    }

    private void assertJournalStaysOpen(String message) throws InterruptedException {
        long deadline = System.nanoTime() + OBSERVED.toNanos();
        while (System.nanoTime() < deadline) {
            assertTrue(journal.isOpen(), message);
            Thread.sleep(20L);
        }
    }

    /** Espera a thread do fechamento entrar em {@code method} ({@code Classe.metodo}), com o journal ainda aberto. */
    private void awaitInStack(Thread closer, String method, String message) throws InterruptedException {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (Arrays.stream(closer.getStackTrace())
                .noneMatch(frame -> (frame.getClassName() + "." + frame.getMethodName()).endsWith("." + method))) {
            assertTrue(journal.isOpen(), "um fechamento fechou o journal com uma gravação em curso");
            assertTrue(closer.isAlive(), closer.getName() + " voltou antes da gravação");
            assertTrue(System.nanoTime() < limit, message);
            Thread.sleep(5L);
        }
    }

    private static Thread start(String name, Runnable action) {
        Thread thread = new Thread(action, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void segundoFechamentoEsperaOPrimeiroTerminar(boolean abrupt) throws Exception {
        holdDurableWriter();
        Thread first = start("test-first-closer", node::close);
        awaitInStack(first, "CloseBudget.await", "o primeiro fechamento não chegou à espera pela gravação");
        Thread second = start("test-second-closer", abrupt ? node::closeAbruptly : node::close);
        // Até o segundo estar parado na vez dele: sem isso, um que seguisse em frente podia não ter chegado ao journal ainda.
        awaitInStack(second, "CloseGuard.acquire", "o segundo fechamento não esperou o primeiro");

        assertTrue(first.isAlive(), "o primeiro fechamento ainda espera a gravação");
        assertTrue(journal.isOpen(), "o segundo fechamento fechou o journal com uma gravação em curso");
        gate.open();
        ThreadGate.join(first);
        ThreadGate.join(second);
        assertFalse(journal.isOpen());
    }

    @Test
    void fecharComAThreadInterrompidaEsperaAGravacaoEDevolveAFlag() throws Exception {
        holdDurableWriter();
        AtomicBoolean flag = new AtomicBoolean();
        Thread closer = start("test-interrupted-closer", () -> {
            Thread.currentThread().interrupt();
            node.close();
            flag.set(Thread.currentThread().isInterrupted());
        });

        assertJournalStaysOpen("a interrupção encurtou a espera e o journal fechou com uma gravação em curso");
        assertTrue(closer.isAlive());
        gate.open();
        ThreadGate.join(closer);
        assertFalse(journal.isOpen());
        assertTrue(flag.get(), "flag de interrupção perdida");
    }

    @Test
    void interrupcaoDuranteOFechamentoNaoEncurtaAEspera() throws Exception {
        holdDurableWriter();
        // A flag que uma etapa devolve não passa para as seguintes: ligada, o checkpoint final do volume falharia no force.
        List<String> failures = new CopyOnWriteArrayList<>();
        Handler capture = new Handler() {
            @Override public void publish(LogRecord record) {
                if (record.getMessage().startsWith("Falha ao fechar ")) failures.add(record.getMessage());
            }
            @Override public void flush() { }
            @Override public void close() { }
        };
        Logger logger = Logger.getLogger(NgrrdStorageNode.class.getName());
        logger.addHandler(capture);
        AtomicBoolean flag = new AtomicBoolean();
        try {
            Thread closer = ThreadGate.closing(() -> {
                node.close();
                flag.set(Thread.currentThread().isInterrupted());
            });
            closer.interrupt();

            assertJournalStaysOpen("a interrupção encurtou a espera e o journal fechou com uma gravação em curso");
            gate.open();
            ThreadGate.join(closer);
        } finally {
            logger.removeHandler(capture);
        }
        assertTrue(flag.get(), "flag de interrupção perdida");
        assertEquals(List.of(), failures, "uma etapa herdou a interrupção");
    }

    @Test
    void falhaAoSinalizarUmComponenteNaoImpedeOsDemaisNemOFechamento() throws Exception {
        Object reconciler = read(node, "localReconciler");
        ((ExecutorService) read(reconciler, "scheduler")).shutdown(); // o sinal não chega até aqui: sem esperar por ele
        AtomicBoolean thrown = new AtomicBoolean();
        Field task = reconciler.getClass().getDeclaredField("periodicTask");
        task.setAccessible(true);
        task.set(reconciler, Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ScheduledFuture.class},
                (proxy, method, args) -> {
                    thrown.set(true);
                    throw new IllegalStateException("falha simulada no sinal");
                }));
        Map<String, String> executors = Map.of("deleteHandler", "recovery", "statusReporter", "scheduler",
                "migrationCoordinator", "pool", "custodyWorker", "executor", "migrationExecutor", "transferExecutor",
                "writerEpochHandler", "fanOutExecutor");
        Map<String, ExecutorService> components = new HashMap<>();
        for (Map.Entry<String, String> entry : executors.entrySet()) {
            components.put(entry.getKey(), (ExecutorService) read(read(node, entry.getKey()), entry.getValue()));
        }

        assertDoesNotThrow(node::close);

        assertTrue(thrown.get(), "o sinal do reconciliador deveria ter falhado");
        components.forEach((name, executor) -> assertTrue(executor.isShutdown(), name + " sem sinal"));
        assertFalse(journal.isOpen(), "o fechamento parou no sinal que falhou");
    }

    private static Object read(Object target, String name) throws ReflectiveOperationException {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
