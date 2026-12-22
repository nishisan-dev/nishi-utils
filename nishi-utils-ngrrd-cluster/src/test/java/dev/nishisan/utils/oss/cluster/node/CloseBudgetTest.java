package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.oss.cluster.rebalance.ThreadGate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/** Prazo comum do fechamento do nó: {@link CloseBudget} e o uso dele no {@link NgrrdStorageNode#close()}. */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class CloseBudgetTest {
    private static final Logger LOG = Logger.getLogger(CloseBudgetTest.class.getName());

    private final List<ThreadGate> gates = new ArrayList<>();
    private final List<ExecutorService> executors = new ArrayList<>();

    @AfterEach
    void tearDown() {
        gates.forEach(ThreadGate::open);
        executors.forEach(ExecutorService::shutdown);
    }

    /** Ocupa uma thread de {@code executor} com um trabalho que ignora interrupção, como um disco preso. */
    private void block(ExecutorService executor) throws InterruptedException {
        ThreadGate gate = new ThreadGate();
        gates.add(gate);
        executor.execute(gate);
        gate.awaitHolder();
    }

    private ExecutorService blocked() throws InterruptedException {
        ExecutorService executor = idle();
        block(executor);
        executor.shutdown();
        return executor;
    }

    private ExecutorService idle() {
        ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "test-close-budget");
            thread.setDaemon(true);
            return thread;
        });
        executors.add(executor);
        return executor;
    }

    private static Handler capture(List<String> messages) {
        return new Handler() {
            @Override public void publish(LogRecord record) { messages.add(record.getMessage()); }
            @Override public void flush() { }
            @Override public void close() { }
        };
    }

    private static Duration timed(Runnable action) {
        long startedAt = System.nanoTime();
        action.run();
        return Duration.ofNanos(System.nanoTime() - startedAt);
    }

    @Test
    void esperasPresasDividemOMesmoPrazo() throws Exception {
        CloseBudget budget = new CloseBudget(Duration.ofMillis(500));
        List<ExecutorService> stuck = List.of(blocked(), blocked(), blocked());
        Duration spent = timed(() -> stuck.forEach(e -> budget.await(e, Duration.ofSeconds(30), LOG, "preso")));
        assertTrue(spent.compareTo(Duration.ofMillis(500)) >= 0, "gastou " + spent);
        assertTrue(spent.compareTo(Duration.ofSeconds(20)) < 0, "gastou " + spent);
    }

    @Test
    void oLimiteDoComponenteValeQuandoSobraPrazo() throws Exception {
        CloseBudget budget = new CloseBudget(Duration.ofSeconds(60));
        ExecutorService stuck = blocked();
        Duration spent = timed(() -> budget.await(stuck, Duration.ofMillis(50), LOG, "preso"));
        assertTrue(spent.compareTo(Duration.ofSeconds(20)) < 0, "gastou " + spent);
    }

    @Test
    void oAvisoDizQueOPrazoComumAcabouEmVezDeZeroMilissegundos() throws Exception {
        CloseBudget budget = new CloseBudget(Duration.ofMillis(50));
        List<String> warnings = new CopyOnWriteArrayList<>();
        Handler capture = capture(warnings);
        LOG.addHandler(capture);
        try {
            budget.await(blocked(), Duration.ofSeconds(30), LOG, "primeiro");
            budget.await(blocked(), Duration.ofSeconds(30), LOG, "segundo");
        } finally {
            LOG.removeHandler(capture);
        }
        assertEquals(2, warnings.size(), warnings.toString());
        assertTrue(warnings.get(0).startsWith("primeiro: não parou em 50 ms"), warnings.get(0));
        assertTrue(warnings.get(1).startsWith("segundo: ainda em curso, com o prazo comum"), warnings.get(1));
    }

    @Test
    void trabalhoOciosoNaoGastaOPrazoDosSeguintes() throws Exception {
        CloseBudget budget = new CloseBudget(Duration.ofMillis(500));
        ExecutorService done = idle();
        done.shutdown();
        budget.await(done, Duration.ofSeconds(30), LOG, "ocioso");
        Duration spent = timed(() -> {
            try {
                budget.await(blocked(), Duration.ofSeconds(30), LOG, "preso");
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        assertTrue(spent.compareTo(Duration.ofMillis(300)) >= 0, "gastou " + spent);
    }

    @Test
    void interrupcaoNaoEncurtaAEsperaNemSePerde() throws Exception {
        CloseBudget budget = new CloseBudget(Duration.ofMillis(500));
        ExecutorService stuck = blocked();
        Duration spent;
        boolean flag;
        Thread.currentThread().interrupt();
        try {
            spent = timed(() -> budget.await(stuck, Duration.ofSeconds(30), LOG, "preso"));
        } finally {
            flag = Thread.interrupted();
        }
        assertTrue(flag, "flag de interrupção perdida");
        assertTrue(spent.compareTo(Duration.ofMillis(500)) >= 0, "a interrupção encurtou a espera: " + spent);
        assertTrue(spent.compareTo(Duration.ofSeconds(20)) < 0, "o prazo deixou de limitar a espera: " + spent);
    }

    /**
     * Os sete componentes com uma thread presa em disco: todos recebem o sinal antes de a primeira espera acabar, e o
     * fechamento gasta o prazo comum (10 s), não a soma dos limites (35 s). Os dois primeiros o esgotam; se um deles, ou
     * qualquer dos outros, esperasse com prazo próprio, os avisos seriam outros.
     */
    @Test
    void noComTodosOsComponentesPresosFechaDentroDoPrazoComum(@TempDir Path base) throws Exception {
        NgrrdStorageNode node = NgrrdStorageNode.start(StorageNodeConfig.builder()
                .nodeId("storage-solo").port(freePort())
                .dataDir(base.resolve("data")).volumeDir(base.resolve("volume"))
                .shardCount(2).segmentBytes(1L << 20).initialShardCapacityBytes(1L << 20)
                .bootDiscoveryWindow(Duration.ZERO).build());
        Map<String, ExecutorService> components = new LinkedHashMap<>();
        components.put("deleteHandler", executor(node, "deleteHandler", "recovery"));
        components.put("statusReporter", executor(node, "statusReporter", "scheduler"));
        components.put("localReconciler", executor(node, "localReconciler", "scheduler"));
        components.put("migrationCoordinator", executor(node, "migrationCoordinator", "pool"));
        components.put("custodyWorker", executor(node, "custodyWorker", "executor"));
        components.put("migrationExecutor", executor(node, "migrationExecutor", "transferExecutor"));
        components.put("writerEpochHandler", executor(node, "writerEpochHandler", "fanOutExecutor"));
        for (ExecutorService component : components.values()) {
            block(component);
        }

        List<String> messages = new CopyOnWriteArrayList<>();
        Handler capture = capture(messages);
        Logger module = Logger.getLogger("dev.nishisan.utils.oss.cluster"); // pai dos loggers dos componentes
        module.addHandler(capture);
        Duration spent;
        try {
            long startedAt = System.nanoTime();
            Thread closer = ThreadGate.closing(node::close);
            Duration signalled = Duration.ofNanos(System.nanoTime() - startedAt);
            components.forEach((name, component) -> assertTrue(component.isShutdown(), name + " sem sinal"));
            assertTrue(signalled.compareTo(Duration.ofSeconds(4)) < 0, "o sinal levou " + signalled);
            closer.join(Duration.ofSeconds(60));
            spent = Duration.ofNanos(System.nanoTime() - startedAt);
            assertFalse(closer.isAlive(), "o fechamento não terminou");
        } finally {
            module.removeHandler(capture);
        }

        List<String> waited = messages.stream().filter(message -> message.contains(" ms de fechamento;")).toList();
        List<String> exhausted = messages.stream().filter(message -> message.contains("com o prazo comum")).toList();
        assertEquals(2, waited.size(), "só os dois primeiros esperam: " + waited);
        assertEquals(components.size() - 2, exhausted.size(), "os demais acham o prazo esgotado: " + exhausted);
        assertTrue(spent.compareTo(Duration.ofSeconds(18)) < 0, "gastou " + spent);
    }

    private static ExecutorService executor(NgrrdStorageNode node, String component, String field)
            throws ReflectiveOperationException {
        return (ExecutorService) read(read(node, component), field);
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
