/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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
package dev.nishisan.utils.queue;

import dev.nishisan.utils.stats.IStatsListener;
import dev.nishisan.utils.stats.dto.HitCounterDTO;
import dev.nishisan.utils.stats.dto.SimpleValueDTO;
import dev.nishisan.utils.stats.list.FixedSizeList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O que vem depois de a operação ter efeito (estatística, ouvintes, disparo da compactação) pode falhar sem que
 * quem chamou veja uma exceção: ela seria lida como "não aconteceu", e o item sairia em dobro ou sumiria.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class NQueueSideFailureTest {

    private static final String NAME = "q";

    @TempDir
    Path tempDir;

    // ── Ouvinte de estatística ────────────────────────────────────────────

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void ouvinteQueLancaNoDrenoNaoDuplicaOLote(boolean error) throws Exception {
        List<String> items = List.of("a", "b", "c");
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options().withMemoryBuffer(true))) {
            ThrowingListener listener = new ThrowingListener(NQueueMetrics.OFFERED_EVENT, error, 1);
            queue.getStats().registerListener(listener);
            NQueueFaults.stageInMemory(queue);
            for (String item : items) {
                queue.offer(item);
            }
            queue.flush();
            assertEquals(1, listener.thrown.get());
            assertEquals(3L, queue.size());
            assertEquals(items, NQueueFaults.drain(queue));
        }
        assertEquals(List.of(), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void ouvinteQueLancaNoOfferDiretoNaoParaOProdutor(boolean error) throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options())) {
            ThrowingListener listener = new ThrowingListener(NQueueMetrics.OFFERED_EVENT, error, 1);
            queue.getStats().registerListener(listener);
            assertEquals(0L, queue.offer("a"), "o item foi gravado, e quem chamou recebe a posição dele");
            assertEquals(1, listener.thrown.get());
            queue.offer("b");
            assertEquals(List.of("a", "b"), NQueueFaults.drain(queue));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void ouvinteQueLancaNoPollNaoFazOItemSumir(boolean error) throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options())) {
            for (String item : List.of("a", "b", "c", "d")) {
                queue.offer(item);
            }
            ThrowingListener listener = new ThrowingListener(NQueueMetrics.POLL_EVENT, error, 3);
            queue.getStats().registerListener(listener);
            assertEquals(Optional.of("a"), queue.poll());
            assertEquals(Optional.of("b"), queue.poll(1, TimeUnit.SECONDS));
            assertTrue(queue.pollRecord().isPresent());
            assertEquals(3, listener.thrown.get());
            // Antes, a exceção saía do finally antes do unlock(), e a fila travava para as outras threads.
            assertEquals(1L, CompletableFuture.supplyAsync(() -> queue.size()).get(10, TimeUnit.SECONDS).longValue());
            assertEquals(Optional.of("d"), queue.poll());
        }
    }

    @Test
    void ouvinteQueLancaSempreNaoEncheODisco() throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options().withMemoryBuffer(true))) {
            queue.getStats().registerListener(
                    new ThrowingListener(NQueueMetrics.OFFERED_EVENT, false, Integer.MAX_VALUE));
            NQueueFaults.stageInMemory(queue);
            queue.offer("a");
            queue.flush();
            queue.offer("b");
            queue.flush();
            assertEquals(List.of("a", "b"), NQueueFaults.drain(queue));
        }
    }

    // ── Disparo da compactação ────────────────────────────────────────────

    /** A tarefa recusada não pode deixar a fila marcada como em compactação, ou ela nunca mais compacta. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void compactacaoRecusadaNaoFalhaOPollETentaDeNovo(boolean error) throws Exception {
        Path log = tempDir.resolve(NAME).resolve("data.log");
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options().withCompactionWasteThreshold(0.5d))) {
            for (int i = 0; i < 10; i++) {
                queue.offer("item-" + i);
            }
            long sizeBefore = Files.size(log);
            RefusingExecutor executor = refuseCompactions(queue, 1, error);
            for (int i = 0; i < 5; i++) {
                assertEquals(Optional.of("item-" + i), queue.poll());
            }
            assertEquals(1, executor.refused.get(), "o quinto poll dispara a compactação");
            assertEquals(NQueue.CompactionState.IDLE, queue.testGetCompactionState());

            assertEquals(Optional.of("item-5"), queue.poll());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (Files.size(log) >= sizeBefore && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(Files.size(log) < sizeBefore, "a operação seguinte dispara outra compactação");
            assertEquals(List.of("item-6", "item-7", "item-8", "item-9"), NQueueFaults.drain(queue));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void compactacaoRecusadaNaoFalhaOOfferNemDeixaOConsumidorDormindo(boolean error) throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, NAME, options().withCompactionWasteThreshold(0.1d))) {
            RefusingExecutor executor = refuseCompactions(queue, Integer.MAX_VALUE, error);
            queue.offer("a");
            assertEquals(Optional.of("a"), queue.poll());
            int refusedByPoll = executor.refused.get();
            List<Optional<String>> received = new ArrayList<>();
            List<Throwable> failures = new ArrayList<>();
            Thread consumer = new Thread(() -> {
                try {
                    received.add(queue.poll());
                } catch (Throwable t) {
                    failures.add(t);
                }
            });
            consumer.setDaemon(true);
            consumer.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (consumer.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            queue.offer("b");
            consumer.join(10_000);
            assertEquals(List.of(), failures);
            assertEquals(List.of(Optional.of("b")), received);
            assertTrue(executor.refused.get() > refusedByPoll, "o offer também tentou compactar");
        }
        // O close() também dispara uma compactação, e a recusa não o impede de fechar.
        assertEquals(List.of(), NQueueFaults.reopenAndDrain(tempDir, NAME));
    }

    /** No dreno, a falha devolveria à memória um lote já gravado, que seria gravado outra vez. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void compactacaoRecusadaNoDrenoNaoDuplicaOLote(boolean error) throws Exception {
        try (NQueue<String> queue = NQueue.open(tempDir, NAME,
                options().withMemoryBuffer(true).withCompactionWasteThreshold(0.1d))) {
            for (String item : List.of("a", "b", "c", "d")) {
                queue.offer(item);
            }
            queue.flush();
            RefusingExecutor executor = refuseCompactions(queue, 2, error);
            assertEquals(Optional.of("a"), queue.poll());
            assertEquals(1, executor.refused.get(), "o poll dispara a primeira compactação");
            NQueueFaults.stageInMemory(queue);
            queue.offer("x");
            queue.offer("y");
            try {
                queue.flush();
            } catch (RuntimeException | Error e) {
                // Se a recusa chegasse aqui, o dreno seguinte repetiria o lote: a contagem abaixo mostra.
            }
            assertEquals(2, executor.refused.get(), "o dreno dispara a segunda");
            assertEquals(List.of("b", "c", "d", "x", "y"), NQueueFaults.drain(queue));
        }
    }

    // ── Apoio ─────────────────────────────────────────────────────────────

    private static NQueue.Options options() {
        return NQueue.Options.defaults().withFsync(false).withShortCircuit(false).withCompactionWasteThreshold(1.0d);
    }

    /** Troca o executor da compactação por um que recusa as {@code times} primeiras tarefas. */
    private static RefusingExecutor refuseCompactions(NQueue<?> queue, int times, boolean error)
            throws ReflectiveOperationException {
        Field engineField = NQueue.class.getDeclaredField("compactionEngine");
        engineField.setAccessible(true);
        Field executorField = CompactionEngine.class.getDeclaredField("compactionExecutor");
        executorField.setAccessible(true);
        Object engine = engineField.get(queue);
        RefusingExecutor executor = new RefusingExecutor((ExecutorService) executorField.get(engine), times, error);
        executorField.set(engine, executor);
        return executor;
    }

    private static final class RefusingExecutor extends AbstractExecutorService {
        private final ExecutorService target;
        private final int times;
        private final boolean error;
        private final AtomicInteger refused = new AtomicInteger();

        private RefusingExecutor(ExecutorService target, int times, boolean error) {
            this.target = target;
            this.times = times;
            this.error = error;
        }

        @Override
        public void execute(Runnable task) {
            if (refused.get() < times) {
                refused.incrementAndGet();
                if (error) {
                    // Não OutOfMemoryError, que é o real: se escapasse, o JUnit encerraria a JVM sem dizer o teste.
                    throw new InternalError("unable to create native thread (simulado)");
                }
                throw new RejectedExecutionException("recusa simulada");
            }
            target.execute(task);
        }

        @Override
        public void shutdown() {
            target.shutdown();
        }

        @Override
        public List<Runnable> shutdownNow() {
            return target.shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return target.isShutdown();
        }

        @Override
        public boolean isTerminated() {
            return target.isTerminated();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return target.awaitTermination(timeout, unit);
        }
    }

    /** Lança nas {@code times} primeiras vezes em que o contador {@code event} é notificado. */
    private static final class ThrowingListener implements IStatsListener<Long> {
        private final String event;
        private final boolean error;
        private final int times;
        private final AtomicInteger thrown = new AtomicInteger();

        private ThrowingListener(String event, boolean error, int times) {
            this.event = event;
            this.error = error;
            this.times = times;
        }

        private void hit(HitCounterDTO metric) {
            if (metric.getName().equals(event) && thrown.get() < times) {
                thrown.incrementAndGet();
                if (error) {
                    throw new AssertionError("ouvinte com defeito");
                }
                throw new IllegalStateException("ouvinte com defeito");
            }
        }

        @Override
        public void onHitCounterCreated(HitCounterDTO metric) {
            hit(metric);
        }

        @Override
        public void onHitCounterIncremented(HitCounterDTO metric) {
            hit(metric);
        }

        @Override
        public void onHitCounterRemoved(HitCounterDTO metric) {
        }

        @Override
        public void onAverageCounterCreated(FixedSizeList<Long> list) {
        }

        @Override
        public void onAverageCounterValueAdded(FixedSizeList<Long> list) {
        }

        @Override
        public void onCurrentValueCounterCreated(SimpleValueDTO value) {
        }

        @Override
        public void onCurrentValueCounterUpdated(SimpleValueDTO value) {
        }
    }
}
