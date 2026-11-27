package dev.nishisan.utils.queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NQueueCompactionTest {

    @TempDir
    Path tempDir;

    private final List<NQueue<?>> trackedQueues = Collections.synchronizedList(new ArrayList<>());

    private <T extends java.io.Serializable> NQueue<T> track(NQueue<T> queue) {
        trackedQueues.add(queue);
        return queue;
    }

    @AfterEach
    void validateConsistency() {
        for (NQueue<?> queue : trackedQueues) {
            Long violations = queue.getStats().getCounterValueOrNull("nqueue.out_of_order");
            if (violations != null && violations > 0) {
                fail("Queue detected internal FIFO violations: " + violations);
            }
        }
        trackedQueues.clear();
    }

    @Test
    void compactsWhenWasteThresholdExceeded() throws Exception {
        NQueue.Options options = NQueue.Options.defaults()
                .withCompactionWasteThreshold(0.25d)
                .withCompactionInterval(Duration.ofHours(1))
                .withCompactionBufferSize(1024);

        Path queueDir = tempDir.resolve("threshold-queue");

        // Record the data.log file size BEFORE compaction.
        long preCompactSize;
        try (NQueue<String> queue = track(NQueue.open(tempDir, "threshold-queue", options))) {
            queue.offer("first");
            queue.offer("second");
            queue.offer("third");
            queue.offer("fourth");

            assertEquals("first", queue.poll().orElseThrow());
            assertEquals("second", queue.poll().orElseThrow());
            assertEquals("third", queue.poll().orElseThrow());

            preCompactSize = java.nio.file.Files.size(queueDir.resolve("data.log"));

            Optional<String> peeked = queue.peek();
            assertTrue(peeked.isPresent());
            assertEquals("fourth", peeked.get());
        }

        Path metaPath = queueDir.resolve("queue.meta");
        Path dataPath = queueDir.resolve("data.log");

        // After close(), shutdown compaction should have completed.
        // Wait for metadata to reflect compaction (recordCount == 1 means only
        // the un-consumed "fourth" remains).
        NQueueQueueMeta meta = awaitMeta(metaPath, Duration.ofSeconds(5),
                m -> m.getRecordCount() == 1L);

        assertEquals(1L, meta.getRecordCount());
        assertTrue(meta.getConsumerOffset() <= meta.getProducerOffset(),
                "consumerOffset should not exceed producerOffset");

        // The compacted data.log MUST be smaller than the original.
        long postCompactSize = java.nio.file.Files.size(dataPath);
        assertTrue(postCompactSize < preCompactSize,
                "data.log should shrink after compaction: pre=" + preCompactSize + " post=" + postCompactSize);

        // Reopen the queue and verify the surviving record is still accessible.
        try (NQueue<String> reopened = NQueue.open(tempDir, "threshold-queue", options)) {
            assertEquals("fourth", reopened.poll().orElseThrow(),
                    "Surviving record 'fourth' must be accessible after compaction and reopen");
        }
    }

    @Test
    void compactsWhenIntervalElapsed() throws Exception {
        NQueue.Options options = NQueue.Options.defaults()
                .withCompactionWasteThreshold(0.95d)
                .withCompactionInterval(Duration.ofMillis(10))
                .withCompactionBufferSize(1024);

        Path queueDir = tempDir.resolve("interval-queue");
        try (NQueue<String> queue = track(NQueue.open(tempDir, "interval-queue", options))) {
            queue.offer("first");
            queue.offer("second");

            assertEquals("first", queue.poll().orElseThrow());

            Thread.sleep(20);

            queue.offer("third");

            Optional<String> peeked = queue.peek();
            assertTrue(peeked.isPresent());
            assertEquals("second", peeked.get());
        }

        Path metaPath = queueDir.resolve("queue.meta");
        NQueueQueueMeta meta = awaitMeta(metaPath, Duration.ofSeconds(2), m -> m.getConsumerOffset() == 0L);

        assertEquals(2L, meta.getRecordCount());
        assertEquals(0L, meta.getConsumerOffset());
    }

    @Test
    void preservesFifoOrderWhileCompacting() throws Exception {
        NQueue.Options options = NQueue.Options.defaults()
                .withCompactionWasteThreshold(0.2d)
                .withCompactionInterval(Duration.ofMillis(10))
                .withCompactionBufferSize(512)
                .withFsync(false);

        Path queueDir = tempDir.resolve("fifo-compaction");
        List<String> expected = new ArrayList<>();

        try (NQueue<String> queue = track(NQueue.open(tempDir, "fifo-compaction", options))) {
            for (int i = 0; i < 20; i++) {
                String value = "msg-" + i;
                expected.add(value);
                queue.offer(value);
                if (i < 10) {
                    queue.poll().orElseThrow();
                }
            }

            // Give the background compaction time to trigger while the queue still has
            // records.
            TimeUnit.MILLISECONDS.sleep(50);

            List<String> consumed = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                consumed.add(queue.poll().orElseThrow());
            }

            assertEquals(expected.subList(10, expected.size()), consumed);
        }

        NQueueQueueMeta meta = awaitMeta(queueDir.resolve("queue.meta"), Duration.ofSeconds(2),
                m -> m.getConsumerOffset() == m.getProducerOffset());
        assertEquals(meta.getProducerOffset(), meta.getConsumerOffset(), "Offsets should converge after draining");
        assertEquals(0L, meta.getRecordCount(), "Queue should be empty after draining records");
    }

    @Test
    void handlesConcurrentProducersConsumersDuringCompaction() throws Exception {
        NQueue.Options options = NQueue.Options.defaults()
                .withCompactionWasteThreshold(0.15d)
                .withCompactionInterval(Duration.ofMillis(5))
                .withCompactionBufferSize(256)
                .withFsync(false)
                .withShortCircuit(false);

        int totalRecords = 60;
        int producerThreads = 3;
        int consumerThreads = 3;
        ExecutorService executor = Executors.newFixedThreadPool(6);
        AtomicInteger sequence = new AtomicInteger();
        AtomicInteger consumedCount = new AtomicInteger();
        List<Integer> consumed = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch producersDone = new CountDownLatch(producerThreads);

        try (NQueue<TestMessage> queue = track(NQueue.open(tempDir, "concurrent", options))) {
            List<Future<?>> producers = new ArrayList<>();
            for (int i = 0; i < producerThreads; i++) {
                producers.add(executor.submit(() -> {
                    start.await();
                    while (true) {
                        int seq = sequence.getAndIncrement();
                        if (seq >= totalRecords) {
                            producersDone.countDown();
                            return null;
                        }
                        queue.offer(new TestMessage(seq));
                    }
                }));
            }

            List<Future<?>> consumers = new ArrayList<>();
            for (int i = 0; i < consumerThreads; i++) {
                consumers.add(executor.submit(() -> {
                    start.await();
                    AtomicInteger emptyPolls = new AtomicInteger();
                    while (consumedCount.get() < totalRecords) {
                        Optional<TestMessage> next = queue.poll(50, TimeUnit.MILLISECONDS);
                        next.ifPresent(msg -> {
                            consumed.add(msg.value());
                            consumedCount.incrementAndGet();
                            emptyPolls.set(0);
                        });
                        if (next.isEmpty()) {
                            int attempts = emptyPolls.incrementAndGet();
                            if (producersDone.getCount() == 0 && attempts > 100) {
                                fail("Timed out waiting for remaining records after producers finished");
                            }
                        }
                    }
                    return null;
                }));
            }

            start.countDown();
            for (Future<?> f : producers) {
                f.get(30, TimeUnit.SECONDS);
            }
            for (Future<?> f : consumers) {
                f.get(30, TimeUnit.SECONDS);
            }

            // Verify internal consistency using the queue's own metrics
            Long violations = queue.getStats().getCounterValueOrNull("nqueue.out_of_order");
            if (violations != null && violations > 0) {
                fail("Queue detected internal FIFO violations: " + violations);
            }

        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        assertEquals(totalRecords, consumed.size(), "All produced records must be consumed");
    }

    @Test
    void handlesSustainedHighLoadWhileCompacting() throws Exception {
        NQueue.Options options = NQueue.Options.defaults()
                .withCompactionWasteThreshold(0.10d)
                .withCompactionInterval(Duration.ofMillis(5))
                .withCompactionBufferSize(256)
                .withFsync(false);

        int producers = 4;
        int consumers = 2;
        int total = 500;

        ExecutorService executor = Executors.newFixedThreadPool(producers + consumers);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger nextSeq = new AtomicInteger();
        AtomicInteger consumed = new AtomicInteger();

        try (NQueue<TestMessage> queue = track(NQueue.open(tempDir, "high-load", options))) {
            List<Future<?>> tasks = new ArrayList<>();

            for (int i = 0; i < producers; i++) {
                tasks.add(executor.submit(() -> {
                    start.await();
                    while (true) {
                        int seq = nextSeq.getAndIncrement();
                        if (seq >= total) {
                            return null;
                        }
                        queue.offer(new TestMessage(seq));
                    }
                }));
            }

            for (int i = 0; i < consumers; i++) {
                tasks.add(executor.submit(() -> {
                    start.await();
                    while (consumed.get() < total) {
                        queue.poll(50, TimeUnit.MILLISECONDS).ifPresent(msg -> consumed.incrementAndGet());
                    }
                    return null;
                }));
            }

            start.countDown();
            for (Future<?> f : tasks) {
                f.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        assertEquals(total, consumed.get(), "All records should be consumed under sustained load");
    }

    @Test
    void resumesCompactionAfterStateChangesDuringCopy() throws Exception {
        NQueue.Options options = NQueue.Options.defaults()
                .withCompactionWasteThreshold(0.1d)
                .withCompactionInterval(Duration.ofMillis(5))
                .withCompactionBufferSize(256)
                .withFsync(false);

        Path queueDir = tempDir.resolve("contention");
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch workerStarted = new CountDownLatch(1);

        try (NQueue<Integer> queue = track(NQueue.open(tempDir, "contention", options))) {
            for (int i = 0; i < 50; i++) {
                queue.offer(i);
            }

            for (int i = 0; i < 35; i++) {
                queue.poll().orElseThrow();
            }

            Thread worker = new Thread(() -> {
                workerStarted.countDown();
                int value = 1_000;
                while (running.get()) {
                    try {
                        queue.offer(value++);
                        queue.poll(10, TimeUnit.MILLISECONDS);
                    } catch (Exception e) {
                        fail("Background worker encountered error", e);
                    }
                }
            });
            worker.start();

            workerStarted.await();
            TimeUnit.MILLISECONDS.sleep(200); // Allow background compaction attempts while the worker mutates state
            running.set(false);
            worker.join();

            // Drain remaining items to make compaction converge and avoid masking stale
            // files when closing.
            while (queue.poll(10, TimeUnit.MILLISECONDS).isPresent()) {
                // keep draining
            }
        }

        NQueueQueueMeta meta = awaitMeta(queueDir.resolve("queue.meta"), Duration.ofSeconds(3),
                m -> m.getConsumerOffset() == m.getProducerOffset());
        assertEquals(0L, meta.getConsumerOffset(),
                "Compaction should rewrite file even if a prior attempt was aborted due to state changes");
    }

    @Test
    void closeWithoutShutdownCompactionLeavesLogUntouched() throws Exception {
        // Threshold and interval out of reach: only the shutdown compaction could rewrite the log.
        NQueue.Options options = NQueue.Options.defaults()
                .withCompactionWasteThreshold(1.0d)
                .withCompactionInterval(Duration.ofHours(1))
                .withFsync(false)
                .withShutdownCompaction(false);
        Path queueDir = tempDir.resolve("no-shutdown-compaction");
        long preCloseSize;
        try (NQueue<String> queue = track(NQueue.open(tempDir, "no-shutdown-compaction", options))) {
            queue.offer("first");
            queue.offer("second");
            queue.offer("third");
            assertEquals("first", queue.poll().orElseThrow());
            assertEquals("second", queue.poll().orElseThrow());
            preCloseSize = java.nio.file.Files.size(queueDir.resolve("data.log"));
        }

        assertEquals(preCloseSize, java.nio.file.Files.size(queueDir.resolve("data.log")),
                "close() must not compact when shutdown compaction is disabled");
        assertTrue(NQueueQueueMeta.read(queueDir.resolve("queue.meta")).getConsumerOffset() > 0L,
                "the consumed prefix must still be in the log");
        try (NQueue<String> reopened = NQueue.open(tempDir, "no-shutdown-compaction", options)) {
            assertEquals("third", reopened.poll().orElseThrow());
        }
    }

    @Test
    void closeWithDefaultOptionsStillRunsShutdownCompaction() throws Exception {
        NQueue.Options options = NQueue.Options.defaults()
                .withCompactionWasteThreshold(1.0d)
                .withCompactionInterval(Duration.ofHours(1))
                .withFsync(false);
        Path queueDir = tempDir.resolve("default-shutdown-compaction");
        long preCloseSize;
        try (NQueue<String> queue = track(NQueue.open(tempDir, "default-shutdown-compaction", options))) {
            queue.offer("first");
            queue.offer("second");
            queue.offer("third");
            assertEquals("first", queue.poll().orElseThrow());
            assertEquals("second", queue.poll().orElseThrow());
            preCloseSize = java.nio.file.Files.size(queueDir.resolve("data.log"));
        }

        NQueueQueueMeta meta = awaitMeta(queueDir.resolve("queue.meta"), Duration.ofSeconds(5),
                m -> m.getConsumerOffset() == 0L);
        assertEquals(0L, meta.getConsumerOffset());
        assertTrue(java.nio.file.Files.size(queueDir.resolve("data.log")) < preCloseSize,
                "the default close() keeps compacting the consumed prefix");
    }

    @Test
    void shutdownCompactionFlagSurvivesCopyAndSnapshot() {
        NQueue.Options options = NQueue.Options.defaults().withShutdownCompaction(false);
        assertTrue(NQueue.Options.defaults().snapshot().shutdownCompaction);
        assertEquals(false, options.copy().shutdownCompaction);
        assertEquals(false, options.snapshot().shutdownCompaction);
    }

    private record TestMessage(int value) implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
    }

    private static NQueueQueueMeta awaitMeta(Path metaPath, Duration timeout,
            java.util.function.Predicate<NQueueQueueMeta> condition) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        NQueueQueueMeta meta = NQueueQueueMeta.read(metaPath);
        while (!condition.test(meta) && System.nanoTime() < deadline) {
            Thread.sleep(25);
            meta = NQueueQueueMeta.read(metaPath);
        }
        return meta;
    }
}
