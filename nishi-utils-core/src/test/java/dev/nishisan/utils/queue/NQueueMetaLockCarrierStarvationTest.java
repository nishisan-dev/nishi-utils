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

import dev.nishisan.utils.testsupport.MonitorUsage;
import dev.nishisan.utils.testsupport.VirtualThreadCarriers;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regressão da inanição de carriers pelo lock de gravação de meta da {@link NQueue}: o I/O do meta
 * roda sob esse lock, e com ele num monitor as virtual threads esperando por um {@code sync()} lento
 * prendiam as carriers no JDK 21.
 * <p>
 * Classe própria (fork própria, {@code reuseForks=false}): o paralelismo 2 é fixado no bloco
 * {@code static}, antes de a primeira virtual thread do JVM existir.
 */
class NQueueMetaLockCarrierStarvationTest {

    static {
        VirtualThreadCarriers.limitParallelism(2);
    }

    @TempDir
    Path tempDir;

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("sync() esperando o meta ocupado não prende as carriers")
    void syncEsperandoOMetaOcupadoNaoPrendeAsCarriers() throws Exception {
        assertTrue(VirtualThreadCarriers.observedCarriers() <= 2,
                "o paralelismo 2 precisa valer nesta fork, senão o teste não prova nada");
        try (NQueue<String> queue = NQueue.open(tempDir, "meta-lock", NQueue.Options.defaults())) {
            queue.offer("a");
            Object metaLock = metaWriteLockOf(queue);

            CountDownLatch held = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread holder = Thread.ofPlatform().name("meta-lock-holder").start(() -> holdLock(metaLock, held, release));
            assertTrue(held.await(5, TimeUnit.SECONDS), "o dono do lock não entrou");

            List<Thread> waiters = new ArrayList<>();
            List<Throwable> failures = new java.util.concurrent.CopyOnWriteArrayList<>();
            try {
                for (int i = 0; i < 4; i++) {
                    waiters.add(Thread.ofVirtual().name("meta-lock-waiter-" + i).start(() -> {
                        try {
                            queue.sync();
                        } catch (Exception e) {
                            failures.add(e);
                        }
                    }));
                }
                VirtualThreadCarriers.awaitParked(waiters, Duration.ofSeconds(2));

                assertTrue(VirtualThreadCarriers.freshVirtualThreadRunsWithin(Duration.ofSeconds(1)),
                        "uma virtual thread nova precisa rodar com quatro esperando o meta da NQueue");
            } finally {
                release.countDown();
                holder.join(5_000);
                for (Thread waiter : waiters) {
                    waiter.join(5_000);
                }
            }
            assertEquals(List.of(), failures);
            assertEquals("a", queue.poll().orElseThrow(), "a fila segue consistente depois da espera");
        }
    }

    @Test
    @DisplayName("NQueue não usa monitor: nem método synchronized nem bloco synchronized")
    void nqueueNaoUsaMonitor() throws Exception {
        assertEquals(List.of(), MonitorUsage.find(NQueue.class),
                "a NQueue faz I/O sob os seus locks e é usada de virtual threads: monitor prende carrier no JDK 21");
    }

    private static Object metaWriteLockOf(NQueue<?> queue) throws ReflectiveOperationException {
        Field field = NQueue.class.getDeclaredField("metaWriteLock");
        field.setAccessible(true);
        return field.get(queue);
    }

    /** Segura o lock de meta, qualquer que seja o seu tipo (o teste também roda contra o monitor antigo). */
    private static void holdLock(Object metaLock, CountDownLatch held, CountDownLatch release) {
        if (metaLock instanceof ReentrantLock lock) {
            lock.lock();
            try {
                held.countDown();
                awaitQuietly(release);
            } finally {
                lock.unlock();
            }
        } else {
            synchronized (metaLock) {
                held.countDown();
                awaitQuietly(release);
            }
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
