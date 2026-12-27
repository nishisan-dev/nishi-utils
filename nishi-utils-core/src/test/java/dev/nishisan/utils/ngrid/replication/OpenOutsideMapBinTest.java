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
package dev.nishisan.utils.ngrid.replication;

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Abertura de recursos fora do {@code computeIfAbsent}: a abertura do log de reenvio, a do relay
 * ({@code NQueue}) e a ancoragem do cursor do stream (que lê a cauda do relay) faziam I/O dentro do
 * bin do {@code ConcurrentHashMap}, segurando o monitor do bin. Outro tópico no mesmo bin esperava
 * pelo disco — e, no JDK 21, cada virtual thread nessa espera prendia a sua carrier.
 * <p>
 * Cada caso segura a abertura do tópico A num gancho e pede um tópico B escolhido para cair no MESMO
 * bin da tabela inicial (16 posições): B tem de voltar sem esperar por A.
 */
class OpenOutsideMapBinTest {

    private static final String TOPIC_A = "map:slow-open";
    private static final String TOPIC_B = sameInitialBinAs(TOPIC_A);

    @TempDir
    Path tempDir;

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    @DisplayName("ResendLogStore abre o log de um tópico sem segurar outro tópico do mesmo bin")
    void resendLogStoreAbreForaDoBin() throws Exception {
        ResendLogStore store = new ResendLogStore(tempDir, 4, Duration.ZERO, 0L, Duration.ZERO, 1_000, 0, false);
        SlowOpen slow = new SlowOpen(TOPIC_A);
        store.beforeOpenForTest = slow;
        ExecutorService pool = Executors.newCachedThreadPool();
        try {
            Future<ResendLog> a = pool.submit(() -> store.logFor(TOPIC_A));
            slow.awaitEntered();
            ResendLog b = callWithin(pool, () -> store.logFor(TOPIC_B), "logFor de outro tópico do mesmo bin");
            assertNotNull(b);
            slow.release();
            assertSame(a.get(10, TimeUnit.SECONDS), store.logFor(TOPIC_A));
        } finally {
            slow.release();
            pool.shutdownNow();
            store.close();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    @DisplayName("ResendLogStore abre cada tópico uma única vez sob concorrência")
    void resendLogStoreAbreUmaVezPorTopico() throws Exception {
        ResendLogStore store = new ResendLogStore(tempDir, 4, Duration.ZERO, 0L, Duration.ZERO, 1_000, 0, false);
        AtomicInteger opens = new AtomicInteger();
        store.beforeOpenForTest = topic -> {
            opens.incrementAndGet();
            sleepQuietly(100);
        };
        try {
            List<ResendLog> logs = concurrently(8, () -> store.logFor(TOPIC_A));
            assertEquals(1, opens.get(), "dois ResendLog sobre o mesmo diretório truncariam a cauda um do outro");
            for (ResendLog log : logs) {
                assertSame(logs.get(0), log);
            }
        } finally {
            store.close();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    @DisplayName("RelayStore abre o relay de um tópico sem segurar outro tópico do mesmo bin")
    void relayStoreAbreForaDoBin() throws Exception {
        RelayStore store = new RelayStore(tempDir, Duration.ofMinutes(10));
        SlowOpen slow = new SlowOpen(TOPIC_A);
        store.beforeOpenForTest = slow;
        ExecutorService pool = Executors.newCachedThreadPool();
        try {
            Future<NQueue<byte[]>> a = pool.submit(() -> store.relayFor(TOPIC_A));
            slow.awaitEntered();
            NQueue<byte[]> b = callWithin(pool, () -> store.relayFor(TOPIC_B), "relayFor de outro tópico do mesmo bin");
            assertNotNull(b);
            slow.release();
            assertSame(a.get(10, TimeUnit.SECONDS), store.relayFor(TOPIC_A));
        } finally {
            slow.release();
            pool.shutdownNow();
            store.close();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    @DisplayName("RelayStore abre cada tópico uma única vez sob concorrência")
    void relayStoreAbreUmaVezPorTopico() throws Exception {
        RelayStore store = new RelayStore(tempDir, Duration.ofMinutes(10));
        AtomicInteger opens = new AtomicInteger();
        store.beforeOpenForTest = topic -> {
            opens.incrementAndGet();
            sleepQuietly(100);
        };
        try {
            List<NQueue<byte[]>> relays = concurrently(8, () -> store.relayFor(TOPIC_A));
            assertEquals(1, opens.get(), "duas NQueue sobre o mesmo diretório se corromperiam");
            for (NQueue<byte[]> relay : relays) {
                assertSame(relays.get(0), relay);
            }
        } finally {
            store.close();
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("Ancorar o cursor do stream de um tópico não segura outro tópico do mesmo bin")
    void cursorDoStreamAncoraForaDoBin() throws Exception {
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
        NodeInfo local = new NodeInfo(NodeId.of("aaa-follower"), "127.0.0.1", 1);
        NodeInfo peer = new NodeInfo(NodeId.of("zzz-leader"), "127.0.0.1", 2);
        ScriptedTransport transport = new ScriptedTransport(local, List.of(peer));
        ClusterCoordinator coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(60), Duration.ofSeconds(60), 2,
                        null),
                scheduler);
        ReplicationManager manager = new ReplicationManager(transport, coordinator,
                ReplicationConfig.builder(1)
                        .strictConsistency(false)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(Duration.ofSeconds(5))
                        .dataDirectory(tempDir)
                        .build());
        ExecutorService pool = Executors.newCachedThreadPool();
        SlowOpen slow = new SlowOpen(TOPIC_A);
        try {
            coordinator.start();
            manager.start();
            relayStoreOf(manager).beforeOpenForTest = slow;
            Method cursor = ReplicationManager.class.getDeclaredMethod("relayStreamCursor", String.class);
            cursor.setAccessible(true);

            // A ancoragem de A lê a cauda do relay de A, cuja abertura fica presa no gancho.
            Future<Object> a = pool.submit(() -> cursor.invoke(manager, TOPIC_A));
            slow.awaitEntered();
            Object b = callWithin(pool, () -> cursor.invoke(manager, TOPIC_B), "cursor de outro tópico do mesmo bin");
            assertEquals(0L, ((AtomicLong) b).get());
            slow.release();
            AtomicLong anchoredA = (AtomicLong) a.get(10, TimeUnit.SECONDS);
            assertEquals(0L, anchoredA.get(), "relay vazio ancora o cursor em zero");
            assertSame(anchoredA, cursor.invoke(manager, TOPIC_A), "o cursor ancorado é único por tópico");
        } finally {
            slow.release();
            pool.shutdownNow();
            manager.close();
            coordinator.stop();
            scheduler.shutdownNow();
        }
    }

    /** Gancho que segura a abertura de um tópico até {@link #release()}. */
    private static final class SlowOpen implements Consumer<String> {
        private final String topic;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        SlowOpen(String topic) {
            this.topic = topic;
        }

        @Override
        public void accept(String opening) {
            if (!topic.equals(opening)) {
                return;
            }
            entered.countDown();
            try {
                released.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        void awaitEntered() throws InterruptedException {
            if (!entered.await(10, TimeUnit.SECONDS)) {
                fail("a abertura de " + topic + " não chegou ao gancho");
            }
        }

        void release() {
            released.countDown();
        }
    }

    private static <T> T callWithin(ExecutorService pool, Callable<T> call, String what) throws Exception {
        Future<T> future = pool.submit(call);
        try {
            // Teto de 8 s: a abertura lenta fica presa até 20 s no gancho, então ainda distingue bloqueio de
            // lentidão; com 1 s o teto media a abertura da fila do outro tópico sob carga.
            return future.get(8, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            fail(what + " esperou a abertura lenta de " + TOPIC_A + ": o I/O está dentro do bin do mapa");
            throw e;
        }
    }

    private static <T> List<T> concurrently(int threads, Callable<T> call) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CyclicBarrier barrier = new CyclicBarrier(threads);
            List<Future<T>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    barrier.await();
                    return call.call();
                }));
            }
            List<T> results = new ArrayList<>();
            for (Future<T> future : futures) {
                results.add(future.get(20, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    private static RelayStore relayStoreOf(ReplicationManager manager) throws ReflectiveOperationException {
        Field field = ReplicationManager.class.getDeclaredField("relayStore");
        field.setAccessible(true);
        return (RelayStore) field.get(manager);
    }

    /** Um tópico que cai no mesmo bin de {@code topic} numa tabela de 16 posições do ConcurrentHashMap. */
    private static String sameInitialBinAs(String topic) {
        int target = initialBin(topic);
        for (int i = 0; ; i++) {
            String candidate = "map:other-" + i;
            if (initialBin(candidate) == target) {
                return candidate;
            }
        }
    }

    /** Espelha {@code ConcurrentHashMap.spread} e a indexação de uma tabela de 16 posições. */
    private static int initialBin(String key) {
        int h = key.hashCode();
        return ((h ^ (h >>> 16)) & 0x7fffffff) & 15;
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
