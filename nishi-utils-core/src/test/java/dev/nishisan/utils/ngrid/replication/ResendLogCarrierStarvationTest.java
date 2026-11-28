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

import dev.nishisan.utils.testsupport.MonitorUsage;
import dev.nishisan.utils.testsupport.VirtualThreadCarriers;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regressão da inanição de carriers pelo {@link ResendLog}: com o log ocupado (I/O lento de segmento)
 * e virtual threads esperando por ele em número igual ao paralelismo do scheduler, o monitor do JDK
 * 21 prendia todas as carriers e nenhuma outra virtual thread do JVM rodava — batimentos inclusive.
 * <p>
 * Classe própria (fork própria, {@code reuseForks=false}): o paralelismo 2 é fixado no bloco
 * {@code static}, antes de a primeira virtual thread do JVM existir.
 */
class ResendLogCarrierStarvationTest {

    static {
        VirtualThreadCarriers.limitParallelism(2);
    }

    @TempDir
    Path tempDir;

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("Leitores esperando o ResendLog ocupado não prendem as carriers")
    void leitoresEsperandoOLogOcupadoNaoPrendemAsCarriers() throws Exception {
        assertTrue(VirtualThreadCarriers.observedCarriers() <= 2,
                "o paralelismo 2 precisa valer nesta fork, senão o teste não prova nada");
        try (ResendLog log = new ResendLog(tempDir, 4, Duration.ZERO, 0L, Duration.ZERO, 1_000, 0, false)) {
            long now = System.currentTimeMillis();
            for (long seq = 1; seq <= 10; seq++) {
                log.append(seq, now, frame(seq));
            }

            CountDownLatch held = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread holder = Thread.ofPlatform().name("resend-log-holder").start(() -> log.runLockedForTest(() -> {
                held.countDown();
                awaitQuietly(release);
            }));
            assertTrue(held.await(5, TimeUnit.SECONDS), "o dono do lock não entrou");

            List<Thread> waiters = new ArrayList<>();
            List<AtomicReference<Object>> results = new ArrayList<>();
            try {
                for (int i = 0; i < 4; i++) {
                    AtomicReference<Object> result = new AtomicReference<>();
                    results.add(result);
                    boolean reader = i % 2 == 0;
                    waiters.add(Thread.ofVirtual().name("resend-log-waiter-" + i).start(() -> {
                        if (reader) {
                            result.set(log.read(1L, 10L).size());
                        } else {
                            result.set(log.oldestSequence());
                        }
                    }));
                }
                VirtualThreadCarriers.awaitParked(waiters, Duration.ofSeconds(2));

                assertTrue(VirtualThreadCarriers.freshVirtualThreadRunsWithin(Duration.ofSeconds(1)),
                        "uma virtual thread nova precisa rodar com quatro esperando pelo ResendLog");
            } finally {
                release.countDown();
                holder.join(5_000);
                for (Thread waiter : waiters) {
                    waiter.join(5_000);
                }
            }

            // A exclusão mútua continua: quem esperou leu o estado completo depois da liberação.
            assertEquals(10, results.get(0).get());
            assertEquals(1L, results.get(1).get());
            assertEquals(10, results.get(2).get());
            assertEquals(1L, results.get(3).get());
        }
    }

    @Test
    @DisplayName("ResendLog não usa monitor: nem método synchronized nem bloco synchronized")
    void resendLogNaoUsaMonitor() throws Exception {
        assertEquals(List.of(), MonitorUsage.find(ResendLog.class),
                "o ResendLog é chamado de virtual threads e não pode usar monitor (prende carrier no JDK 21)");
    }

    private static byte[] frame(long seq) {
        return RelayEntryCodec.encode(new RelayEntry(1L, seq, "map:orders", UUID.randomUUID(),
                ("payload-" + seq).getBytes(StandardCharsets.UTF_8)));
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
