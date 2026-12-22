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
package dev.nishisan.utils.ngrid.queue;

import dev.nishisan.utils.queue.NQueue;
import dev.nishisan.utils.queue.NQueueFaults;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** O {@code poll()} destrutivo no líder não perde o item quando é interrompido ou quando o prazo estoura. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class QueueDestructivePollFailureTest {

    @TempDir
    Path tempDir;

    @Test
    void consumidorInterrompidoRecebeOItemEOSinal() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            Thread.currentThread().interrupt();
            Optional<String> item = cluster.queue.poll();
            assertTrue(Thread.interrupted(), "o sinal de interrupção é devolvido");
            assertEquals(Optional.of("a"), item);
            assertEquals(Optional.of("b"), cluster.queue.poll());
        }
    }

    @Test
    void interrupcaoDuranteAEsperaDevolveOItem() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            Thread poller = Thread.currentThread();
            cluster.queueHook = apply -> {
                poller.interrupt();
                Thread.sleep(200);
                apply.run();
            };
            Optional<String> item = cluster.queue.poll();
            assertTrue(Thread.interrupted());
            assertEquals(Optional.of("a"), item);
            cluster.queueHook = QueueLeaderHarness.ThrowingRunnable::run;
            assertEquals(Optional.of("b"), cluster.queue.poll());
        }
    }

    /** A remoção é aplicada depois que o chamador já recebeu o erro de prazo. */
    @Test
    void prazoEstouradoEntregaOMesmoItemNoPollSeguinte() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            CountDownLatch release = new CountDownLatch(1);
            cluster.queueHook = apply -> {
                release.await();
                apply.run();
            };
            assertThrows(IllegalStateException.class, cluster.queue::poll);
            assertThrows(IllegalStateException.class, cluster.queue::poll, "o desfecho ainda não é conhecido");
            assertEquals(2, cluster.service.queue().getRecordCount());
            release.countDown();
            assertEquals(Optional.of("a"), cluster.queue.poll());
            assertEquals(Optional.of("b"), cluster.queue.poll());
            assertEquals(Optional.empty(), cluster.queue.poll());
        }
    }

    @Test
    void remocaoQueNaoAconteceuNaoFicaPendente() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            NQueueFaults.failNextMetaWrite(cluster.service.queue());
            assertThrows(IllegalStateException.class, cluster.queue::poll);
            NQueueFaults.clear(cluster.service.queue());
            assertEquals(Optional.of("a"), cluster.queue.poll());
            assertEquals(Optional.of("b"), cluster.queue.poll());
        }
    }

    /** Limite conhecido, igual ao do offset de grupo: o item pendente vive só na memória do líder. */
    @Test
    void itemPendenteNaoSobreviveAPerdaDaLideranca() throws Exception {
        try (QueueLeaderHarness cluster = cluster("a", "b")) {
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch applied = new CountDownLatch(1);
            cluster.queueHook = apply -> {
                release.await();
                apply.run();
                applied.countDown();
            };
            assertThrows(IllegalStateException.class, cluster.queue::poll);
            cluster.service.onLeadershipLost();
            release.countDown();
            assertTrue(applied.await(10, TimeUnit.SECONDS));
            assertEquals(Optional.of("b"), cluster.queue.poll());
        }
    }

    private QueueLeaderHarness cluster(String... items) throws Exception {
        QueueLeaderHarness cluster = new QueueLeaderHarness(tempDir, NQueue.Options.defaults().withFsync(false));
        for (String item : items) {
            cluster.queue.offer(item);
        }
        return cluster;
    }
}
