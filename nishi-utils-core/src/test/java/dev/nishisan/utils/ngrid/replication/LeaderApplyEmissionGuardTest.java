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

import dev.nishisan.utils.ngrid.common.NodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Method;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — uma operação só é aplicada ou confirmada no líder depois de ter sequência e estar no op-log.
 *
 * <p>A operação entra em {@code pending} e recebe o ack local antes do lock de emissão. {@code retryPending} e
 * {@code onPeerDisconnected}, que não pegam lock nenhum, podiam aplicá-la e confirmá-la nesse intervalo. Se o op-log
 * recusasse a operação em seguida, o líder ficava com um dado que nenhum seguidor receberia.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class LeaderApplyEmissionGuardTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeId GONE_PEER = NodeId.of("zzz-gone");

    @TempDir
    Path data;

    @Test
    void operacaoAindaForaDoOpLogNaoEAplicadaNemConfirmada() throws Exception {
        assertNothingHappensBeforeTheOpLog(true);
    }

    @Test
    void semAplicacaoLocalAOperacaoForaDoOpLogTambemNaoEConfirmada() throws Exception {
        assertNothingHappensBeforeTheOpLog(false);
    }

    /** Segura a escrita entre o ack local e a gravação no op-log, e força os dois caminhos sem lock. */
    private void assertNothingHappensBeforeTheOpLog(boolean leaderLocalApply) throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(30), leaderLocalApply,
                TOPIC)) {
            LeaderApplyTestNode.GatedHandler handler = node.handler(TOPIC);
            LeaderApplyTestNode.Gate apply = handler.gate("refused");
            CountDownLatch emitting = new CountDownLatch(1);
            CountDownLatch failOpLog = new CountDownLatch(1);
            handler.onEncode = () -> {
                emitting.countDown();
                awaitUninterruptibly(failOpLog);
                throw new IllegalStateException("op-log recusado pelo teste");
            };
            CompletableFuture<CompletableFuture<ReplicationResult>> call =
                    CompletableFuture.supplyAsync(() -> node.write(TOPIC, "refused"), Thread.ofPlatform()::start);
            try {
                assertTrue(emitting.await(10, TimeUnit.SECONDS), "a escrita deve chegar ao op-log");

                node.manager.onPeerDisconnected(GONE_PEER);
                retryPending(node.manager);

                assertEquals(1, node.manager.getPendingOperationsCount(), "a operação não pode ter sido confirmada");
                assertFalse(node.hasTrackedApplies(), "a operação não pode ter ido para aplicação");
            } finally {
                failOpLog.countDown();
                apply.release();
            }
            CompletableFuture<ReplicationResult> write = call.get(10, TimeUnit.SECONDS);
            assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS),
                    "a escrita recusada pelo op-log não pode ser confirmada");
            handler.onEncode = null;

            node.write(TOPIC, "accepted").get(10, TimeUnit.SECONDS);
            assertEquals(leaderLocalApply ? List.of("accepted") : List.of(), handler.applied);
            assertEquals(1L, node.frontier(TOPIC), "a sequência recusada é reaproveitada");
        }
    }

    /** Roda agora a repetição periódica das operações pendentes, que não pega o lock de emissão. */
    static void retryPending(ReplicationManager manager) {
        try {
            Method method = ReplicationManager.class.getDeclaredMethod("retryPending");
            method.setAccessible(true);
            method.invoke(manager);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
