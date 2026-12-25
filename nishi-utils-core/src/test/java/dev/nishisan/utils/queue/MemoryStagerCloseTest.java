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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** O produtor que põe o item no buffer quando a fila já está fechando não pode confirmar o que ninguém vai gravar. */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class MemoryStagerCloseTest {

    private final ReentrantLock queueLock = new ReentrantLock();
    private final List<String> written = new ArrayList<>();
    private MemoryStager<String> stager;
    private CompletableFuture<Long> offered;

    @Test
    void itemQueChegaDepoisDoUltimoDrenoVoltaParaOProdutor() throws Exception {
        stageWhileClosing();
        queueLock.unlock();
        assertEquals(MemoryStager.DIRECT_OFFER, offered.get(10, TimeUnit.SECONDS), "o produtor segue pelo disco");
        assertTrue(stager.isEmpty(), "o item não pode ficar também no buffer");
        assertEquals(List.of("a"), written);
    }

    @Test
    void itemLevadoPeloUltimoDrenoEConfirmadoEGravadoUmaVez() throws Exception {
        stageWhileClosing();
        stager.drainSync();
        queueLock.unlock();
        assertEquals(-1L, offered.get(10, TimeUnit.SECONDS));
        assertTrue(stager.isEmpty());
        assertEquals(List.of("a", "b"), written);
    }

    /**
     * Deixa o produtor de "b" com o item no buffer e o fechamento já anunciado, esperando pelo lock da fila, que
     * fica com esta thread. O buffer tem um lugar só: "b" entra quando o dreno do fechamento leva "a".
     */
    private void stageWhileClosing() throws Exception {
        for (int attempt = 0; attempt < 20; attempt++) {
            written.clear();
            stager = new MemoryStager<>(NQueue.Options.defaults().withMemoryBufferSize(1), queueLock,
                    batch -> batch.forEach(pending -> written.add(pending.item())), () -> false);
            queueLock.lock();
            assertEquals(-1L, stager.offerToMemory(pending("a"), false));
            offered = new CompletableFuture<>();
            Thread producer = new Thread(() -> {
                try {
                    offered.complete(stager.offerToMemory(pending("b"), false));
                } catch (Throwable t) {
                    offered.completeExceptionally(t);
                }
            });
            producer.setDaemon(true);
            producer.start();
            while (producer.getState() != Thread.State.TIMED_WAITING) {
                Thread.sleep(1);
            }
            stager.beginClose();
            stager.drainSync();
            stager.shutdown();
            while (!queueLock.hasQueuedThread(producer) && !offered.isDone()) {
                Thread.sleep(1);
            }
            if (!offered.isDone() && !written.contains("b")) {
                return;
            }
            // "b" entrou a tempo de ir no mesmo dreno que "a", ou a espera por espaço venceu antes de ele entrar.
            queueLock.unlock();
            assertEquals(written.contains("b") ? -1L : MemoryStager.DIRECT_OFFER, offered.get(10, TimeUnit.SECONDS));
        }
        throw new AssertionError("o produtor nunca chegou a pôr o item no buffer");
    }

    private static NQueue.PendingItem<String> pending(String item) {
        return new NQueue.PendingItem<>(item, null, NQueueHeaders.empty(), NQueueFaults.serialize(item));
    }
}
