/*
 *  Copyright (C) 2020-2025 Lucas Nishimura <lucas.nishimura at gmail.com>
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

package dev.nishisan.utils.oss.cluster.node;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Gravação assíncrona do espelho de votantes do registrador de época (M-b da revisão): a alocação, sob o lock do
 * alocador, nunca espera o {@code put} do espelho; pedidos seguidos se fundem; o reset descarta a gravação pendente.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriterEpochMirrorWriterTest {

    private static Executor virtualThreads() {
        return command -> Thread.ofVirtual().start(command);
    }

    @Test
    void pedidoVoltaNaHoraComAGravacaoBloqueadaEPedidosSeFundemNoUltimo() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        List<Map<String, Long>> applied = new CopyOnWriteArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(voters -> {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            applied.add(voters);
        }, virtualThreads(), Duration.ZERO);
        writer.request(Map.of("A", 1L));
        assertTrue(started.await(10, TimeUnit.SECONDS));
        long before = System.nanoTime();
        writer.request(Map.of("A", 1L, "B", 2L));
        writer.request(Map.of("A", 1L, "B", 2L, "C", 3L));
        assertTrue(System.nanoTime() - before < TimeUnit.MILLISECONDS.toNanos(200),
                "o pedido não espera a gravação em curso");
        release.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (writer.applied() < 2 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(2, applied.size(), "o primeiro e o último; o do meio se fundiu: " + applied);
        assertEquals(Set.of("A", "B", "C"), applied.get(1).keySet());
    }

    @Test
    void resetDescartaAGravacaoPendenteENaoRecolocaAMarca() {
        List<Runnable> queued = new ArrayList<>();
        List<Map<String, Long>> applied = new ArrayList<>();
        List<String> cleared = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(applied::add, queued::add, Duration.ZERO);
        writer.request(Map.of("A", 1L));
        writer.clear(() -> cleared.add("limpo"));
        queued.forEach(Runnable::run);
        assertEquals(List.of(), applied, "a gravação agendada antes do reset não recoloca a marca");
        assertEquals(List.of("limpo"), cleared);
    }

    /**
     * O caso que a geração protege: a execução já tirou o pedido da fila antes do reset e só grava depois dele. A
     * primeira gravação segura o lock do escritor; a segunda execução tira o pedido seguinte e para no lock; o reset
     * entra (pela mesma thread que segura o lock, que é reentrante) e conclui antes dela. Sem a conferência da
     * geração, a segunda execução recolocaria a marca depois do reset.
     */
    @Test
    void gravacaoQueJaTirouOPedidoAntesDoResetNaoGravaDepoisDele() throws Exception {
        List<Thread> threads = new CopyOnWriteArrayList<>();
        Executor platformThreads = command -> {
            Thread thread = Thread.ofPlatform().daemon().unstarted(command);
            threads.add(thread);
            thread.start();
        };
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch resetNow = new CountDownLatch(1);
        List<Map<String, Long>> applied = new CopyOnWriteArrayList<>();
        List<String> cleared = new CopyOnWriteArrayList<>();
        AtomicReference<WriterEpochMirrorWriter> self = new AtomicReference<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(voters -> {
            applied.add(voters);
            if (applied.size() == 1) {
                firstStarted.countDown();
                try {
                    assertTrue(resetNow.await(30, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                self.get().clear(() -> cleared.add("limpo"));
            }
        }, platformThreads, Duration.ZERO);
        self.set(writer);

        writer.request(Map.of("A", 1L));
        assertTrue(firstStarted.await(10, TimeUnit.SECONDS), "a primeira gravação começou e segura o lock");
        writer.request(Map.of("A", 1L, "B", 2L));
        assertEquals(2, threads.size(), "a segunda execução foi agendada");
        Thread second = threads.get(1);
        // A segunda execução não dorme (nenhuma gravação concluída) e o único ponto de espera dela é o lock, depois
        // de tirar o pedido da fila.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (second.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertEquals(Thread.State.WAITING, second.getState(), "a segunda execução parou no lock");
        resetNow.countDown();
        for (Thread thread : threads) {
            thread.join(TimeUnit.SECONDS.toMillis(10));
        }

        assertEquals(List.of("limpo"), cleared);
        assertEquals(List.of(Map.of("A", 1L)), applied,
                "o pedido tirado da fila antes do reset não recoloca a marca depois dele");
        assertEquals(1, writer.applied());
    }

    /** A alocação, sob o lock do alocador, devolve a época sem esperar o put do espelho (bloqueado aqui). */
    @Test
    void alocacaoNaoEsperaOPutDoEspelho() throws Exception {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch blocked = new CountDownLatch(1);
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(voters -> {
            blocked.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, virtualThreads(), Duration.ZERO);
        WriterEpochLeader.Environment base = view.environment("A");
        WriterEpochAllocator allocator = new WriterEpochAllocator(new WriterEpochLeader(view.waves(),
                new AsyncMirror(base, writer), Set.of()));
        try {
            allocator.init(cluster.ids(), Set.of(), Duration.ofSeconds(5));
            assertTrue(blocked.await(10, TimeUnit.SECONDS), "a gravação do espelho está bloqueada");
            long before = System.nanoTime();
            for (int i = 0; i < 20; i++) {
                assertNotNull(allocator.acquire("t", Duration.ofSeconds(5)));
            }
            assertTrue(System.nanoTime() - before < TimeUnit.SECONDS.toNanos(5),
                    "20 alocações com o put do espelho bloqueado");
        } finally {
            release.countDown();
            allocator.close();
        }
    }

    /** Ambiente que delega tudo e manda o espelho para o {@link WriterEpochMirrorWriter}, como o de produção. */
    private record AsyncMirror(WriterEpochLeader.Environment base, WriterEpochMirrorWriter writer)
            implements WriterEpochLeader.Environment {
        @Override
        public String self() {
            return base.self();
        }

        @Override
        public Set<String> catalogNodes() {
            return base.catalogNodes();
        }

        @Override
        public Set<String> meshStorageNodes() {
            return base.meshStorageNodes();
        }

        @Override
        public boolean reachable(String node) {
            return base.reachable(node);
        }

        @Override
        public boolean supportsRegister(String node) {
            return base.supportsRegister(node);
        }

        @Override
        public boolean mirrorVoter(String node) {
            return base.mirrorVoter(node);
        }

        @Override
        public boolean mirrorHistory() {
            return base.mirrorHistory();
        }

        @Override
        public void mirror(Map<String, Long> voters) {
            writer.request(voters);
        }

        @Override
        public void clearMirror(Collection<String> nodes) {
            writer.clear(() -> base.clearMirror(nodes));
        }

        @Override
        public boolean caughtUp() {
            return base.caughtUp();
        }

        @Override
        public long nowMillis() {
            return base.nowMillis();
        }

        @Override
        public long jitter() {
            return base.jitter();
        }

        @Override
        public long nonce() {
            return base.nonce();
        }

        @Override
        public void backoff() {
            base.backoff();
        }
    }
}
